//! The range layer's checks on a merge under the equivalence test (SHARD.md §11, raft 12, and §12's
//! Stage E): each fold against the check's plain form ([`plain`]), which lays the whole run out and shares
//! no code with it, on the variant that trips the fold and on correct runs of each kind that merges. The
//! two have to break at the same record, or not at all.
//!
//! At eight prefixes the plain form reads the prefix alone, and a checker that was fed the records
//! thirty-seven at a time is held against one that folds the prefix from its first record, every fold of
//! the range layer (D-046, D-106).
//!
//! The bound on a stall has no plain form. How long a replica stood still in all is read plainly, and the
//! fold may not speak before that is longer than the bound.
//!
//! That a leader takes no change of voters before the first entry of its own term is the core's rule and not the
//! range layer's, so the fault that trips it is the core's too.
// D-285

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::client::Reply;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::invariants::{Checker, Fold, STALL_BOUND, folded_for_moves};
use ananke_shard::merge::Rule;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::merge::apart::apart;
use ananke_sim::merge::behind::behind;
use ananke_sim::merge::changed::changed;
use ananke_sim::merge::early::early;
use ananke_sim::merge::late::late_copy;
use ananke_sim::merge::stalled::stalled;
use ananke_sim::merge::unapplied::unapplied;
use ananke_sim::merge::unheard::unheard;
use ananke_sim::merge::whole::{leaderless, never_fed};
use ananke_sim::merge::{LEFT, RIGHT};
use ananke_sim::plain::{self, Broken, READ};
use ananke_sim::{seeds, shard, sweep};

/// As `sim/tests/node.rs` has them for the other folds.
const PREFIXES: usize = 8;
const CHUNK: usize = 37;

/// How many seeds a comparison runs: the hundred of the others (D-046), the gate's twenty at the gate.
fn compared() -> u64 {
    seeds().min(100)
}

/// Where a run first breaks each check, and in which words the fold says so.
type Tripped = BTreeMap<Fold, Broken>;

/// The folds that are asked: those of [`READ`], and the bound on a stall.
fn asked() -> impl Iterator<Item = Fold> {
    READ.into_iter().chain([Fold::StallBound])
}

/// Where each fold of [`asked`] first speaks, fed one record after another, and at the run's end.
fn folds_speak(records: &[TraceRecord]) -> Tripped {
    let mut checker = Checker::for_moves();
    let mut tripped = Tripped::new();
    for (at, record) in records.iter().enumerate() {
        checker.push(record);
        for fold in asked() {
            if !tripped.contains_key(&fold)
                && let Err(what) = checker.verdict_of(fold)
            {
                tripped.insert(fold, Broken { at, what });
            }
        }
    }
    for fold in asked() {
        if !tripped.contains_key(&fold)
            && let Err(what) = checker.ended_of(fold)
        {
            let at = records.len();
            tripped.insert(fold, Broken { at, what });
        }
    }
    tripped
}

/// Compares the two on one run, and gives back where the folds spoke.
fn compare(seed: u64, records: &[TraceRecord]) -> Result<Tripped, String> {
    let tripped = folds_speak(records);
    let laid = plain::Laid::out(records);
    let mut apart = Vec::new();
    for fold in READ {
        let (spoken, read) = (tripped.get(&fold), laid.broken(fold));
        let place = |broken: Option<&Broken>| broken.map(|broken| broken.at);
        if place(spoken) != place(read.as_ref()) {
            apart.push(format!("{fold}: the fold {spoken:?}, and plainly {read:?}"));
        }
    }
    if let Some(late) = tripped.get(&Fold::StallBound) {
        let stood = plain::longest_stand(&records[..records.len().min(late.at + 1)]);
        if stood <= STALL_BOUND {
            apart.push(format!(
                "no replica stood still for more than {stood:?}, and the fold says {late:?}"
            ));
        }
    }
    let mut fed = Checker::for_moves();
    let mut done = 0;
    for step in 1..=PREFIXES {
        let stop = records.len() * step / PREFIXES;
        while done < stop {
            let next = (done + CHUNK).min(stop);
            fed.extend(&records[done..next]);
            done = next;
        }
        let prefix = &records[..stop];
        if fed.verdicts() != folded_for_moves(prefix).verdicts() {
            apart.push(format!("fed in chunks, the folds differ at {stop} records"));
        }
        let laid = plain::Laid::out(prefix);
        for fold in READ {
            let spoken = tripped.get(&fold).filter(|broken| broken.at < stop);
            let read = laid.broken(fold).filter(|broken| broken.at < stop);
            if spoken.is_some() != read.is_some() {
                apart.push(format!(
                    "{fold} at {stop} records: the fold {spoken:?}, and plainly {read:?}"
                ));
            }
        }
    }
    if apart.is_empty() {
        return Ok(tripped);
    }
    let all = records.len();
    Err(format!(
        "seed {seed}, {all} records: {}",
        apart.join("\n    ")
    ))
}

/// Compares the two on `seeds` runs, and says on how many each fold spoke. `None` is a seed with no run.
fn agree(
    what: &str,
    seeds: u64,
    run: impl Fn(u64) -> Option<Vec<TraceRecord>> + Sync + Send,
) -> BTreeMap<Fold, usize> {
    let outcomes = sweep(seeds, |seed| {
        run(seed).map(|records| compare(seed, &records))
    });
    let apart: Vec<&String> = (outcomes.iter().flatten())
        .filter_map(|outcome| outcome.as_ref().err())
        .collect();
    let of = outcomes.iter().flatten().count();
    assert!(
        apart.is_empty(),
        "{what}: a fold and its plain form differ on {} of {of} runs:\n{}",
        apart.len(),
        apart
            .iter()
            .take(6)
            .map(|one| one.chars().take(1500).collect())
            .collect::<Vec<String>>()
            .join("\n")
    );
    let mut spoke = BTreeMap::new();
    for tripped in outcomes.iter().flatten().flatten() {
        for fold in tripped.keys() {
            *spoke.entry(*fold).or_default() += 1;
        }
    }
    let named: Vec<String> = spoke
        .iter()
        .map(|(fold, on)| format!("{fold} on {on}"))
        .collect();
    let first = outcomes
        .iter()
        .flatten()
        .flatten()
        .flat_map(BTreeMap::values)
        .next();
    println!(
        "merge folds: {what}: {of} runs read alike; tripped: [{}]; first: {first:?}",
        named.join(", ")
    );
    spoke
}

/// [`agree`] on a directed run under `variant`, which trips `fold` on every seed.
fn trips(what: &str, variant: RangeVariant, fold: Fold, run: fn(u64, RangeVariants) -> Records) {
    let variants = RangeVariants::of(&[variant]);
    let seeds = compared();
    let spoke = agree(what, seeds, |seed| Some(run(seed, variants)));
    let on = spoke.get(&fold).copied().unwrap_or(0);
    assert_eq!(on as u64, seeds, "{what}: {fold} on every seed");
}

type Records = Vec<TraceRecord>;

/// A directed run with its name.
type Kind = (&'static str, fn(u64, RangeVariants) -> Records);

/// Check 11 on a merge of two ranges whose voters differ.
#[test]
fn check_11_reads_alike_where_ranges_whose_voters_are_apart_merge() {
    trips(
        "MergeDivergentReplicas",
        RangeVariant::MergeDivergentReplicas,
        Fold::MergeApplies,
        |seed, variants| apart(seed, variants).run.records,
    );
}

/// Check 11 on a server that merges before its right replica has come to the freeze.
#[test]
fn check_11_reads_alike_where_a_right_replica_is_behind() {
    trips(
        "MergeBeforeRightApplied",
        RangeVariant::MergeBeforeRightApplied,
        Fold::MergeApplies,
        |seed, variants| behind(seed, variants).run.records,
    );
}

/// Check 12 on a right range that is freed before the abort has taken effect.
#[test]
fn check_12_reads_alike_where_a_right_range_is_freed_before_the_abort() {
    trips(
        "UnfreezeBeforeAbortCommitted",
        RangeVariant::UnfreezeBeforeAbortCommitted,
        Fold::FreezeEnds,
        |seed, variants| unheard(seed, variants).run.records,
    );
}

/// Check 12's clause on what a leader proposes, where both rules that hold it back are lifted. A leader takes no
/// attempt up before it has applied an entry of its own term, and it proposes nothing before that either.
#[test]
fn check_12_reads_alike_where_a_leader_ends_an_attempt_too_early() {
    let seeds = compared();
    let at_once = RangeVariants::of(&[RangeVariant::AttemptTakenUpAtOnce]);
    let spoke = agree("an abort above the merge", seeds, |seed| {
        Some(unapplied(seed, at_once, Some(Rule::Gate)).run.records)
    });
    let on = spoke.get(&Fold::AttemptEnds).copied().unwrap_or(0);
    assert_eq!(on as u64, seeds, "check 12's second clause on every seed");
}

/// Check 13's question for a range that has merged, on a leader that counts a new voter that has not come to
/// the merge.
#[test]
fn check_13_reads_alike_where_a_new_voter_has_not_come_to_the_merge() {
    let seeds = compared();
    let spoke = agree("JoinWithoutTheMerge", seeds, |seed| {
        Some(leaderless(seed).run.records)
    });
    let on = spoke.get(&Fold::JoinsBehindTheMerge).copied().unwrap_or(0);
    assert_eq!(on as u64, seeds, "check 13 on every seed");
}

/// The bound on a stall, on a server that no snapshot can bring past the merge. Nothing keeps the leader from it,
/// so the fold has to speak as soon as the bound is over, and not before.
#[test]
fn the_bound_on_a_stall_is_named_where_no_snapshot_can_end_it() {
    let seeds = compared();
    let late = sweep(seeds, |seed| {
        let (run, stood) = never_fed(seed);
        let tripped = compare(seed, &run.records)?;
        let Some(said) = tripped.get(&Fold::StallBound) else {
            return Err(format!("seed {seed}: the bound names nothing: {tripped:?}"));
        };
        let when = run
            .records
            .get(said.at)
            .map_or(Duration::MAX, |record| record.at.duration_since(stood));
        let others: Vec<Fold> = (tripped.keys().copied())
            .filter(|fold| *fold != Fold::StallBound)
            .collect();
        Ok((when, others, said.what.clone()))
    });
    let failed: Vec<&String> = late.iter().filter_map(|one| one.as_ref().err()).collect();
    println!(
        "merge folds: EndedRangeStandsInTheWay: the bound on a stall on {} of {seeds}; {:?}",
        late.iter().flatten().count(),
        failed.iter().take(3).collect::<Vec<_>>()
    );
    let first = late.iter().flatten().next();
    let times = late.iter().flatten().map(|(when, ..)| *when);
    println!(
        "merge folds: the bound names the server between {:?} and {:?} after it stood still; first: {first:?}",
        times.clone().min(),
        times.max()
    );
    assert!(failed.is_empty(), "{failed:?}");
}

/// Check 18's clause on a merge, on one that leaves the merged range below the right one.
#[test]
fn check_18_reads_alike_where_a_merge_takes_the_left_generation() {
    trips(
        "MergeTakesLeftGeneration",
        RangeVariant::MergeTakesLeftGeneration,
        Fold::SplitLineage,
        |seed, variants| apart(seed, variants).run.records,
    );
}

/// Check 22's clause on a merging range and on a frozen one.
#[test]
fn check_22_reads_alike_where_a_change_is_taken_during_an_attempt() {
    let left = |seed, variants| changed(seed, variants, LEFT).run.records;
    let right = |seed, variants| changed(seed, variants, RIGHT).run.records;
    let (variant, fold) = (RangeVariant::ChangeWhileFrozen, Fold::ChangeWhileMerging);
    trips("ChangeWhileFrozen of the left range", variant, fold, left);
    trips("ChangeWhileFrozen of the right range", variant, fold, right);
}

/// Check 9's clause on the fence, on a late copy that takes effect behind a merge.
#[test]
fn check_9_reads_alike_where_a_late_copy_passes_a_merge() {
    trips(
        "MergeWithoutTheFence",
        RangeVariant::MergeWithoutTheFence,
        Fold::FenceOfAMerge,
        |seed, variants| late_copy(seed, variants).run.records,
    );
}

/// The correct directed runs: nothing is found, by a fold or plainly.
#[test]
fn the_merges_checks_read_alike_on_the_correct_directed_runs() {
    let correct = RangeVariants::correct();
    let kinds: [Kind; 8] = [
        ("voters apart", |seed, of| apart(seed, of).run.records),
        ("a right replica behind", |seed, of| {
            behind(seed, of).run.records
        }),
        ("an unheard abort", |seed, of| unheard(seed, of).run.records),
        ("a change of the left range", |seed, of| {
            changed(seed, of, LEFT).run.records
        }),
        ("a change of the right range", |seed, of| {
            changed(seed, of, RIGHT).run.records
        }),
        ("a late copy", |seed, of| late_copy(seed, of).run.records),
        ("a replica that stands still", |seed, _| {
            stalled(seed, false).run.records
        }),
        ("one that stands still behind a split", |seed, _| {
            stalled(seed, true).run.records
        }),
    ];
    for (what, run) in kinds {
        let spoke = agree(what, compared(), |seed| Some(run(seed, correct)));
        assert!(spoke.is_empty(), "{what}: {spoke:?}");
    }
}

/// The sharded sweep, with the merges that it draws.
#[test]
fn the_merges_checks_read_alike_on_the_sharded_sweep() {
    let records = |seed| shard::run(seed).checked.records.to_vec();
    let spoke = agree("the sharded sweep", compared(), |seed| Some(records(seed)));
    assert!(spoke.is_empty(), "{spoke:?}");
}

/// The sharded sweep with a leader that takes a change of voters at any time.
#[test]
fn the_merges_checks_read_alike_on_the_sweep_with_a_change_while_frozen() {
    let variants = RangeVariants::of(&[RangeVariant::ChangeWhileFrozen]);
    let spoke = agree("ChangeWhileFrozen, swept", compared(), |seed| {
        let schedule = shard::Schedule::draw(seed);
        let (raft, node) = (Variants::default(), NodeVariants::correct());
        let run = shard::run_with(seed, schedule, raft, node, variants);
        Some(run.checked.records.to_vec())
    });
    println!("merge folds: ChangeWhileFrozen, swept: {spoke:?}");
}

/// Check 22's clause on a leader's first entry, on cores that take a change before they have applied one. The range
/// is a plain one, or it is frozen and its leader has yet to learn it. The other clause is silent in both, since it
/// goes by what the leader has shown, which is a live range.
#[test]
fn check_22_reads_alike_where_a_new_leader_takes_a_change_before_its_first_entry() {
    let seeds = compared();
    let at_once = Variants::from(Variant::ChangeBeforeFirstApply);
    for (what, frozen) in [("a plain range", false), ("a range frozen unawares", true)] {
        let named = agree(
            &format!("ChangeBeforeFirstApply on {what}"),
            seeds,
            |seed| Some(early(seed, at_once, frozen).run.records),
        );
        let on = |fold| named.get(&fold).copied().unwrap_or(0) as u64;
        assert_eq!(
            [
                on(Fold::ChangeAfterFirstApply),
                on(Fold::ChangeWhileMerging)
            ],
            [seeds, 0],
            "{what}"
        );
        let refused = sweep(seeds, |seed| refuses_in_time(seed, frozen));
        let failed: Vec<&String> = refused
            .iter()
            .filter_map(|one| one.as_ref().err())
            .collect();
        println!(
            "merge folds: {what}: a correct core was asked in time and refused on {} of {seeds}",
            refused.iter().flatten().count()
        );
        assert!(failed.is_empty(), "{failed:?}");
    }
}

/// The same request to a correct core. It refuses, still in the office in which it was asked, with nothing of that
/// term applied, and with the freeze in its log and not applied where the range has one.
fn refuses_in_time(seed: u64, frozen: bool) -> Result<(), String> {
    let shape = early(seed, Variants::default(), frozen);
    let (run, server) = (&shape.run, shape.next);
    (run.check()).map_err(|named| format!("seed {seed}: {named}"))?;
    assert_eq!(shape.freeze.is_some(), frozen);
    if !matches!(shape.answer, Some(Reply::NotLeader { .. })) {
        return Err(format!("seed {seed}: it said {:?}", shape.answer));
    }
    let node = run.records[..shape.office].iter().rev().find_map(|record| {
        matches!(record.event, TraceEvent::RaftLeader { range: RIGHT, term, .. } if term == shape.term)
            .then_some(record.node)
    });
    // What it knew by then, and whether it led on.
    for (at, record) in run.records[..shape.said].iter().enumerate() {
        let fault = match record.event {
            TraceEvent::RaftApply {
                server: by,
                range: RIGHT,
                index,
                entry_term,
                ..
            } if by == server => {
                entry_term >= shape.term || shape.freeze.is_some_and(|freeze| index >= freeze)
            }
            TraceEvent::RangeSubsumed { range: RIGHT, .. } => Some(record.node) == node,
            TraceEvent::RaftTerm {
                server: by,
                range: RIGHT,
                ..
            } => by == server && at >= shape.office,
            _ => false,
        };
        if fault {
            return Err(format!("seed {seed}: asked too late: {:?}", record.event));
        }
    }
    let had_it = |freeze| {
        run.records[..shape.said].iter().any(|record| {
            matches!(record.event, TraceEvent::RaftLeader { range: RIGHT, term, last_index, .. }
                if term == shape.term && last_index >= freeze)
        })
    };
    if shape.freeze.is_some_and(|freeze| !had_it(freeze)) {
        return Err(format!("seed {seed}: the freeze is not in its log"));
    }
    let term = shape.term;
    let took = run.records.iter().any(|record| {
        matches!(record.event, TraceEvent::RaftChangeAccepted { range: RIGHT, term: of, .. } if of == term)
    });
    if took {
        return Err(format!("seed {seed}: it took the change"));
    }
    Ok(())
}
