//! The range layer's checks on a merge under the equivalence test (SHARD.md §11, raft 12, and §12's
//! Stage E): each fold against the check's plain form ([`plain`]), which lays the whole run out and shares
//! no code with it, on the variant that trips the fold and on correct runs of each kind that merges. The
//! two have to break at the same record, or not at all.
//!
//! At eight prefixes the plain form reads the prefix alone, and a checker that was fed the records
//! thirty-seven at a time is held against one that folds the prefix from its first record, every fold of
//! the range layer (D-046, D-106).
// D-NNN

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::invariants::{Checker, Fold, folded_for_moves};
use ananke_shard::merge::Rule;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::merge::apart::{apart, moved_after_the_merge};
use ananke_sim::merge::behind::behind;
use ananke_sim::merge::changed::changed;
use ananke_sim::merge::late::late_copy;
use ananke_sim::merge::stalled::stalled;
use ananke_sim::merge::unapplied::unapplied;
use ananke_sim::merge::unheard::unheard;
use ananke_sim::merge::{LEFT, RIGHT};
use ananke_sim::plain::{self, Broken, READ};
use ananke_sim::{seeds, shard, sweep};

/// As `sim/tests/node.rs` has them for the other folds.
const PREFIXES: usize = 8;
const CHUNK: usize = 37;

/// §8's bound on a stall.
const STALL_BOUND: Duration = Duration::from_secs(4);

/// How many seeds a comparison runs: the hundred of the others (D-046), the gate's twenty at the gate.
fn compared() -> u64 {
    seeds().min(100)
}

/// Where a run first breaks each check, and in which words the fold says so.
type Tripped = BTreeMap<Fold, Broken>;

/// Where each fold of [`READ`] first speaks, fed one record after another, and at the run's end.
fn folds_speak(records: &[TraceRecord]) -> Tripped {
    let mut checker = Checker::for_moves();
    let mut tripped = Tripped::new();
    for (at, record) in records.iter().enumerate() {
        checker.push(record);
        for fold in READ {
            if !tripped.contains_key(&fold)
                && let Err(what) = checker.verdict_of(fold)
            {
                tripped.insert(fold, Broken { at, what });
            }
        }
    }
    for fold in READ {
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
    let stood = plain::longest_stand(records);
    let stall = folded_for_moves(records).verdict_of(Fold::StallBound);
    if stall.is_err() && stood <= STALL_BOUND {
        apart.push(format!(
            "no replica stood still for more than {stood:?}, and the fold says {stall:?}"
        ));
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

/// Check 12's clause on what a leader proposes, where the rule that holds it back is lifted.
#[test]
fn check_12_reads_alike_where_a_leader_ends_an_attempt_too_early() {
    let seeds = compared();
    let spoke = agree("an abort above the merge", seeds, |seed| {
        let shape = unapplied(seed, RangeVariants::correct(), Some(Rule::Gate));
        Some(shape.run.records)
    });
    let on = spoke.get(&Fold::AttemptEnds).copied().unwrap_or(0);
    assert_eq!(on as u64, seeds, "check 12's second clause on every seed");
}

/// Check 13's question for a range that has merged. No variant takes a voter in below the merge, so what
/// the new voter did to get there is taken out of a correct run.
#[test]
fn check_13_reads_alike_where_a_new_voter_has_not_come_to_the_merge() {
    let seeds = compared();
    let spoke = agree("a new voter below the merge", seeds, |seed| {
        let mut records = moved_after_the_merge(seed).records;
        let merged = |record: &TraceRecord| matches!(record.event, TraceEvent::RangeMerged { .. });
        let merge = records.iter().position(merged).expect("the ranges merge");
        let taken_in = records[merge..]
            .iter()
            .find_map(|record| match &record.event {
                TraceEvent::RaftConfig {
                    range: LEFT,
                    old,
                    new,
                    joint: true,
                    ..
                } => new.iter().copied().find(|voter| !old.contains(voter)),
                _ => None,
            });
        let voter = taken_in.expect("the merged range takes a voter in");
        records.retain(|record| {
            let came = match record.event {
                TraceEvent::RaftApply { server, range, .. }
                | TraceEvent::RaftSnapshot { server, range, .. } => (server, range),
                _ => return true,
            };
            came != (voter, LEFT)
        });
        Some(records)
    });
    let on = spoke.get(&Fold::JoinsBehindTheMerge).copied().unwrap_or(0);
    assert_eq!(on as u64, seeds, "check 13 on every seed");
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
