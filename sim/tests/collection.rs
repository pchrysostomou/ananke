//! `sim/collection.rs` under the sweep (SHARD.md §7, §10; D-166): directed runs of the
//! collector on four nodes.
//!
//! The correct node passes every run: Raft's checks under membership changes, the range layer's
//! folds, check 14 and the re-add window among them. One shape makes the use that the re-add
//! window names, and its test asks for that violation and no other. Each test asserts besides
//! what its shape is for, on every seed: which leader ruled on the asker's read and why it
//! refused, or on what answer the asker deleted its replica. Under
//! `CollectionAnswersNamedAsker` a leader answers every collector that asks it, a node it is
//! adding or has added included, and check 14 catches the answer on every seed of the shapes
//! whose read reaches a leader that names its asker. Whether the asker then deletes a replica
//! that the change counts on is a race of the answer against the leader's next append, so that
//! is a rate, which each tier prints with its seeds and holds to a floor. The race is one only
//! where the lease answers (`LeaseAnswersACollector`, D-211). A leader that waits for a round
//! sends the asker, which it names, a heartbeat before anyone can acknowledge it.
//!
//! The runs of a range that comes back to a node that left it ([`Shape::Back`]) are at the end.
//! Each has the correct node, and one that leaves out the part of D-211 that the run is about:
//! check 23 names what that node did, on every seed.
//!
//! The timer check and the majority rule are asked of every run of the correct node beside the
//! checks of its shape, and each shape prints what the two had to judge ([`Judged`]).
// D-166

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{CollectionRefusal, RebalancePhase, StartOver, TraceEvent};
use ananke_raft::client::Reply;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::IncomingJudged;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::collection::{
    self, Abandoned, Back, BeforeTheReplica, Collection, Dropped, JOINER, Mark, Moved, Report,
    Ruling, Shape, SplitBorn,
};
use ananke_sim::r#move::{departed, departures};
use ananke_sim::raft::{self, Judged};
use ananke_sim::{
    VariantOutcome, assert_decided, ranges_as_found, seeds, sweep, tally, verdict, write_trace,
};

/// The seeds a shape runs at this tier: a tenth of the tier's, twenty at the least, as the
/// sweeps' variants that are caught on every seed run (`high_rate_share`, D-061). A run is one
/// schedule that its seed moves by milliseconds, and each floor here is over these seeds.
fn share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

fn variant() -> RangeVariants {
    RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker])
}

/// `shape` on the correct node over the share: every run is built, passes its checks and
/// `holds`, whose results come back in seed order.
fn correct<T: Send>(
    shape: Shape,
    holds: impl Fn(&Report) -> Result<T, String> + Sync + Send,
) -> Vec<T> {
    // Check 14 is what these runs are for, so a run that fails it among others says so.
    correct_by(shape, holds, |report| {
        report
            .check()
            .map_err(|why| report.removal_proof().err().unwrap_or(why))
    })
}

/// [`correct`] with `check` for the run's checks. The timer check and the majority rule are asked
/// of every run after them. What they had to judge in the shape is printed, and what the other
/// checks had that can have nothing to judge: check 13, and the range layer's. So is how long the
/// nodes that a change left out kept their replicas.
// D-216
// D-234: how long.
fn correct_by<T: Send>(
    shape: Shape,
    holds: impl Fn(&Report) -> Result<T, String> + Sync + Send,
    check: impl Fn(&Report) -> Result<IncomingJudged, String> + Sync + Send,
) -> Vec<T> {
    let incoming = std::sync::Mutex::new(IncomingJudged::default());
    let ranges = std::sync::Mutex::new(invariants::Judged::default());
    let all_departed = std::sync::Mutex::new(Vec::new());
    // D-237: how long the nodes hold a core for an install.
    let install_holds = std::sync::Mutex::new(Vec::new());
    // D-247: and for a deletion.
    let deletion_holds = std::sync::Mutex::new(Vec::new());
    let (judged, held): (Vec<Judged>, Vec<T>) = swept(shape, RangeVariants::correct(), |report| {
        report.built()?;
        let of_the_run = raft::install_holds(&report.records);
        tally(&install_holds).extend(of_the_run.into_iter().map(|hold| (hold, report.seed)));
        let of_the_run = raft::deletion_holds(&report.records, &report.run);
        tally(&deletion_holds).extend(of_the_run.into_iter().map(|hold| (hold, report.seed)));
        let (voters, folds) = (check(report)?, invariants::judged(&report.records));
        *tally(&incoming) += voters;
        *tally(&ranges) += folds;
        tally(&all_departed).extend(departed(&report.records));
        Ok((report.judged()?, holds(report)?))
    })
    .into_iter()
    .unzip();
    let name = shape.name();
    println!("{name}: {}", judged.into_iter().sum::<Judged>());
    println!("{name}: {}", ranges.into_inner().unwrap());
    println!("{name}: {}", incoming.into_inner().unwrap());
    let departed = all_departed.into_inner().unwrap();
    println!("{}", departures(name, departed.iter()));
    let install_holds = install_holds.into_inner().unwrap();
    println!("{}", raft::holds_of_a_sweep(name, &install_holds));
    let deletion_holds = deletion_holds.into_inner().unwrap();
    println!("{}", raft::deletions_of_a_sweep(name, &deletion_holds));
    held
}

/// The seeds that `shape` runs: the share, and never fewer than a hundred of a crash inside the
/// switch. That crash keeps the new name of `CURRENT` on 18 of 100 seeds (184 and 172 of 1,000 for
/// the two shapes), which its test asks for. Twenty seeds have none about once in fifty times, as
/// seeds 0 to 19 of one shape do, and a hundred about once in a billion.
// D-251
fn runs_of(shape: Shape) -> u64 {
    match shape {
        Shape::InTheSwitch(_) => share().max(100),
        _ => share(),
    }
}

/// `shape` over the share with `variants`: `holds` of every run, in seed order, and the trace of
/// each run it does not hold of is written.
fn swept<T: Send>(
    shape: Shape,
    variants: RangeVariants,
    holds: impl Fn(&Report) -> Result<T, String> + Sync + Send,
) -> Vec<T> {
    swept_on(shape, variants, Variants::default(), holds)
}

/// [`swept`] on cores with `core_variants`.
// D-245
fn swept_on<T: Send>(
    shape: Shape,
    variants: RangeVariants,
    core_variants: Variants,
    holds: impl Fn(&Report) -> Result<T, String> + Sync + Send,
) -> Vec<T> {
    let mut verdicts = Vec::new();
    let mut held = Vec::new();
    for outcome in sweep(runs_of(shape), |seed| {
        let report = collection::run_on(seed, shape, variants, core_variants);
        let outcome = holds(&report);
        if outcome.is_err() {
            write_trace(&format!("{}-{seed}", shape.name()), &report.jsonl());
        }
        outcome.map_err(|why| {
            let named = format!("seed {seed}: ");
            if why.starts_with(&named) {
                why
            } else {
                named + &why
            }
        })
    }) {
        match outcome {
            Ok(value) => {
                verdicts.push(Ok(()));
                held.push(value);
            }
            Err(why) => verdicts.push(Err(why)),
        }
    }
    verdict(&verdicts).unwrap_or_else(|why| panic!("{}: {why}", shape.name()));
    held
}

/// The least and the most of `values`, as "2001 to 2023".
fn span_of(values: impl IntoIterator<Item = u128>) -> String {
    let values: Vec<u128> = values.into_iter().collect();
    match (values.iter().min(), values.iter().max()) {
        (Some(least), Some(most)) => format!("{least} to {most}"),
        _ => "none".to_owned(),
    }
}

/// How long after its leader accepted the change that adds the asker the asker's replica was made
/// from a checkpoint, in milliseconds, in the shapes that mark both.
fn made_after(report: &Report) -> Option<u128> {
    let at = |mark| Some(report.records[*report.marks.get(&mark)?].at);
    Some(
        at(Mark::Created)?
            .duration_since(at(Mark::Added)?)
            .as_millis(),
    )
}

/// The least, the middle and the most of `values`, as "84 to 99, 90 in the middle".
fn spread_of(values: impl IntoIterator<Item = u128>) -> String {
    let mut values: Vec<u128> = values.into_iter().collect();
    values.sort_unstable();
    match values.get(values.len() / 2) {
        Some(middle) => format!("{}, {middle} in the middle", span_of(values.clone())),
        None => "none".to_owned(),
    }
}

/// How much longer X's leader would have waited for the asker when it refused this read
/// `InChange`, in milliseconds.
///
/// It is the premise of each run whose read has to find a change open. The leader gives a change
/// up whose new server is silent (D-245), and a read that comes after that is not refused. A
/// quarter of the whole wait is asked for, so that no seed is near the edge.
// D-245
fn still_waiting(report: &Report, ruling: &Ruling) -> Result<u128, String> {
    let least = collection::silence() / 4;
    match report.left_to_the_change(ruling) {
        Some(left) if left >= least => Ok(left.as_millis()),
        left => Err(format!(
            "node {} refused the read of node {} with {left:?} left before it gives its change up, \
             where {least:?} was to be left at the least",
            ruling.server, report.asker
        )),
    }
}

/// The asker's one collection of the run, its leader's answer, and how long after the change
/// that dropped the asker committed it was, in milliseconds, where the trace holds the change.
fn collected_once(report: &Report, from: usize) -> Result<(Collection, u64, Option<u128>), String> {
    let mut collections = report.collections(from);
    let (Some(collection), true) = (collections.pop(), collections.is_empty()) else {
        return Err(format!(
            "node {} collected range {} {} times after record {from}, and not once",
            report.asker,
            report.range,
            report.collections(from).len()
        ));
    };
    let proof = report
        .proof_of(&collection)
        .ok_or("the asker collected its replica and no leader had answered it")?;
    let latency = report.latency_of(&collection).map(|took| took.as_millis());
    Ok((collection, proof, latency))
}

/// No collection of the asker's from record `from` on.
fn collected_nothing(report: &Report, from: usize) -> Result<(), String> {
    match report.collections(from).first() {
        None => Ok(()),
        Some(collection) => Err(format!(
            "node {} collected range {} at generation {} while the range was adding it or had \
             added it",
            report.asker, report.range, collection.generation
        )),
    }
}

/// What the runs of the variant showed: check 14's violation on each, and the seeds whose
/// asker deleted its replica on such an answer.
struct Caught {
    outcomes: Vec<VariantOutcome>,
    collected: Vec<usize>,
}

/// One run of the variant: which of the names check 14 gave, whether the asker deleted its
/// replica, how long that replica was in the making, and check 14's verdict.
type OneCaught = (usize, bool, Option<u128>, VariantOutcome);

/// What of a leader's names the asker in check 14's words: the change it is taking on, or the
/// configuration it has in force.
const CHANGE: &str = "its change in flight";
const CONFIGURATION: &str = "its configuration in force";

/// `shape` under `CollectionAnswersNamedAsker`: every run reaches `at`, and check 14 refuses the
/// leader's answer to the asker, which one of `names` names. What check 14 says of a run is
/// taken as any test of a variant takes it (D-204): a run that was not decided is no catch.
fn caught(shape: Shape, at: Mark, names: &[&str]) -> Caught {
    caught_with(shape, at, names, variant(), "CollectionAnswersNamedAsker")
}

/// [`caught`] on the range set `variants`, which has `CollectionAnswersNamedAsker` in it and is
/// printed as `called`.
fn caught_with(
    shape: Shape,
    at: Mark,
    names: &[&str],
    variants: RangeVariants,
    called: &str,
) -> Caught {
    let runs: Vec<OneCaught> = swept(shape, variants, |report| {
        let Some(&from) = report.marks.get(&at) else {
            return Err(format!(
                "the run did not reach {at:?}, so the variant was not tried: {:?}",
                report.unbuilt
            ));
        };
        let (range, asker) = (report.range, report.asker);
        let outcome = VariantOutcome::reported(report.removal_proof());
        let Some(words) = outcome.violation() else {
            return Err(format!(
                "check 14 did not catch a leader that answers a node it names: {outcome:?}"
            ));
        };
        let by = names.iter().position(|name| {
            words.contains(&format!(
                "answered node {asker}'s collector for range {range} while {name} names node \
                 {asker}"
            ))
        });
        match by {
            Some(by) => Ok((
                by,
                !report.collections(from).is_empty(),
                made_after(report),
                outcome,
            )),
            None => Err(format!("check 14 tripped on something else: {words}")),
        }
    });
    let made: Vec<u128> = runs.iter().filter_map(|(_, _, made, _)| *made).collect();
    let by: Vec<String> = names
        .iter()
        .enumerate()
        .map(|(which, name)| {
            let count = runs.iter().filter(|(by, ..)| *by == which).count();
            format!("{name} on {count}")
        })
        .collect();
    let caught = Caught {
        collected: runs
            .iter()
            .enumerate()
            .filter_map(|(seed, (_, collected, ..))| collected.then_some(seed))
            .collect(),
        outcomes: runs.into_iter().map(|(.., outcome)| outcome).collect(),
    };
    println!(
        "{} under {called}: {} seeds, caught by check 14 on every one ({}); the asker deleted its \
         replica on {} of them ({:.1} %), seeds {:?}",
        shape.name(),
        caught.outcomes.len(),
        by.join(", "),
        caught.collected.len(),
        100.0 * caught.collected.len() as f64 / caught.outcomes.len() as f64,
        caught.collected
    );
    if !made.is_empty() {
        println!(
            "{} under {called}: the asker's replica was made {} ms after its leader took on the \
             change that adds it",
            shape.name(),
            spread_of(made)
        );
    }
    caught
}

/// The share of the seeds, in percent, on which the answer has to beat the leader's next append
/// in a race shape where the lease answers, so that a sweep that passes is known to have had an
/// asker delete its replica. Measured over seeds 0 to 999, it does on 57.4 % of them in
/// [`Shape::Replayed`] and on 44.8 % in [`Shape::Restarted`]: far above D-061's 5 %, so asserted
/// at every tier, at under a quarter of the lower rate. Twenty seeds drawn at that rate fall
/// short of the floor with a chance of 1.2 in 10 000.
// D-061
const RACE_FLOOR: usize = 10;

/// A race shape under `CollectionAnswersNamedAsker`, both ways the leader may answer. As the
/// rate was found, the lease answers at once, and the asker deletes its replica on the floor's
/// share of the seeds. A leader that waits for a round is caught by check 14 on every seed as
/// well. But it sent its heartbeats before it answered, and one of them to the asker, which it
/// names. A collector that has heard from its leader deletes nothing, so the answer would have to
/// overtake that heartbeat over three messages in a row. How often it does is printed.
// D-166
// D-211: the round in place of the lease.
fn raced(shape: Shape, names: &[&str]) {
    let by_lease = caught_with(
        shape,
        Mark::Asked,
        names,
        ranges_as_found(variant()),
        "CollectionAnswersNamedAsker",
    );
    won_the_race(&by_lease);
    caught_with(
        shape,
        Mark::Asked,
        names,
        variant(),
        "CollectionAnswersNamedAsker with a round before the answer",
    );
}

/// The race of `caught` was won on its floor's share of the seeds.
fn won_the_race(caught: &Caught) {
    let seeds = caught.outcomes.len();
    assert!(
        caught.collected.len() * 100 >= seeds * RACE_FLOOR,
        "the asker deleted its replica on {} of {seeds} seeds, under the floor of {RACE_FLOOR} %: \
         the answer hardly ever beats the leader's append",
        caught.collected.len()
    );
}

/// A replica that its range dropped is collected, whatever it had applied of that: X's leader,
/// which applied the change it drove, or restarted after it applied it, or restarted from the
/// moment the change committed, and a follower that the leader went on feeding past it. Where
/// the replica's own descriptor leaves its node out, no later generation need ever come, and
/// the answer that equals it is the proof. Where it still names the node, a later one is.
#[test]
fn a_replica_that_its_range_dropped_is_collected_whatever_it_applied() {
    for how in [
        Dropped::Leader,
        Dropped::LeaderRestarted,
        Dropped::LeaderUnapplied,
        Dropped::FedPast,
    ] {
        let shape = Shape::Dropped(how);
        let collected = correct(shape, |report| {
            let (collection, proof, latency) = collected_once(report, 0)?;
            let own = report
                .held_before(collection.at)
                .ok_or("the asker held no replica")?;
            let named = own.voters.contains(&report.asker);
            if own.generation != collection.generation
                || (own.generation, proof) != (if named { 1 } else { 2 }, 2)
                || (named && how != Dropped::LeaderUnapplied)
            {
                return Err(format!(
                    "node {} collected generation {} with the voters {:?} on an answer at \
                     generation {proof}",
                    report.asker, own.generation, own.voters
                ));
            }
            Ok((named, latency))
        });
        let later = collected.iter().filter(|(named, _)| *named).count();
        println!(
            "{}: {} seeds, one collection each, {} on an equal answer and {later} on a later one, \
             {} ms after the change that dropped the asker committed",
            shape.name(),
            collected.len(),
            collected.len() - later,
            span_of(collected.iter().filter_map(|(_, latency)| *latency))
        );
        // The crash as the change commits lands before the leader's own apply is durable on 98.4 %
        // of seeds 0 to 999. On 10.6 % the server then leads once more, since it does not know
        // that it is out (D-213), and applies the change. So the answer is a later one on 87.8 %.
        // A sweep that never saw that would not have tried the later answer.
        assert!(
            how != Dropped::LeaderUnapplied || later * 2 >= collected.len(),
            "the crash came before the apply on {later} of {} seeds, under a half",
            collected.len()
        );
    }
}

/// The blocked leader on the correct node: X's leader refuses the node it is adding back,
/// `InChange` while the node's round runs and `Named` once the joint entry is appended, though
/// the node hears nothing of the change and its own descriptor leaves it out. It keeps its
/// replica, and ends as a voter that applies what the range writes.
#[test]
fn a_leader_refuses_the_collector_of_a_node_it_is_adding_back() {
    let rulings = correct(Shape::Blocked, |report| {
        collected_nothing(report, 0)?;
        let joint = report.at(Mark::Joint);
        let mut counts = [0_usize; 2];
        let mut left = Vec::new();
        for ruling in report.rulings(report.at(Mark::Added)) {
            let (which, wanted) = if ruling.at < joint {
                (0, CollectionRefusal::InChange)
            } else {
                (1, CollectionRefusal::Named)
            };
            if ruling.server != report.leader || ruling.ruled != Err(wanted) {
                return Err(format!(
                    "node {} ruled {:?} on the read of node {}, where node {} was to refuse it \
                     {wanted:?}",
                    ruling.server, ruling.ruled, report.asker, report.leader
                ));
            }
            counts[which] += 1;
            if which == 0 {
                left.push(still_waiting(report, &ruling)?);
            }
        }
        if counts.contains(&0) {
            return Err(format!(
                "the leader refused the asker {} times in its round and {} times after it",
                counts[0], counts[1]
            ));
        }
        Ok((counts, left))
    });
    println!(
        "collection-blocked: {} seeds, refused InChange {} times and Named {} times, collected \
         nothing; the leader would have waited {} ms longer as it refused InChange",
        rulings.len(),
        rulings.iter().map(|(counts, _)| counts[0]).sum::<usize>(),
        rulings.iter().map(|(counts, _)| counts[1]).sum::<usize>(),
        spread_of(rulings.iter().flat_map(|(_, left)| left.iter().copied()))
    );
}

/// The blocked leader under `CollectionAnswersNamedAsker`: the leader answers the node whose
/// round it is running, and check 14 catches it on every seed.
#[test]
fn a_leader_that_answers_the_node_it_is_adding_back_is_caught_on_every_seed() {
    caught(Shape::Blocked, Mark::Added, &[CHANGE]);
}

/// How the race shapes ended on the correct node: how many of the asker's reads were refused
/// for each cause.
#[derive(Default)]
struct Refused {
    in_change: usize,
    named: usize,
    /// How much longer the leader would have waited at each refusal `InChange`.
    // D-245
    left: Vec<u128>,
}

/// The rulings of a race shape from its read on: refused each time, and nothing collected.
fn refused_and_kept(report: &Report) -> Result<Refused, String> {
    let asked = report.at(Mark::Asked);
    let mut refused = Refused::default();
    for ruling in report.rulings(asked) {
        match ruling.ruled {
            Err(CollectionRefusal::InChange) => {
                refused.in_change += 1;
                refused.left.push(still_waiting(report, &ruling)?);
            }
            Err(CollectionRefusal::Named) => refused.named += 1,
            other => {
                return Err(format!(
                    "node {} ruled {other:?} on the read of node {}, which its change adds",
                    ruling.server, report.asker
                ));
            }
        }
    }
    if refused.in_change + refused.named == 0 {
        return Err("no leader ruled on the asker's read".to_owned());
    }
    collected_nothing(report, report.at(Mark::Added))?;
    Ok(refused)
}

/// R1 on the correct node: `n`'s own descriptor leaves it out as its leader's does, so an answer
/// would be an equal proof. Its leader, whose change is adding it, refuses it instead, and `n`
/// keeps the replica and votes.
///
/// As the shape was found, `n` was built from a checkpoint of before its removal and replayed the
/// entries that removed it. The correct node replays nothing: it refuses that checkpoint, once,
/// for `n` left X at generation 2. The leader's next one is of generation 2 and leaves `n` out
/// too, so the premise is the same (D-211). The run as it was found is in the test after this one.
///
/// The leader gives the change up once before that, since it hears nothing of `n`, and takes it on
/// again (D-245). So the read finds the change that was asked for the second time.
#[test]
fn a_learner_added_back_at_its_removal_keeps_its_replica() {
    let refused = correct(Shape::Replayed, |report| {
        comes_back_at_its_removal(report)?;
        if given_up(report) != 1 {
            return Err(format!(
                "X's leader gave up {} changes, and not one",
                given_up(report)
            ));
        }
        // The premise: the asker would take its leader's descriptor for a proof.
        let own = report
            .held_before(report.at(Mark::Asked))
            .ok_or("the asker held no replica when it asked")?;
        if own.generation != 2 || own.voters.contains(&report.asker) {
            return Err(format!(
                "the asker's replica was at generation {} with the voters {:?} when it asked",
                own.generation, own.voters
            ));
        }
        Ok((refused_and_kept(report)?, made_after(report)))
    });
    let (refused, made): (Vec<Refused>, Vec<Option<u128>>) = refused.into_iter().unzip();
    println!(
        "collection-replayed: {} seeds, refused InChange {} times and Named {} times, collected \
         nothing once it was being added; one stream refused as outdated on each, and the replica \
         made {} ms after the change; the leader would have waited {} ms longer as it refused \
         InChange",
        refused.len(),
        refused
            .iter()
            .map(|refused| refused.in_change)
            .sum::<usize>(),
        refused.iter().map(|refused| refused.named).sum::<usize>(),
        spread_of(made.into_iter().flatten()),
        spread_of(
            refused
                .iter()
                .flat_map(|refused| refused.left.iter().copied())
        )
    );
}

/// How many changes of X its leaders gave up.
// D-245
fn given_up(report: &Report) -> usize {
    let given_up = report.records.iter().filter(|record| match record.event {
        TraceEvent::RaftChangeGivenUp { range, .. } => range == report.range,
        _ => false,
    });
    given_up.count()
}

/// `n` came back to X at the generation of its removal and not below it (SHARD.md §7). It left X
/// at generation 2, on an answer at generation 2. Its leader still had the checkpoint of
/// generation 1 when it took on the change that adds `n` back, and streamed it. `n` refused it as
/// outdated, and its replica starts from the leader's next one.
// D-211
fn comes_back_at_its_removal(report: &Report) -> Result<(), String> {
    let (added, created) = (report.at(Mark::Added), report.at(Mark::Created));
    let of_asker = |at: usize| {
        let record = &report.records[at];
        (record.node.map(|node| u64::from(node.get())) == Some(report.asker))
            .then_some(&record.event)
    };
    let removal = of_asker(report.at(Mark::Retired));
    let Some(TraceEvent::RangeRemoved {
        kept: Some(kept), ..
    }) = removal
    else {
        return Err(format!(
            "the asker's removal says nothing kept: {removal:?}"
        ));
    };
    let made = of_asker(created);
    let Some(TraceEvent::RangeCreated { generation, .. }) = made else {
        return Err(format!("the asker's replica was made by {made:?}"));
    };
    let outdated = (added..created)
        .filter(|&at| {
            matches!(
                of_asker(at),
                Some(TraceEvent::RaftSnapshotStartOver {
                    range,
                    reason: StartOver::Outdated,
                    ..
                }) if *range == report.range
            )
        })
        .count();
    if (kept.excluded_at, *generation, outdated) != (2, 2, 1) {
        return Err(format!(
            "node {} left X at generation {}, refused {outdated} streams as outdated and came \
             back at generation {generation}, where they were to be 2, 1 and 2",
            report.asker, kept.excluded_at
        ));
    }
    Ok(())
}

/// R1 under `CollectionAnswersNamedAsker`: check 14 catches the answer on every seed. Where the
/// lease answers, the answer beats the leader's next append on a rate of them, and `n` deletes
/// the replica that its leader is about to count as a voter's. That is the run as it was found:
/// `n` asks no mark there, is built from the checkpoint of before its removal, and replays it.
/// Where the leader waits for a round, `n` is the correct node and comes back as in the test
/// before this one.
#[test]
fn a_learner_that_replayed_its_own_removal_collects_when_its_leader_answers() {
    raced(Shape::Replayed, &[CHANGE, CONFIGURATION]);
}

/// #312's review on the correct node: node 4 was fed a checkpoint below two changes, holds the
/// joint entry that adds it, which committed on its word, and restarts with the second of the
/// two changes unapplied. Its leader's descriptor is later than its own and leaves it out, so
/// an answer would be a strict proof. The leader names it in its configuration and refuses.
#[test]
fn a_learner_restarted_behind_its_log_keeps_its_replica() {
    let refused = correct(Shape::Restarted, |report| {
        let own = report
            .held_before(report.at(Mark::Asked))
            .ok_or("the asker held no replica when it asked")?;
        if own.generation != 2 || own.voters.contains(&report.asker) {
            return Err(format!(
                "the asker's replica was at generation {} with the voters {:?} when it asked",
                own.generation, own.voters
            ));
        }
        refused_and_kept(report)
    });
    println!(
        "collection-restarted: {} seeds, refused InChange {} times and Named {} times, \
         collected nothing",
        refused.len(),
        refused
            .iter()
            .map(|refused| refused.in_change)
            .sum::<usize>(),
        refused.iter().map(|refused| refused.named).sum::<usize>()
    );
    assert_eq!(
        refused
            .iter()
            .map(|refused| refused.in_change)
            .sum::<usize>(),
        0,
        "the joint entry that adds the asker is in force when it asks"
    );
}

/// #312's review under `CollectionAnswersNamedAsker`: check 14 catches the answer on every
/// seed. Where the lease answers, on a rate of them node 4 deletes the replica whose word
/// committed the joint entry.
#[test]
fn a_learner_restarted_behind_its_log_collects_when_its_leader_answers() {
    raced(Shape::Restarted, &[CONFIGURATION]);
}

/// CE1: a leader that an install took past the change that dropped node 4 answers it, and
/// check 14 passes, because the install stated its configuration. With those records left out
/// of the trace the same run fails it: read off the leader's log, the joint entry that names
/// node 4 is still in force.
#[test]
fn a_leader_that_an_install_took_past_a_removal_answers_the_node_it_dropped() {
    let collected = correct(Shape::Installed, |report| {
        let (f, n) = (report.leader, report.asker);
        let leads = report.at(Mark::Leads);
        let (collection, proof, latency) = collected_once(report, 0)?;
        if collection.at < leads || (collection.generation, proof) != (2, 3) {
            return Err(format!(
                "node {n} collected generation {} on an answer at generation {proof}",
                collection.generation
            ));
        }
        if report
            .rulings(leads)
            .iter()
            .any(|ruling| ruling.server != f)
        {
            return Err(format!("another node than {f} ruled on node {n}'s read"));
        }
        let installed = report
            .records
            .iter()
            .rposition(|record| {
                matches!(record.event, TraceEvent::RaftSnapshot {
                    server, range, taken: false, ..
                } if server == f && range == report.range)
            })
            .ok_or("no install reached the leader")?;
        // Whether a record states f's configuration of X, and whether it names node 4.
        let stated = |record: &ananke_env::sim::TraceRecord| match &record.event {
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                ..
            } if *server == f && *range == report.range => {
                Some(old.contains(&n) || new.contains(&n))
            }
            _ => None,
        };
        let from = report.records[..collection.at]
            .iter()
            .rposition(|record| stated(record) == Some(true))
            .ok_or("the leader's log never held an entry that names the asker")?;
        if from > installed {
            return Err("the leader took the change from its log and not from a checkpoint".into());
        }
        // Without what the install stated, check 14 reads the joint entry.
        let silent: Vec<_> = report
            .records
            .iter()
            .enumerate()
            .filter(|(at, record)| *at <= from || stated(record).is_none())
            .map(|(_, record)| record.clone())
            .collect();
        if silent.len() == report.records.len() {
            return Err("the install stated no configuration".to_owned());
        }
        let says = format!(
            "server {f} answered node {n}'s collector for range {} while its configuration in \
             force names node {n}",
            report.range
        );
        match invariants::folded(&silent).verdict_of(Fold::RemovalProof) {
            Err(words) if words.contains(&says) => Ok(latency),
            other => Err(format!(
                "with the install's statement left out check 14 says {other:?}, and not that \
                 {says}"
            )),
        }
    });
    println!(
        "collection-installed: {} seeds, one strict collection each, {} ms after the change \
         that dropped the asker committed",
        collected.len(),
        span_of(collected.into_iter().flatten())
    );
}

/// The two moves whose change ended without its joint entry in X's log: node 4 collects what
/// the move gave it, once, on an answer equal to its own descriptor, the move is given up, and
/// the same move made again is done, with X's last value on node 4.
fn given_up_and_made_again(report: &Report) -> Result<Collection, String> {
    let (collection, proof, _) = collected_once(report, report.at(Mark::Added))?;
    if (collection.generation, proof) != (1, 1) {
        return Err(format!(
            "node {} collected generation {} on an answer at generation {proof}, where both \
             were to be 1",
            report.asker, collection.generation
        ));
    }
    let ended = [
        Moved::Ended(RebalancePhase::Abandoned),
        Moved::Ended(RebalancePhase::Done),
    ];
    if report.moves != ended {
        return Err(format!("the two moves ended {:?}", report.moves));
    }
    match &report.read_back {
        Some((Some(read), written)) if read == written => Ok(collection),
        other => Err(format!(
            "X read back through node {} gave {other:?}",
            report.asker
        )),
    }
}

/// The server that answered the asker before `collection`.
fn answered_by(report: &Report, collection: &Collection) -> Option<u64> {
    report
        .rulings(0)
        .into_iter()
        .filter(|ruling| ruling.at < collection.at && ruling.ruled.is_ok())
        .map(|ruling| ruling.server)
        .next_back()
}

/// #309's first shape: the joint entry of a move is on X's old leader and on node 4 when
/// another node takes the office without it. Node 4 collects on the new leader's answer, and
/// the move is made again.
#[test]
fn a_move_whose_joint_entry_stayed_behind_leaves_a_replica_that_collects() {
    let collections = correct(Shape::Abandoned(Abandoned::NewLeader), |report| {
        let collection = given_up_and_made_again(report)?;
        match answered_by(report, &collection) {
            Some(by) if by != report.leader => Ok(collection.incarnation),
            by => Err(format!("{by:?} answered node 4, and not X's new leader")),
        }
    });
    println!(
        "collection-new-leader: {} seeds, one equal collection each",
        collections.len()
    );
}

/// #309's third shape: the next leader holds the joint entry, so the move goes on without its
/// driver's leader. Node 4, which hears nothing of it, asks, and the leader refuses it: it is a
/// voter of the configuration in force. It keeps its replica, and the move is done.
#[test]
fn a_move_whose_joint_entry_the_next_leader_holds_refuses_node_4_and_ends() {
    let refused = correct(Shape::Abandoned(Abandoned::JointSurvives), |report| {
        collected_nothing(report, 0)?;
        let rulings = report.rulings(report.at(Mark::Joint));
        if rulings.is_empty()
            || rulings.iter().any(|ruling| {
                ruling.server == report.leader || ruling.ruled != Err(CollectionRefusal::Named)
            })
        {
            return Err(format!(
                "the next leader was to refuse node 4 Named, and the rulings are {rulings:?}"
            ));
        }
        match report.moves[..] {
            [Moved::Ended(RebalancePhase::Done)] => Ok(rulings.len()),
            _ => Err(format!("the move ended {:?}", report.moves)),
        }
    });
    println!(
        "collection-joint-survives: {} seeds, refused Named {} times, collected nothing",
        refused.len(),
        refused.iter().sum::<usize>()
    );
}

/// The same under `CollectionAnswersNamedAsker`: check 14 catches the next leader's answer on
/// every seed. Node 4 deletes nothing on it: the next leader had ended the change by the time
/// node 4 asked, and an answer that names node 4 proves nothing to it.
#[test]
fn a_next_leader_that_answers_the_node_its_change_added_is_caught_on_every_seed() {
    let caught = caught(
        Shape::Abandoned(Abandoned::JointSurvives),
        Mark::Asked,
        &[CONFIGURATION],
    );
    assert_decided(&caught.outcomes);
    assert!(
        caught.collected.is_empty(),
        "node 4 deleted its replica on an answer that names it, seeds {:?}",
        caught.collected
    );
}

/// The leader keeps its office and never hears that node 4 holds the checkpoint it sent. The
/// move's driver gives the move up, and nothing ends the change: the leader refuses node 4
/// `InChange` though the move is over, and node 4 keeps its replica. Once the leader hears node
/// 4 the change ends as if nobody had given the move up, with node 4 a voter.
///
/// The leader would have given the change up itself after a while (D-245). An old answer of node 4
/// that comes late has it wait for longer than node 4 does, so the read finds the change open. The
/// run in which the leader hears no more is in the test after the next.
#[test]
fn a_change_that_outlives_its_move_keeps_the_replica_of_node_4() {
    let refused = correct(Shape::Abandoned(Abandoned::SameLeader), |report| {
        collected_nothing(report, 0)?;
        let given_up = report.at(Mark::GivenUp);
        let rulings = report.rulings(0);
        if !rulings.iter().any(|ruling| ruling.at > given_up)
            || rulings.iter().any(|ruling| {
                ruling.server != report.leader || ruling.ruled != Err(CollectionRefusal::InChange)
            })
        {
            return Err(format!(
                "node {} was to refuse node 4 InChange, after record {given_up} too, and the \
                 rulings are {rulings:?}",
                report.leader
            ));
        }
        let left: Result<Vec<u128>, String> = rulings
            .iter()
            .map(|ruling| still_waiting(report, ruling))
            .collect();
        match report.moves[..] {
            [Moved::Ended(RebalancePhase::Abandoned)] => left,
            _ => Err(format!("the move ended {:?}", report.moves)),
        }
    });
    println!(
        "collection-same-leader: {} seeds, refused InChange {} times, on each seed after the \
         move was given up too, collected nothing; the leader would have waited {} ms longer",
        refused.len(),
        refused.iter().map(Vec::len).sum::<usize>(),
        spread_of(refused.into_iter().flatten())
    );
}

/// The same under `CollectionAnswersNamedAsker`: the leader answers the node its change is still
/// adding, and check 14 catches it on every seed. No answer reaches node 4.
#[test]
fn a_leader_that_answers_the_node_of_a_move_given_up_is_caught_on_every_seed() {
    caught(
        Shape::Abandoned(Abandoned::SameLeader),
        Mark::GivenUp,
        &[CHANGE],
    );
}

/// The leader of the two tests before this one does not hear node 4 again. It refuses node 4's read
/// for as long as it waits. Then it gives the change up (D-245), names node 4 in nothing, and
/// answers the next read. Node 4 collects the replica that the move gave it, once, on an answer
/// equal to its own descriptor. And the operator can make the same move again: a move that came to
/// nothing leaves nothing on its destination for good, though the leader kept its office (#316).
// D-245
#[test]
fn a_leader_that_gave_its_change_up_answers_the_silent_node_and_the_move_is_made_again() {
    let runs = correct(Shape::Abandoned(Abandoned::SilentNode), |report| {
        let collection = given_up_and_made_again(report)?;
        let dropped = report.at(Mark::ChangeGivenUp);
        let record = &report.records[dropped];
        let by = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftChangeGivenUp { silent, voters, .. }
                if by == Some(report.leader)
                    && *silent == report.asker
                    && voters.contains(&report.asker)
                    && given_up(report) == 1 => {}
            other => return Err(format!("{by:?} gave a change up with {other:?}")),
        }
        let (mut left, mut answered) = (Vec::new(), 0_usize);
        for ruling in report.rulings(0) {
            match ruling.ruled {
                Err(CollectionRefusal::InChange) if ruling.at < dropped => {
                    left.push(still_waiting(report, &ruling)?);
                }
                Ok(_) if ruling.at > dropped && ruling.server == report.leader => answered += 1,
                other => {
                    return Err(format!(
                        "node {} ruled {other:?} on node 4's read at record {}, where its change \
                         ended at {dropped}",
                        ruling.server, ruling.at
                    ));
                }
            }
        }
        if left.is_empty() || answered != 1 {
            return Err(format!(
                "node 4 was refused {} times and answered {answered} times",
                left.len()
            ));
        }
        let took = report.records[collection.at]
            .at
            .duration_since(record.at)
            .as_millis();
        Ok((left, took))
    });
    println!(
        "collection-silent-node: {} seeds, refused InChange {} times with {} ms left, then one \
         equal collection each, {} ms after the leader gave the change up, and the move made again",
        runs.len(),
        runs.iter().map(|(left, _)| left.len()).sum::<usize>(),
        spread_of(runs.iter().flat_map(|(left, _)| left.iter().copied())),
        spread_of(runs.iter().map(|(_, took)| *took))
    );
}

/// The same on the core as built before D-245, which never gives a change up. The leader refuses
/// node 4 every time it asks, and node 4 keeps a replica that nobody admits for as long as the
/// leader leads. No move can use the node meanwhile (#316).
// D-245
#[test]
fn a_leader_that_never_gives_a_change_up_refuses_the_silent_node_every_time() {
    let refused = swept_on(
        Shape::Abandoned(Abandoned::SilentNode),
        RangeVariants::correct(),
        Variant::SilentServerHoldsTheChange.into(),
        |report| {
            let waited = collection::silence() * 2;
            let never = format!("X's leader gives its change up: not within {waited:?}");
            if report.unbuilt.as_ref() != Some(&never) {
                return Err(format!("the run ended otherwise: {:?}", report.unbuilt));
            }
            collected_nothing(report, 0)?;
            let rulings = report.rulings(report.at(Mark::GivenUp));
            let refused = rulings
                .iter()
                .filter(|ruling| ruling.ruled == Err(CollectionRefusal::InChange))
                .count();
            if refused != rulings.len() || refused < 2 || given_up(report) != 0 {
                return Err(format!(
                    "the leader gave up {} changes and ruled {rulings:?}",
                    given_up(report)
                ));
            }
            Ok(refused)
        },
    );
    println!(
        "collection-silent-node under SilentServerHoldsTheChange: {} seeds, refused {} times and \
         never answered",
        refused.len(),
        refused.iter().sum::<usize>()
    );
}

/// The arm D-166 adds to #309's shapes: the leader that accepted the move loses its office in
/// node 4's round, with no joint entry appended, and is elected again. It names node 4 in
/// nothing, so it answers it, and node 4 collects. Check 14 passes, since the leader's change
/// ended with its office: held open past the leader's later term, the change would name the
/// node whose read the leader answered.
#[test]
fn a_leader_elected_again_answers_the_node_its_lost_change_was_adding() {
    let terms = correct(Shape::Abandoned(Abandoned::OldLeaderAgain), |report| {
        let collection = given_up_and_made_again(report)?;
        if answered_by(report, &collection) != Some(report.leader) {
            return Err(format!(
                "{:?} answered node 4, and not the leader that was adding it",
                answered_by(report, &collection)
            ));
        }
        let accepted = report
            .records
            .iter()
            .find_map(|record| match &record.event {
                TraceEvent::RaftChangeAccepted {
                    range,
                    voters,
                    term,
                    ..
                } if *range == report.range && voters.contains(&report.asker) => Some(*term),
                _ => None,
            });
        let answered = report.records[..collection.at]
            .iter()
            .rev()
            .find_map(|record| match record.event {
                TraceEvent::RaftLeader { range, term, .. } if range == report.range => Some(term),
                _ => None,
            });
        if report.records[..collection.at].iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftConfig { range, new, .. }
                if *range == report.range && new.contains(&report.asker))
        }) {
            return Err("a joint entry that names node 4 was appended".to_owned());
        }
        match (accepted, answered) {
            (Some(accepted), Some(answered)) if answered > accepted => Ok(answered - accepted),
            other => Err(format!(
                "the change was accepted and the read answered in the terms {other:?}"
            )),
        }
    });
    println!(
        "collection-old-leader-again: {} seeds, one equal collection each, on the answer of the \
         leader that was adding node 4, {} terms later",
        terms.len(),
        span_of(terms.into_iter().map(u128::from))
    );
}

/// A change takes away the collector's read it finds waiting: X's leader has admitted `n`'s
/// read and has yet to apply up to its index when it accepts the change that adds `n` back.
/// The read is voided, `n` keeps its replica and votes again.
#[test]
fn a_change_takes_away_the_read_it_finds_waiting() {
    let voided = correct(Shape::Voided, |report| {
        let asked = report.at(Mark::Asked);
        let rulings = report.rulings(asked);
        let [ruling] = &rulings[..] else {
            return Err(format!("the asker's one read was ruled on so: {rulings:?}"));
        };
        if ruling.server != report.leader || ruling.ruled != Err(CollectionRefusal::Voided) {
            return Err(format!(
                "node {} ruled {:?} on the read, where node {} was to void it",
                ruling.server, ruling.ruled, report.leader
            ));
        }
        collected_nothing(report, 0)
    });
    println!(
        "collection-voided: {} seeds, the read voided on every one",
        voided.len()
    );
}

/// The same under `CollectionAnswersNamedAsker`: the change leaves the read, the leader
/// answers it once it applied up to its index, and check 14 catches the answer.
#[test]
fn a_change_that_leaves_the_read_it_finds_waiting_is_caught() {
    caught(Shape::Voided, Mark::Added, &[CHANGE, CONFIGURATION]);
}

/// A right half drops a node that keeps the left half. `n` leads the right half and applies
/// its own removal, so it collects on an answer equal to its own descriptor, or `n` creates the
/// right half after the range dropped it, so it collects on a later one. Either way it goes on
/// applying what the left half writes. Then `n` restarts, and restates the left half and not the
/// right one. Check 8's clause on the right half (D-107), which no verdict of a run asks, passes:
/// `n` removed what it owed. It passes with the removal's record left out of the trace too, as a
/// crash can leave it out, since the start says which ranges its node has left (D-211). With that
/// left out as well the clause takes the right half for lost.
#[test]
fn a_node_collects_a_right_half_that_dropped_it_and_keeps_the_left() {
    for (how, own, answered) in [(SplitBorn::LedOut, 3, 3), (SplitBorn::CreatedLate, 2, 3)] {
        let shape = Shape::SplitBorn(how);
        let latencies = correct(shape, |report| {
            let (collection, proof, latency) = collected_once(report, 0)?;
            if (collection.generation, proof) != (own, answered) {
                return Err(format!(
                    "node {} collected generation {} on an answer at generation {proof}, where \
                     they were to be {own} and {answered}",
                    report.asker, collection.generation
                ));
            }
            // Nothing of the left half went with it.
            if report.records.iter().any(|record| {
                matches!(record.event, TraceEvent::RangeRemoved { range, .. }
                    if range != report.range)
            }) {
                return Err("a replica of another range was removed".to_owned());
            }
            let restated = &report.records[report.at(Mark::Restarted)].event;
            if !matches!(restated, TraceEvent::RangesRestated { ranges, .. }
                if !ranges.contains(&report.range))
            {
                return Err(format!("the asker came back with {restated:?}"));
            }
            invariants::folded(&report.records).verdict_of(Fold::RightHalf)?;
            let kept: Vec<_> = report
                .records
                .iter()
                .filter(|record| !matches!(record.event, TraceEvent::RangeRemoved { .. }))
                .cloned()
                .collect();
            invariants::folded(&kept).verdict_of(Fold::RightHalf)?;
            untold_removal_is_a_lost_right_half(report, kept)?;
            Ok(latency)
        });
        println!(
            "{}: {} seeds, one collection each of generation {own} on an answer at {answered}, \
             {} ms after the change that dropped the asker committed, and a restart without it",
            shape.name(),
            latencies.len(),
            span_of(latencies.into_iter().flatten())
        );
    }
}

/// A node crashes inside the switch that deletes its replica of a right half. `CURRENT` has its
/// new name and the directory is not synced, so the crash keeps the name or loses it, and each
/// tier prints how often. Neither the switch nor the removal is in the trace.
///
/// Where the name is lost the node holds the right half again, with the mark of its removal
/// beside it (D-211). It collects it a second time, and that is the one removal that the trace
/// says. Where the name is kept the replica is gone, and no record says so. Its node applied the
/// split and holds no right half, which is what check 8 takes for one that was lost. The node
/// says at its start that it left the range, so the check passes, and every other check does.
/// With that word taken out of the trace check 8 fails, on each of these seeds.
// D-167
#[test]
fn a_removal_that_a_crash_cut_from_the_trace_is_told_by_the_start_after_it() {
    for how in [SplitBorn::LedOut, SplitBorn::CreatedLate] {
        let shape = Shape::InTheSwitch(how);
        let kept = correct(shape, |report| {
            let kept = report.kept_in_the_switch()?;
            let restarted = report.at(Mark::Restarted);
            let restated = &report.records[restarted].event;
            if !matches!(restated, TraceEvent::RangesRestated { departed, .. }
                if departed.contains(&(report.range, 3)))
            {
                return Err(format!(
                    "the asker was told that it is out at generation 3, and came back with \
                     {restated:?}"
                ));
            }
            let collected: Vec<usize> = report.collections(0).iter().map(|one| one.at).collect();
            match (kept, &collected[..]) {
                (true, []) => {}
                (false, [once]) if *once > restarted => {}
                _ => {
                    return Err(format!(
                        "CURRENT kept its new name: {kept}. The asker restated its ranges at \
                         record {restarted} and removed its replica at {collected:?}"
                    ));
                }
            }
            invariants::folded(&report.records).verdict_of(Fold::RightHalf)?;
            if kept {
                untold_removal_is_a_lost_right_half(report, report.records.clone())?;
            }
            Ok(kept)
        });
        let of = kept.len();
        let kept = kept.into_iter().filter(|kept| *kept).count();
        println!(
            "{}: {of} seeds: the crash kept the new name of CURRENT, and with it a removal that \
             no record says, on {kept}",
            shape.name()
        );
        assert!(kept > 0, "{}: no crash kept the deletion", shape.name());
    }
}

/// Check 8 takes the right half that the asker of `report` left for lost where `records`, the
/// run's without its removal, do not have the start's word for it either.
// D-167
fn untold_removal_is_a_lost_right_half(
    report: &Report,
    mut records: Vec<TraceRecord>,
) -> Result<(), String> {
    for record in &mut records {
        if let TraceEvent::RangesRestated { departed, .. } = &mut record.event {
            departed.clear();
        }
    }
    let lost = format!(
        "at its restatement it holds no replica of the right half {}",
        report.range
    );
    match invariants::folded(&records).verdict_of(Fold::RightHalf) {
        Err(words) if words.contains(&lost) => Ok(()),
        other => Err(format!(
            "with the removal left out, and the start's word for it, check 8's right half's \
             clause says {other:?}, and not that {lost}"
        )),
    }
}

/// A request that reaches a node after it collected its replica gets the refusal of a node
/// that holds none, which names no range there and so sends the client on (D-195): never that of
/// a node about to create the range, which a descriptor or a store left behind would give, and
/// which would keep the client asking there. Requests go to `n` before, during and after its
/// collection, and each is answered once. Then the sweeps' client, which still holds `n` for
/// X's leader, writes X: `n` refuses the write, it goes on to another server under its number,
/// and it returns if that takes no longer than a write waits. The read after it returns.
#[test]
fn a_request_after_a_collection_is_refused_as_by_a_node_with_no_replica() {
    let counts = correct(Shape::Unheld, |report| {
        let n = report.asker;
        let retired = report.at(Mark::Retired);
        // What n answered as a node without the range, and to whom.
        let mut unheld = 0_usize;
        for (at, record) in report.records.iter().enumerate() {
            let TraceEvent::RangeUnheldAnswered {
                range,
                client,
                creating,
                descriptors,
                ..
            } = &record.event
            else {
                continue;
            };
            if *range != report.range
                || ![collection::PROBER, collection::CLIENT_PROCESS].contains(client)
            {
                continue;
            }
            if *creating || !descriptors.is_empty() {
                return Err(format!(
                    "record {at}: node {n} answered client {client} as a node that is creating \
                     the range ({creating}), with the descriptors {descriptors:?}"
                ));
            }
            if at < retired {
                return Err(format!(
                    "record {at}: node {n} answered client {client} that it holds no replica \
                     before it had removed it, at record {retired}"
                ));
            }
            unheld += 1;
        }
        let mut refused = 0_usize;
        let mut redirected = 0_usize;
        for (seq, reply) in &report.probes {
            match reply {
                Reply::RangeMismatch { descriptors } if descriptors.is_empty() => refused += 1,
                Reply::NotLeader { .. } => redirected += 1,
                other => return Err(format!("probe {seq} was answered {other:?}")),
            }
        }
        if refused == 0 || redirected == 0 {
            return Err(format!(
                "of the probes {redirected} reached the replica and {refused} came after it"
            ));
        }
        if report.probes.len() != report.probes_sent {
            return Err(format!(
                "{} of {} probes were answered",
                report.probes.len(),
                report.probes_sent
            ));
        }
        let sends: Vec<u64> = report
            .records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::ClientSend {
                    client: collection::CLIENT_PROCESS,
                    seq: 0,
                    to,
                    ..
                } => Some(to),
                _ => None,
            })
            .collect();
        if sends.first() != Some(&n) || sends.len() < 2 || sends[1..].contains(&n) {
            return Err(format!(
                "the write that was to meet node {n}'s refusal and go on went to {sends:?}"
            ));
        }
        let returned = report.records.iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::ClientReturn {
                    client: collection::CLIENT_PROCESS,
                    seq: 0,
                    ..
                }
            )
        });
        let counted = (report.client.completed, report.client.abandoned);
        if counted != (1 + u64::from(returned), u64::from(!returned)) {
            return Err(format!(
                "the write returned: {returned}, and the client's counts are {:?}",
                report.client
            ));
        }
        if unheld < refused + 1 {
            return Err(format!(
                "node {n} answered {unheld} requests as a node without the range, and the \
                 probes alone had {refused} such answers"
            ));
        }
        Ok((redirected, refused, returned))
    });
    let returned = counts.iter().filter(|count| count.2).count();
    println!(
        "collection-unheld: {} seeds; of the probes a seed {} reached the replica and {} were \
         refused after it was gone; the client's write went on from the refusal on every seed \
         and returned on {returned}",
        counts.len(),
        span_of(counts.iter().map(|count| count.0 as u128)),
        span_of(counts.iter().map(|count| count.1 as u128))
    );
    // The write has its deadline for the refusal, for the servers it goes on to and for the
    // commit, and returned within it on 94.5 % of seeds 0 to 999.
    // D-061
    assert!(
        returned * 2 >= counts.len(),
        "the refused write returned on {returned} of {} seeds, under a half",
        counts.len()
    );
}

/// An acknowledgement of a replica that was collected since reaches the leader that dropped it
/// and is adding it back, in the same term (Q26, D-196). The leader matches the node on the
/// collected incarnation, which the re-add window names and is the run's one violation. It ends
/// no round: the entry it acknowledges lies below the no-op the change waits for, so the leader
/// goes on to the new replica, and appends the joint entry only once that one holds the no-op.
#[test]
fn a_success_of_a_collected_replica_ends_no_round_of_the_new_one() {
    let holds = |report: &Report| -> Result<(), String> {
        let (l, n) = (report.leader, report.asker);
        let released = report.at(Mark::Released);
        let old = report
            .collections(0)
            .last()
            .ok_or("the asker collected nothing")?
            .incarnation;
        let folded = invariants::folded(&report.records);
        let window = folded.readd_window();
        let delayed = window
            .first_delayed()
            .ok_or("no answer of the collected replica reached the leader")?;
        if (delayed.leader, delayed.follower, delayed.incarnation) != (l, n, old) {
            return Err(format!("the first delayed answer is {delayed:?}"));
        }
        let says = format!(
            "re-add window: range {} leader {l} in term {} matched node {n} on collected \
             incarnation {old}",
            report.range, delayed.term
        );
        if window.verdict() != Err(says.clone()) {
            return Err(format!(
                "the window says {:?}, and not that {says}",
                window.verdict()
            ));
        }
        // The round ends on the new replica's word: its incarnation answers before it does.
        let fresh = |record: &ananke_env::sim::TraceRecord| {
            matches!(record.event, TraceEvent::RaftProgressReset {
                server, range, follower, incarnation,
            } if (server, range, follower) == (l, report.range, n) && incarnation != old)
        };
        let round = |record: &ananke_env::sim::TraceRecord| match record.event {
            TraceEvent::RaftLearnerRound {
                range,
                learner,
                to_index,
                caught_up,
                ..
            } if (range, learner) == (report.range, n) => Some((to_index, caught_up)),
            _ => None,
        };
        let after = &report.records[released..];
        let first_round = after
            .iter()
            .position(|record| round(record).is_some())
            .ok_or("the asker's round never ended")?;
        let first_fresh = after
            .iter()
            .position(fresh)
            .ok_or("the leader never heard the new replica")?;
        if first_round < first_fresh {
            return Err(format!(
                "the round {:?} ended before the leader had heard the new replica",
                round(&after[first_round])
            ));
        }
        Ok(())
    };
    let rounds = correct_by(
        Shape::HeldSuccess,
        holds,
        Report::check_beside_the_readd_window,
    );
    println!(
        "collection-held-success: {} seeds, the re-add window's violation on every one and no \
         round ended by it",
        rounds.len()
    );
}

/// A node of a finished run states its range one generation later over a span that nobody
/// committed, and serves a read by it. Check 9 waits for that generation until the run's end, so
/// the verdict that leaves the re-add window out has to ask check 9 there.
// D-224
#[test]
fn a_verdict_beside_the_readd_window_asks_what_waits_at_the_runs_end() {
    let caught = sweep(seeds(), |seed| {
        let mut report = collection::run(seed, Shape::HeldSuccess, RangeVariants::correct());
        let before = report.check_beside_the_readd_window().map(|_| ());
        assert_eq!(before, Ok(()), "seed {seed}");
        let range = report.range;
        let folded = invariants::folded(&report.records);
        let last = folded.descriptors().at(range, u64::MAX).expect("a value");
        let node = last.voters[0];
        let of = |record: &&ananke_env::sim::TraceRecord| {
            record.node.is_some_and(|id| u64::from(id.get()) == node)
        };
        let applied = (report.records.iter().filter(of))
            .filter_map(|record| match record.event {
                TraceEvent::RaftApply {
                    range: of, index, ..
                } => (of == range).then_some(index),
                _ => None,
            })
            .max()
            .expect("an apply");
        let mut wrong = (report.records.iter().rfind(of)).expect("a record").clone();
        wrong.event = TraceEvent::RangeDescriptor {
            range,
            index: applied,
            applied,
            start: ananke_raft::apply::user_key(b"zzz"),
            end: ananke_raft::apply::user_key(b"zzzzz"),
            generation: last.generation + 1,
            voters: last.voters.clone(),
            state: last.state.clone(),
        };
        let mut read = wrong.clone();
        read.event = TraceEvent::RaftRead {
            server: node,
            range,
            index: applied,
            lease: false,
            key: bytes::Bytes::from_static(b"zzzz"),
            applied,
        };
        report.records.extend([wrong, read]);
        let after = report
            .check_beside_the_readd_window()
            .expect_err("a wrong read");
        assert!(
            after.contains("serving within span: server") && after.contains("where the run ends"),
            "seed {seed}: {after}"
        );
    });
    println!(
        "collection-held-success: a read by a descriptor that nobody committed is caught on {} seeds",
        caught.len()
    );
}

/// `shape` with `variant` on: check 23 refuses every run, for `says` of it. What of each run
/// `holds` then gives comes back in seed order.
// D-211
fn returned_wrongly<T: Send>(
    shape: Shape,
    variant: RangeVariant,
    says: impl Fn(&Report) -> String + Sync + Send,
    holds: impl Fn(&Report) -> Result<T, String> + Sync + Send,
) -> Vec<T> {
    let held = swept(shape, RangeVariants::of(&[variant]), |report| {
        report.built()?;
        let outcome = VariantOutcome::reported(report.returned());
        let says = says(report);
        match outcome.violation() {
            Some(words) if words.contains(&says) => Ok((holds(report)?, outcome)),
            _ => Err(format!("check 23 says {outcome:?}, and not that {says}")),
        }
    });
    let (held, outcomes): (Vec<T>, Vec<VariantOutcome>) = held.into_iter().unzip();
    assert_decided(&outcomes);
    held
}

/// What check 23 says of a node that made its replica from before its removal.
fn from_before(report: &Report, cause: &str, made: u64, left: u64) -> String {
    format!(
        "node {} made a replica of range {} at generation {made} (cause: {cause}), and it had \
         left the range at generation {left}",
        report.asker, report.range
    )
}

/// The asker, and the voter of before the change that knows nothing of it, elected nobody while
/// they heard only each other.
fn nobody_led_alone(report: &Report) -> Result<(), String> {
    match report.led_alone() {
        None => Ok(()),
        Some(led) => Err(format!(
            "with the voters of before the change: {:?}",
            report.records[led].event
        )),
    }
}

/// The leader that record `led` names lacks a committed entry as it takes office. The checks are
/// asked at that record, since they go on to find the same loss in other words, and give those
/// first: two sides that compacted at one index, say, differ in its term.
fn leads_without_a_committed_entry(report: &Report, led: usize) -> Result<(), String> {
    match report.raft_checks_before(led + 1) {
        Err(why) if why.starts_with("leader completeness:") => Ok(()),
        other => Err(format!(
            "at {:?} Raft's checks say {other:?}",
            report.records[led].event
        )),
    }
}

/// How many replicas of the range the asker made between two records, and how many streams it
/// refused as from before its removal.
fn made_and_refused(report: &Report, within: std::ops::Range<usize>) -> (usize, usize) {
    let (mut made, mut refused) = (0, 0);
    for record in &report.records[within] {
        if record.node.map(|node| u64::from(node.get())) != Some(report.asker) {
            continue;
        }
        match &record.event {
            TraceEvent::RangeCreated { range, .. } if *range == report.range => made += 1,
            TraceEvent::RaftSnapshotStartOver {
                range,
                reason: StartOver::Outdated,
                ..
            } if *range == report.range => refused += 1,
            _ => {}
        }
    }
    (made, refused)
}

/// The claim of #346 on whole nodes, with the correct node. `n` left X at generation 2, which
/// ended the change that `m` knows nothing of. It takes no checkpoint of before that. Where the
/// operator adds it back, it is made from its leader's next one, after one refusal. Where a late
/// stream or a late append brings the old checkpoint, it holds nothing. Then `m` and `n` hear only
/// each other, and elect nobody. The network heals, and X serves.
// D-211
#[test]
fn a_range_comes_back_to_a_node_only_from_its_removal_on() {
    for how in [Back::TakenInTheMove, Back::TakenBefore] {
        let shape = Shape::Back(how);
        let made = correct(shape, |report| {
            comes_back_at_its_removal(report)?;
            nobody_led_alone(report)?;
            Ok(made_after(report))
        });
        println!(
            "{}: {} seeds, one stream refused as outdated on each, and the replica made {} ms \
             after the change",
            shape.name(),
            made.len(),
            spread_of(made.into_iter().flatten())
        );
    }
    for how in [Back::LateStream, Back::LateAppend] {
        let shape = Shape::Back(how);
        let refused = correct(shape, |report| {
            nobody_led_alone(report)?;
            let alone = report.at(Mark::Retired)..report.at(Mark::Healed);
            match made_and_refused(report, alone) {
                (0, refused) if refused > 0 => Ok(refused),
                other => Err(format!(
                    "the asker made {} replicas and refused {} streams as outdated",
                    other.0, other.1
                )),
            }
        });
        println!(
            "{}: {} seeds, no replica made, and {} streams refused as outdated",
            shape.name(),
            refused.len(),
            refused.iter().sum::<usize>()
        );
    }
}

/// The same with a node that asks no mark (`ReturnsBelowRemoval`). Its replica is a voter of the
/// configuration from before the change, with none of what committed since. Check 23 names it on
/// every seed. `m` and `n` then elect one of them, which leads without the committed entry.
// D-211
#[test]
fn a_node_that_asks_no_mark_revives_the_voters_of_before_its_removal() {
    for how in [
        Back::TakenInTheMove,
        Back::TakenBefore,
        Back::LateStream,
        Back::LateAppend,
    ] {
        let shape = Shape::Back(how);
        let led = returned_wrongly(
            shape,
            RangeVariant::ReturnsBelowRemoval,
            |report| from_before(report, "snapshot", 1, 2),
            |report| match report.led_alone() {
                None => report.raft_checks().map(|_| false),
                Some(led) => leads_without_a_committed_entry(report, led).map(|()| true),
            },
        );
        let lost = led.iter().filter(|led| **led).count();
        println!(
            "{} under ReturnsBelowRemoval: {} seeds, caught by check 23 on every one; the two \
             elect a leader without the committed entry on {lost} ({:.1} %)",
            shape.name(),
            led.len(),
            100.0 * lost as f64 / led.len() as f64
        );
        assert!(
            lost * 2 >= led.len(),
            "{}: on {lost} of {}",
            shape.name(),
            led.len()
        );
    }
}

/// The mark is beside the engine. It outlives a restart of the node, and the loss of its whole
/// store: the start finds it, and the range comes back only at or above it.
// D-211
#[test]
fn a_node_that_restarted_or_lost_its_store_knows_what_it_left() {
    for how in [Back::Restarted, Back::StoreLost] {
        let shape = Shape::Back(how);
        let made = correct(shape, |report| {
            let started = &report.records[report.at(Mark::Restarted)].event;
            match started {
                TraceEvent::RangesRestated {
                    ranges, departed, ..
                } if !ranges.contains(&report.range) && *departed == [(report.range, 2)] => {}
                other => return Err(format!("the asker came back with {other:?}")),
            }
            comes_back_at_its_removal(report)?;
            Ok(made_after(report))
        });
        println!(
            "{}: {} seeds, one stream refused as outdated on each, and the replica made {} ms \
             after the change",
            shape.name(),
            made.len(),
            spread_of(made.into_iter().flatten())
        );
        returned_wrongly(
            shape,
            RangeVariant::ReturnsBelowRemoval,
            |report| from_before(report, "snapshot", 1, 2),
            |_| Ok(()),
        );
    }
}

/// What each start of the asker states: whether it holds the range, and every range that it has
/// left, with the generation of its mark.
// D-211
fn starts_of(report: &Report) -> Vec<(bool, Vec<(u64, u64)>)> {
    report
        .records
        .iter()
        .filter(|record| record.node.map(|node| u64::from(node.get())) == Some(report.asker))
        .filter_map(|record| match &record.event {
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => Some((ranges.contains(&report.range), departed.clone())),
            _ => None,
        })
        .collect()
}

/// How the asker's replica of the range is made and starts, from record `from` on.
// D-211
fn made_and_started(report: &Report, from: usize) -> Vec<&'static str> {
    report.records[from..]
        .iter()
        .filter(|record| record.node.map(|node| u64::from(node.get())) == Some(report.asker))
        .filter_map(|record| match &record.event {
            TraceEvent::RangeCreated { range, .. } if *range == report.range => Some("made"),
            TraceEvent::RaftRecovered { range, state, .. } if *range == report.range => {
                Some(state.as_str())
            }
            _ => None,
        })
        .collect()
}

/// The mark does not go when the range comes back. `n` leaves X at generation 2 and again at 4,
/// and each of its starts names the last removal before it, whether `n` holds X by then or not.
///
/// At the end `n` is a voter that has a mark, and it loses its store. X's leader feeds it a new
/// replica, which is quarantined at once and after the next start too. The mark stands in for
/// what a deleted replica had promised, and not for what the lost one had (D-035, D-109).
// D-211
#[test]
fn a_mark_outlives_the_return_of_its_range() {
    let shape = Shape::Back(Back::Twice);
    let made = correct(shape, |report| {
        comes_back_at_its_removal(report)?;
        let x = report.range;
        let named = [
            (true, vec![]),
            (true, vec![(x, 2)]),
            (false, vec![(x, 4)]),
            (false, vec![(x, 4)]),
            (true, vec![(x, 4)]),
        ];
        let starts = starts_of(report);
        if starts != named {
            return Err(format!("the asker's starts state {starts:?}"));
        }
        let lost = made_and_started(report, report.at(Mark::Lost));
        if lost != ["made", "quarantined", "quarantined"] {
            return Err(format!(
                "after the loss of its store the asker's X is {lost:?}"
            ));
        }
        Ok(made_after(report))
    });
    println!(
        "{}: {} seeds, and the replica made {} ms after the first change",
        shape.name(),
        made.len(),
        spread_of(made.into_iter().flatten())
    );
    returned_wrongly(
        shape,
        RangeVariant::ReturnsBelowRemoval,
        |report| from_before(report, "snapshot", 1, 2),
        |_| Ok(()),
    );
}

/// A node leaves a right half and loses its store. X comes back to it from a checkpoint of
/// before the split, and the log brings the split again. A node that asks its mark makes no right
/// half of it, which would be a voter of what the range was when it began. The right half comes
/// back when its leader feeds it, and applies what the range writes then.
// D-211
#[test]
fn a_split_that_comes_again_makes_no_right_half_that_its_node_left() {
    let shape = Shape::Back(Back::SplitAgain);
    let runs = correct(shape, |report| {
        let (split, added) = (report.at(Mark::SplitAgain), report.at(Mark::Added));
        let (made, _) = made_and_refused(report, report.at(Mark::Restarted)..added);
        if made > 0 || split > added {
            return Err(format!("the split made {made} right halves again"));
        }
        let Some(TraceEvent::RangeCreated { generation, .. }) = report
            .marks
            .get(&Mark::Created)
            .map(|at| &report.records[*at].event)
        else {
            return Err("the right half did not come back".to_owned());
        };
        if *generation < 3 {
            return Err(format!(
                "the right half came back at generation {generation}"
            ));
        }
        Ok(())
    });
    println!("{}: {} seeds", shape.name(), runs.len());
    returned_wrongly(
        shape,
        RangeVariant::ReturnsBelowRemoval,
        |report| from_before(report, "split", 2, 3),
        |_| Ok(()),
    );
}

/// The term and the vote that the asker's removal says its node keeps.
fn kept_of(report: &Report) -> Result<(u64, Option<u64>), String> {
    match &report.records[report.at(Mark::Retired)].event {
        TraceEvent::RangeRemoved {
            kept: Some(kept), ..
        } => Ok((kept.term, kept.vote)),
        other => Err(format!("the asker's removal says nothing kept: {other:?}")),
    }
}

/// `n` stood for X in a term that the group never reached, and voted for itself in it. It leaves
/// X and comes back. Its new replica goes on in that term. Its leader hears of it and gives up its
/// office once, and the change with it. The operator asks again, and `n` is a voter. The leader
/// had no checkpoint from before the removal, so nothing is refused.
///
/// A node that drops the term (`ReturnsInTheStreamsTerm`) starts in its leader's, below one in
/// which it has voted. Check 23 names it on every seed.
// D-211
#[test]
fn a_replica_comes_back_in_the_last_term_of_the_one_before_it() {
    let shape = Shape::Back(Back::LaterTerm);
    let stepped = correct(shape, |report| {
        let (term, vote) = kept_of(report)?;
        let (added, created) = (report.at(Mark::Added), report.at(Mark::Created));
        if vote != Some(report.asker) || made_and_refused(report, added..created) != (0, 0) {
            return Err(format!("the asker kept term {term} and the vote {vote:?}"));
        }
        let of_the_group = report.records[..added]
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftLeader { range, term, .. } if range == report.range => Some(term),
                _ => None,
            })
            .max();
        let starts = report.records[created..]
            .iter()
            .find_map(|record| match record.event {
                TraceEvent::RaftRecovered {
                    server,
                    range,
                    term,
                    ..
                } if (server, range) == (report.asker, report.range) => Some(term),
                _ => None,
            });
        if of_the_group >= Some(term) || starts != Some(term) {
            return Err(format!(
                "the group was in term {of_the_group:?}, the asker kept {term}, and its new \
                 replica started in {starts:?}"
            ));
        }
        let terms = report.records[created..]
            .iter()
            .filter(|record| {
                matches!(record.event, TraceEvent::RaftLeader { range, .. }
                    if range == report.range)
            })
            .count();
        let end = report
            .records
            .iter()
            .position(|record| {
                matches!(&record.event, TraceEvent::RangeDescriptor { range, generation: 3, .. }
                    if *range == report.range)
            })
            .ok_or("the change did not end")?;
        let took = report.records[end]
            .at
            .duration_since(report.records[added].at);
        Ok((terms, took.as_millis()))
    });
    println!(
        "{}: {} seeds, {} new leaders after the return, and the change took {} ms",
        shape.name(),
        stepped.len(),
        span_of(stepped.iter().map(|(terms, _)| *terms as u128)),
        spread_of(stepped.iter().map(|(_, took)| *took))
    );
    returned_wrongly(
        shape,
        RangeVariant::ReturnsInTheStreamsTerm,
        |report| {
            format!(
                "node {}'s new replica of range {} starts in term",
                report.asker, report.range
            )
        },
        |_| Ok(()),
    );
}

/// A leader whose clock all but stands still answers `n`, which its group has taken back since
/// and whose word has committed an entry. It is cut off from the others. Its lease is good by its
/// own clock, but no round of its comes back, so it answers nothing and `n` keeps its replica.
///
/// Where the lease may answer (`LeaseAnswersACollector`), `n` deletes it. It is made again from a
/// checkpoint of the very generation that it was told, so the mark does not see it. Node 4 leads
/// without the entry that `n`'s word had committed. Check 23 names the lease on every seed.
// D-211
#[test]
fn a_leader_whose_clock_all_but_stands_still_tells_no_voter_that_it_is_out() {
    let shape = Shape::Back(Back::SlowLeader);
    let runs = correct(shape, |report| {
        collected_nothing(report, 0)?;
        match report
            .rulings(report.at(Mark::Asked))
            .into_iter()
            .find(|ruling| ruling.server == report.leader && ruling.ruled.is_ok())
        {
            None => Ok(()),
            Some(ruling) => Err(format!("the slow leader answered: {ruling:?}")),
        }
    });
    println!("{}: {} seeds, nothing collected", shape.name(), runs.len());
    returned_wrongly(
        shape,
        RangeVariant::LeaseAnswersACollector,
        |report| {
            format!(
                "node {} left range {} at generation 2 on an answer that its leader gave by its \
                 lease",
                report.asker, report.range
            )
        },
        |report| {
            let led = report.led_apart(|server| server == JOINER);
            leads_without_a_committed_entry(report, led.ok_or("node 4 never led")?)
        },
    );
}

/// An old replica stands over the span of a new range's replica, and its node learns that its
/// range dropped it by asking. It asks as soon as it has refused the new one, and again where the
/// answer is lost.
///
/// **The bound** is on the time from the first refusal to the new replica. The question goes out at
/// the next tick, and its proof took 69 ms at most. Then the new range's next stream has to come:
/// its leader begins one a minimum election timeout after the refused one ended. Where the first
/// answer is lost, the node asks again at the first refusal two timeouts later. On 1,000 seeds an
/// arm that took 546 ms at most, and 1,052 ms with the answer lost. The bounds are 1 s and 2 s.
///
/// **Where the new range needs the node for its majority**, a refused stream costs it more. Its
/// leader hears no majority, gives up its office, and the next one begins the stream anew (#410).
/// That took 879 ms at most, and 1,646 ms with the answer lost. The bounds are 1.3 s and 2.5 s. On
/// the slowest seed, 300, the leaders of five terms each began a stream, and the node took the
/// fifth. It had also asked 23 ms before the cut ended, so the first refusal did not ask.
///
/// The node that waits (`ReplicaInTheWayWaits`) has only the question of every ten timeouts. It
/// missed the four bounds on 504, 992, 402 and 796 of the 1,000 seeds. The test asks for one seed in
/// four, and for one in two where the answer is lost.
// D-255
#[test]
fn an_old_replica_in_the_way_of_a_new_one_is_asked_about_at_once() {
    for (needed, lost) in [(false, false), (false, true), (true, false), (true, true)] {
        let shape = Shape::InTheWay { needed, lost };
        let within = Duration::from_millis(match (needed, lost) {
            (false, false) => 1_000,
            (true, false) => 1_300,
            (false, true) => 2_000,
            (true, true) => 2_500,
        });
        for waits in [false, true] {
            let variants = match waits {
                false => RangeVariants::correct(),
                true => RangeVariants::of(&[RangeVariant::ReplicaInTheWayWaits]),
            };
            let runs = swept(shape, variants, |report| {
                report.built()?;
                report.check()?;
                match report.in_the_way()? {
                    Some(run) if !waits && run.made > within => Err(format!(
                        "the new replica came {:?} after the first refusal, and not within \
                         {within:?}: {run:?}",
                        run.made
                    )),
                    run => Ok(run),
                }
            });
            let met: Vec<_> = runs.iter().flatten().collect();
            let late = met.iter().filter(|run| run.made > within).count();
            let one_in = if lost { 2 } else { 4 };
            assert!(
                !waits || late * one_in >= runs.len(),
                "{}: the node that waits missed {within:?} on {late} of {} seeds, and not on one \
                 in {one_in}",
                shape.name(),
                runs.len()
            );
            println!(
                "{}, {}: {} of {} seeds refused, {late} past {within:?}; to the new replica {} ms; \
                 questions {}; from the one that counted to its proof {} ms",
                shape.name(),
                if waits { "waits" } else { "correct" },
                met.len(),
                runs.len(),
                spread_of(met.iter().map(|run| run.made.as_millis())),
                spread_of(met.iter().map(|run| run.questions as u128)),
                spread_of(met.iter().map(|run| run.answered.as_millis())),
            );
        }
    }
}

/// A node that waits behind an old replica is a voter of the new range, and it votes there as a
/// placeholder (D-251). Here it refuses the new range's stream for the old replica, and then that
/// range's leader crashes. The next leader needs the node's vote, and the node has no replica yet.
/// This comes about, the node gets its replica, and every check passes. Check 20 asks that the vote
/// was on the disk before it left, and that the replica's first record is of no earlier term.
///
/// **The run does not show that the promise outlives** the refusal, the deletion of the old
/// replica and the switch that makes the new one. The next leader's stream brings the promise's
/// term again, and with the old leader down nobody else can ask for a vote in it. So a node that has
/// lost the promise does nothing wrong here. The two tests in
/// `crates/ananke-shard/src/server/promise_tests.rs` hold it, with a second candidate.
///
/// Check 20 names a node that forgets a promise where it makes a replica (`ReplicaForgetsPromise`),
/// but never the one that waits. It names the new range's other follower on the seeds on which
/// that one voted there before it had applied the split. The split then makes its replica in term 1,
/// and a message of its leader tells it the vote's term.
// D-255
#[test]
fn a_vote_given_behind_an_old_replica_binds_the_replica_that_comes_after_it() {
    let shape = Shape::PromiseInTheWay;
    let did = correct(shape, Report::promise_in_the_way);
    let count = |what| did.iter().filter(|did| **did == what).count();
    let behind = count(BeforeTheReplica::Voted { behind: true });
    let voted = behind + count(BeforeTheReplica::Voted { behind: false });
    println!(
        "{}: on {voted} of {} seeds the node voted between the refusal and its replica, and on \
         {behind} of them the old replica still stood at its last vote; on {} it refused and did \
         not vote, on {} the old replica was gone before the stream",
        shape.name(),
        did.len(),
        count(BeforeTheReplica::DidNotVote),
        count(BeforeTheReplica::NothingInTheWay)
    );
    let forgets = RangeVariants::of(&[RangeVariant::ReplicaForgetsPromise]);
    let named = swept(shape, forgets, |report| {
        report.built()?;
        let waits = format!("that node {} made", report.asker);
        match report.check() {
            Ok(_) => Ok(None),
            Err(why) if why.contains("did not say its term before term") => {
                Ok(Some(why.contains(&waits)))
            }
            Err(why) => Err(why),
        }
    });
    let caught = named.iter().flatten().count();
    println!(
        "{}, a replica that forgets the promise: caught by check 20 on {caught} of {} seeds, on {} \
         of them at the node that waits",
        shape.name(),
        named.len(),
        named.iter().flatten().filter(|waits| **waits).count()
    );
    assert!(
        voted * 2 >= did.len(),
        "the node voted on {voted} seeds only"
    );
    assert!(
        did.len() < 100 || behind > 0,
        "the old replica stood at the last vote of none of {} seeds",
        did.len()
    );
    let few = if named.len() >= 100 {
        named.len() / 10
    } else {
        0
    };
    assert!(
        caught > few,
        "check 20 named a replica that had forgotten its promise on {caught} seeds only"
    );
}
