//! `sim/shard.rs`, the sharded sweep (SHARD.md §10; §12, Stage C): five nodes, three of
//! them the bootstrap nodes, ranges made by the splits the driver draws on stream
//! `shard`, leadership transfers, four clients over sixteen keys, and Phase 2's network
//! and disk faults.
//!
//! What it asserts, at every tier: the correct system passes every seed under every
//! check `sim/shard.rs`'s `Report::check` makes — checks 1 to 4 keyed by range, the range
//! layer's folds (7 to 10 and 14 to 25), linearizability of every key across every
//! split, pre-vote's property, on uniform seeds the timer check, the write bound per key
//! and per range the run ended with and the meta convergence bound — and, beside them, check
//! 8's right half's clause under the owner's reading R of D-107 (PROPOSED D-141); that nodes 4
//! and 5 hold nothing, that each of the workload's shapes reached its window (D-131),
//! and that `Fault::MetaReorder` fired and reordered meta's updates (PROPOSED D-135); over the
//! thousand, that it reordered more than half the seeds meta applied its second split's update
//! on. It prints the driver's work, the refusals by the loss that made them (#45), the empty
//! blocks a split finds (D-092), the shapes' rates, the reorder arm's and its hold's, the seeds it
//! reordered, the bounds' margins, how often an install lets a hold go with no replica restored
//! (PROPOSED D-134) and the installed voters' waits against a candidate bound that is not
//! asserted (PROPOSED D-141).
// D-113: `sim/shard.rs`, Stage C's sharded sweep.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MismatchAt, NodeId, RangeCause, RecoveredAs, StartOver, TraceEvent};
use ananke_raft::apply::{Command, Outcome, SplitRefusal};
use ananke_raft::client::Reply;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::IncomingJudged;
use ananke_shard::client::{CollectionRead, RangedRequest, RangedResponse, is_ranged};
use ananke_shard::invariants::{self, Fold, Judged};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::server::READS_OUTSTANDING;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::collection::Returns;
use ananke_sim::raft;
use ananke_sim::raft::slow_clock::{GoesOnFor, few_went_on};
use ananke_sim::shard::merges;
use ananke_sim::shard::moves::Kind;
use ananke_sim::shard::reached::{Phase, Reached};
use ananke_sim::shard::{self, DriverStats, DroppedTable, Load, Loss, NoRangeId};
use ananke_sim::switch::SwitchWaits;
use ananke_sim::{
    VariantOutcome, assert_decided, before_due_ticks, lease, lin, node_as_found, raft_as_found,
    ranges_as_found, seeds, sweep, variant_violation, verdict, write_trace,
};

/// What one seed of the sweep hands back: its verdict and its coverage.
struct Seen {
    /// The seed (PROPOSED D-135: the reordered seeds are printed).
    seed: u64,
    /// How much longer the run went on (`raft::Report::went_on`).
    // D-268
    went_on: Duration,
    /// Each attempt at a merge that the trace has, and when the last fault healed.
    // D-280
    attempts: Vec<merges::Attempted>,
    met: merges::Met,
    healed: Instant,
    /// The freezes without an end of which the bound on their end asks nothing, and why.
    // D-280
    left_out: Vec<((u64, u64, u64), merges::Lost)>,
    /// What the run's moves came to, and what their operators saw.
    // D-239
    moves: shard::moves::Figures,
    fates: Vec<shard::moves::Fate>,
    /// What the run reached of the harder situations of SHARD.md §12, and how the change stood for
    /// each split that was refused for one.
    reached: (Reached, Vec<Phase>),
    /// What the seed's drawn move is, if it drew one.
    kind: Option<shard::moves::Kind>,
    /// The first answer of a collected replica to a leader that had the node back (§8, Q26).
    delayed: Option<ananke_shard::invariants::DelayedAnswer>,
    /// Why the moves without an end have none.
    unended: Vec<shard::moves::Unended>,
    /// Whether a move passes only because a voter without a replica votes for nobody.
    let_go: bool,
    /// The new voters that check 13 had to judge, and by how many answers.
    // D-239
    new_voters: IncomingJudged,
    /// The ranges that the checks about time ask nothing of, with the reasons.
    excused: BTreeMap<u64, BTreeMap<u64, &'static str>>,
    verdict: Result<(), String>,
    // D-216
    judged: Judged,
    uniform: bool,
    drift_exceeded: bool,
    /// The most reads of a range that waited on one server at once, with the server and the range, and
    /// how many the run allows.
    // D-289
    reads: Option<(u64, u64, u64)>,
    reads_allowed: usize,
    splits: usize,
    splits_of_halves: usize,
    ranges_at_end: usize,
    driver: DriverStats,
    refusals: BTreeMap<Loss, usize>,
    refused: usize,
    dropped: Vec<DroppedTable>,
    no_range_ids: Vec<NoRangeId>,
    most_ids: usize,
    /// The meta convergence lags asked of the run, `None` a descriptor not named.
    meta_lags: Vec<Option<Duration>>,
    /// The descriptors #220's exception excused from that bound, each with its seed.
    meta_excused: Vec<(u64, shard::MetaLag)>,
    /// Those of them only D-142's reading excuses: a replica quarantined under D-130 counted as
    /// a voter that cannot vote, by the owner's ruling of 2026-11-15.
    meta_excused_by_the_quarantine: Vec<(u64, shard::MetaLag)>,
    /// Those of them only D-214's reading excuses: a voter whose split's apply made no replica of
    /// the right half beside a part of it, counted as one that cannot vote.
    meta_excused_beside_a_part: Vec<(u64, shard::MetaLag)>,
    /// Those of them only D-211's reading excuses: a voter whose split's apply made no replica of
    /// the right half, since its node had left it, counted as one that cannot vote.
    meta_excused_after_leaving: Vec<(u64, shard::MetaLag)>,
    /// The ranges that the majority rule calls live at the run's end and that nobody can lead, each
    /// with how many writes were called on its keys since the last heal (#220).
    // D-239
    nobody_leads: BTreeMap<u64, usize>,
    /// Whether every key the fixed map would ask is asked by the write bound.
    keys_asked: Result<(), String>,
    slowest_write: Option<Duration>,
    recovery_from_heal: Option<Duration>,
    recovery_from_call: Option<Duration>,
    /// The whole keyspace's first completion from the heal, where it is asked: the reading
    /// from the heal (D-113 §5).
    keyspace_from_heal: Option<Duration>,
    /// How long each asker D-092's assertion asks of took (D-113 §8).
    retries_asked: Vec<Duration>,
    /// Of those, each whose range's voters changed in its time, by the trace: how long it took, how
    /// much of that the change had, and how often it was refused for it.
    // D-237
    retries_beside_a_change: Vec<(Duration, Duration, usize)>,
    /// What each of those askers was answered: `done`, or the refusal it stopped on; whether its
    /// split had applied by then, and whether its key was outside its range by then
    /// (PROPOSED D-137).
    retries_answered: Vec<(&'static str, bool, bool)>,
    /// The holds of a core for an install (D-237).
    install_holds: Vec<raft::InstallHold>,
    // D-247: and for a deletion.
    deletion_holds: Vec<raft::DeletionHold>,
    /// The first install whose hold has no record where it began (D-237).
    install_unstarted: Option<String>,
    /// The askers refused `NoRangeId` that stopped with no answer, asked of or not (D-143).
    retries_unanswered: usize,
    /// Those of them that stopped before their window closed, in words: none, an asker refused
    /// asking until its window closes (D-143).
    retries_short: Vec<String>,
    /// Check 8's right-half clause under reading R tripped (PROPOSED D-141).
    right_half: bool,
    /// The restatements past a split the clause excused, by a voter that had not applied it
    /// and whose P an install had put there, or that had applied it beside a part of the right
    /// half (D-214) (`Excused`), and of those how many held no right half, where §8's reading
    /// fails and reading R passes (PROPOSED D-141).
    right_half_excused: (usize, usize),
    /// The installs check 8's fold read off a restatement, a crash having cut the switch
    /// before its read-back (PROPOSED D-141, review F5).
    crash_cut_installs: usize,
    /// The splits a node applied while it held their right half already, or a part of it
    /// (D-214).
    splits_beside_right: usize,
    /// The installed voters, measured and not asserted (PROPOSED D-141): how long each given
    /// its right half by its creation waited, how long each whose wait a restatement holding
    /// R ended had waited (round 3), how many were refused first, how long each still open
    /// at the run's end had waited, and the first late against the candidate bound
    /// `raft::RIGHT_HALF_ARRIVAL`, in words.
    installed_waits: Vec<Duration>,
    installed_restated: Vec<Duration>,
    installed_refused: usize,
    installed_open: Vec<Duration>,
    installed_late: Option<String>,
    partitions: usize,
    blocks: usize,
    crashes: usize,
    lease_reads: usize,
    placeholders: usize,
    /// What the workload's shapes reached on this seed (D-131).
    shapes: shard::Shapes,
    /// Which shapes this seed drew: a write burst, a read burst, the stale cache, the restart.
    drawn: [bool; 4],
    /// The holds an install let go with no replica restored (PROPOSED D-134).
    released: Released,
    /// The replicas the timer check asked no election of, since they may hold none (D-174).
    timer_skips: raft::TimerSkips,
    /// Whether this seed drew `Fault::MetaReorder` (PROPOSED D-135).
    reorder_drawn: bool,
    /// What each reorder arm that found a range came to (PROPOSED D-135).
    reorders: Vec<shard::MetaReorder>,
    /// What nodes with no replica of a range answered the clients (SHARD.md §3; D-195), a
    /// count of its own beside the replicas' refusals.
    unheld: raft::UnheldAnswers,
    /// The clients' counts of the run (D-195's among them).
    clients: raft::ClientStats,
    /// The operations that went back once to a server that had refused them the range with no
    /// replica, on a hint, read off the trace (D-195, K4).
    went_back: usize,
    /// The ranges that nodes left and came back to (D-211).
    returns: Returns,
    /// The jobs and the installs of a range that waited for each other (D-220).
    waits: SwitchWaits,
}

/// What PROPOSED D-134's record did on one run: the holds an install let go with no replica
/// restored (`RaftSnapshotReleased`), how many of those a switch that rebuilt no replica let go,
/// the rest being abandoned installs, and whether the timer check finds a different number of
/// gaps with D-134's arm (`TimerResets::ALL`) and without it (`WITHOUT_RELEASED_HOLD`). Printed,
/// not asserted: a count of a correct system's events is no property, and neither is the gap
/// count, since a gap inside a hold let go is rightly excused.
// PROPOSED(D-134): the record's rate, printed by the sweep that cites it.
struct Released {
    holds: usize,
    at_a_switch: usize,
    gaps_moved: bool,
}

/// A release is counted as a switch's where a `RaftSnapshot { taken: false }` of the same server
/// and range is decided at its decision: PROPOSED D-134's rule, as seed 16725's pin told them apart
/// until the Stage C integration made that pin an absence. Only a run with a release
/// replays the timer check twice: the arm acts on that record alone, so with none the two
/// replays are one.
// PROPOSED(D-134)
fn released_of(report: &shard::Report) -> Released {
    let records = report.records();
    let releases: Vec<(u64, u64, &TraceRecord)> = records
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftSnapshotReleased { server, range } => Some((server, range, record)),
            _ => None,
        })
        .collect();
    let at_a_switch = releases
        .iter()
        .filter(|&&(server, range, release)| {
            records.iter().any(|record| {
                matches!(record.event,
                    TraceEvent::RaftSnapshot { server: s, range: r, taken: false, .. }
                        if (s, r) == (server, range) && record.decided == release.decided)
            })
        })
        .count();
    let gaps_moved = !releases.is_empty()
        && report.checked.timer_gaps(raft::TimerResets::ALL).len()
            != report
                .checked
                .timer_gaps(raft::TimerResets::WITHOUT_RELEASED_HOLD)
                .len();
    Released {
        holds: releases.len(),
        at_a_switch,
        gaps_moved,
    }
}

/// Prints [`Released`] over a sweep, its runs in seed order.
// PROPOSED(D-134)
fn print_released<'a>(name: &str, runs: impl Iterator<Item = &'a Released>) {
    let (mut count, mut holds, mut at_a_switch, mut seeds) = (0_usize, 0, 0, 0);
    let mut moved = Vec::new();
    for (seed, run) in runs.enumerate() {
        count += 1;
        holds += run.holds;
        at_a_switch += run.at_a_switch;
        seeds += usize::from(run.holds > 0);
        if run.gaps_moved {
            moved.push(seed);
        }
    }
    println!(
        "shard: {name}: {holds} holds an install let go with no replica restored, on \
         {seeds}/{count} seeds (PROPOSED D-134), {} of them abandoned and {at_a_switch} at a \
         switch that rebuilt no replica; the timer check's gaps differ in number with D-134's arm \
         and without it on seeds {moved:?}",
        holds - at_a_switch,
    );
}

/// SHARD.md §8's write bound, as `raft::Report::liveness_by_final_range` asks it, keeps the
/// fixed map's keys (`raft::Report::liveness`, under the map that sends every key to its first
/// range): where the first range has a majority up, the range serving every key the clients wrote
/// after the heal has one too, so every key the old reading asks is still asked, under the same
/// constant. It is about which keys are asked and not about when a reading's clock starts; the
/// reading from the heal, kept beside the one from each range's first call, is what answers for
/// that (D-113 §5).
///
/// It rests on every range having the first one's voters, as every range had until the sweep moved
/// replicas. A range that moved, or was cut from one that did, can lack a majority where the first
/// range has one. So a key is compared where the range that serves it has the first range's voters
/// by both latest descriptors, and nothing else is let go.
// D-239: the last paragraph.
fn every_key_still_asked(report: &shard::Report) -> Result<(), String> {
    let checked = &report.checked;
    let live = checked.ranges_with_a_majority_up();
    if !live.contains(&ananke_sim::ranges::FIRST_RANGE) {
        return Ok(());
    }
    let spans = report.spans();
    let voters = |range: u64| -> Option<BTreeSet<u64>> {
        let span = spans.latest().get(&range)?;
        Some(span.voters.iter().copied().collect())
    };
    for key in checked.writes_after_heal_by_key().into_keys() {
        let serving = checked.final_range_of(&key);
        if !live.contains(&serving) && voters(serving) == voters(ananke_sim::ranges::FIRST_RANGE) {
            return Err(format!(
                "seed {}: the first range has a majority up and range {serving}, serving {:?} \
                 where the run stopped, does not: the final range's reading asks less than the \
                 fixed map's",
                report.seed,
                String::from_utf8_lossy(&key)
            ));
        }
    }
    Ok(())
}

fn seen_of(seed: u64) -> Seen {
    let report = shard::run(seed);
    // PROPOSED(D-141): check 8's right half's clause under reading R, asked of the correct
    // system beside the sweep's own checks.
    // D-195: and K3 and K4 read off the trace. From the first refusal from a node with no
    // replica its client counted, a write keeps its number and range, and sends nothing more
    // once such a refusal finds a send no such node refused; and no operation goes twice back
    // to a server that had refused it.
    // D-215: and no replica votes while a lease can count on its promise.
    let back = report.checked.sends_back_to_a_refuser();
    // D-239: and how many new voters check 13 had to judge.
    let checked = report.check_counting();
    let new_voters = checked.as_ref().copied().unwrap_or_default();
    let verdict = checked
        .and_then(|_| report.checked.right_half_held())
        .and_then(|()| report.checked.writes_keep_their_seq())
        .and_then(|()| back.as_ref().map(|_| ()).map_err(Clone::clone))
        .and_then(|()| {
            let run = &report.checked;
            lease::promises_kept(seed, &run.records, &run.schedule.drifts)
        });
    if verdict.is_err() {
        write_trace(&format!("shard-{seed}"), &report.jsonl());
    }
    let checked = &report.checked;
    let live = checked.ranges_with_a_majority_up();
    let (mut from_heal, mut from_call) = (None, None);
    if checked.uniform() {
        for (range, recovery) in checked.recoveries_by_final_range() {
            if !live.contains(&range) {
                continue;
            }
            if let Some(completed) = recovery.first_completed {
                let heal = completed.duration_since(checked.last_heal);
                let call = completed.duration_since(recovery.first_call.max(checked.last_heal));
                from_heal = from_heal.max(Some(heal));
                from_call = from_call.max(Some(call));
            }
        }
    }
    let slowest_write = checked
        .uniform()
        .then(|| {
            checked
                .writes_after_heal_by_key()
                .into_iter()
                .filter(|(key, _)| live.contains(&checked.final_range_of(key)))
                .filter_map(|(_, took)| took)
                .max()
        })
        .flatten();
    let keyspace_from_heal = (checked.uniform() && live.contains(&ananke_sim::ranges::FIRST_RANGE))
        .then(|| checked.time_to_write_after_heal())
        .flatten();
    let count =
        |want: fn(&TraceEvent) -> bool| report.records().iter().filter(|r| want(&r.event)).count();
    // PROPOSED(D-141)
    let folded = invariants::folded(report.records());
    let owners = folded.owners();
    let mut installed_waits = Vec::new();
    let mut installed_restated = Vec::new();
    let mut installed_refused = 0;
    let mut installed_open = Vec::new();
    for voter in owners.installed_voters() {
        match voter.ended {
            Some((at, invariants::WaitEnded::Created)) => {
                installed_waits.push(at.duration_since(voter.since));
            }
            Some((at, invariants::WaitEnded::Restated)) => {
                installed_restated.push(at.duration_since(voter.since));
            }
            Some((_, invariants::WaitEnded::Refused)) => installed_refused += 1,
            None => installed_open.push(report.checked.ended.duration_since(voter.since)),
        }
    }
    let installed_late = raft::right_half_late(
        owners.installed_voters(),
        report.checked.ended,
        raft::RIGHT_HALF_ARRIVAL,
    );
    Seen {
        went_on: checked.went_on,
        judged: invariants::judged(report.records()),
        uniform: checked.uniform(),
        drift_exceeded: report.schedule.drift_exceeded(),
        reads: checked.reads_outstanding_worst(),
        reads_allowed: report.schedule.reads_outstanding(),
        splits: report.splits(),
        splits_of_halves: report.splits_of_halves(),
        ranges_at_end: report.spans().user().count(),
        driver: report.driver.clone(),
        refusals: report.refusals_by_loss(),
        refused: report.refusals().len(),
        dropped: report.dropped_tables(),
        no_range_ids: report.no_range_ids(),
        most_ids: report.most_ids_from_one_block(),
        meta_lags: report
            .meta_lags_asked()
            .iter()
            .map(shard::MetaLag::lag)
            .collect(),
        meta_excused: report
            .meta_lags_excused()
            .into_iter()
            .map(|lag| (seed, lag))
            .collect(),
        meta_excused_by_the_quarantine: report
            .meta_lags_excused_by_the_quarantine()
            .into_iter()
            .map(|lag| (seed, lag))
            .collect(),
        meta_excused_beside_a_part: report
            .meta_lags_excused_beside_a_part()
            .into_iter()
            .map(|lag| (seed, lag))
            .collect(),
        meta_excused_after_leaving: report
            .meta_lags_excused_after_leaving()
            .into_iter()
            .map(|lag| (seed, lag))
            .collect(),
        nobody_leads: report.ranges_nobody_can_lead(),
        keys_asked: every_key_still_asked(&report),
        slowest_write,
        recovery_from_heal: from_heal,
        recovery_from_call: from_call,
        keyspace_from_heal,
        retries_asked: report
            .retries_asked()
            .iter()
            .map(|retried| retried.took(report.last_fault_healed))
            .collect(),
        retries_beside_a_change: report
            .retries_asked()
            .iter()
            .map(|retried| {
                let took = retried.took(report.last_fault_healed);
                let changing = report.split_fate(retried).changing;
                (took, changing, retried.changing.len())
            })
            .filter(|(_, changing, refused)| !changing.is_zero() || *refused > 0)
            .collect(),
        install_holds: report.checked.install_holds(),
        deletion_holds: raft::deletion_holds(&report.checked.records, &report.checked.run),
        install_unstarted: report.checked.install_holds_have_their_start().err(),
        retries_unanswered: report
            .driver
            .retried
            .iter()
            .filter(|retried| !retried.answered)
            .count(),
        retries_short: report
            .askers_short_of_their_window()
            .iter()
            .map(|retried| format!("seed {seed}: {retried:?}"))
            .collect(),
        retries_answered: report
            .retries_asked()
            .iter()
            .map(|retried| {
                let fate = report.split_fate(retried);
                let by_the_answer =
                    |at: Option<ananke_env::Instant>| at.is_some_and(|at| at <= retried.ended);
                let answer = match (retried.answered, retried.refusal) {
                    (false, _) => "no answer",
                    (true, None) => "done",
                    (true, Some(refusal)) => refusal.name(),
                };
                (
                    answer,
                    by_the_answer(fate.applied),
                    by_the_answer(fate.outside),
                )
            })
            .collect(),
        right_half: folded.verdict_of(Fold::RightHalf).is_err(),
        right_half_excused: (
            owners.excused().len(),
            owners.excused().iter().filter(|e| !e.held).count(),
        ),
        crash_cut_installs: owners.crash_cut_installs(),
        splits_beside_right: owners.splits_beside_their_right_half(),
        installed_waits,
        installed_restated,
        installed_refused,
        installed_open,
        installed_late,
        partitions: count(|e| matches!(e, TraceEvent::PartitionStarted { .. })),
        blocks: count(|e| matches!(e, TraceEvent::LinkBlocked { .. })),
        crashes: count(|e| matches!(e, TraceEvent::NodeCrashed { .. })),
        lease_reads: count(|e| matches!(e, TraceEvent::RaftRead { lease: true, .. })),
        placeholders: count(|e| matches!(e, TraceEvent::RangeReplicaCreated { .. })),
        released: released_of(&report),
        timer_skips: checked.timer_skips(),
        shapes: report.shapes(),
        drawn: [
            report
                .schedule
                .actions
                .iter()
                .any(|a| matches!(a.load, Load::WriteBurst { .. })),
            report
                .schedule
                .actions
                .iter()
                .any(|a| matches!(a.load, Load::ReadBurst { .. })),
            report
                .schedule
                .actions
                .iter()
                .any(|a| matches!(a.load, Load::StaleCache { .. })),
            report
                .schedule
                .faults
                .iter()
                .any(|f| matches!(f, shard::Fault::SplitFromRestarted { .. })),
        ],
        reorder_drawn: report
            .schedule
            .faults
            .iter()
            .any(|f| matches!(f, shard::Fault::MetaReorder { .. })),
        reorders: report.meta_reorders(),
        unheld: raft::unheld_answers_of(&checked.records),
        clients: checked.clients.clone(),
        went_back: back.unwrap_or_default(),
        returns: Returns::of(&checked.records),
        waits: SwitchWaits::of(&checked.records),
        moves: shard::moves::Figures::of(&checked.records),
        fates: report.driver.moves.clone(),
        reached: report.reached(),
        kind: report.schedule.moves.first().map(|drawn| drawn.kind),
        delayed: folded.readd_window().first_delayed(),
        unended: report.moves_without_an_end().unwrap_or_default(),
        let_go: verdict.is_ok() && report.moves_let_go() == Ok(true),
        new_voters,
        excused: checked.ranges_excused(),
        seed,
        attempts: merges::attempts_of(&checked.records),
        left_out: merges::left_out(checked),
        met: merges::Met::of(
            &checked.records,
            &merges::attempts_of(&checked.records),
            &report.driver,
        ),
        healed: report.last_fault_healed,
        verdict,
    }
}

/// Prints the seeds on which a move passes only because a voter that holds no replica of the range
/// votes for nobody ([`shard::Report::moves_let_go`], #220), and holds their number down. A fault
/// that leaves voters without the range would otherwise go unseen here. On the correct system it
/// was one seed of 0 to 9999, 3234. At that rate a thousand seeds have more than the three that they
/// may have about four times in a million, and ten thousand more than twelve far less often.
// D-239
fn few_moves_are_let_go(system: &str, seeds: usize, let_go: &[u64]) {
    let most = 2 + seeds / 1000;
    println!(
        "shard moves: {system}: on {} of {seeds} seeds a move is let go only because a voter without \
         a replica votes for nobody (#220), and {most} may have one; the seeds: {let_go:?}",
        let_go.len()
    );
    assert!(
        let_go.len() <= most,
        "{system}: a move is let go on {} of {seeds} seeds only because a voter without a replica \
         votes for nobody, and {most} may have one: {let_go:?}",
        let_go.len()
    );
}

/// Floors under what the drawn merges meet: a change of the schedule, or of the server, that keeps them from it is
/// red. Seeds 0 to 999 gave 282 completed merges, 72 seeds on which a range refused a split or a change, 134 with
/// a snapshot over a merge, 321 with a request again under its number, 21 with a split during an attempt and 20
/// with a move beside one. Each floor is half of that at the most. A leader's crash during an attempt came on
/// seven seeds, too few for a floor.
// D-280
fn merges_meet(seen: &[Seen], seeds: u64) {
    let attempts = seen.iter().flat_map(|s| &s.attempts);
    let merged = attempts
        .filter(|one| matches!(one.ended, Some((_, true))))
        .count();
    assert!(
        seeds < 20 || merged > 0,
        "no drawn merge was completed on {seeds} seeds"
    );
    let on = |met: fn(&merges::Met) -> usize| seen.iter().filter(|s| met(&s.met) > 0).count();
    let per_thousand = [
        ("completed merges", merged, 140),
        (
            "seeds with a split or a change refused",
            on(|met| met.refused),
            24,
        ),
        (
            "seeds with a snapshot over a merge",
            on(|met| met.snapshots),
            45,
        ),
        (
            "seeds with a request again under its number",
            on(|met| met.repeated),
            107,
        ),
        (
            "seeds with a split during an attempt",
            on(|met| met.splits),
            4,
        ),
        (
            "seeds with a move beside an attempt",
            on(|met| met.moves),
            4,
        ),
    ];
    let thousands = usize::try_from(seeds / 1000).expect("small");
    for (what, met, floor) in per_thousand {
        let floor = floor * thousands;
        assert!(
            met >= floor,
            "{what}: {met} over {seeds} seeds, and {floor} is the floor"
        );
    }
}

/// Prints of each seed that draws a merge what was drawn and how it ended, on the operator's word and in
/// the trace, and then how many came to what.
// D-280
fn print_merges(seen: &[Seen]) {
    let mut ends: BTreeMap<String, usize> = BTreeMap::new();
    let mut spans: Vec<Duration> = Vec::new();
    let (mut merged, mut given_up, mut open, mut late) = (0, 0, 0, 0);
    let mut drew = 0;
    let (mut frozen_past, mut wrote_past, mut wrote) = (Vec::new(), Vec::new(), Vec::new());
    for s in seen {
        let begun = s.attempts.len();
        for merge in &s.driver.merges {
            drew += 1;
            let kind = format!("{:?}", merge.last);
            let kind = kind.split('(').next().unwrap_or_default().to_owned();
            *ends.entry(kind).or_default() += 1;
            println!(
                "shard: merge: seed {}: at {:?}, last request by {:?}, {:?}: ranges {:?}, {} requests, {} of \
                 them again, refused {:?}, {:?} after {} attempts heard and {begun} in the trace{}",
                s.seed,
                merge.drawn.at,
                merge.drawn.last,
                merge.drawn.beside,
                merge.pair,
                merge.requests,
                merge.repeated,
                merge.refused,
                merge.last,
                merge.attempts.len(),
                if s.verdict.is_err() { "; RED" } else { "" },
            );
        }
        for asked in &s.driver.beside_merges {
            println!(
                "shard: beside: seed {}: {:?} to range {}: {}",
                s.seed, asked.drawn, asked.range, asked.answer
            );
        }
        for one in &s.attempts {
            let since = |to: Option<Instant>| to.map(|to| to.duration_since(one.at));
            match one.ended {
                Some((_, true)) => merged += 1,
                Some((_, false)) => given_up += 1,
                None => open += 1,
            }
            // A range that froze is let go by its unfreeze or its merge, and not by the end of the attempt.
            let over = if one.frozen.is_some() {
                one.free
            } else {
                one.ended.map(|(at, _)| at)
            };
            if one.frozen.is_some() && one.free.is_none() {
                let red = if s.verdict.is_err() {
                    ", in a red run"
                } else {
                    ""
                };
                let why = s.left_out.iter().find(|(name, _)| *name == one.name);
                println!(
                    "shard: attempt: seed {}: {:?} NEVER LET GO{red}, lost: {:?}",
                    s.seed,
                    one.name,
                    why.map(|(_, lost)| lost)
                );
            }
            spans.extend(since(over));
            // A run that a check stopped did not come to its last heal.
            late += usize::from(s.verdict.is_ok() && over.is_none_or(|over| over > s.healed));
            println!(
                "shard: attempt: seed {}: {:?} began {:?} before the last heal, frozen after {:?}, ended {:?} \
                 after {:?}, free after {:?}, a write heard of after {:?}",
                s.seed,
                one.name,
                s.healed.checked_duration_since(one.at),
                since(one.frozen),
                one.ended.map(|(_, merged)| merged),
                since(one.ended.map(|(at, _)| at)),
                since(one.free),
                since(one.written),
            );
            let past = |to: Option<Instant>| to.and_then(|to| to.checked_duration_since(s.healed));
            if s.verdict.is_ok() && one.frozen.is_some() && past(one.free).is_some() {
                frozen_past.push((past(one.free), s.seed));
                wrote_past.push((past(one.written), s.seed));
            }
            if let (Some(free), Some(written)) = (one.free, one.written) {
                wrote.push((written.duration_since(free), s.seed));
            }
        }
    }
    spans.sort_unstable();
    let met = |count: fn(&merges::Met) -> usize| {
        let counts = seen.iter().map(|s| count(&s.met)).filter(|n| *n > 0);
        let (seeds, all) = counts.fold((0, 0), |(seeds, all), n| (seeds + 1, all + n));
        format!("{all} on {seeds} seeds")
    };
    println!(
        "shard: merges met: splits that took effect {}, splits and changes refused {}, moves {}, a leader's \
         crash before the freeze {}, before the end {}, before the keys were free {}, snapshots over a merge \
         {}, requests again under their number {}",
        met(|met| met.splits),
        met(|met| met.refused),
        met(|met| met.moves),
        met(|met| met.crashes[0]),
        met(|met| met.crashes[1]),
        met(|met| met.crashes[2]),
        met(|met| met.snapshots),
        met(|met| met.repeated),
    );
    // D-280: no server refused these. An operator knows what it has begun, and has one move of a range open.
    let beside = |s: &&Seen| {
        let mut asked = s.driver.beside_merges.iter();
        asked.any(|asked| asked.answer == shard::moves::OWN_OPEN)
    };
    let drawn = |s: &&Seen| s.fates.iter().any(|fate| fate.own_open > 0);
    let on = |of: &dyn Fn(&&Seen) -> bool| -> Vec<u64> {
        seen.iter().filter(|s| of(s)).map(|s| s.seed).collect()
    };
    println!(
        "shard: moves that were not begun, since {}: beside a merge on the seeds {:?}, and drawn ones, which \
         looked again, on the seeds {:?}",
        shard::moves::OWN_OPEN,
        on(&beside),
        on(&drawn),
    );
    // Only the mover beside a merge can be in a drawn one's way: a move that has ended gives its range back.
    let own = on(&|s| drawn(s) && s.attempts.is_empty());
    assert!(
        own.is_empty(),
        "a drawn move was in its own way on the seeds {own:?}"
    );
    let left_out = |why: merges::Lost| -> Vec<u64> {
        let named = |s: &&Seen| s.left_out.iter().any(|(_, lost)| *lost == why);
        seen.iter().filter(named).map(|s| s.seed).collect()
    };
    println!(
        "shard: merges: freezes without an end that nobody could end, and that no bound asks for: with a \
         majority of the right range lost on the seeds {:?}, and with one of the left range lost while the \
         attempt was open on the seeds {:?}",
        left_out(merges::Lost::Right),
        left_out(merges::Lost::Left),
    );
    println!(
        "shard: merges and the last heal: {} freezes ended after it, the last {:?} after it (time, seed); a \
         write to a key that had been frozen then was heard of {:?} after it at the latest, and {:?} after \
         the freeze over all",
        frozen_past.len(),
        frozen_past.iter().max(),
        wrote_past.iter().max(),
        wrote.iter().max(),
    );
    println!(
        "shard: merges: {drew} of {} seeds asked for one: {ends:?}; {merged} attempts merged, {given_up} were \
         given up, {open} have no end, {late} were not over at the last heal; from the first entry to the end \
         of the freeze {:?} in the median, {:?} at most",
        seen.len(),
        spans.get(spans.len() / 2),
        spans.last(),
    );
}

/// Prints what the sweep's moves came to, a line for each seed that moved and then the totals, and
/// asks of a hundred seeds or more that they saw what a move brings about.
// D-239
fn print_moves(seen: &[Seen]) {
    let mut to_done: Vec<Duration> = Vec::new();
    let mut ends: BTreeMap<String, usize> = BTreeMap::new();
    let mut refusals: BTreeMap<&str, u64> = BTreeMap::new();
    let mut reasons: BTreeMap<String, usize> = BTreeMap::new();
    let mut unended: BTreeMap<shard::moves::Unended, usize> = BTreeMap::new();
    for s in seen {
        to_done.extend(&s.moves.to_done);
        for why in &s.unended {
            *unended.entry(*why).or_default() += 1;
        }
        for fate in &s.fates {
            *ends.entry(format!("{:?}", fate.last)).or_default() += 1;
            for (refusal, n) in &fate.refused {
                *refusals.entry(*refusal).or_default() += n;
            }
        }
        for why in s.excused.values() {
            let mut why: Vec<&str> = why.values().copied().collect();
            why.sort_unstable();
            *reasons.entry(why.join(" and ")).or_default() += 1;
        }
        if s.moves.begun > 0 {
            println!(
                "shard moves: seed {}: {:?}, ended {:?}, excused {:?}",
                s.seed,
                s.moves,
                s.fates.iter().map(|fate| &fate.last).collect::<Vec<_>>(),
                s.excused
            );
        }
    }
    to_done.sort_unstable();
    let at = |part: usize| to_done.get((to_done.len() * part / 100).min(to_done.len().max(1) - 1));
    let sum = |of: fn(&shard::moves::Figures) -> usize| -> usize {
        seen.iter().map(|s| of(&s.moves)).sum()
    };
    let (begun, done, abandoned, again): (usize, usize, usize, usize) = (
        sum(|m| m.begun),
        sum(|m| m.done),
        sum(|m| m.abandoned),
        sum(|m| m.again),
    );
    let (installed, split, collected): (usize, usize, usize) = (
        sum(|m| m.joiners_installed),
        sum(|m| m.joiners_split),
        sum(|m| m.collected),
    );
    println!(
        "shard moves: {begun} begun over {} seeds, {done} done, {abandoned} given up, {again} of \
         the {begun} begun again; from begun to done: median {:?}, 95 of 100 {:?}, longest {:?}; \
         the operators' ends {ends:?}, the refusals they met {refusals:?}",
        seen.len(),
        at(50),
        at(95),
        to_done.last()
    );
    println!(
        "shard moves: {installed} replicas of nodes 4 and 5 made by a snapshot and {split} by a \
         split, {collected} replicas removed; ranges without a majority up, by the reasons of \
         their voters: {reasons:?}"
    );
    // D-230 and D-180: a node that has no route to a server that asked it answers all the same.
    let back = |of: fn(&shard::moves::Figures) -> usize| -> (usize, Vec<u64>) {
        let on = seen.iter().filter(|s| of(&s.moves) > 0).map(|s| s.seed);
        (sum(of), on.collect())
    };
    let below = |of: &[u64]| [20, 100, 1000].map(|tier| of.iter().filter(|s| **s < tier).count());
    let (answers, answered_on) = back(|m| m.returned);
    let (rejections, rejected_on) = back(|m| m.refusals_returned);
    println!(
        "shard moves: sent back to where the request came from, for want of a route: {answers} \
         answers on {} seeds (D-230; below seeds 20, 100, 1000: {:?}) and {rejections} rejections \
         of placeholders on {} (D-180; {:?})",
        answered_on.len(),
        below(&answered_on),
        rejected_on.len(),
        below(&rejected_on),
    );
    print_nobody_leads(seen);
    println!(
        "shard moves: the drawn moves without an end when their run was over, by the reason: \
         {unended:?}"
    );
    let let_go: Vec<u64> = seen.iter().filter(|s| s.let_go).map(|s| s.seed).collect();
    few_moves_are_let_go("the correct system", seen.len(), &let_go);
    let mut new_voters = IncomingJudged::default();
    seen.iter().for_each(|s| new_voters += s.new_voters);
    println!("shard moves: {new_voters}");
    // Of seeds 0 to 999 a move was seen done on 753, was begun again on 218, gave nodes 4 or 5 a
    // right half on 286 and had a node remove its replica on 604. An answer went back for want of a
    // route on 86, 10 of them among the first hundred. The rarest of these is missing from a
    // hundred seeds about once in 8,000 times (D-061).
    if seen.len() >= 100 {
        let on = seen.iter().filter(|s| s.moves.done > 0).count();
        assert!(
            2 * on >= seen.len(),
            "a move was seen done on {on} of {} seeds, which is less than half",
            seen.len()
        );
        for (what, times) in [
            ("no move was begun again", again),
            ("neither node 4 nor node 5 made a right half", split),
            (
                "no node removed a replica that a move had left it",
                collected,
            ),
            (
                "no answer went back to where its request came from for want of a route (D-230)",
                answers,
            ),
            ("check 13 had no new voter to judge", new_voters.voters),
            (
                "check 13 was given no answer that had reached a leader (D-237)",
                new_voters.answers,
            ),
        ] {
            assert!(times > 0, "{what}");
        }
    }
}

/// Prints how many reads of a range waited on one server at once: the most of any run, and the run that
/// came nearest to what it allows ([`shard::Schedule::reads_outstanding`]). D-076 measured the clients'
/// number on a thousand seeds of each scenario, so a night shows here how much of it is left.
// D-289
fn print_reads(seen: &[Seen]) {
    let runs = || {
        seen.iter().filter_map(|s| {
            let (server, range, waited) = s.reads?;
            let waited = usize::try_from(waited).expect("small");
            Some((s.seed, server, range, waited, s.reads_allowed))
        })
    };
    let said = |run: Option<(u64, u64, u64, usize, usize)>| {
        run.map_or_else(String::new, |(seed, server, range, waited, allowed)| {
            format!("{waited} of {allowed} on seed {seed} (server {server}, range {range})")
        })
    };
    let most = runs().max_by_key(|run| run.3);
    let nearest = runs().min_by_key(|run| run.4.saturating_sub(run.3));
    println!(
        "shard: the reads of a range that waited on one server at once: at most {}; the nearest to \
         what its run allows: {}",
        said(most),
        said(nearest)
    );
}

/// Prints which of the harder situations of SHARD.md §12 the sweep reached, and on how many seeds.
fn print_reached(seen: &[Seen]) {
    for s in seen {
        let (reached, refused) = &s.reached;
        if !(reached.on_non_voters.is_empty()
            && reached.leaders_lost.is_empty()
            && reached.refused_under_joint.is_empty()
            && reached.readds.is_empty()
            && refused.is_empty())
        {
            println!(
                "shard reached: seed {}: applied by non-voters {:?}, leaders lost {:?}, refused \
                 under a joint configuration {:?}, given back {:?}, delayed {:?}, refused while {refused:?}",
                s.seed,
                reached.on_non_voters,
                reached.leaders_lost,
                reached.refused_under_joint,
                reached.readds,
                s.delayed
            );
        }
    }
    let count = |what: &str, of: &dyn Fn(&Seen) -> usize| {
        let on: Vec<u64> = seen.iter().filter(|s| of(s) > 0).map(|s| s.seed).collect();
        let below = [20, 100, 1000].map(|tier| on.iter().filter(|s| **s < tier).count());
        println!(
            "shard reached: {what}: {} on {} of {} seeds, below seeds 20, 100, 1000: {below:?}",
            seen.iter().map(of).sum::<usize>(),
            on.len(),
            seen.len()
        );
    };
    count("a split applied by a non-voter", &|s| {
        s.reached.0.on_non_voters.len()
    });
    count("a leader lost while its learner caught up", &|s| {
        s.reached.0.leaders_lost.len()
    });
    count("of those, the move begun again", &|s| {
        s.reached.0.leaders_lost.iter().filter(|l| l.again).count()
    });
    // What each harder move is drawn for, on how many of its seeds the run came to that, and the
    // part of them, one in so many, that has to be passed from a thousand seeds on.
    type Of<T> = fn(&Seen) -> T;
    let drawn: [(&str, Of<bool>, Of<usize>, usize); 3] = [
        (
            "a move just after its range split",
            |s| matches!(s.kind, Some(Kind::AfterSplit(_))),
            |s| s.reached.0.on_non_voters.len(),
            3,
        ),
        (
            "a move back to the node that the range left",
            |s| matches!(s.kind, Some(Kind::Back(_))),
            |s| s.reached.0.readds.len(),
            3,
        ),
        (
            "a crash of the leader that brings the new server up to date",
            |s| matches!(s.kind, Some(Kind::LeaderLost)),
            |s| s.reached.0.leaders_lost.len(),
            3,
        ),
    ];
    for (what, drew, came, one_in) in drawn {
        let drew: Vec<&Seen> = seen.iter().filter(|s| drew(s)).collect();
        let reached = drew.iter().filter(|s| came(s) > 0).count();
        println!(
            "shard reached: {what}: drawn on {} seeds, reached on {reached} of them",
            drew.len(),
        );
        // The plain move comes to each of the three on 37 to 62 of 1,000 seeds, and so does a seed
        // whose draw does nothing. A hundred seeds draw each too seldom to tell the two apart, so
        // they are asked for one alone. Of a thousand, 103 of 213 came to the first, 66 of 105 to
        // the second and 82 of 111 to the third. With no split asked for, no way back and another
        // node crashed it was 18, 8 and 1.
        assert!(
            seen.len() < 100 || reached > 0,
            "{what} came to nothing on each of the {} seeds that drew it",
            drew.len()
        );
        assert!(
            seen.len() < 1_000 || one_in * reached > drew.len(),
            "{what} came about on {reached} of the {} seeds that drew it, not on more than one in \
             {one_in}, as it does where the draw does its part",
            drew.len()
        );
    }
    let refused = |phase: Phase| -> usize {
        let of = |s: &Seen| s.reached.1.iter().filter(|p| **p == phase).count();
        seen.iter().map(of).sum()
    };
    // Q23: on 104 of 1,000 seeds with a plain move alone, so a hundred seeds miss it once in 58,000.
    assert!(
        seen.len() < 100 || refused(Phase::CatchingUp) > 0,
        "no split was refused while a new server caught up"
    );
    // The leader refuses a split while its range's voters change and appends no other, so no
    // replica finds a joint configuration in force where it applies one (D-146 section 3).
    for s in seen {
        assert!(
            s.reached.0.refused_under_joint.is_empty(),
            "seed {}: a split applied as nothing under a joint configuration: {:?}",
            s.seed,
            s.reached.0.refused_under_joint
        );
    }
    // No leader that took a node back has read an answer of the replica that the node had deleted,
    // on any of the first ten thousand seeds (D-253). The re-add window passes such an answer where
    // the leader does nothing wrong with it, so without this the first seed that has one would go by.
    for s in seen {
        assert!(
            s.delayed.is_none(),
            "seed {}: a leader read an answer of a replica that its node had deleted before the \
             range came back to it: {:?}. That is no fault by itself. It is the first run that has \
             one, so pin this seed, whether or not the re-add window fails on it (SHARD.md §8)",
            s.seed,
            s.delayed
        );
    }
    for phase in [Phase::CatchingUp, Phase::Joint, Phase::Left, Phase::Unknown] {
        count(&format!("a split refused, {phase:?}"), &|s| {
            s.reached.1.iter().filter(|p| **p == phase).count()
        });
    }
    count(
        "a split applied as nothing under a joint configuration",
        &|s| s.reached.0.refused_under_joint.len(),
    );
    count("a collected replica's node given the range again", &|s| {
        s.reached.0.readds.len()
    });
    count("a collected replica's answer after that", &|s| {
        usize::from(s.delayed.is_some())
    });
    for (what, of) in [
        (
            "a catch-up",
            (|r: &Reached| r.catch_ups.clone()) as fn(&Reached) -> Vec<Duration>,
        ),
        ("a joint configuration", |r| r.joints.clone()),
    ] {
        let mut all: Vec<Duration> = seen.iter().flat_map(|s| of(&s.reached.0)).collect();
        all.sort_unstable();
        let at = |part: usize| all.get(all.len() * part / 100);
        println!(
            "shard reached: {what} takes {:?} at the median, {:?} on 90 of 100, {} of them",
            at(50),
            at(90),
            all.len()
        );
    }
}

/// Prints the ranges that nobody can lead when their run is over, though the majority rule calls
/// them live: #220's wedge, which no check of a run names. A later repair of #220 is measured
/// against this figure, so it is printed and not asserted. D-251 left one range in ten thousand
/// seeds, and D-255 none. One that comes back is named even if no client met it, up to forty of
/// them.
// D-239, D-251, D-255
fn print_nobody_leads(seen: &[Seen]) {
    let ranges: usize = seen.iter().map(|s| s.nobody_leads.len()).sum();
    let on = seen.iter().filter(|s| !s.nobody_leads.is_empty()).count();
    let written: Vec<(u64, u64, usize)> = seen
        .iter()
        .filter(|s| s.uniform)
        .flat_map(|s| s.nobody_leads.iter().map(|(range, n)| (s.seed, *range, *n)))
        .filter(|(.., writes)| *writes > 0)
        .collect();
    let uniform: BTreeSet<u64> = written.iter().map(|(seed, ..)| *seed).collect();
    let others: Vec<(u64, u64, usize)> = seen
        .iter()
        .flat_map(|s| {
            s.nobody_leads
                .iter()
                .map(|(range, n)| (s.uniform, s.seed, *range, *n))
        })
        .filter(|(uniform, .., writes)| !uniform || *writes == 0)
        .map(|(_, seed, range, writes)| (seed, range, writes))
        .take(40)
        .collect();
    println!(
        "shard moves: {ranges} ranges on {on} of {} seeds end with nobody who can lead them, though \
         the majority rule calls them live (#220); {} of them on {} uniform seeds had writes called \
         on their keys after the heal, as (seed, range, writes): {written:?}; the others: {others:?}",
        seen.len(),
        written.len(),
        uniform.len(),
    );
}

/// The correct system, under every check, at every tier. Seeds 3870 and 5303, the two the nightly
/// failed on with a committed entry lost (#175), pass since a right half made on a quarantined
/// parent takes the quarantine (D-130), and are pinned below on that mechanism.
/// Seeds 2272 and 7949, a right half with no possible majority, pass under the owner's ruling
/// of 2026-11-09, which excuses exactly that shape from the meta convergence bound and from
/// nothing else, and which this prints (#220; D-113 §6, §11). Seed 1137, that shape
/// with a replica quarantined under D-130 in a placeholder's place, passes under the owner's
/// ruling of 2026-11-15, which counts that replica as a voter that cannot vote in the exception
/// alone, and this prints what that reading added (D-142).
#[test]
fn every_seed_passes_on_the_correct_sharded_sweep() {
    let seen = sweep(seeds(), seen_of);
    // The assertion at the end names the first red seed alone.
    for s in &seen {
        if let Err(why) = &s.verdict {
            println!("shard: red: {why}");
        }
    }
    // D-268. D-280: a run with a freeze after the last heal counts apart, whatever its clocks.
    let went_on = seen.iter().filter(|s| !s.went_on.is_zero());
    let (froze, slow): (Vec<&Seen>, Vec<&Seen>) =
        went_on.partition(|s| s.attempts.iter().any(|one| one.outlasts(s.healed)));
    for (why, runs) in [(GoesOnFor::ASlowClock, slow), (GoesOnFor::AFreeze, froze)] {
        let went_on = runs.iter().map(|s| (s.seed, s.went_on)).collect();
        few_went_on("shard", seeds(), why, &went_on);
    }
    print_merges(&seen);
    merges_meet(&seen, seeds());
    print_moves(&seen);
    print_reached(&seen);
    print_reads(&seen);
    let count = seen.len();
    let splits: usize = seen.iter().map(|s| s.splits).sum();
    let halves: usize = seen.iter().map(|s| s.splits_of_halves).sum();
    let unsplit = seen.iter().filter(|s| s.splits == 0).count();
    let most_ranges = seen.iter().map(|s| s.ranges_at_end).max().unwrap_or(0);
    let asked: u64 = seen.iter().map(|s| s.driver.splits_asked).sum();
    let done: u64 = seen.iter().map(|s| s.driver.splits_done).sum();
    let skipped: u64 = seen.iter().map(|s| s.driver.splits_skipped).sum();
    let unanswered: u64 = seen.iter().map(|s| s.driver.splits_unanswered).sum();
    let transfers: u64 = seen.iter().map(|s| s.driver.transfers_asked).sum();
    let transferred: u64 = seen.iter().map(|s| s.driver.transfers_done).sum();
    let mut refused: BTreeMap<&str, u64> = BTreeMap::new();
    for s in &seen {
        for (reason, n) in &s.driver.refused {
            *refused.entry(reason).or_default() += n;
        }
    }
    println!(
        "shard: {count} seeds, {} uniform, {} past the lease's drift bound; {splits} splits took \
         effect, {halves} of them of a range a split made, on all but {unsplit} seeds; at most \
         {most_ranges} user ranges at a run's end; the driver asked {asked} splits, {done} done, \
         refused {refused:?}, {unanswered} unanswered, {skipped} with no span to split; \
         {transferred}/{transfers} transfers done",
        seen.iter().filter(|s| s.uniform).count(),
        seen.iter().filter(|s| s.drift_exceeded).count(),
    );
    println!(
        "shard: {} partitions, {} one-way blocks, {} crashes, {} lease reads, {} of them on seeds \
         past the drift bound, {} placeholders made",
        seen.iter().map(|s| s.partitions).sum::<usize>(),
        seen.iter().map(|s| s.blocks).sum::<usize>(),
        seen.iter().map(|s| s.crashes).sum::<usize>(),
        seen.iter().map(|s| s.lease_reads).sum::<usize>(),
        seen.iter()
            .filter(|s| s.drift_exceeded)
            .map(|s| s.lease_reads)
            .sum::<usize>(),
        seen.iter().map(|s| s.placeholders).sum::<usize>(),
    );
    // D-216: how often the checks that can have nothing to judge had something.
    let mut judged = Judged::default();
    for s in &seen {
        judged += s.judged;
    }
    println!("shard: {judged}");
    // D-251: a leader counts no answer that says more than its own log holds.
    assert_eq!(
        judged.beyond, 0,
        "an answer said more than its leader's log holds"
    );
    // D-195: printed at every tier, not asserted.
    let mut unheld = raft::UnheldAnswers::default();
    let mut clients = raft::ClientStats::default();
    for s in &seen {
        unheld.add(s.unheld);
        clients.add(&s.clients);
    }
    println!(
        "shard: nodes with no replica of the range answered {} client requests, {} carrying \
         nothing, {} carrying other ranges, {} while creating the range, on {} seeds; the \
         clients met {} such refusals, completed {} operations after one, sent {} times to a \
         refuser after its refusal, once each by the trace on {} operations, left {} replies \
         uncounted, and held {} writes to a wait, {} of which lasted to the deadline and {} of \
         which an outcome ended (D-195)",
        unheld.total(),
        unheld.empty,
        unheld.carrying,
        unheld.creating,
        seen.iter().filter(|s| s.unheld.total() > 0).count(),
        clients.unheld_refused,
        clients.completed_after_unheld,
        clients.resent_to_refuser,
        seen.iter().map(|s| s.went_back).sum::<usize>(),
        clients.unattributed,
        clients.waited_out + clients.returned_waiting,
        clients.waited_out,
        clients.returned_waiting,
    );
    let mut returns = Returns::default();
    seen.iter().for_each(|s| returns.add(s.returns));
    println!("shard: {returns} (D-211)");
    let mut waits = SwitchWaits::default();
    seen.iter().for_each(|s| waits.add(s.waits));
    println!("shard: {waits} (D-220)");

    // #45: the refusals by the loss that made them, and what a dropped table touches.
    let mut losses: BTreeMap<Loss, usize> = BTreeMap::new();
    for s in &seen {
        for (loss, n) in &s.refusals {
            *losses.entry(*loss).or_default() += n;
        }
    }
    let refusal_seeds = seen.iter().filter(|s| s.refused > 0).count();
    let refusals: usize = seen.iter().map(|s| s.refused).sum();
    let dropped: Vec<&DroppedTable> = seen.iter().flat_map(|s| &s.dropped).collect();
    let whole = dropped.iter().filter(|t| t.touched == t.held).count();
    let mut by_touched: BTreeMap<usize, usize> = BTreeMap::new();
    for table in &dropped {
        *by_touched.entry(table.touched).or_default() += 1;
    }
    println!(
        "shard: {refusals} store refusals on {refusal_seeds}/{count} seeds, by the loss that \
         made them (#45): {losses:?}; {} dropped tables, {whole} of them touching every replica \
         on their node; by replicas touched {by_touched:?}",
        dropped.len()
    );

    // D-092: how often a split finds an empty block, and what emptied it.
    let empties: Vec<&NoRangeId> = seen.iter().flat_map(|s| &s.no_range_ids).collect();
    let empty_seeds = seen.iter().filter(|s| !s.no_range_ids.is_empty()).count();
    let new_run = empties.iter().filter(|e| !e.leased_since_restart).count();
    let within = empties.iter().filter(|e| e.leased_within).count();
    let most_taken = empties.iter().map(|e| e.taken).max().unwrap_or(0);
    let most_ids = seen.iter().map(|s| s.most_ids).max().unwrap_or(0);
    println!(
        "shard: `NoRangeId` {} times on {empty_seeds}/{count} seeds at a block of {} and a \
         threshold of {} (PROPOSED D-092): {new_run} on a node with no block granted since its \
         restart, {within} with a grant within a minimum election timeout, at most {most_taken} \
         ids taken from the block in force; the most ids any one block gave splits was {most_ids}",
        empties.len(),
        ananke_sim::ranges::ID_BLOCK,
        ananke_sim::ranges::REFILL_AT,
    );

    // The bounds' margins.
    let asked_lags: Vec<&Option<Duration>> = seen.iter().flat_map(|s| &s.meta_lags).collect();
    let unnamed = asked_lags.iter().filter(|lag| lag.is_none()).count();
    let mut lags: Vec<Duration> = asked_lags.iter().filter_map(|lag| **lag).collect();
    lags.sort_unstable();
    println!(
        "shard: meta convergence (SHARD.md §8) asked of {} descriptors: {unnamed} never named, \
         median {:?}, p99 {:?}, worst {:?}, against the bound of {:?}",
        asked_lags.len(),
        lags.get(lags.len() / 2),
        lags.get(lags.len() * 99 / 100),
        lags.last(),
        shard::meta_convergence_bound(),
    );
    let excused: Vec<&(u64, shard::MetaLag)> = seen.iter().flat_map(|s| &s.meta_excused).collect();
    println!(
        "shard: meta convergence excused {} descriptors, a right half with no possible majority \
         (#220; PROPOSED D-113 §6), {} of them never named; as (seed, range, generation): {:?}",
        excused.len(),
        excused
            .iter()
            .filter(|(_, lag)| lag.named.is_none())
            .count(),
        excused
            .iter()
            .map(|(seed, lag)| (*seed, lag.range, lag.generation))
            .collect::<Vec<_>>(),
    );
    // D-142: what the owner's ruling of 2026-11-15 added to the exception.
    let by_the_quarantine: Vec<&(u64, shard::MetaLag)> = seen
        .iter()
        .flat_map(|s| &s.meta_excused_by_the_quarantine)
        .collect();
    println!(
        "shard: of those, {} descriptors on {} seeds excused only because a voter's replica \
         quarantined under D-130 counts as one that cannot vote (D-142), {} of them never named; \
         as (seed, range, generation): {:?}",
        by_the_quarantine.len(),
        by_the_quarantine
            .iter()
            .map(|(seed, _)| *seed)
            .collect::<BTreeSet<_>>()
            .len(),
        by_the_quarantine
            .iter()
            .filter(|(_, lag)| lag.named.is_none())
            .count(),
        by_the_quarantine
            .iter()
            .map(|(seed, lag)| (*seed, lag.range, lag.generation))
            .collect::<Vec<_>>(),
    );
    // D-214: and what a voter beside a part of the range adds to it.
    println!(
        "shard: of those, excused only because a voter whose split's apply made no replica beside \
         a part of the range counts as one that cannot vote (D-214), as (seed, range, \
         generation): {:?}",
        seen.iter()
            .flat_map(|s| &s.meta_excused_beside_a_part)
            .map(|(seed, lag)| (*seed, lag.range, lag.generation))
            .collect::<Vec<_>>(),
    );
    // D-211: and what a voter whose node had left the range adds to it.
    println!(
        "shard: of those, excused only because a voter whose split's apply made no replica on a node \
         that had left the range counts as one that cannot vote (D-211), as (seed, range, \
         generation): {:?}",
        seen.iter()
            .flat_map(|s| &s.meta_excused_after_leaving)
            .map(|(seed, lag)| (*seed, lag.range, lag.generation))
            .collect::<Vec<_>>(),
    );
    println!(
        "shard: the write bound of {:?}: slowest post-heal write {:?}; a range's first completion \
         from the heal at worst {:?}, from its own first call at worst {:?}; the keyspace's first \
         completion from the heal, asserted, asked of {} seeds, at worst {:?}",
        raft::election_max() * raft::LIVENESS_TIMEOUTS,
        seen.iter().filter_map(|s| s.slowest_write).max(),
        seen.iter().filter_map(|s| s.recovery_from_heal).max(),
        seen.iter().filter_map(|s| s.recovery_from_call).max(),
        seen.iter()
            .filter(|s| s.keyspace_from_heal.is_some())
            .count(),
        seen.iter().filter_map(|s| s.keyspace_from_heal).max(),
    );
    let retries: Vec<Duration> = seen
        .iter()
        .flat_map(|s| s.retries_asked.iter().copied())
        .collect();
    let mut answered: BTreeMap<(&str, bool, bool), usize> = BTreeMap::new();
    for answer in seen.iter().flat_map(|s| &s.retries_answered) {
        *answered.entry(*answer).or_default() += 1;
    }
    println!(
        "shard: D-092's asker: {} askers refused `NoRangeId`, {} of them still asking at the last \
         fault's heal on a uniform seed with their ranges live; the slowest of those took {:?}; \
         their answers, with whether the split had applied by then and whether its key was outside \
         its range by then (PROPOSED D-137): {answered:?}; {} of the askers refused stopped with \
         no answer, each at its window's close (D-143)",
        seen.iter().map(|s| s.driver.retried.len()).sum::<usize>(),
        retries.len(),
        retries.iter().max(),
        seen.iter().map(|s| s.retries_unanswered).sum::<usize>(),
    );
    // D-237: how long the nodes hold a core for an install, against the timer check's own bound.
    let holds: Vec<(raft::InstallHold, u64)> = (0u64..)
        .zip(&seen)
        .flat_map(|(seed, s)| s.install_holds.iter().map(move |hold| (*hold, seed)))
        .collect();
    println!("{}", raft::holds_of_a_sweep("shard", &holds));
    let holds: Vec<(raft::DeletionHold, u64)> = (0u64..)
        .zip(&seen)
        .flat_map(|(seed, s)| s.deletion_holds.iter().map(move |hold| (*hold, seed)))
        .collect();
    println!("{}", raft::deletions_of_a_sweep("shard", &holds));
    let unstarted: Vec<&String> = seen
        .iter()
        .filter_map(|s| s.install_unstarted.as_ref())
        .collect();
    assert!(unstarted.is_empty(), "{unstarted:?}");
    // D-237: a change of the range's voters refuses a retry and ends by itself.
    let changing: Vec<usize> = seen
        .iter()
        .flat_map(|s| &s.driver.retried)
        .map(|retried| retried.changing.len())
        .filter(|refusals| *refusals > 0)
        .collect();
    println!(
        "shard: D-092's asker: {} retries of {} askers were refused `configuration-changing` and \
         asked again, at most {} of one asker",
        changing.iter().sum::<usize>(),
        changing.len(),
        changing.iter().max().unwrap_or(&0),
    );
    // D-237: the change's time is let go, and this says on which seeds that was needed.
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let beside: Vec<(u64, Duration, Duration, usize)> = (0u64..)
        .zip(&seen)
        .flat_map(|(seed, s)| {
            let of = s.retries_beside_a_change.iter();
            of.map(move |&(took, changing, refused)| (seed, took, changing, refused))
        })
        .collect();
    let needed: Vec<_> = beside
        .iter()
        .filter(|(_, took, ..)| *took > bound)
        .collect();
    println!(
        "shard: D-092's asker: {} askers that the check asks of had a change of their range's voters \
         under way after the heal, for {:?} at most; {} of them pass only since that time is let go; \
         the longest without it took {:?} of {bound:?}; each as (seed, took, the change's part, \
         refusals): {beside:?}; needed: {needed:?}",
        beside.len(),
        beside.iter().map(|(_, _, changing, _)| *changing).max(),
        needed.len(),
        beside
            .iter()
            .map(|(_, took, changing, _)| took.saturating_sub(*changing))
            .max(),
    );
    let asking: Vec<u64> = (0u64..)
        .zip(&seen)
        .filter(|(_, s)| s.driver.outstanding > 0)
        .map(|(seed, _)| seed)
        .collect();
    assert!(asking.is_empty(), "over before an admin was: {asking:?}");
    // D-143: an asker refused asks until its window closes, unless an answer ends it first.
    let short: Vec<&String> = seen.iter().flat_map(|s| &s.retries_short).collect();
    assert!(
        short.is_empty(),
        "askers refused `NoRangeId` stopped with no answer before their window closed: {short:?}"
    );
    // PROPOSED(D-141): check 8's right-half clause under the owner's reading R of D-107,
    // asserted by every seed's verdict above; printed with what reading R excused —
    // restatements by a voter that had not applied the split, or had applied it beside a
    // part of R (D-214), where the two readings differ, and of them those without R, where
    // §8's reading fails and reading R passes — each with how many of its seeds fall in the
    // gate's twenty, CI's hundred and the premerge's thousand, and with the installs read
    // off a restatement. The installed voters' waits are printed against the candidate bound
    // `raft::RIGHT_HALF_ARRIVAL` and **not asserted**: the correct system fails it on right
    // halves that elect no leader after the install (#220), and it waits on the owner.
    let excused_seeds: Vec<u64> = (0u64..)
        .zip(&seen)
        .filter(|(_, s)| s.right_half_excused.0 > 0)
        .map(|(seed, _)| seed)
        .collect();
    let unheld_seeds: Vec<u64> = (0u64..)
        .zip(&seen)
        .filter(|(_, s)| s.right_half_excused.1 > 0)
        .map(|(seed, _)| seed)
        .collect();
    let below = |of: &[u64]| [20, 100, 1000].map(|tier| of.iter().filter(|s| **s < tier).count());
    let mut waits: Vec<Duration> = seen
        .iter()
        .flat_map(|s| s.installed_waits.iter().copied())
        .collect();
    waits.sort_unstable();
    let restated: Vec<Duration> = seen
        .iter()
        .flat_map(|s| s.installed_restated.iter().copied())
        .collect();
    let open: Vec<Duration> = seen
        .iter()
        .flat_map(|s| s.installed_open.iter().copied())
        .collect();
    let late: Vec<(u64, &str)> = seen
        .iter()
        .zip(0u64..)
        .filter_map(|(s, seed)| s.installed_late.as_deref().map(|late| (seed, late)))
        .collect();
    println!(
        "shard: check 8's right-half clause under reading R (PROPOSED D-141), asserted, trips on \
         {}/{count} seeds; it excused {} restatements past a split by a voter that had not \
         applied it, on {}/{count} seeds (below seeds 20, 100, 1000: {:?}), {} of them without \
         the right half, on {}/{count} seeds (below 20, 100, 1000: {:?}); installs read off a \
         restatement, their switch cut by a crash: {} on {}/{count} seeds",
        seen.iter().filter(|s| s.right_half).count(),
        seen.iter().map(|s| s.right_half_excused.0).sum::<usize>(),
        excused_seeds.len(),
        below(&excused_seeds),
        seen.iter().map(|s| s.right_half_excused.1).sum::<usize>(),
        unheld_seeds.len(),
        below(&unheld_seeds),
        seen.iter().map(|s| s.crash_cut_installs).sum::<usize>(),
        seen.iter().filter(|s| s.crash_cut_installs > 0).count(),
    );
    // D-214. Printed and not asserted, as in the node sweep and for its reason.
    println!(
        "shard: splits that found their right half, or a part of it, on their node already \
         (D-214): {} on {}/{count} seeds",
        seen.iter().map(|s| s.splits_beside_right).sum::<usize>(),
        seen.iter().filter(|s| s.splits_beside_right > 0).count(),
    );
    println!(
        "shard: installed voters (PROPOSED D-141), measured and not asserted: {} on {} seeds, {} \
         given their right half by its creation, median {:?}, p99 {:?}, worst {:?}; {} at a \
         restatement holding it, the longest {:?}; {} refused first; {} still waiting at the \
         run's end, counting each whose right half moved off before it held it, the longest \
         {:?}; late against the candidate bound of {:?} on {}/{count} seeds {:?}, first: {}",
        waits.len()
            + restated.len()
            + open.len()
            + seen.iter().map(|s| s.installed_refused).sum::<usize>(),
        seen.iter()
            .filter(|s| {
                !s.installed_waits.is_empty()
                    || !s.installed_restated.is_empty()
                    || !s.installed_open.is_empty()
                    || s.installed_refused > 0
            })
            .count(),
        waits.len(),
        waits.get(waits.len() / 2),
        waits.get(waits.len() * 99 / 100),
        waits.last(),
        restated.len(),
        restated.iter().max(),
        seen.iter().map(|s| s.installed_refused).sum::<usize>(),
        open.len(),
        open.iter().max(),
        raft::RIGHT_HALF_ARRIVAL,
        late.len(),
        late.iter().map(|(seed, _)| *seed).collect::<Vec<_>>(),
        late.first().map_or("none", |(_, words)| words),
    );
    // PROPOSED(D-134): how often an install lets a hold go with no replica restored.
    print_released("the correct node", seen.iter().map(|s| &s.released));
    // D-174: how many replicas the timer check asked no election of, and why. A sweep that
    // moves no range and collects no replica has none of either. Printed, not asserted: a
    // count of a correct system's events is no property.
    let non_voters = |s: &Seen| s.timer_skips.non_voters.len();
    let removed = |s: &Seen| s.timer_skips.removed.len();
    println!(
        "shard: the timer check, asked on {} uniform seeds, skipped {} replicas as non-voters of \
         their own configuration in force, on {} seeds, and {} as removed, on {} seeds (D-174)",
        seen.iter().filter(|s| s.uniform).count(),
        seen.iter().map(non_voters).sum::<usize>(),
        seen.iter().filter(|s| non_voters(s) > 0).count(),
        seen.iter().map(removed).sum::<usize>(),
        seen.iter().filter(|s| removed(s) > 0).count(),
    );

    // D-131: each shape, seeds that drew it and seeds that reached its window, each
    // reached well above D-061's 5 % over the seeds that draw it.
    let drawn = |i: usize| seen.iter().filter(|s| s.drawn[i]).count();
    let reached =
        |of: fn(&shard::Shapes) -> usize| seen.iter().filter(|s| of(&s.shapes) > 0).count();
    let reached_writes = reached(|s| s.writes_refused_at_apply);
    let reached_gets = reached(|s| s.gets_refused_at_serving);
    let reached_stale = reached(|s| s.stale_reads_refused);
    let reached_restart = reached(|s| s.splits_from_a_restarted_node);
    let reached_load = reached(|s| s.clients_mismatched_by_a_split);
    println!(
        "shard: the workload's shapes over {count} seeds, drew it -> reached its window: a split \
         under a right-half write burst {} -> {reached_writes}; under right-half gets {} -> \
         {reached_gets}; while a client's cache names the parent {} -> {reached_stale}; a \
         restart, then a split from that node {} -> {reached_restart}; any split with load -> \
         {reached_load} (a sweep client answered `RangeMismatch` by a range that had split); no \
         shape drawn on {}",
        drawn(0),
        drawn(1),
        drawn(2),
        drawn(3),
        seen.iter().filter(|s| !s.drawn.iter().any(|d| *d)).count(),
    );

    // PROPOSED(D-135): `Fault::MetaReorder`, by seeds: drew it, fired (found a range to split
    // twice led off meta's leader's node), handed the left half on (the first split landed), asked
    // the second split, meta applied the second's update, and meta applied an update of the first
    // after it. The hold, measured: how long after the block meta applied the second's update.
    let with = |of: fn(&shard::MetaReorder) -> bool| {
        seen.iter().filter(|s| s.reorders.iter().any(of)).count()
    };
    let reorder_drawn = seen.iter().filter(|s| s.reorder_drawn).count();
    let reorder_fired = seen.iter().filter(|s| !s.reorders.is_empty()).count();
    let handed = with(|r| r.arm.transferred);
    let second_asked = with(|r| r.arm.second_cut.is_some());
    let second_applied = with(|r| r.second_applied.is_some());
    let reordered = with(|r| r.reordered);
    let mut second: Vec<Duration> = seen
        .iter()
        .flat_map(|s| s.reorders.iter().filter_map(|r| r.second_applied))
        .collect();
    second.sort_unstable();
    let within = second
        .iter()
        .filter(|took| **took <= shard::META_REORDER_HOLD)
        .count();
    println!(
        "shard: `Fault::MetaReorder` over {count} seeds: drew it {reorder_drawn} -> fired \
         {reorder_fired} -> the left half handed on {handed} -> the second split asked \
         {second_asked} -> meta applied the second split's update {second_applied} -> and an \
         update of the first split after it on {reordered} seeds"
    );
    // PROPOSED(D-135): the seeds themselves, as SHARD.md §12's exit has them, beside §10's count
    // (#240's review).
    println!(
        "shard: `Fault::MetaReorder`: meta applied the second split's update before the first's on \
         seeds {:?}",
        seen.iter()
            .filter(|s| s.reorders.iter().any(|r| r.reordered))
            .map(|s| s.seed)
            .collect::<Vec<_>>(),
    );
    println!(
        "shard: `Fault::MetaReorder`'s hold of {:?}: meta applied the second split's update {} \
         times, {within} of them within the hold, from the block at median {:?}, p75 {:?}, p90 \
         {:?}, p99 {:?}, worst {:?}",
        shard::META_REORDER_HOLD,
        second.len(),
        second.get(second.len() / 2),
        second.get(second.len() * 3 / 4),
        second.get(second.len() * 9 / 10),
        second.get(second.len() * 99 / 100),
        second.last(),
    );

    // The firings, each far above D-061's 5 % over the seeds that see them.
    assert!(splits > 0, "no split took effect");
    assert!(halves > 0, "no half split again");
    assert!(transferred > 0, "no leadership transfer was done");
    assert!(seen.iter().any(|s| s.partitions > 0), "no partition");
    assert!(seen.iter().any(|s| s.crashes > 0), "no crash");
    assert!(
        seen.iter().any(|s| s.drift_exceeded),
        "no seed drew clocks past the lease's bound: check 6 asks nothing here"
    );
    assert!(
        seen.iter().any(|s| s.lease_reads > 0),
        "no lease read was served: check 6 asks nothing here"
    );
    assert!(
        refusal_seeds > 0,
        "no refusal: the disk's rot reached nothing"
    );
    if seeds() >= 1000 {
        assert!(
            empty_seeds > 0,
            "no split found an empty block over the thousand (PROPOSED D-092; D-061)"
        );
    }
    // PROPOSED(D-141), review F2: reading R reached where it differs from §8's reading.
    // First, a voter installed past a split restarts before applying it, and its restatement
    // past the split is read as no apply of it: measured on the correct system on 4 of the
    // first 20 seeds, 13 of the first 100, 111 of the first 1 000 (11.1 %) and 1 248 of the
    // first 10 000 (12.5 %), so asserted from CI's hundred (D-061: well above 5 %; at the
    // first thousand's rate, which D-061 reads, twenty seeds see none about one time in 10
    // (0.889^20 = 0.095), a hundred about once in 130 000 (0.889^100 = 7.8e-6)).
    // Second, such a restatement without R, which §8's reading fails and reading R passes:
    // measured on 2 of the first 100, 16 of the first 1 000 (1.6 %) and 202 of the first
    // 10 000 (2.0 %), under 5 %, so asserted from the thousand (D-061; at 1.6 % a thousand
    // see none about once in 10^7). Without them the clause would be asserted where reading
    // R and §8's reading are one. The node sweep sees the first on 3 of its first 1 000
    // seeds, too few to assert at any tier. Those are D-141's own tree's figures; on the Stage
    // C integration's tree the first is 3, 21 and 182 of the first 20, 100 and 1 000 (18.2 %),
    // the second 1, 2 and 24 (2.4 %), and the node sweep's first is none of its first 1 000,
    // so each assertion keeps its tier with D-061's margin at least as wide.
    if seeds() >= 100 {
        assert!(
            !excused_seeds.is_empty(),
            "no restatement past a split by a voter that had not applied it was read past as \
             installed on any of {count} seeds: check 8's right half's clause was asserted where \
             reading R and §8's reading read every restatement alike (PROPOSED D-141)"
        );
    }
    if seeds() >= 1000 {
        assert!(
            !unheld_seeds.is_empty(),
            "no restatement past a split without its right half was excused as installed on any \
             of {count} seeds: check 8's right half's clause was asserted where reading R and \
             §8's reading give one verdict (PROPOSED D-141)"
        );
    }
    // D-131: the shapes, each asserted reached at every tier, each well above D-061's
    // 5 % of the seeds that draw it.
    assert!(
        reached_writes > 0,
        "no split's apply check refused a burst's write: the write burst's window was not reached"
    );
    assert!(
        reached_gets > 0,
        "no check at serving refused a burst's get: the read burst's window was not reached"
    );
    assert!(
        reached_stale > 0,
        "no stale reader was refused at receipt: the stale-cache shape's window was not reached"
    );
    assert!(
        reached_restart > 0,
        "no restarted node split a range: the restart arm's window was not reached"
    );
    assert!(
        reached_load > 0,
        "no client was answered `RangeMismatch` by a split range: no split had load"
    );
    // PROPOSED(D-135): `Fault::MetaReorder`'s firing, and the order it aims at, each at every
    // tier: fired on 482 and reordered on 293 of 1 000 seeds, well above D-061's 5 %. These two say
    // the arm ran and the order was reached, not that the hold made it: with the block taken out
    // the sweep's own drops and resends still reorder meta on 3 of 100 seeds, so both pass at CI's
    // hundred without it (#240's review), though on none of the gate's twenty, where the second
    // fails (#240's second review). The hold's effect is the variant's test's below the thousand,
    // and over it the share below's.
    assert!(
        reorder_fired > 0,
        "no reorder arm found a range to split twice led off the meta range's leader's node"
    );
    assert!(
        reordered > 0,
        "meta applied no update of a reorder arm's first split after its second's: the order \
         `MetaOverwritesByArrival` needs was not reached"
    );
    // PROPOSED(D-135): the hold's effect, over the thousand: of the seeds on which meta applied
    // the second split's update, those it then applied a first's update on, 293 of 383 at the
    // thousand and 2 924 of 3 790 at the ten thousand with the hold; with the block taken out, 3 of
    // 38 at the hundred (#240's review) and 19 of 396 at the thousand, where this fails (#240's
    // second review). Under the thousand the sample is too small for a share.
    if seeds() >= 1000 {
        assert!(
            reordered * 2 > second_applied,
            "meta applied a first split's update after the second's on {reordered} of the \
             {second_applied} seeds it applied the second's on, not more than half: the hold no \
             longer holds the first split's update from meta"
        );
    }

    let inclusion: Vec<Result<(), String>> = seen.iter().map(|s| s.keys_asked.clone()).collect();
    verdict(&inclusion).unwrap();
    let verdicts: Vec<Result<(), String>> = seen.into_iter().map(|s| s.verdict).collect();
    verdict(&verdicts).unwrap();
}

// --- The pair rule on this sweep (CONTRIBUTING.md; SHARD.md §10): the correct system above, and
// below the variants the sweep's own faults, driver and workload shapes (D-131) reach,
// each caught by the check that names it. `Fault::MetaReorder` is S12's (PROPOSED D-135).

/// A variant's run of one seed: what the verdict said, and what each of the range layer's
/// folds found on its own (D-106), since the verdict names only the first.
struct Under {
    outcome: VariantOutcome,
    tripped: BTreeSet<Fold>,
    /// Check 18's split clause's own verdict, where it tripped (PROPOSED D-137).
    lineage: Option<String>,
    /// Check 19's own verdict, in its words where it is in violation (PROPOSED D-140).
    tiling: Option<String>,
    splits: usize,
    /// The splits that took an id from a block of an earlier run of its holder.
    from_an_earlier_run: usize,
    /// The holds an install let go with no replica restored (PROPOSED D-134), measured only when
    /// [`under`] is asked to.
    released: Option<Released>,
    /// The askers refused `NoRangeId` that stopped with no answer (D-143).
    unanswered: usize,
    /// Those of them that stopped before their window closed: none, an asker refused asking until
    /// its window closes (D-143).
    short_of_window: usize,
}

/// `high_rate_share` of `sim/tests/node.rs`: a tenth of the tier, at least the gate's twenty.
fn share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

/// The first words of a violation, past its seed.
fn words_of(violation: &str) -> String {
    let rest = violation
        .split_once(": ")
        .map_or(violation, |(_, rest)| rest);
    rest.split(':').next().unwrap_or(rest).to_owned()
}

/// Runs `seeds` seeds under the three sets and prints the rate of every check that spoke. With
/// `released`, each run also measures PROPOSED D-134's record ([`released_of`]); only the sweep
/// that prints it asks, since on a run with a release the measure replays the timer check twice.
fn under(
    name: &str,
    seeds: u64,
    cores: Variants,
    node: NodeVariants,
    range: RangeVariants,
    released: bool,
) -> Vec<Under> {
    let found = sweep(seeds, |seed| {
        let report = shard::run_of(seed, cores, node, range);
        let folded = invariants::folded(report.records());
        Under {
            outcome: VariantOutcome::reported(report.check()),
            // D-224: with what waited until the run's end.
            tripped: folded
                .ends()
                .into_iter()
                .filter_map(|(fold, verdict)| verdict.is_err().then_some(fold))
                .collect(),
            lineage: folded.ended_of(Fold::SplitLineage).err(),
            tiling: folded.ended_of(Fold::Tiling).err(),
            splits: report.splits(),
            from_an_earlier_run: shard::splits_from_a_block_of_an_earlier_run_of(report.records()),
            released: released.then(|| released_of(&report)),
            unanswered: report
                .driver
                .retried
                .iter()
                .filter(|retried| !retried.answered)
                .count(),
            short_of_window: report.askers_short_of_their_window().len(),
        }
    });
    let mut by: BTreeMap<String, usize> = BTreeMap::new();
    for why in found.iter().filter_map(|u| u.outcome.violation()) {
        *by.entry(words_of(why)).or_default() += 1;
    }
    let mut folds: BTreeMap<Fold, usize> = BTreeMap::new();
    for fold in found.iter().flat_map(|u| &u.tripped) {
        *folds.entry(*fold).or_default() += 1;
    }
    println!(
        "shard: {name} failed {}/{seeds} seeds, by {by:?}; the folds on their own {folds:?}; a \
         split took effect on {}",
        found
            .iter()
            .filter(|u| u.outcome.violation().is_some())
            .count(),
        found.iter().filter(|u| u.splits > 0).count(),
    );
    found
}

fn range_variant(name: &str, seeds: u64, variant: RangeVariant) -> Vec<Under> {
    under(
        name,
        seeds,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::of(&[variant]),
        false,
    )
}

fn core_variant(name: &str, variant: Variant) -> Vec<Under> {
    under(
        name,
        share(),
        variant.into(),
        NodeVariants::correct(),
        RangeVariants::correct(),
        false,
    )
}

fn tripped(found: &[Under], fold: Fold) -> usize {
    found.iter().filter(|u| u.tripped.contains(&fold)).count()
}

fn said(found: &[Under], words: &str) -> usize {
    found
        .iter()
        .filter_map(|u| u.outcome.violation())
        .filter(|why| why.contains(words))
        .count()
}

/// §10's `ClientIgnoresMismatch` on any split with load: 99 of 100 seeds.
#[test]
fn a_client_that_ignores_a_mismatch_is_caught_by_check_17_on_the_sharded_sweep() {
    let found = range_variant(
        "ClientIgnoresMismatch",
        share(),
        RangeVariant::ClientIgnoresMismatch,
    );
    assert!(
        tripped(&found, Fold::ClientRefreshes) > 0,
        "no client's resend after a mismatch reached check 17"
    );
}

/// The pair of K3 on this sweep (SHARD.md §3; D-195): `ClientKeepsSeqPastPending`, K3 as first
/// ruled, under which a write goes on after a refusal from a node with no replica though an
/// earlier send of its number was answered by a replica, or by nobody.
/// `raft::writes_keep_their_seq`, which the correct sweep above asks of every seed, fails at the
/// first send after the write's sends should have ended. Its other clause cannot fail here, since
/// the variant keeps the number and the range, so the words are asserted of every failure. A write
/// taking effect twice is T6's, in `sim/tests/split.rs`: the check sees the client without a late
/// copy.
///
/// The correct client holds several writes a seed to a wait here, so the catch is common: 16 of the
/// gate's twenty seeds, and 78 of the hundred that the premerge tier runs. It is asserted above
/// zero at every tier (D-061).
// D-195
#[test]
fn a_client_that_keeps_its_number_past_a_pending_send_is_caught_by_the_k3_check_on_the_sharded_sweep()
 {
    let run = share();
    let found = sweep(run, |seed| {
        shard::run_of(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::ClientKeepsSeqPastPending]),
        )
        .checked
        .writes_keep_their_seq()
        .err()
    });
    let caught: Vec<&String> = found.iter().flatten().collect();
    println!(
        "shard: ClientKeepsSeqPastPending: the K3 check on {}/{run} seeds (D-195), first {:?}",
        caught.len(),
        caught.first()
    );
    assert!(
        caught.iter().all(|why| why.contains("sends nothing more")),
        "a write under ClientKeepsSeqPastPending keeps its number and its range, so only a send \
         after its sends ended can fail the K3 check: {caught:?}"
    );
    assert!(
        !caught.is_empty(),
        "no write under ClientKeepsSeqPastPending was sent on past a pending send over {run} \
         seeds, so the K3 check saw nothing of the client"
    );
}

/// §10's `ChangeWhileFrozen` on the sharded sweep: a leader that takes a change of voters while its range merges or
/// is frozen. The operator beside a merge asks for one, and check 22 names the leader that takes it. Its request
/// has to meet the attempt, so that is rare: 23 of seeds 0 to 999, on 435 of which somebody asks for a merge. The
/// catch is asserted from a thousand seeds on, at the premerge and the nightly tier (D-061). Below that the test
/// runs the share, and asks that no other check finds anything.
///
/// One other may speak first. Where the change goes through before the merge takes the frozen range in, the range
/// goes at a generation that the freeze did not leave, and check 8's clause on that comes before check 22. So
/// check 22 is asked of its own there, and has to name the run too.
// D-280
#[test]
fn a_leader_that_takes_a_change_while_frozen_is_caught_by_check_22_on_the_sharded_sweep() {
    let words = "membership change on a merging or frozen range";
    let named = |report: &shard::Report, why: &str| {
        why.contains(words)
            || why.contains("removal proof: ")
                && why.contains("and its replica was at generation ")
                && invariants::folded(report.records())
                    .verdict_of(Fold::ChangeWhileMerging)
                    .is_err_and(|own| own.contains(words))
    };
    caught_beside_a_merge(RangeVariant::ChangeWhileFrozen, "check 22", named);
}

/// §10's `MergeNotResumed`: a leader of the left range that finds an attempt leaves it alone, so the right range
/// stays frozen. The bound on a freeze finds that, and nothing else does. It takes a leader of the left range that
/// is lost while its attempt is open, on 14 of seeds 0 to 999 (52283930203). So it is asserted from a thousand
/// seeds on, at the premerge and the nightly tier (D-061). Below that the test runs the share.
// D-280
#[test]
fn a_leader_that_leaves_an_attempt_alone_is_caught_by_the_bound_on_a_freeze_on_the_sharded_sweep() {
    caught_beside_a_merge(
        RangeVariant::MergeNotResumed,
        "the bound on a freeze",
        |_, why| why.contains("a freeze ends 2.82s after that at the latest"),
    );
}

/// A freeze has its time under every policy, so a run goes on for one under every policy too. Seed 411 has a policy
/// that is not the uniform one. Its run would end 620 ms before the time of a freeze that a leader left alone, and
/// nobody would ask for that freeze's end.
///
/// The seed runs as it was found, before D-277 and D-278: the operator adds a node without a look at its record,
/// and the jobs of a node come in their old order. As things stand no freeze of seeds 0 to 999 is left alone so
/// late: each of the 14 has its time before its run is over, with the bound at 2.82 s (52300418153).
// D-280; D-277, D-278: the run as it was found.
#[test]
fn seed_411_a_run_goes_on_for_a_freeze_whatever_its_policy_is() {
    let schedule = shard::Schedule {
        registers_uncounted: true,
        ..shard::Schedule::draw(411)
    };
    let (raft, ranges) = before_takes();
    let variants = ranges.with(RangeVariant::MergeNotResumed);
    let report = shard::run_with(411, schedule, raft, NodeVariants::correct(), variants);
    assert!(!report.checked.uniform(), "seed 411 has another policy");
    let went_on = report.checked.went_on;
    assert!(
        !went_on.is_zero(),
        "the run ended before the freeze's time was over"
    );
    let why = report.check().expect_err("the freeze never ends");
    assert!(
        why.contains("a freeze ends 2.82s after that at the latest"),
        "{why}"
    );
}

/// Runs `variant` on the sweep's seeds that ask for a merge. What a run's checks find has to be what `named` takes
/// for a finding of `check`, and from a thousand seeds on they have to find something.
// D-280
fn caught_beside_a_merge(
    variant: RangeVariant,
    check: &str,
    named: impl Fn(&shard::Report, &str) -> bool + Sync,
) {
    let run = if seeds() >= 1000 {
        share().max(1000)
    } else {
        share()
    };
    let found = sweep(run, |seed| {
        let schedule = shard::Schedule::draw(seed);
        (!schedule.merges.is_empty()).then(|| {
            let (raft, node) = (Variants::default(), NodeVariants::correct());
            let variants = RangeVariants::of(&[variant]);
            let report = shard::run_with(seed, schedule, raft, node, variants);
            let why = report.check().err()?;
            Some((seed, named(&report, &why), why))
        })
    });
    let asked = found.iter().flatten().count();
    let caught: Vec<&(u64, bool, String)> = found.iter().flatten().flatten().collect();
    let seeds: Vec<u64> = caught.iter().map(|(seed, ..)| *seed).collect();
    println!(
        "shard: {}: {check} on {} of {asked} seeds that ask for a merge, of {run}: {seeds:?}, first {:?}",
        variant.name(),
        caught.len(),
        caught.first()
    );
    assert!(
        caught.iter().all(|(_, named, _)| *named),
        "something else was found: {caught:?}"
    );
    assert!(
        run < 1000 || !caught.is_empty(),
        "no request met an attempt on {run} seeds, or {check} is silent"
    );
}

/// Whether the meta apply that `why` tells of, a finding of check 16 on `records`, names a range that a merge had
/// ended before it.
// D-280
fn names_an_ended_range(records: &[TraceRecord], why: &str) -> bool {
    let named = why.split_once(" for range ").and_then(|(_, rest)| {
        let (range, rest) = rest.split_once(" at generation ")?;
        let (generation, _) = rest.split_once(", where meta")?;
        Some((range.parse::<u64>().ok()?, generation.parse::<u64>().ok()?))
    });
    let mut ended: BTreeSet<u64> = BTreeSet::new();
    records.iter().any(|record| match &record.event {
        TraceEvent::RangeMerged { right, .. } => {
            ended.insert(*right);
            false
        }
        TraceEvent::MetaApplied { descriptors, .. } => named.is_some_and(|named| {
            let late = descriptors
                .iter()
                .any(|it| (it.range, it.generation) == named);
            late && ended.contains(&named.0)
        }),
        _ => false,
    })
}

/// The second way to §10's `MetaOverwritesByArrival`: a record of a range comes to meta after the merge that ended
/// the range, and is stored over what the merge left there. The first is a record that a split has overtaken
/// (`sim/tests/node.rs`). This one is rare: check 16 finds the variant on 155 of seeds 0 to 999, of the 435 on
/// which somebody asks for a merge, and on seven of them the late record is of a range that had ended. So it is
/// asserted from a thousand seeds on, at the premerge and the nightly tier (D-061). Below that the test runs the
/// share.
// D-280
#[test]
fn an_old_record_of_a_range_that_a_merge_ended_is_caught_by_check_16_on_the_sharded_sweep() {
    let run = if seeds() >= 1000 {
        share().max(1000)
    } else {
        share()
    };
    let found = sweep(run, |seed| {
        let schedule = shard::Schedule::draw(seed);
        (!schedule.merges.is_empty()).then(|| {
            let variant = RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]);
            let (raft, node) = (Variants::default(), NodeVariants::correct());
            let report = shard::run_with(seed, schedule, raft, node, variant);
            let why = report.check().err()?;
            let ended = names_an_ended_range(&report.checked.records, &why);
            Some((seed, ended, why))
        })
    });
    let asked = found.iter().flatten().count();
    let caught = || found.iter().flatten().flatten();
    let of_check_16 = |why: &str| why.contains("meta never goes back");
    let late = caught().filter(|(_, ended, why)| *ended && of_check_16(why));
    let late: Vec<u64> = late.map(|(seed, ..)| *seed).collect();
    println!(
        "shard: MetaOverwritesByArrival: caught on {} of {asked} seeds that ask for a merge, of {run}, and with \
         the record of a range that a merge had ended on {}: {late:?}",
        caught().count(),
        late.len(),
    );
    assert!(
        run < 1000 || !late.is_empty(),
        "no record of a range came after the merge that ended it on {run} seeds, or check 16 is silent"
    );
}

/// The write bound's words where no write of any key completed after the heal, and where the first
/// came later than the bound from the heal.
// D-113
const NO_WRITE_COMPLETED: &str = "no client write completed";
const LATER_THAN_THE_BOUND: &str = "after the last heal to complete a client write";

/// A seed for each arm of the write bound under `ClientIgnoresMismatch`: on the first no write
/// completes after the heal, and on the second the first one completes 2.1884 s after it.
// D-221
// D-226: the second was seed 257.
// D-231: they were seeds 868 and 925.
// D-252: they were seeds 264 and 309.
// D-262: they were seeds 12 and 137.
// D-278, D-279: they were seeds 397 and 248.
// D-282: they were seeds 152 and 288.
const UNWRITTEN_PINNED: u64 = 265;
const LATE_PINNED: u64 = 760;

/// Whether `schedule` is uniform, and what the write bound says of such a run of the seed under
/// `ClientIgnoresMismatch`, taken to its end.
// D-113
// D-239: the schedule is the caller's.
fn write_bound_under_a_client_that_ignores_a_mismatch(
    seed: u64,
    schedule: shard::Schedule,
) -> (bool, Option<String>) {
    let report = shard::run_to_the_end_with(
        seed,
        schedule,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::of(&[RangeVariant::ClientIgnoresMismatch]),
    );
    let uniform = report.checked.uniform();
    (
        uniform,
        uniform
            .then(|| report.checked.liveness_by_final_range().err())
            .flatten(),
    )
}

/// §10's second catch of `ClientIgnoresMismatch`, "the liveness bound a client that never
/// converges": the write bound read on the uniform seeds, each run taken to its end since check
/// 17 would otherwise stop it first. A client that resends to the range it knew gets nothing
/// through while its cache is stale. On 12 of 500 uniform seeds no write of any key completed
/// after the heal, and on 6 more the first completion anywhere came later than the bound from
/// the heal, which the arm from each range's first call passes and only the reading from the heal
/// says (D-113 §5).
///
/// **Both are rarer now** (D-221). The first thousand seeds have 1 with no write and 3 late, and
/// seeds 0 to 2999 have 7 and 5 of 1,500 uniform ones (D-231; 7 and 9 before it). D-195 is what made
/// them rarer. With its answers and all that came after taken out, the first thousand have 17 and 6,
/// and with the answers back they have 3 and 1. At these rates a thousand seeds miss the first arm
/// about one time in ten, and both about one time in 50. So one seed is pinned for each arm at every
/// tier ([`UNWRITTEN_PINNED`], [`LATE_PINNED`]), and over the thousand the two are asserted together.
///
/// **D-226 moved seed 257**, the second pin before 925: a node that restarts empties the staging
/// directory that it finds before the next stream begins in it, so it answers that stream's first
/// chunk later. **D-231 moved seeds 868 and 925**, the pins before these: a leader serves a confirmed
/// read after a rejection too, and each run parts at the first such read. **Seeds 264 and 309**, the
/// pins after those, were moved by each of D-249, D-250 and D-251 alone. None of the five trips the
/// bound any more, which is asserted. The bound sees the variant as often as before: 4 of the first
/// thousand seeds without moves trip it, 3 with no write and 1 late, and with those three decisions
/// taken out 4 do too, 1 and 3 (D-252). **D-262 moved seeds 12 and 137**, the pins after those. They
/// trip the bound as they were found, which is asserted, and not as things stand. 6 of the first
/// thousand do so there, 3 with no write and 3 late, and the lowest of each is pinned.
///
/// **D-278 and D-279 moved seeds 397 and 248**, the pins after those. Both run as they were found. 5 of
/// the first thousand trip the bound as things stand, 2 with no write and 3 late, and the lowest of
/// each is pinned.
///
/// All eleven pins run the schedule without moves, as they were found, and so did the counts above.
///
/// **The sweep behind them moves replicas** (D-239, D-253), and there the bound trips on 3 of the
/// first thousand seeds and on 10 of seeds 0 to 2999, of 1,500 uniform ones: 7 have no write and 3
/// a late one (D-252). D-239 counted 2 and 8, each with no write. At the rate of now a thousand
/// seeds would miss it about one time in 28, and three thousand about one time in 22,000. So the
/// sweep takes three thousand at both larger tiers.
/// With D-262 the first thousand have 2 and the three thousand 13: 9 with no write and 4 with a late one.
// D-113: §10's second catch, and the reading from the heal on a variant.
// D-221: a pin for each arm, and the two together over the thousand.
#[test]
fn a_client_that_ignores_a_mismatch_trips_the_write_bound_on_the_sharded_sweep() {
    // D-239: three thousand at both larger tiers.
    let run = if seeds() >= 1000 { 3000 } else { share() };
    let bound = write_bound_under_a_client_that_ignores_a_mismatch;
    // D-239: a pin runs the schedule that it was found on.
    let pinned = |seed| bound(seed, shard::Schedule::without_moves(seed));
    // D-221: each arm on its pin, at every tier.
    for (seed, words) in [
        (UNWRITTEN_PINNED, NO_WRITE_COMPLETED),
        (LATE_PINNED, LATER_THAN_THE_BOUND),
    ] {
        let (_, why) = pinned(seed);
        assert!(
            why.as_ref()
                .is_some_and(|why| why.starts_with("liveness: ") && why.contains(words)),
            "seed {seed} no longer trips the write bound by \"{words}\": {why:?}; re-audit the pin \
             (CONTRIBUTING.md)"
        );
        println!("shard: ClientIgnoresMismatch on seed {seed}: {why:?}");
    }
    // D-262, D-270, D-278, D-279: the pins before these, as they were found.
    for (seed, words, node, sets) in [
        (12, NO_WRITE_COMPLETED, before_offices(), before_names()),
        (137, LATER_THAN_THE_BOUND, before_offices(), before_names()),
        (
            397,
            NO_WRITE_COMPLETED,
            NodeVariants::correct(),
            before_takes(),
        ),
        (
            248,
            LATER_THAN_THE_BOUND,
            NodeVariants::correct(),
            before_takes(),
        ),
        (
            152,
            NO_WRITE_COMPLETED,
            NodeVariants::correct(),
            before_walks(),
        ),
        (
            288,
            LATER_THAN_THE_BOUND,
            NodeVariants::correct(),
            before_walks(),
        ),
    ] {
        let ignores = sets.1.with(RangeVariant::ClientIgnoresMismatch);
        let found = shard::run_to_the_end_with(
            seed,
            shard::Schedule::without_moves(seed),
            sets.0,
            node,
            ignores,
        );
        assert!(found.checked.uniform(), "seed {seed}");
        let why = found.checked.liveness_by_final_range().unwrap_err();
        assert!(
            why.starts_with("liveness: ") && why.contains(words),
            "seed {seed} as found: {why}"
        );
    }
    // D-226, D-231, D-252, D-262, D-278, D-279, D-282: the pins before these two.
    for seed in [257, 868, 925, 264, 309, 12, 137, 397, 248, 152, 288] {
        assert_eq!(
            pinned(seed),
            (true, None),
            "seed {seed} trips the write bound again: re-audit the pin (CONTRIBUTING.md)"
        );
    }
    let found = sweep(run, |seed| {
        bound(seed, shard::Schedule::without_merges(seed))
    });
    let uniform = found.iter().filter(|f| f.0).count();
    let caught: Vec<&String> = found.iter().filter_map(|f| f.1.as_ref()).collect();
    let by = |words: &str| caught.iter().filter(|why| why.contains(words)).count();
    let nothing = by(NO_WRITE_COMPLETED);
    let late = by(LATER_THAN_THE_BOUND);
    println!(
        "shard: ClientIgnoresMismatch, each run to its end: the write bound on {}/{uniform} uniform \
         seeds of {run}, {nothing} with no write completed after the heal and {late} with the first \
         completion later than the bound from the heal",
        caught.len()
    );
    assert!(
        caught.iter().all(|why| why.starts_with("liveness: ")),
        "the write bound names itself: {caught:?}"
    );
    if seeds() >= 1000 {
        assert!(
            nothing + late > 0,
            "no client that ignores a mismatch tripped the write bound over the three thousand"
        );
    }
}

/// §10's `TrustStaleDescriptor`: 100 of 100 seeds, every client stale after the first split.
#[test]
fn a_server_that_trusts_a_stale_descriptor_is_caught_by_check_9_on_the_sharded_sweep() {
    let found = range_variant(
        "TrustStaleDescriptor",
        share(),
        RangeVariant::TrustStaleDescriptor,
    );
    assert!(
        tripped(&found, Fold::ServingWithinSpan) > 0,
        "no read outside its range's span reached check 9"
    );
}

/// §10's `ApplyIgnoresSpan`: 81 of 100 seeds by check 9, the run stopped there and 11 of them
/// by check 10 too on the part of the run the stop left it (each run to its end, below).
#[test]
fn a_server_that_ignores_the_span_at_apply_is_caught_by_check_9_on_the_sharded_sweep() {
    let found = range_variant("ApplyIgnoresSpan", share(), RangeVariant::ApplyIgnoresSpan);
    assert!(
        tripped(&found, Fold::ServingWithinSpan) > 0,
        "no write applied outside its range's span reached check 9"
    );
}

/// §10's `ReadCheckAtReceiptOnly`, the pair's buggy half (the correct half is the sweep above,
/// which reaches this window and refuses every such read at serving: D-131): 66 of 100
/// seeds and 10 of the gate's 20 by check 9, the variant's named catch, at a `RaftRead` served for a right-half key at
/// or past the split it let in. Every failure is that catch, and none trips first on anything else,
/// so the words are asserted of every one.
///
/// #259's nightly failed it on seed 781 of its thousand, by D-092's check: the variant had moved
/// the run's timing only, and the harness's asker stopped on its count with no answer, inside the
/// bound (D-143). On D-143's tree, whose asker asks until its window closes: the same 10 of the
/// gate's 20 and 66 of the premerge's 100 as on #259's tip, and 599 of the nightly's 1 000, every
/// one at serving; seed 781 passes.
// D-131
// D-143: the nightly's seed 781 was the asker's, not the variant's.
#[test]
fn a_read_checked_only_at_receipt_is_caught_by_check_9_on_the_sharded_sweep() {
    let found = range_variant(
        "ReadCheckAtReceiptOnly",
        share(),
        RangeVariant::ReadCheckAtReceiptOnly,
    );
    let failed: Vec<&str> = found.iter().filter_map(|u| u.outcome.violation()).collect();
    assert!(
        tripped(&found, Fold::ServingWithinSpan) > 0,
        "no read served past the split that let it in reached check 9: the read burst's window was \
         not reached under the variant"
    );
    assert_decided(found.iter().map(|u| &u.outcome));
    assert!(
        failed.iter().all(|why| why.contains("at serving")),
        "the variant is caught by check 9 at serving and by nothing else first: {failed:?}"
    );
}

/// A history counts only when the checker demonstrated a violation.
fn history_violation(seed: u64, history: &lin::History) -> bool {
    let result = lin::check(history)
        .map(|_| ())
        .map_err(|why| format!("seed {seed}: {why}"));
    variant_violation(result).is_some()
}

/// §10's `ApplyIgnoresSpan`, the rest of what its row names: a write P applied out of its span
/// over one R had already written is check 10 (72 of 100 seeds and 13 of the gate's 20), asserted at
/// every tier (D-061); each run taken to its end, since check 9 would otherwise stop it first. §10's third
/// catch, linearizability, is measured and printed and asserted of no tier: the keys of every
/// range on a node share one engine, so R's readers do see a write P made outside its span,
/// and the row's "a write P acknowledged that R's readers never see" has been reached on no
/// seed (PROPOSED D-131, the owner's question).
// PROPOSED(D-131)
#[test]
fn a_server_that_ignores_the_span_at_apply_trips_check_10_on_the_sharded_sweep() {
    let run = share();
    let found = sweep(run, |seed| {
        let report = shard::run_to_the_end(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::ApplyIgnoresSpan]),
        );
        let folded = invariants::folded(report.records());
        (
            folded.ended_of(Fold::ServingWithinSpan).is_err(),
            folded.ended_of(Fold::GenerationsRise).is_err(),
            history_violation(seed, &report.checked.history),
        )
    });
    let (nine, ten, lin) = (
        found.iter().filter(|f| f.0).count(),
        found.iter().filter(|f| f.1).count(),
        found.iter().filter(|f| f.2).count(),
    );
    println!(
        "shard: ApplyIgnoresSpan, each run to its end over {run}: check 9 on {nine}, check 10 on \
         {ten}, linearizability on {lin} (measured, not asserted: PROPOSED D-131)"
    );
    assert!(nine > 0, "no write applied out of its span reached check 9");
    assert!(
        ten > 0,
        "no key was written by two owners at one generation"
    );
}

/// §10's `TrustStaleDescriptor`, the rest of its row: the stale-cache shape's reader served by the
/// parent, and linearizability's catch, a read through P returning what a write through R has
/// replaced: 28 of 1 000 seeds, under D-061's 5 %, so asserted over the thousand and printed
/// below it, on the sweep's own seeds taken to their ends as check 9 would otherwise stop them
/// first (as the write bound's catch does for `ClientIgnoresMismatch`).
// D-131
#[test]
fn a_server_that_trusts_a_stale_descriptor_serves_what_a_write_through_r_replaced() {
    let run = if seeds() >= 1000 {
        seeds().min(1000)
    } else {
        share()
    };
    let found = sweep(run, |seed| {
        let report = shard::run_to_the_end(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::TrustStaleDescriptor]),
        );
        (
            shard::stale_reads_served_of(report.records()) > 0,
            history_violation(seed, &report.checked.history),
        )
    });
    let served = found.iter().filter(|f| f.0).count();
    let lin = found.iter().filter(|f| f.1).count();
    println!(
        "shard: TrustStaleDescriptor, each run to its end over {run}: the stale reader served by the \
         parent on {served}, linearizability on {lin}"
    );
    assert!(
        served > 0,
        "no stale reader was served by the parent: the stale-cache shape did not reach the variant"
    );
    if seeds() >= 1000 {
        assert!(
            lin > 0,
            "no read through the parent returned what a write through the right half replaced"
        );
    }
}

/// §10's `UninitialisedReplicaVotes` off its directed shape: a re-seeded node's placeholders
/// meet its ranges' elections on 99 of 100 seeds.
#[test]
fn a_placeholder_that_grants_votes_is_caught_by_check_20_on_the_sharded_sweep() {
    let found = range_variant(
        "UninitialisedReplicaVotes",
        share(),
        RangeVariant::UninitialisedReplicaVotes,
    );
    assert!(
        tripped(&found, Fold::PlaceholderGrants) > 0,
        "no placeholder's grant reached check 20"
    );
}

/// What one seed of `UninitialisedReplicaVotes`, run to its end, shows of its placeholders'
/// grants, each grant judged by check 20 on its own: the fold fed every record before it and
/// none of the run's other grants, so a grant behind another's violation is still judged.
/// A placeholder is folded from its node's `RangeReplicaCreated` of the range to the node's
/// `RangeCreated` of it or the node's crash, which no placeholder survives (D-109).
// PROPOSED(D-136): issue #221's plant, on the sharded sweep.
#[derive(Debug, Default)]
struct PlaceholderGrants {
    /// Every placeholder's grant, vote or pre-vote.
    granted: usize,
    /// Those check 20 does not name.
    unseen: usize,
    /// Those of a range the granting node restated before its last refusal, and neither
    /// restated nor created since: issue #221's plant.
    planted: usize,
    /// Of the plant, those check 20 names.
    planted_caught: usize,
}

// PROPOSED(D-136): issue #221's plant, on the sharded sweep.
fn placeholder_grants_judged(records: &[TraceRecord]) -> PlaceholderGrants {
    let mut found = PlaceholderGrants::default();
    // Check 20 fed every record but the grants, cloned at each grant to judge it alone.
    let mut fold = invariants::PlaceholderVotesOnce::default();
    let mut placeholders: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut restated: BTreeSet<(u64, u64)> = BTreeSet::new();
    // (node, range): restated before the node's refusal, and nothing since.
    let mut lost: BTreeSet<(u64, u64)> = BTreeSet::new();
    for record in records {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            continue;
        };
        match &record.event {
            TraceEvent::RaftVote {
                range,
                granted: true,
                ..
            } => {
                if placeholders.contains(&(node, *range)) {
                    let mut alone = fold.clone();
                    alone.push(record);
                    let seen = alone.verdict().is_err();
                    found.granted += 1;
                    found.unseen += usize::from(!seen);
                    if lost.contains(&(node, *range)) {
                        found.planted += 1;
                        found.planted_caught += usize::from(seen);
                    }
                }
                continue;
            }
            TraceEvent::RangeReplicaCreated { range } => {
                placeholders.insert((node, *range));
            }
            TraceEvent::RangeCreated { range, .. } => {
                placeholders.remove(&(node, *range));
                lost.remove(&(node, *range));
            }
            TraceEvent::NodeCrashed { .. } => placeholders.retain(|(of, _)| *of != node),
            TraceEvent::RangesRestated { ranges, .. } => {
                for range in ranges {
                    restated.insert((node, *range));
                    lost.remove(&(node, *range));
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                restated.remove(&(node, *range));
                lost.remove(&(node, *range));
            }
            TraceEvent::RaftRefused { .. } => {
                let held: Vec<(u64, u64)> = restated
                    .iter()
                    .filter(|(of, _)| *of == node)
                    .copied()
                    .collect();
                for held in held {
                    restated.remove(&held);
                    lost.insert(held);
                }
            }
            _ => {}
        }
        fold.push(record);
    }
    found
}

/// Issue #221's plant and its catch (PROPOSED D-136): `UninitialisedReplicaVotes` run to its
/// end, its placeholders' grants limited to the ranges the granting node had restated before
/// its refusal, each judged by check 20 on its own. Check 20 kept a range held across its
/// node's refusal until D-136, so a refused node's placeholder of a range it held before its
/// loss granted unseen. Measured on this tree, release, over 1 000 seeds: placeholders granted
/// 10 427 times on 984 seeds, and with the fold before D-136 1 064 of those grants were unseen,
/// every one on a refused node, and the plant's 96 grants on 18 seeds all were (#221 measured
/// 601 of 9 142 and 42 on 7 at 97b72e4). With D-136 none is unseen and all 96 are named. Every
/// grant of the plant named, and every placeholder's grant of the run, is asserted at every
/// tier. The plant is reached on 1.8 % of seeds, under D-061's 5 %, so its reach is asserted
/// from the thousand, and printed at every tier. The other half of the pair is the correct
/// system's sweep above, whose check 20 holds every seed green with the same fold. Re-measured
/// on the Stage C integration's tree, the same way: placeholders granted 12 881 times on 991
/// seeds, none unseen, and the plant's 199 grants on 38 seeds (3.8 %, still under 5 %) all named.
// PROPOSED(D-136): issue #221's plant, on the sharded sweep.
#[test]
fn a_refused_nodes_placeholder_of_a_range_it_restated_before_its_loss_is_caught_by_check_20() {
    let run = if seeds() >= 1000 {
        seeds().min(1000)
    } else {
        share()
    };
    let found = sweep(run, |seed| {
        let report = shard::run_to_the_end(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::UninitialisedReplicaVotes]),
        );
        placeholder_grants_judged(report.records())
    });
    let sum = |of: fn(&PlaceholderGrants) -> usize| found.iter().map(of).sum::<usize>();
    let on = |of: fn(&PlaceholderGrants) -> usize| found.iter().filter(|f| of(f) > 0).count();
    let (granted, unseen) = (sum(|f| f.granted), sum(|f| f.unseen));
    let (planted, caught) = (sum(|f| f.planted), sum(|f| f.planted_caught));
    println!(
        "shard: UninitialisedReplicaVotes, each run to its end over {run}: placeholders granted \
         {granted} times on {} seeds, {unseen} unseen by check 20; the plant, a refused node's \
         placeholder of a range it restated before its loss, granted {planted} times on {} \
         seeds, {caught} named by check 20",
        on(|f| f.granted),
        on(|f| f.planted),
    );
    assert!(
        granted > 0,
        "no placeholder granted: UninitialisedReplicaVotes did not fire"
    );
    let seeds_of = |of: fn(&PlaceholderGrants) -> bool| -> Vec<usize> {
        (0..found.len()).filter(|&seed| of(&found[seed])).collect()
    };
    assert_eq!(
        caught,
        planted,
        "check 20 left a grant of the plant unseen on seeds {:?}: a refused node's placeholder \
         of a range it restated before its loss granted, and the range was still held",
        seeds_of(|f| f.planted_caught < f.planted)
    );
    assert_eq!(
        unseen,
        0,
        "check 20 left a placeholder's grant unseen on seeds {:?}",
        seeds_of(|f| f.unseen > 0)
    );
    if seeds() >= 1000 {
        assert!(
            planted > 0,
            "no refused node's placeholder granted for a range it restated before its loss \
             over the thousand: the plant was not reached (D-061)"
        );
    }
}

/// §10's `SnapshotOverlapsReplica` off its directed shape: 25 of 100 seeds by check 8's
/// overlap clause.
#[test]
fn a_snapshot_that_overlaps_a_replica_is_caught_by_check_8_on_the_sharded_sweep() {
    let found = range_variant(
        "SnapshotOverlapsReplica",
        share(),
        RangeVariant::SnapshotOverlapsReplica,
    );
    assert!(
        tripped(&found, Fold::Overlap) > 0,
        "no install over another replica's span reached check 8's overlap clause"
    );
}

/// Check 19's instrument, `SplitLeavesGap` (the owner's ruling on D-093, option A; outside
/// §10's count): every replica of a split's parent writes the right half one key short, and
/// the split key lies in no range from the split's apply on. Check 19 sees the gap at the
/// split's apply on its first replica, beside check 18's split clause, which sees the short
/// right half there and which the run's verdict names, check 19 being asked last. D-104 §2:
/// splits are asserted only in aggregate, so the seeds a split took effect on are read and
/// asserted non-empty, and check 19 asserted in violation on every one of them and on no
/// other, on each in its gap's words with check 18's split clause the only other fold in
/// violation, so a right half written over its parent's span, an overlap, does not pass for
/// the instrument. Measured on this tree, release: a split took effect on 99 of 100 seeds and
/// check 19 tripped on the same 99, 19 of the gate's 20 — at every tier (D-061) — and every run
/// stopped at check 18's split clause. On the Stage C integration's tree it is 100 of 100 and 20
/// of the gate's 20, every run stopped the same way. The correct sweep above holds check 19 green
/// on every seed.
// PROPOSED(D-140)
#[test]
fn a_split_that_leaves_its_key_in_no_range_is_caught_by_check_19_on_the_sharded_sweep() {
    let found = range_variant("SplitLeavesGap", share(), RangeVariant::SplitLeavesGap);
    let split = found.iter().filter(|u| u.splits > 0).count();
    let caught = found
        .iter()
        .filter(|u| u.tripped.contains(&Fold::Tiling))
        .count();
    println!(
        "shard: SplitLeavesGap: a split took effect on {split}/{} seeds, check 19 tripped on \
         {caught}",
        found.len()
    );
    assert!(
        split > 0,
        "no split took effect under SplitLeavesGap, so no right half was written short (D-104 \
         §2: the seeds a split took effect on are read, not assumed)"
    );
    for (seed, u) in found.iter().enumerate() {
        assert_eq!(
            u.tripped.contains(&Fold::Tiling),
            u.splits > 0,
            "seed {seed}: check 19 under SplitLeavesGap does not follow the split: {} splits \
             took effect, and the folds in violation are {:?}",
            u.splits,
            u.tripped
        );
        if u.splits == 0 {
            continue;
        }
        // A gap and not an overlap, which is why D-093 took this instrument: check 19 in
        // its gap's words, and beside it check 18's split clause alone, check 8's overlap
        // clause silent.
        let words = u.tiling.as_deref().unwrap_or_default();
        assert!(
            words.contains("no range's latest span holds") && words.contains("range command"),
            "seed {seed}: check 19 tripped under SplitLeavesGap in words other than a gap at a \
             range command's apply: {words}"
        );
        assert_eq!(
            u.tripped,
            BTreeSet::from([Fold::SplitLineage, Fold::Tiling]),
            "seed {seed}: under SplitLeavesGap the folds in violation are check 18's split \
             clause and check 19, and no other"
        );
    }
    let failed: Vec<&str> = found.iter().filter_map(|u| u.outcome.violation()).collect();
    assert_decided(found.iter().map(|u| &u.outcome));
    assert!(
        failed
            .iter()
            .all(|why| why.contains("descriptor lineage: right half")),
        "the run stops at check 18's split clause, the first fold the verdict asks that sees \
         the short right half, and at nothing before it: {failed:?}"
    );
}

/// §10's `IdBlockResumed`: 61 of 100 seeds and 8 of the gate's 20 by check 18, on the restart arm's shape
/// (`Fault::SplitFromRestarted`, D-131), where it was 10 of 100 on the restarts the faults
/// drew and the splits that landed on them by chance before the arm. So the catch is asserted at
/// every tier, in the words of §12's "wrong if": a tier that runs this and catches nothing says
/// the sweep does not reach the variant. The shape the variant aims at is asserted too: a split that
/// took an id from a block of an earlier run of its node
/// (`shard::splits_from_a_block_of_an_earlier_run_of`), on 62 of 100 seeds and 8 of the gate's 20. The correct node's new run
/// holds none, so that is the variant seen firing.
///
/// **Check 18 compares the run** (PROPOSED D-137, issue #222). Compared by the node alone it caught
/// the variant only where an id was then taken twice, 42 of 100 and 4 of 20. Its split clause now
/// names the run on 28 of 100 and 6 of the gate's 20, and an id taken twice on 33 and 2, the words of
/// whichever split it met first; so the run's catch is asserted at every tier too.
// D-113: §10, the shape at every tier.
// D-131: §12's "wrong if", at every tier the arm reaches it.
// PROPOSED(D-137): the run compared, at every tier.
#[test]
fn a_node_that_resumes_another_runs_block_of_ids_is_caught_by_check_18_on_the_sharded_sweep() {
    let found = range_variant("IdBlockResumed", share(), RangeVariant::IdBlockResumed);
    let reached = found.iter().filter(|u| u.from_an_earlier_run > 0).count();
    println!(
        "shard: IdBlockResumed: a split took an id from a block of an earlier run of its node on \
         {reached}/{} seeds",
        found.len()
    );
    assert!(
        reached > 0,
        "no split took an id from a block of an earlier run of its node: the restart and the \
         split IdBlockResumed needs were not reached"
    );
    assert!(
        tripped(&found, Fold::SplitLineage) > 0,
        "IdBlockResumed was caught by check 18 on no seed: the sharded sweep does not reach it \
         (SHARD.md §12's \"wrong if\")"
    );
    // PROPOSED(D-137): what check 18's split clause said, the run compared (issue #222) or an id
    // taken twice.
    let lineage = |words: &str| {
        found
            .iter()
            .filter(|u| u.lineage.as_deref().is_some_and(|why| why.contains(words)))
            .count()
    };
    let by_run = lineage("a node takes ids only from a block of its current run");
    let twice = lineage("which a creation or a split had named before it");
    println!(
        "shard: IdBlockResumed: check 18's split clause by the run compared on {by_run}/{}, by an \
         id taken twice on {twice}",
        found.len()
    );
    assert!(
        by_run > 0,
        "check 18 did not compare the run on any seed: no split out of a block of an earlier run \
         of its leader's node was read as one (issue #222)"
    );
}

/// §10's `MetaOverwritesByArrival` on what this sweep's drops and resends do by themselves
/// and under `Fault::MetaReorder` (PROPOSED D-135), which reorders meta's updates on 294 of 1 000
/// seeds: check 16 on 351 of 1 000 seeds, every one of the 294 among them, where it was 68 of 1 000
/// on the drops and resends alone; and the meta convergence bound on 29 of 1 000, 24 of them
/// reordered by the arm, where it was 12. The arm sits in the first half of the faults, and the
/// bound sees a regressed record only where no later update of the range, a leader taking office or
/// a split, writes over it before the run ends. Check 16 is asserted at every tier, the bound over
/// the thousand and printed below it (D-061). The bound is asked of the run taken to its end, which
/// check 16 would otherwise stop first. What every tier asserts besides is the shape the variant
/// aims at: a split's update stored again over a key meta already named at its generation or a
/// newer one (`shard::meta_resends_stored_of`), 993 of 1 000 seeds, the correct meta range storing
/// none; the arm's reorder; and check 16 on every seed the arm reordered, since the first split's
/// left half, applied over the second's records, lowers the generation meta names.
///
/// Those figures are D-135's tree's. Re-measured on main `7e24f5b` once the bound reads its
/// lateness from the last fault's heal and not from the end of the driver's drain (#231;
/// PROPOSED D-150), both readings on the same thousand runs: the bound on the same 27 of 1 000
/// either way, 19 of them reordered, each failing first on a descriptor meta does not name where
/// the run stops; check 16 on 357, the arm's reorder on 298 and the shape on 995.
// D-113: §10, the shape at every tier.
// PROPOSED(D-135): check 16 at every tier under `Fault::MetaReorder`.
// PROPOSED(D-150): the bound re-measured with its lateness read from the last fault's heal.
#[test]
fn a_meta_range_that_stores_updates_as_they_arrive_is_caught_on_the_sharded_sweep() {
    let run = if seeds() >= 1000 {
        seeds().min(1000)
    } else {
        share()
    };
    let found = sweep(run, |seed| {
        let report = shard::run_to_the_end(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]),
        );
        (
            invariants::folded(report.records())
                .verdict_of(Fold::MetaNeverGoesBack)
                .is_err(),
            report.meta_converges().is_err(),
            shard::meta_resends_stored_of(report.records()) > 0,
            report.meta_reorders().iter().any(|r| r.reordered),
        )
    });
    let sixteen = found.iter().filter(|f| f.0).count();
    let bound = found.iter().filter(|f| f.1).count();
    let reached = found.iter().filter(|f| f.2).count();
    let reordered = found.iter().filter(|f| f.3).count();
    println!(
        "shard: MetaOverwritesByArrival, each run to its end: a split's update stored over a key \
         meta named at its generation or a newer one on {reached}/{run} seeds, check 16 on \
         {sixteen}/{run}, the meta convergence bound on {bound}/{run}; `Fault::MetaReorder` \
         reordered meta's updates on {reordered}/{run}, and of those check 16 tripped on {} and \
         the bound on {}",
        found.iter().filter(|f| f.3 && f.0).count(),
        found.iter().filter(|f| f.3 && f.1).count(),
    );
    assert!(
        reached > 0,
        "no split's update was stored over a key meta named at its generation or a newer one: \
         the resend MetaOverwritesByArrival needs was not reached"
    );
    // PROPOSED(D-135): the arm's reorder, and check 16 on each seed of it, at every tier.
    assert!(
        reordered > 0,
        "`Fault::MetaReorder` reordered meta's updates on no seed under the variant"
    );
    let missed: Vec<u64> = (0..run)
        .zip(&found)
        .filter(|(_, f)| f.3 && !f.0)
        .map(|(seed, _)| seed)
        .collect();
    assert!(
        missed.is_empty(),
        "seeds {missed:?}: meta applied the first split's update over the second's under the \
         variant, and check 16 did not trip"
    );
    assert!(
        sixteen > 0,
        "no update overwrote a newer one under the variant"
    );
    if seeds() >= 1000 {
        assert!(
            bound > 0,
            "meta named every live descriptor over the thousand under the variant"
        );
    }
}

/// Phase 2's pre-vote variant under this sweep's isolations: 81 of 100 seeds.
#[test]
fn a_server_without_pre_vote_is_caught_by_the_isolations_on_the_sharded_sweep() {
    let found = core_variant("NoPreVote", Variant::NoPreVote);
    assert!(said(&found, "pre-vote:") > 0, "no isolation raised a term");
}

/// A server that a change of voters has left out, and that still counts as one, never stands for
/// election under this variant (D-213). It takes a run that has both moves and crashes. The timer
/// check names it on 142 of 1,000 seeds, and the majority rule on none of them. The gate and CI
/// run 20 seeds of this, and one of those shows it, so the catch is asserted where the tier runs
/// 100 (D-061).
#[test]
fn a_left_out_server_that_never_stands_is_caught_by_the_timers_on_the_sharded_sweep() {
    let found = core_variant("LeftOutNeverStands", Variant::LeftOutNeverStands);
    if found.len() >= 100 {
        assert!(
            said(&found, "timers:") > 0,
            "no server that a change left out was missed by the timer check"
        );
    }
}

/// Phase 2's timer variant: 30 of 100 seeds by the timer check, and 5 more by the write bound.
/// It prints the seeds where PROPOSED D-134's arm changes the number of gaps the check finds.
// PROPOSED(D-134): the arm's effect on the variant, printed.
#[test]
fn a_server_that_resets_its_timer_on_any_message_is_caught_on_the_sharded_sweep() {
    let found = under(
        "ResetTimerOnAnyRpc",
        share(),
        Variant::ResetTimerOnAnyRpc.into(),
        NodeVariants::correct(),
        RangeVariants::correct(),
        true,
    );
    print_released(
        "ResetTimerOnAnyRpc",
        found.iter().map(|u| {
            u.released
                .as_ref()
                .expect("measured on every run, as asked")
        }),
    );
    assert!(
        said(&found, "timers:") > 0,
        "no timer stayed reset by a stale sender"
    );
}

/// The disk's half of the fault model: Q15's whole-node refusal, which the rot reaches on 401
/// of 1 000 seeds. A node that refuses one range alone goes on serving the others over an
/// engine that lost state. Of 1,000 seeds 326 fail. On 269 check 20 names the grants of an
/// unrefused empty replica, since it forgets at a refusal what the node held (PROPOSED D-136).
/// State machine safety is the first to fail on 73, and on 111 if the runs go on to their end.
/// The gate and CI run 20 seeds of this, which can miss the 73, so that catch is asserted where
/// the tier runs 100 (D-061).
// PROPOSED(D-136)
#[test]
fn a_node_that_refuses_only_one_range_is_caught_by_the_disks_rot_on_the_sharded_sweep() {
    let found = under(
        "RefuseOneRangeOnly",
        share(),
        Variants::default(),
        NodeVariants::of(&[NodeVariant::RefuseOneRangeOnly]),
        RangeVariants::correct(),
        false,
    );
    assert!(
        tripped(&found, Fold::PlaceholderGrants) > 0,
        "no unrefused empty replica granted a vote"
    );
    assert!(
        seeds() < 1_000 || said(&found, "state machine safety") > 0,
        "no refused node's other replicas diverged"
    );
}

/// The round's half: Phase 2's `SendBeforePersist`, on every seed by commit by majority.
#[test]
fn a_server_that_sends_before_it_persists_is_caught_on_the_sharded_sweep() {
    let found = core_variant("SendBeforePersist", Variant::SendBeforePersist);
    assert!(
        said(&found, "commit majority:") > 0,
        "no commit outran a persist"
    );
}

/// The pair of the check on the reads that wait (`sim/shard/waiting.rs`): a server that leaves the registration
/// of each read behind that it refuses (`RefusedReadLeft`, D-076). A run lets its servers hold the reads of its
/// bursts beside the 38 of the clients, and still each server that comes to more than 38 is named: on 471 of
/// seeds 0 to 999, and on 341 of them by the number of its run. The others hold reads of a range that they do not
/// lead.
// D-289
#[test]
fn a_server_that_leaves_refused_reads_behind_is_caught_on_the_sharded_sweep() {
    let run = share();
    let found = sweep(run, |seed| {
        let node = NodeVariants::of(&[NodeVariant::RefusedReadLeft]);
        let schedule = shard::Schedule::draw(seed);
        let (cores, ranges) = (Variants::default(), RangeVariants::correct());
        let report = shard::run_with(seed, schedule, cores, node, ranges);
        let held = report.checked.reads_outstanding_worst();
        let held = held.map_or(0, |(_, _, reads)| usize::try_from(reads).expect("small"));
        (held > READS_OUTSTANDING).then(|| (seed, held, report.check().err()))
    });
    let over: Vec<_> = found.iter().flatten().collect();
    let by = |words: &str| {
        let named = over.iter().filter_map(|(.., why)| why.as_ref());
        named.filter(|why| why.contains(words)).count()
    };
    let (own, beside) = (by("registered reads"), by("does not lead range"));
    println!(
        "shard: RefusedReadLeft: more than {READS_OUTSTANDING} reads on {} of {run} seeds, up to {:?}; named by the \
         run's own number on {own}, and beside it on {beside}",
        over.len(),
        over.iter().map(|(_, held, _)| held).max()
    );
    let missed = over.iter().filter(|(.., why)| why.is_none());
    let missed: Vec<_> = missed.map(|(seed, held, _)| (seed, held)).collect();
    assert!(
        missed.is_empty(),
        "nothing named the reads of (seed, reads) {missed:?}"
    );
    assert!(own > 0 && beside > 0, "one of the two found nothing");
}

/// D-092's rule that makes answer A enough, broken: a node at or below its threshold keeps a
/// refill outstanding, resent "until a grant carrying its current run nonce arrives". Under
/// `RefillNotResent` a refill sent while range 0 has no leader is the last, every split on that
/// node is refused `NoRangeId`, and an asker's retries after the heal end with no answer: 32 of
/// 100 seeds, by this check and no other. Re-measured once the retry has to take effect (PROPOSED
/// D-137): 32 of 100 and 8 of the gate's 20, every one with no answer and none by a retry answered
/// with no effect, since this variant's askers are never answered at all. D-143's asker asks until
/// its window closes, where D-131's count let it stop before or soon after the heal: 10 of the
/// gate's 20, 46 of the premerge's 100 and 451 of the nightly's 1 000, against 3, 16 and 173 on
/// #259's tip, every one with no answer. Each asker the variant leaves unanswered asked until its
/// window closed, asserted at every tier, which holds D-143's heal at the asker's call sites.
// D-092: answer A; the asker retries.
// D-113: §8's pair for the check read from the heal.
// D-143: the asker asks until its window closes.
#[test]
fn a_node_that_does_not_resend_its_refill_leaves_the_askers_retries_unanswered() {
    let found = range_variant("RefillNotResent", share(), RangeVariant::RefillNotResent);
    // PROPOSED(D-137): which of D-092's two readings named each seed.
    println!(
        "shard: RefillNotResent: an asker with no answer on {}, a retry answered with no effect on \
         {}",
        said(&found, "with no answer"),
        said(&found, "and took no effect"),
    );
    assert!(
        said(&found, "with no answer") > 0,
        "no asker's retries after the heal went unanswered"
    );
    // D-143: each asker the variant leaves with no answer asked until its window closed.
    let unanswered: usize = found.iter().map(|u| u.unanswered).sum();
    let short: usize = found.iter().map(|u| u.short_of_window).sum();
    println!(
        "shard: RefillNotResent: {unanswered} askers refused `NoRangeId` stopped with no answer, \
         {short} of them before their window closed (D-143)"
    );
    assert!(
        unanswered > 0,
        "no asker refused `NoRangeId` went unanswered"
    );
    assert_eq!(
        short, 0,
        "askers refused `NoRangeId` stopped with no answer before their window closed"
    );
}

/// A learner that makes the right half of a split that it applies is caught by check 8's clause on a
/// node that is no voter (`SplitCreatesRightOnNonVoter`, SHARD.md §12). The sweep has such learners
/// since it draws moves just after a split: the learner is fed from before the split, and applies it.
// D-258
#[test]
fn a_learner_that_makes_a_right_half_is_caught_by_check_8_on_the_sharded_sweep() {
    let found = range_variant(
        "SplitCreatesRightOnNonVoter",
        seeds().min(1000),
        RangeVariant::SplitCreatesRightOnNonVoter,
    );
    let caught = tripped(&found, Fold::NonVoterSplit);
    println!(
        "shard: SplitCreatesRightOnNonVoter: check 8's clause on a node that is no voter in \
         violation on {caught} of {} seeds, and first in the run's verdict on {}",
        found.len(),
        said(&found, " made right half ")
    );
    // 153 of 1,000 seeds, so a hundred seeds without one come about once in ten million times. Of a
    // thousand more than one in ten is asked, which 153 miss about once in a million times. Plain
    // moves alone brought a learner to a split on 43 of a thousand (D-253), and without the moves
    // just after a split this counts 68, so the floor also tells whether those are still drawn.
    assert!(
        found.len() < 100 || caught > 0,
        "no learner made a right half on {} seeds",
        found.len()
    );
    assert!(
        found.len() < 1_000 || 10 * caught > found.len(),
        "a learner made a right half on {caught} of {} seeds, not on more than one in ten",
        found.len()
    );
}

/// An operator that never says how its move ended is caught on the sharded sweep. The bound on a
/// move names it, and where the bound's time stands still the rule that a move without an end has a
/// reason ([`shard::Report::moves_without_an_end`]). A run waits for its operators, or most would be
/// over before the bound could speak. Of seeds 0 to 199 33 are red, 27 by the bound and 6 by the
/// rule. The rule's share is under 5 %, so its catch is asserted from a thousand seeds on (D-061). A
/// move that has no end since two of its range's three voters hold no replica stays rare here too.
// D-239
#[test]
fn an_operator_that_never_says_an_end_is_caught_on_the_sharded_sweep() {
    let variant = RangeVariants::of(&[RangeVariant::MoveNeverRetried]);
    let outcomes = sweep(seeds().min(1000), |seed| {
        let report = shard::run_of(seed, Variants::default(), NodeVariants::correct(), variant);
        let red = report.check().err();
        let let_go = red.is_none() && report.moves_let_go() == Ok(true);
        (red, let_go.then_some(seed))
    });
    let by = |what: &str| {
        let red = outcomes.iter().filter_map(|(red, _)| red.as_ref());
        red.filter(|why| why.contains(what)).count()
    };
    let (bound, rule) = (by("move bound: "), by("has no end in a run that was over"));
    println!(
        "shard: MoveNeverRetried failed {}/{} seeds, by the bound on a move {bound}, by the rule on \
         a move without an end {rule}",
        outcomes.iter().filter(|(red, _)| red.is_some()).count(),
        outcomes.len()
    );
    assert!(bound + rule > 0, "nothing named the operator");
    if outcomes.len() >= 1000 {
        assert!(rule > 0, "the rule on a move without an end named nobody");
    }
    let let_go: Vec<u64> = outcomes.iter().filter_map(|(_, seed)| *seed).collect();
    few_moves_are_let_go("MoveNeverRetried", outcomes.len(), &let_go);
}

/// The reading of D-092's check as first written, which took any answer but `NoRangeId` for the
/// retry's effect: a fate in which the split applied as the answer came (PROPOSED D-137).
fn as_first_written(retried: &shard::Retried) -> shard::SplitFate {
    shard::SplitFate {
        applied: Some(retried.ended),
        outside: Some(retried.ended),
        changing: Duration::ZERO,
    }
}

/// D-092's "the same asker's retry after the heal takes effect", broken where the reading as
/// first written could not see it (issue #222): under `RefusedAfterRefill` a node whose block a
/// split found empty refuses every split once its refill lands, `NotLive`. The asker refused
/// `NoRangeId` retries as on the correct node, is answered with a reason it does not retry, and the
/// split never applies. `retries_take_effect` now asks that the split applied by the answer, and
/// says "took no effect"; the reading that took any answer but `NoRangeId` for an effect, asked of
/// the same askers (each read as though its split applied as its answer came), passes every one.
///
/// Measured over seeds 0 to 999 on D-195's tree: an asker refused `NoRangeId` and then `NotLive`
/// on 47, one the check asks of (still asking at the last fault's heal, on a uniform seed with its
/// ranges live) on 2, and both caught, in those words and in no others, each one the reading as
/// first written passes. 2 of 1 000 and 47 of 1 000 are under D-061's 5 %, so both are asserted over
/// the thousand and printed below it, where it sweeps `share()`, the same twenty at the gate and in
/// CI (1 fires, and the check asks of it and catches it), as D-113 §8 placed `NoRangeId`'s own count.
/// Seed 992's pin asserts the catch at every tier, as found: with a node with no replica of a range
/// silent, as before D-195, since D-195 moved that seed off it. Over the thousand it was 43, 7 and 7
/// on D-137's tree and 45, 7 and 7 on D-143's (44, 8 and 8 on #259's tip).
///
/// **On the node as it stands the catch rests on two seeds of the thousand** (D-195; #342). If a
/// later change leaves none, find a seed that carries it by CONTRIBUTING.md's pin rule. Do not
/// lower the assertion.
///
/// With D-278 and D-279 it still rests on two, seeds 577 and 781: over the thousand the variant fires
/// on 36 seeds, the check asks of those 2, and both are caught.
// PROPOSED(D-137): the retry takes effect, not only gets an answer.
#[test]
fn a_node_that_refuses_splits_once_its_refill_lands_leaves_the_retry_without_effect() {
    let run = if seeds() >= 1000 {
        seeds().min(1000)
    } else {
        share()
    };
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let found = sweep(run, |seed| {
        let report = shard::run_of(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::RefusedAfterRefill]),
        );
        let heal = report.last_fault_healed;
        let refused_after = report
            .driver
            .retried
            .iter()
            .filter(|retried| retried.refusal == Some(SplitRefusal::NotLive))
            .count();
        let asked = report.retries_asked();
        let old_reading = asked
            .iter()
            .find_map(|retried| retried.took_no_effect(heal, bound, as_first_written(retried)));
        (
            variant_violation(report.check()),
            refused_after,
            asked.len(),
            old_reading,
        )
    });
    let no_effect = |why: &Option<String>| {
        why.as_deref()
            .is_some_and(|why| why.contains("and took no effect"))
    };
    let fired = found.iter().filter(|f| f.1 > 0).count();
    let asked = found.iter().filter(|f| f.2 > 0).count();
    let failed = found.iter().filter(|f| f.0.is_some()).count();
    let caught = found.iter().filter(|f| no_effect(&f.0)).count();
    let old = found.iter().filter(|f| f.3.is_some()).count();
    let only_new = found
        .iter()
        .filter(|f| f.3.is_none() && no_effect(&f.0))
        .count();
    println!(
        "shard: RefusedAfterRefill over {run}: an asker refused `NoRangeId` and then `NotLive` on \
         {fired}, one D-092's check asks of on {asked}; failed {failed}, {caught} by the retry taking \
         no effect, {only_new} of them where the reading as first written passes; that reading \
         trips {old}"
    );
    if seeds() >= 1000 {
        assert!(
            fired > 0,
            "no asker refused `NoRangeId` was then refused `NotLive` over the thousand: the variant \
             was not seen firing"
        );
        assert!(
            caught > 0,
            "no asker's retry was read as taking no effect over the thousand"
        );
        assert!(
            only_new > 0,
            "the reading as first written trips every seed the retry's effect does: the pair no \
             longer shows what #222 asked of it"
        );
    }
}

/// The write bound read from the heal, D-076's "how long after the heal the range became writable
/// at all", kept beside the arm read from each range's first call (D-113 §5). The clients
/// are cut off from every node for the bound and 50 ms more of the 2.2 s window, the heal not moved:
/// a cluster nothing can write to for longer than the bound after the heal. No range's first call
/// in the history comes before the cut ends, so the arm from the first call is satisfied and this
/// arm is what is left to say so; where the 150 ms left complete nothing, the clients-wrote-nothing
/// arm speaks first. Above the 5 % of D-061 on every tier: 41 of 100 seeds, a uniform 41 of 50.
// D-113: §5's pair for the reading from the heal.
#[test]
fn clients_cut_off_past_the_bound_after_the_heal_are_caught_by_the_reading_from_the_heal() {
    let held = raft::election_max() * raft::LIVENESS_TIMEOUTS + Duration::from_millis(50);
    let run = share();
    let found = sweep(run, |seed| {
        let mut schedule = shard::Schedule::without_merges(seed);
        schedule.clients_held_off = Some(held);
        let report = shard::run_with(
            seed,
            schedule,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        variant_violation(report.check())
    });
    let failed = found.iter().flatten().count();
    let from_the_heal = found
        .iter()
        .flatten()
        .filter(|why| why.contains("after the last heal to complete a client write"))
        .count();
    println!(
        "shard: the clients cut off for {held:?} past the heal failed {failed}/{run} seeds, \
         {from_the_heal} of them first by the reading from the heal"
    );
    assert!(
        from_the_heal > 0,
        "no seed's first completion read as later than the bound from the heal"
    );
}

// --- The first Phase 3 seeds pinned, each asserting its mechanism (CONTRIBUTING.md).
//
// PROPOSED(D-131): the workload's shapes moved every seed's schedule but the one seed in eight that
// draws none. Of these pins, seeds 128, 8934 and 7949 draw none and did not move; 286, 368, 41, 643,
// 986, 463, 3291, 3870, 5303, 2097, 9 and 2272 moved. Each was found on a schedule with no shape on
// it, so each runs that one (`shard::Schedule::plain`, the schedule of the one seed in eight that
// draws no shape, and not the one the sweep runs for the twelve seeds that moved), byte for byte the
// trace it was pinned on, which D-131 measured by the traces' hashes. On the shaped schedule most of
// these pins fail, a shape having landed elsewhere in the run; seed 286's passes unchanged, its
// situation reached there as well. The rule's own case, read: what these pins were pinned for is
// kept, by running the schedule that reaches it. Seeds 707, 992, 5620, 16725 and 18925, at the end,
// are the first found on the shaped schedule, and run it.
//
// PROPOSED(D-127): the node's answers to the chunks it holds moved every schedule again, and every
// pin here was re-audited on D-127's tree, searching the plain and the shaped schedules' first ten
// thousand seeds with each pin's own conditions: seeds 463, 3291, 3870 and 5303, 2097, 9, 992 and
// 16725 moved to 1068, 9699, 9535, 329, 68, 1314 and 73, which carry their shapes; 368, 8934, 707,
// 5620, 18925 and 7949 are the absence with its reason; 2272 keeps its shape.
//
// PROPOSED(D-135): `Fault::MetaReorder` is drawn over the shaped schedule on every seed that draws
// a shape, so it moved those five and none of the plain schedule's. Re-read: seed 16725 still reaches
// its situation on the sweep's schedule and runs it unchanged. Seeds 707, 5620, 992 and 18925 no
// longer do, each for a reason its pin names, so each runs the schedule it was found on,
// `shard::Schedule::shaped`, the sweep's before the arm, and asserts its situation absent from the
// sweep's, so that the day the schedule reaches it again the test says so. Corrected after #240's
// review: the situation is asserted present on the shaped run first, so that a predicate that
// names something else, false on both schedules, fails there and does not pass as an absence.
//
// The Stage C integration (D-127, D-133, D-134, D-135 and D-137 together): D-127 audited the shaped
// schedule as the sweep drew it before the arm, so the pins it found there, 1314 and 73, run
// `shard::Schedule::shaped` by name, and so do D-137's 992 under `RefusedAfterRefill` and 1248,
// which still reach their shapes there. The sweep's schedule loses each of those four situations,
// so each pin asserts its situation absent from the sweep's (`absent_from_the_sweep`, D-135's rule,
// with its guard that the situation holds on the shaped run first). On the sweep's schedule seed
// 1314's restart arm's split is still refused `NoRangeId` on its node's new run, so its absence
// names the answer lost and the asker asking anew, not that refusal. Every other shape-drawn pin is
// an absence on both schedules: D-127's 707, 5620 and 18925; D-134's 16725 and D-137's 1032, each
// re-audited by a search of seeds 0 to 2 999 on both schedules and 3 000 to 9 999 on the sweep's
// that found its shape on no seed; and D-133's 13283, which the integration did not search, its
// shape having been found past the nightly's range, where D-132 counted the window on 2 of 60 226
// switches (13283 draws no shape, as one seed in eight does, so its two schedules are one, the
// plain one, and its two runs one run). 707, 16725, 18925 and 1032 assert it through
// `absent_from_both`, which has no run on this tree to assert its predicate true on first; 5620
// and 13283 compare the correct run with their variant's. Corrected at the integration's finish:
// this said that no pin was left whose situation the sweep's schedule alone lost and that
// `absent_from_the_sweep` went; four were, and it is back.
//
// D-143: the asker's change moved the schedules of the runs with an asker refused `NoRangeId` or an
// answer queued. Of these pins only 1314's failed at the gate's twenty and the premerge's thousand:
// its asker, asking anew after `SPLIT_RETRY`, was answered before the last heal and was no longer
// one D-092's check asks of. It is re-pinned on seed 448, on the sweep's own schedule, found by a
// search of seeds 0 to 9 999 on both. Every other pin here holds on D-143's tree as it stood.
//
// D-225: a store that was lost comes back by snapshots alone on the correct node. Four pins that need
// a lost store have a new seed, with the same shape on the correct node, and what is said of the old
// one above is history: 1068, 329 and 68 are 657, 313 and 300, on the plain schedule, and 992 under
// `RefusedAfterRefill` is 156, on the sweep's own. For 2147 and 1137 no other seed among 17 000 has
// the shape, and they run as they were found.

/// A shape-drawn pin's run on the schedule it was found on, [`shard::Schedule::shaped`]: the
/// sweep's before `Fault::MetaReorder` moved it.
// PROPOSED(D-135)
fn shaped_of(seed: u64, node: NodeVariants) -> shard::Report {
    shard::run_with(
        seed,
        shard::Schedule::shaped(seed),
        Variants::default(),
        node,
        RangeVariants::correct(),
    )
}

/// A shape-drawn pin's situation, absent from the sweep's schedule since `Fault::MetaReorder` moved
/// it: asserted absent, so that the day the schedule reaches it again this says so and the pin can
/// run the sweep's schedule again (CONTRIBUTING.md). `pinned` is the pin's correct run on the
/// schedule it was found on, and `reaches` must hold there first: a predicate false on the very run
/// the pin asserts its mechanism on would assert no absence at all (#240's review, seed 18925).
// PROPOSED(D-135)
fn absent_from_the_sweep(
    pinned: &shard::Report,
    what: &str,
    reaches: impl Fn(&shard::Report) -> bool,
) {
    absent_from_the_sweep_of(pinned, &sweep_without_moves(pinned.seed), what, reaches);
}

/// [`absent_from_the_sweep`] for a pin whose run carries variants: `sweep` is the same seed and the
/// same variants on the sweep's schedule.
// PROPOSED(D-135): the Stage C integration, D-137's variant pin beside D-135.
fn absent_from_the_sweep_of(
    pinned: &shard::Report,
    sweep: &shard::Report,
    what: &str,
    reaches: impl Fn(&shard::Report) -> bool,
) {
    let seed = pinned.seed;
    assert_eq!(sweep.seed, seed, "the sweep's run is the pin's seed");
    assert!(
        reaches(pinned),
        "seed {seed} does not reach {what} on the schedule it was found on: the predicate names \
         something else, and its absence from the sweep's schedule would assert nothing"
    );
    assert!(
        sweep
            .schedule
            .faults
            .iter()
            .any(|f| matches!(f, shard::Fault::MetaReorder { .. })),
        "seed {seed} draws no reorder arm: the sweep's schedule is the one the pin was found on"
    );
    assert!(
        !reaches(sweep),
        "seed {seed} reaches {what} again on the sweep's schedule: run the pin there (CONTRIBUTING.md)"
    );
}

/// A shape-drawn pin's situation, which PROPOSED D-127 moved its seed off: asserted absent from the
/// schedule it was found on, [`shard::Schedule::shaped`], where D-127 re-audited it, and from the
/// sweep's, where `Fault::MetaReorder` had already moved it (PROPOSED D-135), so that the day either
/// reaches it again this says so and the pin is upgraded back to its mechanism (CONTRIBUTING.md).
/// The correct system passes both runs.
// PROPOSED(D-127)
// PROPOSED(D-135): the Stage C integration, D-127 beside D-135.
fn absent_from_both(seed: u64, what: &str, reaches: impl Fn(&shard::Report) -> bool) {
    for (schedule, report) in [
        (
            "the shaped schedule",
            shaped_of(seed, NodeVariants::correct()),
        ),
        (
            "the sweep's schedule without moves",
            sweep_without_moves(seed),
        ),
    ] {
        report.check().unwrap();
        assert!(
            !reaches(&report),
            "seed {seed} reaches {what} again on {schedule}: upgrade the pin back to its \
             mechanism (CONTRIBUTING.md)"
        );
    }
}

/// Whether a split the restart arm asked was refused `NoRangeId` on its node's new run: the
/// situation seed 992 was pinned in.
// PROPOSED(D-135)
fn restart_arms_split_refused_no_range_id(report: &shard::Report) -> bool {
    report.no_range_ids().iter().any(|empty| {
        empty.restarted.is_some()
            && report
                .restart_arms
                .iter()
                .any(|arm| arm.victim == empty.node && arm.seq.is_some())
    })
}

/// Whether the restart arm's split, retried on its restarted node, took effect at that proposal, its
/// answer was dropped on the way to the asker, and the asker asked anew and was refused
/// `KeyOutsideSpan`: the situation seed 448 carries on the sweep's schedule since D-143 (seed 992's
/// until PROPOSED D-127, and seed 1314's on the shaped schedule until D-143). Seed 1314's absence
/// from the sweep's schedule named this and not the broad
/// [`restart_arms_split_refused_no_range_id`], which held there too.
// PROPOSED(D-135): the Stage C integration, D-127 beside D-135.
fn restart_arms_answer_lost_and_asked_anew(report: &shard::Report) -> bool {
    let records = report.records();
    report.restart_arms.iter().any(|arm| {
        let (Some(range), Some(seq)) = (arm.range, arm.seq) else {
            return false;
        };
        let Some((proposed, index)) =
            records
                .iter()
                .enumerate()
                .find_map(|(at, record)| match record.event {
                    TraceEvent::RaftProposed {
                        server,
                        client,
                        seq: of,
                        index,
                        ..
                    } if server == arm.victim && client == 96 << 32 && of == seq => {
                        Some((at, index))
                    }
                    _ => None,
                })
        else {
            return false;
        };
        let admin = raft::admin_addr(seq);
        records.iter().any(|record| {
            matches!(&record.event,
                TraceEvent::RangeSplit { index: at, range: of, .. } if *at == index && *of == range)
        }) && records[proposed..].iter().any(|record| {
            matches!(&record.event,
                TraceEvent::MessageDropped { from, to, .. }
                    if *from == raft::server_addr(arm.victim) && *to == admin)
        }) && report.driver.retried.iter().any(|retried| {
            retried.range == range && retried.refusal == Some(SplitRefusal::KeyOutsideSpan)
        })
    })
}

/// How many asks the admin of split `seq` sent before `refused` and how many at or after it.
// PROPOSED(D-135)
fn asks_around(report: &shard::Report, seq: u64, refused: Instant) -> (usize, usize) {
    let admin = raft::admin_addr(seq);
    report
        .records()
        .iter()
        .filter(|record| {
            matches!(&record.event, TraceEvent::MessageSent { from, .. } if *from == admin)
        })
        .fold((0, 0), |(before, after), record| {
            if record.at < refused {
                (before + 1, after)
            } else {
                (before, after + 1)
            }
        })
}

/// Whether the restart arm's split's asker spent all its asks before its first `NoRangeId` and
/// retried after it: the situation seed 18925 was pinned in. Its first `NoRangeId` came from a node
/// that had not restarted, so [`restart_arms_split_refused_no_range_id`] is false on its shaped run
/// as on the sweep's (#240's review).
///
/// A [`shard::Retried`] names the range, not the asker, and a split's left half keeps the range's
/// id, so another asker's first refusal on the arm's range can be the one read. What ties it to the
/// arm's asker is the asker's ask after it: only its own first `NoRangeId` gives it a thirteenth.
/// One case is left: the arm's own first `NoRangeId` on an earlier ask, and another asker's
/// landing between the arm's twelfth and thirteenth. That reads as the situation reached where it
/// is not: on the sweep's schedule a false alarm, never an absence that passes, and on the shaped
/// run the pin asserts the one retried split and its counts itself (#240's second review).
///
/// Since D-143 the twelve, `BOOTSTRAP * 4`, are the asker's whole count before its first
/// `NoRangeId` and no longer a budget its retries share: that refusal opens a window the asker
/// asks in until it closes, D-092's bound past the later of the heal and the refusal, where D-131
/// gave it twelve asks again. So the predicate reads the same asks, and what it names is an asker
/// whose count went on bounces and whose first `NoRangeId` came on its last ask, still retrying
/// after it, by the window now and by the count's restart before; only its own first `NoRangeId`
/// still gives it a thirteenth.
// PROPOSED(D-135)
// D-143: the twelve are the count before the first refusal; the retries ask until the window
// closes.
fn restart_arms_asker_spent_its_asks_before_its_first_no_range_id(report: &shard::Report) -> bool {
    let asks = usize::try_from(shard::BOOTSTRAP * 4).expect("small");
    report.restart_arms.iter().any(|arm| {
        let (Some(range), Some(seq)) = (arm.range, arm.seq) else {
            return false;
        };
        report
            .driver
            .retried
            .iter()
            .filter(|retried| retried.range == range)
            .any(|retried| {
                let (before, after) = asks_around(report, seq, retried.refused);
                before == asks && after >= 1
            })
    })
}

/// A pin's correct run, on the schedule it was found on ([`shard::Schedule::plain`]).
// PROPOSED(D-131)
fn pinned(seed: u64) -> shard::Report {
    pinned_of(
        seed,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// Seed 577 on the plain schedule (issue #401). Node 1 has lost its store. Range 44, which has the
/// key `k02`, was split from range 2, and node 3 has no replica of it yet, because it has not
/// applied the split. Node 2 leads range 44 and can commit nothing there until node 3 has that
/// replica, and it gets it only once range 2 has a leader again. Only node 2 can win range 2, since
/// node 3 asks for votes with a log that is too short, and its clock runs at a quarter of the true
/// rate. It stands three times, since the network drops a message of the first two elections. When
/// two seconds are over `k02` has no write. The run goes on for two steps, until none of the
/// range's keys is late, and passes. Range 2 gets its first write since the heal later still. No
/// reading asks for that one, so the run does not wait for it.
///
/// That is the node on which a stream of a snapshot ends with its leader's office
/// ([`before_offices`]). Where it goes on, this seed's schedule is another one: node 2 wins range 2
/// at its first try after the heal, and the run passes without any more time.
// D-268, D-270
#[test]
fn seed_577_a_range_that_only_a_slow_clock_can_win_gets_the_time_of_that_clock() {
    let now = pinned(577);
    assert_eq!((now.check(), now.checked.went_on), (Ok(()), Duration::ZERO));
    let report = pinned_before_offices(577, before_takes());
    let checked = &report.checked;
    let after_the_heal = |at: Instant| at.checked_duration_since(checked.last_heal);
    let first = checked.time_to_write_after_heal_of(b"k02");
    let mut replicas = Vec::new();
    let mut roles = Vec::new();
    let mut stands = Vec::new();
    let mut won = Vec::new();
    for record in &checked.records {
        match &record.event {
            TraceEvent::RangeCreated { range: 44, .. } => {
                let node = record.node.expect("a node makes it").get();
                replicas.push((node, after_the_heal(record.at)));
            }
            TraceEvent::RaftTerm {
                server: 2,
                range: 44,
                role,
                ..
            } => roles.push((*role, after_the_heal(record.at))),
            TraceEvent::RaftTerm {
                server: 2,
                range: 2,
                role: "pre-candidate",
                ..
            } => stands.extend(after_the_heal(record.at)),
            TraceEvent::RaftLeader {
                server, range: 2, ..
            } => won.extend(after_the_heal(record.at).map(|at| (*server, at))),
            _ => {}
        }
    }
    let ended = after_the_heal(checked.ended).expect("a run ends after its last heal");
    println!(
        "seed 577: the last heal at {:?}, the first write to k02 {first:?} after it, the run went on for {:?} \
         and ended {ended:?} after it; replicas of range 44: {replicas:?}; node 2 in it: {roles:?}; node 2 \
         stands for range 2 after the heal: {stands:?}; who wins it: {won:?}",
        checked.last_heal, checked.went_on
    );
    assert_eq!(report.check(), Ok(()));
    let over = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let first = first.expect("k02 is written");
    assert!(first > over);
    assert_eq!(checked.went_on, raft::election_max() * 2);
    // Node 2 leads range 44 over all of the two seconds, and node 3 gets its replica after them.
    assert!(matches!(roles.last(), Some(("leader", None))), "{roles:?}");
    let made: Vec<Duration> = (replicas.iter())
        .filter(|(node, _)| *node == 3)
        .map(|(_, at)| at.expect("not before the heal"))
        .collect();
    assert_eq!(made.len(), 1);
    assert!(over < made[0] && made[0] < first);
    // It gets it from the third election of node 2 in range 2, the first that anybody wins there.
    assert_eq!(stands.len(), 3);
    assert_eq!(won.len(), 1);
    let (winner, at) = won[0];
    assert_eq!(winner, 2);
    assert!(stands[2] < at && at < made[0] && first < ended);
}

/// A pin's run under the three sets, on the schedule it was found on.
// PROPOSED(D-131)
fn pinned_of(
    seed: u64,
    cores: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
) -> shard::Report {
    shard::run_with(
        seed,
        shard::Schedule::plain(seed),
        cores.into(),
        node,
        range,
    )
}

/// The variants that a pin's run takes, of the cores and of the range layer. The seeds that were
/// found since D-195 need no variant of the node.
type Sets = (Variants, RangeVariants);

/// The sets of the tree as it stands: none.
// D-252
fn as_it_stands() -> Sets {
    (Variants::default(), RangeVariants::correct())
}

/// The sets of a pin's run whose seed was found before D-249, and on all that came before it: what
/// D-249, D-250, D-251, D-262, D-278, D-279 and D-282 changed is off, and nothing else. Each of the seven
/// moves such a run by itself, so a seed that was found before them needs all ten variants.
// D-252, D-262, D-278, D-279, D-282
fn before_d249() -> Sets {
    let cores = [
        // D-250
        Variant::TakesWhileItStreams,
        Variant::WritesDuringAHandOver,
        // D-279
        Variant::ReadsBeforeADueTick,
        Variant::WaitingAnswersDoNotCount,
    ];
    let range = [
        // D-249
        RangeVariant::ClientTakesAnyRefusal,
        RangeVariant::SpanBeforeRecord,
        // D-251
        RangeVariant::PlaceholderNeverVotes,
        // D-262
        RangeVariant::OpenSplitsUnnamed,
        // D-278
        RangeVariant::TakesInARow,
        // D-282
        RangeVariant::MetaReadAtEachApply,
    ];
    (
        cores
            .iter()
            .fold(Variants::default(), |set, variant| set.with(*variant)),
        RangeVariants::of(&range),
    )
}

/// The sets of a pin's run whose seed was found before D-231, and on all that came before it: what
/// D-231 changed is off, and what came after it ([`before_d249`]), and nothing else.
// D-231, D-252
fn before_d231() -> Sets {
    let (cores, range) = before_d249();
    let cores = [
        Variant::ConfirmedReadWaitsForSuccess,
        Variant::JointEntryBesideAnOpenFence,
        Variant::LostStoreEndsTheOpenRound,
    ]
    .iter()
    .fold(cores, |set, variant| set.with(*variant));
    (cores, range)
}

/// The sets of a pin's run whose seed was found after D-252 and before D-262: what D-262, D-278,
/// D-279 and D-282 changed is off, and nothing else.
// D-262, D-278, D-279, D-282
fn before_names() -> Sets {
    let (cores, range) = before_takes();
    (cores, range.with(RangeVariant::OpenSplitsUnnamed))
}

/// The sets of a pin's run whose seed was found after D-262 and before D-278 and D-279, which came
/// together: what the two and D-282 changed is off, and nothing else.
// D-278, D-279, D-282
fn before_takes() -> Sets {
    let range = RangeVariants::of(&[RangeVariant::TakesInARow, RangeVariant::MetaReadAtEachApply]);
    (before_due_ticks(Variants::default()), range)
}

/// The sets of a pin's run whose seed was found after D-278 and D-279 and before D-282: what D-282
/// changed is off, and nothing else.
// D-282
fn before_walks() -> Sets {
    let range = RangeVariants::of(&[RangeVariant::MetaReadAtEachApply]);
    (Variants::default(), range)
}

/// [`pinned`] with these sets.
// D-252
fn pinned_with(seed: u64, (cores, range): Sets) -> shard::Report {
    pinned_of(seed, cores, NodeVariants::correct(), range)
}

/// The node on which a pin's seed was found, where a later rule for the stream of a snapshot took the
/// situation away: a stream ends there with the office of its leader. All else is as it stands.
// D-270
fn before_offices() -> NodeVariants {
    NodeVariants::of(&[NodeVariant::StreamOfOneOffice])
}

/// The schedule of a pin's run whose seed was found before D-277 and whose only move is the plain one:
/// the operator adds the node that the move brings as it did then, and all else is as it stands.
// D-277
fn before_count(seed: u64) -> shard::Schedule {
    let mut schedule = shard::Schedule::moving_plainly(seed);
    schedule.registers_uncounted = true;
    schedule
}

/// [`pinned_with`] on that node. A pin that still has its situation without it does not use this.
// D-270
fn pinned_before_offices(seed: u64, (cores, range): Sets) -> shard::Report {
    pinned_of(seed, cores, before_offices(), range)
}

/// D-195: the node set a pin's seed was found on: a node with no replica of a range drops a
/// client's request for it, as before D-195 (`UnheldLocalDropped`), so the clients' traffic and
/// the schedule are those the pin was written against. D-195's answers moved the pins that run
/// it off their situations; each asserts its mechanism on its seed as found and its situation
/// absent from the correct node's run ([`moved_by_d195`]). What later decisions changed is off
/// as well: [`node_as_found`] for the node, [`raft_as_found`] for the cores that such a run
/// takes, and [`ranges_as_found`] for its range set.
// D-195, D-212, D-213, D-215, D-217, D-219, D-220, D-226
fn as_found(node: NodeVariants) -> NodeVariants {
    node_as_found(node).with(NodeVariant::UnheldLocalDropped)
}

/// [`pinned`] as its seed was found ([`as_found`]).
// D-195
fn pinned_as_found(seed: u64) -> shard::Report {
    pinned_of_as_found(
        seed,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// [`pinned_of`] as its seed was found ([`as_found`]).
// D-195
fn pinned_of_as_found(
    seed: u64,
    cores: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
) -> shard::Report {
    pinned_of(
        seed,
        raft_as_found(cores),
        as_found(node),
        ranges_as_found(range),
    )
}

/// The correct system on the schedule that the sweep ran before it moved replicas, which every
/// seed pinned until then runs ([`shard::Schedule::without_moves`]).
// D-239
fn sweep_without_moves(seed: u64) -> shard::Report {
    shard::run_without_moves(
        seed,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// [`sweep_without_moves`] as its seed was found ([`as_found`]).
// D-195
fn run_as_found(seed: u64) -> shard::Report {
    shard::run_with(
        seed,
        shard::Schedule::without_moves(seed),
        raft_as_found(Variants::default()),
        as_found(NodeVariants::correct()),
        ranges_as_found(RangeVariants::correct()),
    )
}

/// [`shaped_of`] the correct node, as its seed was found ([`as_found`]).
// D-195
fn shaped_as_found(seed: u64) -> shard::Report {
    shard::run_with(
        seed,
        shard::Schedule::shaped(seed),
        raft_as_found(Variants::default()),
        as_found(NodeVariants::correct()),
        ranges_as_found(RangeVariants::correct()),
    )
}

/// A pin's situation, which D-195's answers moved its seed off: `found` is the pin's run as its
/// seed was found ([`as_found`]), where the pin asserts its mechanism and `reaches` must hold
/// first, since a predicate false on that run would assert no absence at all (#240's review);
/// `now` is the same seed on the same schedule with the correct node, where the situation is
/// asserted absent, so that the day it is reached again this says so (CONTRIBUTING.md).
// D-195
fn moved_by_d195(
    found: &shard::Report,
    now: &shard::Report,
    what: &str,
    reaches: impl Fn(&shard::Report) -> bool,
) {
    let seed = found.seed;
    assert_eq!(now.seed, seed, "the correct node's run is the pin's seed");
    assert!(
        reaches(found),
        "seed {seed} does not reach {what} as found: the predicate names something else, and \
         its absence from the correct node's run would assert nothing"
    );
    assert!(
        !reaches(now),
        "seed {seed} reaches {what} again on the correct node: run the pin there (CONTRIBUTING.md)"
    );
}

/// [`absent_from_the_sweep`] for a shape-drawn pin that D-195's answers moved off its situation
/// on the schedule it was found on too: `pinned` is its run there as its seed was found
/// ([`as_found`]), and the situation is asserted absent from the correct node's runs on that
/// schedule and on the sweep's.
// D-195
fn absent_from_the_sweep_and_as_it_stands(
    pinned: &shard::Report,
    what: &str,
    reaches: impl Fn(&shard::Report) -> bool,
) {
    absent_from_the_sweep(pinned, what, &reaches);
    let now = shaped_of(pinned.seed, NodeVariants::correct());
    now.check().unwrap();
    moved_by_d195(pinned, &now, what, &reaches);
}

/// Seed 286, no store refused, so D-128 and D-129 leave it where it is: node 1 restarts, leads
/// a range the driver then asks it to split, and holds no id, since a new run holds none until
/// its refill lands (SHARD.md §5's second rule). The split is refused `NoRangeId`
/// (D-092's A); range 0 grants the block within a minimum election timeout; the asker's retry
/// gets its answer. What the block's size cannot change (D-113 §8).
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed: no split is refused `NoRangeId` on it
/// now. So the pin runs the seed as it was found ([`as_found`]: such a request dropped, as before
/// D-195). Until D-231 it asserted a `NoRangeId` on a new run of any node with no store refused absent
/// from the correct node's run on the same schedule.
///
/// **D-231 brings such a refusal back, and not this one**: a leader serves a confirmed read after a
/// rejection too, and the run parts at the first such read. Node 1's new run is refused a split
/// again there, but range 0 had granted its block by then and the answer had not landed: the other
/// way to an empty block, which seed 368 was pinned for. So a refusal before any grant is what is
/// asserted absent from that run. Beside it stood the lowest plain schedule of seeds 0 to 7999 that
/// had this pin's whole mechanism on the correct node of that time, seed 2805, of ten.
///
/// **D-249 and D-250 each move seed 2805**: the clients' rules send a request elsewhere (D-249), or a
/// leader keeps the lead that it would have handed over (D-250), and stores are refused there. Its
/// schedule answers no split `NoRangeId` before a grant now, which is asserted, and it runs as it was
/// found ([`before_d249`]). At ten seeds of eight thousand a thousand miss the mechanism about one time
/// in four, and none of the first thousand has it as things stand: on two of them, 384 and 420, such a
/// split is refused twice, and the block comes later than a minimum election timeout (D-252).
// D-195: run as found; the situation asserted absent from the correct node's run.
// D-231: and seed 2805 on the correct node.
#[test]
fn seed_286_a_new_runs_empty_block_refuses_a_split_until_its_refill_lands() {
    let what = "a split on a node's new run refused `NoRangeId` before a block was granted to it";
    let refused_before_a_grant = |report: &shard::Report| {
        report
            .no_range_ids()
            .iter()
            .any(|empty| empty.restarted.is_some() && !empty.leased_since_restart)
    };
    let report = pinned_as_found(286);
    // D-195: the situation, absent from the correct node's run.
    let now = pinned(286);
    now.check().unwrap();
    moved_by_d195(&report, &now, what, refused_before_a_grant);
    a_new_runs_empty_block_refuses_a_split(&report, 1);
    // D-231, D-252: the mechanism on the node before D-249, and absent from the correct node's run.
    let report = pinned_with(2805, before_d249());
    a_new_runs_empty_block_refuses_a_split(&report, 1);
    let now = pinned_with(2805, before_walks());
    now.check().unwrap();
    moved_by_d195(&report, &now, what, refused_before_a_grant);
    // D-282: as things stand eight of the first thousand reach the situation, and so does seed 2805 again.
    // On one of them the whole mechanism holds, and the pin runs there.
    a_new_runs_empty_block_refuses_a_split(&pinned(874), 3);
    let now = pinned(2805);
    now.check().unwrap();
    assert!(
        refused_before_a_grant(&now),
        "seed 2805 no longer reaches {what}: assert its absence (CONTRIBUTING.md)"
    );
}

/// The mechanism of seed 286's pin: the one `NoRangeId` of the run is `node`'s, on a new run of it
/// that no block was granted to yet.
// D-113
fn a_new_runs_empty_block_refuses_a_split(report: &shard::Report, node: u64) {
    report.check().unwrap();
    assert!(report.refusals().is_empty(), "no store refused");
    let empties = report.no_range_ids();
    assert_eq!(empties.len(), 1, "one `NoRangeId`: {empties:?}");
    let empty = empties[0];
    assert_eq!(empty.node, node);
    assert!(empty.restarted.is_some(), "its node restarted before it");
    assert!(!empty.leased_since_restart, "no block granted since then");
    assert!(
        empty.leased_within,
        "the refill landed within a minimum election timeout"
    );
    assert_eq!(empty.taken, 0, "and no id had been taken from anything");
    assert!(
        report.driver.retried.iter().all(|retried| retried.answered),
        "the asker's retry got its answer: {:?}",
        report.driver.retried
    );
}

/// Seed 368, no store refused and uniformly scheduled, so the asker's retry is asked of too:
/// the other way a split finds an empty block. Range 0 has already granted node 2's block,
/// traced before the refusal, and the answer has not reached the node, so the node still holds
/// no id. Trace says a block was granted; the node says `NoRangeId`; neither is wrong
/// (D-113 §8).
///
/// **PROPOSED D-127 moved the seed off the shape**: with the node answering the chunks it holds,
/// seed 368's run answers no split `NoRangeId` at all, and no plain schedule of the first ten
/// thousand that the correct system passes on D-127's tree answers one in this pin's shape, every
/// condition asserted here holding at once. The pin is the absence with its reason: no `NoRangeId` on this seed came after
/// a block was granted to its node, so the day one does, this says so and the pin is upgraded back
/// to its mechanism. Seed 286's pin keeps D-113 §8's other way to an empty block.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_368_a_grant_whose_answer_has_not_landed_still_refuses_a_split() {
    let report = pinned(368);
    report.check().unwrap();
    let empties = report.no_range_ids();
    assert!(
        empties.iter().all(|empty| !empty.leased_since_restart),
        "seed 368 answers a `NoRangeId` after a block was granted to its node again: {empties:?}; \
         upgrade the pin back to its mechanism (PROPOSED D-113 §8)"
    );
}

/// Whether some node, once its store was refused, installed a right half and then the range the
/// half was split from, so that the parent's switch met the half beside it: the shape seed 41 is
/// pinned for, on whichever node and range.
// D-195: the situation, where the pin's absence counted the stores refused.
fn a_right_half_installed_before_its_parent(report: &shard::Report) -> bool {
    let records = report.records();
    let parents: BTreeMap<u64, u64> = records
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RangeSplit { range, right, .. } => Some((right, range)),
            _ => None,
        })
        .collect();
    let mut refused: BTreeSet<u64> = BTreeSet::new();
    let mut installed: BTreeSet<(u64, u64)> = BTreeSet::new();
    records.iter().any(|record| match record.event {
        TraceEvent::RaftRefused { server, .. } => {
            installed.retain(|(node, _)| *node != server);
            refused.insert(server);
            false
        }
        TraceEvent::RangeCreated {
            range,
            cause: RangeCause::Snapshot,
            ..
        } => {
            let Some(node) = node_of(record).filter(|node| refused.contains(node)) else {
                return false;
            };
            installed.insert((node, range));
            installed
                .iter()
                .any(|(at, half)| *at == node && parents.get(half) == Some(&range))
        }
        _ => false,
    })
}

/// Seed 41, the first seed the sweep failed on (D-113, (a)): node 2 is refused, its placeholder of
/// the right half 19 is installed, and then its re-seeded range 2 is, whose switch replaced
/// configuration's `[k, l)` and took 19's keys with it, so node 2 later led 19's right half and
/// answered `k15` with nothing. Since #200 the switch replaces the snapshot's span and the run is
/// green (D-128). The pin runs the node as it was found, whose re-seed makes range 2
/// (`ReseedMakesUserRanges`, in [`node_as_found`]). The correct node's makes no user range (D-225).
/// The case `Worse` of `ranges::ways` has an install that removes a right half's keys, and check
/// 8's install clause names it there. Since D-130 a right half made on a quarantined parent is
/// quarantined, which moved this seed's schedule: a second store, node 1's, is refused after node
/// 2's, and node 2's is the first and the one this pins.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed: node 2's store was not refused on it
/// then. So the pin runs the seed as it was found ([`as_found`]: such a request dropped, as before
/// D-195), and asserts a right half installed on a refused node before the range it was split from,
/// of any node and range (`a_right_half_installed_before_its_parent`), absent from the correct
/// node's run on the same schedule, so that the day that run reaches it again this says so and the
/// pin is upgraded back to it (CONTRIBUTING.md).
///
/// **Re-audited under D-252**: that run refuses two stores again, node 2's and then node 1's, and
/// installs no right half on either before the range that it was split from. Other seeds do as
/// things stand, 144 of the first thousand. Seed 4 is the first of them. It is asserted beside, and
/// it passes every check: the install of the range takes no key of the right half beside it. Seed 2
/// was the first until D-262 moved it, seed 19 until D-270 did, and seed 11 until D-278 and D-279 did.
/// The three have the situation as they were found, and not as things stand.
// D-195: run as found; the situation asserted absent from the correct node's run.
// D-252: and asserted of seed 2 as things stand.
// D-262: of seed 19, and of seed 2 as it was found.
// D-270: of seed 11, and of seeds 2 and 19 as they were found.
// D-278, D-279: of seed 4, and of seed 11 as it was found.
#[test]
fn seed_41_an_install_onto_a_reseeded_replica_keeps_the_right_half_beside_it() {
    let report = pinned_as_found(41);
    // D-195: the situation, absent from the correct node's run.
    let now = pinned(41);
    now.check().unwrap();
    moved_by_d195(
        &report,
        &now,
        "a right half installed on a refused node before the range it was split from",
        a_right_half_installed_before_its_parent,
    );
    // D-252, D-262, D-270, D-278, D-279: the situation as things stand, and on the seeds before as found.
    for (seed, has_it) in [
        (2, pinned_before_offices(2, before_names())),
        (19, pinned_before_offices(19, before_takes())),
        (11, pinned_with(11, before_takes())),
        (4, pinned(4)),
    ] {
        assert!(
            a_right_half_installed_before_its_parent(&has_it),
            "seed {seed} installs no right half on a refused node before the range it was split \
             from: re-audit the pin (CONTRIBUTING.md)"
        );
        has_it.check().unwrap();
    }
    for seed in [2, 19, 11] {
        let moved = pinned(seed);
        moved.check().unwrap();
        assert!(
            !a_right_half_installed_before_its_parent(&moved),
            "seed {seed} installs a right half on a refused node before the range it was split from \
             again: run the pin there (CONTRIBUTING.md)"
        );
    }
    report.check().unwrap();
    let refused = report.refusals();
    assert_eq!(refused.len(), 2, "two stores refused: {refused:?}");
    let node = refused[0].0;
    assert_eq!(node, 2, "node 2's is the first: {refused:?}");
    let created = |of: u64| {
        report.records().iter().position(|record| {
            record.node.map(|at| u64::from(at.get())) == Some(node)
                && matches!(&record.event, TraceEvent::RangeCreated {
                    range,
                    cause: ananke_env::RangeCause::Snapshot,
                    ..
                } if *range == of)
        })
    };
    let (right, parent) = (created(19), created(ananke_sim::ranges::FIRST_RANGE));
    assert!(
        right.is_some() && right < parent,
        "the right half's install comes first: {right:?}, {parent:?}"
    );
}

/// Seeds 128, 643 and 986, where the sweep found D-113's (b): a leader whose followers were both
/// quarantined, reads no round could confirm, and each client's retry a registration, until
/// `READS_OUTSTANDING`. #200 moved 128 and 643 off it: with no right half's keys taken, each has
/// one store refused where it had two, and D-130 left that as it was. D-130 moved 986 off it: with
/// a right half made on a quarantined parent now quarantined, it has one store refused where it had
/// two. So no leader on any of the three is left unable to confirm a read, and
/// `UnconfirmableReadKept` has nothing to keep. The situation is absent, asserted, with those
/// reasons; seed 463 carried it until PROPOSED D-127, seed 1068 until D-225, and seed 657 carries
/// it now.
///
/// PROPOSED D-127 moved all three again: with the node answering the chunks it holds, none of
/// them had a store refused at all, where each had one.
///
/// **Re-audited under D-221**: D-209 brings seed 643 back to one store refused, node 1's, whose
/// log a crash damaged. So the reason is #200's again, and it is asserted for all three: a store's
/// refusal alone makes a follower that cannot vote, and a leader needs two of them to be left
/// unable to confirm a read.
///
/// **D-249, D-250 and D-251 bring seed 128 back to two**, node 1's and then node 3's, which led.
/// Node 2 alone can vote after that, so no range elects a leader again, and there is none to be left
/// so. That is asserted for this seed (D-252).
///
/// **D-262 moves all three.** The three run as they were found, with everything above asserted there.
/// Before D-278 and D-279 643 and 986 refuse no store there, 128 refuses two, and none of the three
/// leaves a leader so. **As things stand** 128 and 643 refuse one store each and 986 none, and on 128 a
/// leader refuses reads that no round can confirm. That is not this pin's mechanism in full, for a
/// server that keeps such reads (`UnconfirmableReadKept`) passes there. Seed 657's pin holds that.
// PROPOSED(D-127): no store refused on any of the three.
// D-221: one on seed 643, and one leaves no leader so.
// D-252: two on seed 128, and no leader after the second.
// D-262: run as found; and what the three do as things stand.
#[test]
fn seeds_128_643_and_986_no_longer_reach_a_leader_that_cannot_confirm_a_read() {
    for seed in [128, 643, 986] {
        // D-270: seed 128 as it was found, on the node of its time.
        let report = if seed == 128 {
            pinned_before_offices(seed, before_names())
        } else {
            pinned_with(seed, before_names())
        };
        report.check().unwrap();
        // D-252: two on seed 128, and nobody is elected to lead after the second.
        let refused: Vec<u64> = report.refusals().iter().map(|refusal| refusal.0).collect();
        assert!(
            if seed == 128 {
                refused == [1, 3]
            } else {
                refused.len() < 2
            },
            "seed {seed} refuses {refused:?}: at most one is let pass, and on seed 128 exactly the \
             two of nodes 1 and 3"
        );
        let second = report
            .records()
            .iter()
            .enumerate()
            .filter(|(_, record)| matches!(record.event, TraceEvent::RaftRefused { .. }))
            .nth(1);
        if let Some((second, _)) = second {
            assert!(
                !report.records()[second..]
                    .iter()
                    .any(|record| matches!(record.event, TraceEvent::RaftLeader { .. })),
                "seed {seed} elects a leader with two stores refused, which can leave it with no \
                 follower that can vote"
            );
        }
        assert!(
            !leaves_a_read_no_round_can_confirm(&report),
            "seed {seed} reaches a read no round can confirm again: pin it on its mechanism"
        );
        let (cores, ranges) = before_names();
        pinned_of(
            seed,
            cores.with(Variant::UnconfirmableReadKept),
            NodeVariants::correct(),
            ranges,
        )
        .check()
        .unwrap_or_else(|why| panic!("seed {seed} has a read to keep again: {why}"));
        // D-262, D-270: as things stand. Seed 128 left such a read under D-262, and it does not since a
        // stream outlives its leader's office.
        if seed == 128 {
            let before = pinned_before_offices(seed, before_takes());
            assert!(leaves_a_read_no_round_can_confirm(&before), "seed 128");
        }
        // D-278, D-279: before the two and as things stand. The stores refused, and whether such a read
        // is left, on each.
        let (two, one, none) = ((2, false), (1, false), (0, false));
        // D-282: and before that entry. As things stand seed 128 has two stores refused beside its read.
        let (before, before_the_walks, stands) = match seed {
            128 => (two, (1, true), (2, true)),
            643 => (none, one, none),
            _ => (none, none, none),
        };
        for ((cores, ranges), expected) in [
            (before_takes(), before),
            (before_walks(), before_the_walks),
            (as_it_stands(), stands),
        ] {
            let now = pinned_with(seed, (cores, ranges));
            now.check().unwrap();
            assert_eq!(
                (
                    now.refusals().len(),
                    leaves_a_read_no_round_can_confirm(&now)
                ),
                expected,
                "seed {seed}: the stores refused, and whether a read is left that no round can \
                 confirm: re-audit the pin (CONTRIBUTING.md)"
            );
            let kept = cores.with(Variant::UnconfirmableReadKept);
            let kept = pinned_of(seed, kept, NodeVariants::correct(), ranges);
            kept.check().unwrap_or_else(|why| {
                panic!("seed {seed} catches the variant again: run seed 657's pin there: {why}")
            });
        }
    }
}

/// Seed 657, D-113's (b) where it stands since a re-seed makes no user range (D-225): two stores
/// refused and a leader left unable to confirm a read, which it refuses at the step and drops
/// (D-129). Under `UnconfirmableReadKept` nothing answers them, the clients' retries pile up and
/// the run fails at `READS_OUTSTANDING`. Seed 657 is the lowest of the plain schedules with
/// two stores refused and the variant caught there, and it runs on the correct node.
///
/// Seeds 128, 643, 986, 463 and 1068 were it before. D-195 had moved the last one off the shape,
/// and the pin ran it as it was found.
///
/// **D-249, D-250 and D-251 each move seed 657**: one store is refused there now, node 3's, and no
/// leader is left unable to confirm a read, which is asserted. So it runs as it was found
/// ([`before_d249`]). Beside it stood the lowest of the first thousand that had the mechanism then, seed
/// 262 (D-252), and after it seed 137 (D-262). Both run as they were found.
///
/// **D-278 and D-279 bring seed 657 back to it**, so the pin runs it as things stand again. 220, 367, 794
/// and 827 of the first thousand have it too.
// PROPOSED(D-127): re-pinned from seed 463, whose schedule D-127 moved.
// D-225: re-pinned from seed 1068, and on the correct node again.
// D-278, D-279: seed 657 as things stand, and seed 137 as it was found.
#[test]
fn seed_657_a_leader_refuses_the_reads_it_can_never_confirm() {
    a_leader_refuses_reads_that_no_round_can_confirm(657, before_d249());
    a_leader_refuses_reads_that_no_round_can_confirm(262, before_names());
    a_leader_refuses_reads_that_no_round_can_confirm(137, before_takes());
    // D-252, D-262, D-278, D-279: the situation, absent from the correct node's runs as they stand.
    for seed in [262, 137] {
        let now = pinned(seed);
        now.check().unwrap();
        assert!(
            !leaves_a_read_no_round_can_confirm(&now),
            "seed {seed} reaches a read that no round can confirm again: run the pin there \
             (CONTRIBUTING.md)"
        );
    }
    // D-278, D-279: the pin's own seed has the mechanism again.
    a_leader_refuses_reads_that_no_round_can_confirm(657, as_it_stands());
}

/// Whether a leader of `report`'s run refused a read, or was left with too few followers that can
/// vote to confirm one.
fn leaves_a_read_no_round_can_confirm(report: &shard::Report) -> bool {
    report.records().iter().any(|record| {
        matches!(
            record.event,
            TraceEvent::RaftReadRefused { .. }
                | TraceEvent::RaftReadsConfirmable {
                    confirmable: false,
                    ..
                }
        )
    })
}

/// The mechanism of seed 657's pin, on `seed` with these sets.
// D-129
fn a_leader_refuses_reads_that_no_round_can_confirm(seed: u64, (cores, range): Sets) {
    let report = pinned_with(seed, (cores, range));
    report.check().unwrap();
    assert_eq!(report.refusals().len(), 2, "two stores refused");
    let refused = report
        .records()
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RaftReadRefused { .. }))
        .count();
    assert!(refused > 0, "no read was refused");
    assert!(
        report.records().iter().any(|record| matches!(
            record.event,
            TraceEvent::RaftReadsConfirmable {
                confirmable: false,
                ..
            }
        )),
        "no leader was traced unable to confirm a read"
    );
    let why = pinned_of(
        seed,
        cores.with(Variant::UnconfirmableReadKept),
        NodeVariants::correct(),
        range,
    )
    .check()
    .expect_err("the variant fails the seed");
    assert!(
        why.contains("registered reads"),
        "the violation seed {seed} is pinned for: {why}"
    );
}

/// The node that traced `record`, as the checks number it.
fn node_of(record: &TraceRecord) -> Option<u64> {
    record.node.map(|node| u64::from(node.get()))
}

/// Whether some node of `records` restated a replica of a right half at a start, in
/// `RangesRestated`, before any node had traced the split that makes it or a creation of it, and
/// then granted a vote or a pre-vote for it having traced no split, creation or placeholder of it
/// itself: the window seeds 3291 and 9699 are pinned for, on whichever node and range.
// D-195: the situation, where the pin's absence named node 3 and range 51.
fn grants_for_a_replica_restated_before_its_split(records: &[TraceRecord]) -> bool {
    // The right halves some node has traced, and those each node has.
    let mut traced: BTreeSet<u64> = BTreeSet::new();
    let mut traced_by: BTreeSet<(u64, u64)> = BTreeSet::new();
    // The replicas restated before any node had traced their split, by node.
    let mut early: BTreeSet<(u64, u64)> = BTreeSet::new();
    for record in records {
        let Some(node) = node_of(record) else {
            continue;
        };
        match &record.event {
            TraceEvent::RangeSplit { right: range, .. }
            | TraceEvent::RangeCreated { range, .. } => {
                traced.insert(*range);
                traced_by.insert((node, *range));
            }
            TraceEvent::RangeReplicaCreated { range } => {
                traced_by.insert((node, *range));
            }
            TraceEvent::RangesRestated { ranges, .. } => early.extend(
                ranges
                    .iter()
                    .filter(|range| {
                        **range > ananke_sim::ranges::FIRST_RANGE && !traced.contains(range)
                    })
                    .map(|range| (node, *range)),
            ),
            TraceEvent::RaftVote {
                range,
                granted: true,
                ..
            } if early.contains(&(node, *range)) && !traced_by.contains(&(node, *range)) => {
                return true;
            }
            _ => {}
        }
    }
    false
}

/// The window seed 3291 showed, the sweep's first failure of check 20 on the correct system, at
/// the nightly's ten thousand, and seed 88 the payload oracle (D-113 §5): a node commits
/// a split, crashes with the apply's batch durable and neither `RangeSplit` nor `RangeCreated`
/// traced, and at its restart restates a replica of the right half before any node has traced
/// that split. It then grants for it, from a core and not from a placeholder, and no node ever
/// hears of a creation on it. Check 20 read only `RangeCreated`, and named the grant a node's
/// that holds no replica; with the trace's `RangesRestated` taken out, the fold says so again.
///
/// On seed 3291 it was node 3, range 27's split at 122 and right half 30. PROPOSED D-127's
/// answers to the chunks a node holds moved that schedule off the window, and seed 9699 is the
/// one of the plain schedules' first ten thousand to carry it on D-127's tree: node 3 commits
/// range 2's split at 84, crashes before tracing it, restates its replica of right half 51 at
/// its restart before any node has traced the split, and grants 51's pre-vote. The fold without
/// `RangesRestated` flags two other seeds there, 1006 and 7319, and on both a node traced the
/// split before the restatement.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed. So the pin runs the seed as it was
/// found ([`as_found`]: such a request dropped, as before D-195), and asserts the window, on any
/// node and range (`grants_for_a_replica_restated_before_its_split`), absent from the correct
/// node's run on the same schedule, so that the day that run reaches it again this says so and the
/// pin is upgraded back to it (CONTRIBUTING.md).
// PROPOSED(D-127): re-pinned from seed 3291, whose schedule D-127 moved.
// D-195: run as found; the situation asserted absent from the correct node's run.
#[test]
fn seed_9699_a_replica_restated_before_any_node_traced_its_split_may_grant() {
    let (seed, node, parent, right, split) = (9699, 3, 2, 51, 84);
    let report = pinned_as_found(seed);
    // D-195: the situation, absent from the correct node's run.
    let now = pinned(seed);
    now.check().unwrap();
    moved_by_d195(
        &report,
        &now,
        "a grant for a replica restated before any node traced its split",
        |report| grants_for_a_replica_restated_before_its_split(report.records()),
    );
    report.check().unwrap();
    let records = report.records();
    let on_node = |record: &TraceRecord| node_of(record) == Some(node);
    let after = |from: usize, what: &str, want: &dyn Fn(&TraceRecord) -> bool| {
        records[from..]
            .iter()
            .position(want)
            .map(|at| from + at)
            .unwrap_or_else(|| panic!("seed {seed} no longer reaches {what}: read its trace"))
    };
    let at = |what: &str, want: &dyn Fn(&TraceRecord) -> bool| after(0, what, want);
    let committed = at("the node's commit of the split", &|record| {
        on_node(record)
            && matches!(record.event, TraceEvent::RaftCommit { range, index, .. }
                if range == parent && index == split)
    });
    let crashed = after(committed, "the node's crash", &|record| {
        matches!(record.event, TraceEvent::NodeCrashed { node: crashed }
            if u64::from(crashed.get()) == node)
    });
    let recovered = at("the restatement of the right half", &|record| {
        matches!(record.event, TraceEvent::RaftRecovered { server, range, applied, .. }
            if server == node && range == right && applied == split)
    });
    let restated = at("`RangesRestated` naming the right half", &|record| {
        on_node(record)
            && matches!(&record.event, TraceEvent::RangesRestated { ranges, .. }
                if ranges.contains(&right))
    });
    let first_traced = at("the split's first trace, on any node", &|record| {
        matches!(record.event, TraceEvent::RangeSplit { right: traced, .. }
            | TraceEvent::RangeCreated { range: traced, .. } if traced == right)
    });
    let granted = at("the node's grant", &|record| {
        on_node(record)
            && matches!(record.event, TraceEvent::RaftVote { range, granted: true, .. }
                if range == right)
    });
    assert!(
        committed < crashed
            && crashed < recovered
            && recovered < restated
            && restated < first_traced
            && first_traced < granted,
        "the window's order: commit {committed}, crash {crashed}, restated replica {recovered}, \
         `RangesRestated` {restated}, the split's first trace {first_traced}, grant {granted}"
    );
    assert!(
        !records[..granted].iter().any(|record| on_node(record)
            && matches!(record.event,
                TraceEvent::RangeSplit { right: range, .. }
                | TraceEvent::RangeCreated { range, .. }
                | TraceEvent::RangeReplicaCreated { range }
                    if range == right)),
        "node {node} traced the split, a creation or a placeholder of range {right} before the \
         grant: the window is gone from this seed"
    );
    let without: Vec<TraceRecord> = records
        .iter()
        .filter(|record| !matches!(record.event, TraceEvent::RangesRestated { .. }))
        .cloned()
        .collect();
    let old_reading = invariants::folded(&without)
        .verdict_of(Fold::PlaceholderGrants)
        .expect_err("the restatement is what check 20 holds this grant by");
    assert!(
        old_reading.contains(&format!("node {node} granted range {right}'s pre-vote"))
            && old_reading.contains("from a node that holds no replica of it"),
        "the violation the old reading made of it: {old_reading}"
    );
}

/// Whether an install made a range anew on an isolated node, decided inside the isolation and
/// traced after it, where the node had lost an earlier replica of that range whose term it traced
/// before the isolation: seed 2147's shape, on whichever node and range.
// D-195: the situation, where the pin's absence named node 3 and range 30.
fn an_install_decided_inside_an_isolation_and_traced_after_it(report: &shard::Report) -> bool {
    let records = report.records();
    let isolations = &report.checked.isolations;
    isolations.iter().any(|&(node, from, until)| {
        records.iter().any(|record| {
            let TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                ..
            } = record.event
            else {
                return false;
            };
            node_of(record) == Some(node)
                && from < record.decided
                && record.decided <= until
                && record.at > until
                && records.iter().any(|earlier| {
                    earlier.decided <= from
                        && matches!(earlier.event, TraceEvent::RaftTerm { server, range: of, .. }
                            if (server, of) == (node, range))
                })
        })
    })
}

/// Seed 2147 on the plain schedule, which PROPOSED D-127's re-audit found failing the correct
/// system on its tree and passing on c5cd18d: "pre-vote: server 3 raised its term from 4 to 5
/// while isolated from Instant(6.088s) to Instant(6.441s)". A defect of the check. Node 3 led
/// range 30 at term 4, crashed at 5.336 s over a rotted log block and was refused at 5.487 s,
/// which left range 30 a placeholder with no core. Its `snapshot` task made the installs of
/// ranges 1, 28, 19, 2 and 29 first, and range 30's, of a term-5 stream whose chunks reached the
/// node before it was cut off at 6.088 s, was decided at 6.389 s, inside the isolation, and
/// traced at 6.449 s, after it. The decided reading took the window's start from the term-4
/// replica the refusal had taken away and its end from the install, while the skip and the
/// creation clause read the creation's trace time, past the window. A replica created inside
/// the window now begins it at the term its creation wrote (`created_term_by` in `sim/raft.rs`; its
/// unit test plants the reading before). This pin asserts the shape and that the run passes.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed. So the pin runs the seed as it was
/// found ([`as_found`]: such a request dropped, as before D-195), and asserts an install decided
/// inside an isolation and traced after it, on any node and range
/// (`an_install_decided_inside_an_isolation_and_traced_after_it`), absent from the correct node's
/// run on the same schedule, so that the day that run reaches it again this says so and the pin is
/// upgraded back to it (CONTRIBUTING.md).
///
/// **No other seed takes its place yet** (D-225). The correct node was searched for the same
/// situation on the first 17,000 seeds, each on the plain schedule and on the sweep's, and not one
/// has it (runs 51805921695 and 51808735074). So the seed stays as it was found, on a node that
/// makes the user ranges again (`ReseedMakesUserRanges`, in [`node_as_found`]). The reading itself
/// is held without a seed by the unit test of `created_term_by`.
// PROPOSED(D-127): a creation inside the window, by the reading's clock, starts it.
// D-195: run as found; the situation asserted absent from the correct node's run.
// D-225: how far another seed was looked for.
#[test]
fn seed_2147_an_install_decided_inside_an_isolation_begins_it_at_the_term_it_wrote() {
    let (seed, node, range) = (2147, 3, 30);
    let report = pinned_as_found(seed);
    // D-195: the situation, absent from the correct node's run.
    let now = pinned(seed);
    now.check().unwrap();
    moved_by_d195(
        &report,
        &now,
        "an install that remakes a lost replica, decided inside an isolation and traced after it",
        an_install_decided_inside_an_isolation_and_traced_after_it,
    );
    report.check().unwrap();
    let checked = &report.checked;
    let records = report.records();
    let on_node = |record: &TraceRecord| node_of(record) == Some(node);
    let (from, until, created) = checked
        .isolations
        .iter()
        .filter(|(server, ..)| *server == node)
        .find_map(|&(_, from, until)| {
            records
                .iter()
                .find(|record| {
                    on_node(record)
                        && matches!(record.event, TraceEvent::RangeCreated {
                            range: made, cause: RangeCause::Snapshot, ..
                        } if made == range)
                        && from < record.decided
                        && record.decided <= until
                        && record.at > until
                })
                .map(|created| (from, until, created))
        })
        .unwrap_or_else(|| {
            panic!(
                "seed {seed} no longer decides an install of range {range} on node {node} inside \
                 an isolation and traces it after: read its trace"
            )
        });
    let term_of = |record: &TraceRecord| match record.event {
        TraceEvent::RaftTerm {
            server,
            range: of,
            term,
            ..
        } if server == node && of == range => Some(term),
        _ => None,
    };
    let led = records
        .iter()
        .filter(|record| record.decided <= from)
        .filter_map(|record| term_of(record).map(|term| (record.at, term)))
        .last();
    let refused = records.iter().find(|record| {
        matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == node)
            && record.at <= from
            && led.is_some_and(|(at, _)| at < record.at)
    });
    let restated = records
        .iter()
        .filter(|record| record.at > created.at)
        .find_map(term_of);
    let stream = checked
        .install_stream_terms()
        .get(&(node, range, created.at))
        .copied();
    assert_eq!(
        (
            led.map(|(_, term)| term),
            refused.is_some(),
            stream,
            restated
        ),
        (Some(4), true, Some(5), Some(5)),
        "the shape: node {node}'s replica of range {range} at term 4 before the window, its \
         refusal after that and before the window, and the install's stream and restatement at \
         term 5"
    );
    assert_eq!(
        checked.isolation_keeps_its_term_by(raft::RecordTime::Decided, node, from, until),
        Ok(())
    );
}

/// Seed 6773 on the plain schedule, the other seed PROPOSED D-127's re-audit found failing the
/// correct system on its tree and passing on c5cd18d: "liveness: no client write to k08 completed
/// after the last heal at Instant(4.152s)". The per-key reading counts as a wedge a write no
/// system can complete. The only post-heal write to `k08` in the history, a put called at
/// 4.239 s, reached node 3, which still led range 30, `[k08, k11)`, at term 3 and proposed it at
/// index 105 at 4.245 s; node 1 had won term 4 at 4.243 s, and node 3 truncated 105 at 4.247 s.
/// A write gets one try (`WRITE_TIMEOUT`, D-131's `ask_once`), so its client gave up at 4.299 s
/// and its call stays open; the run ends 2.113 s after that call, past the 2 s bound, which takes
/// away the exemption for a pending write on a range shown live. The range was live: under node
/// 1 it completed writes to `k09` and `k10` after that call and served `k08`'s reads to the end.
/// The client's next write to `k08`, at 5.581 s, was sent to node 4, which holds no replica of
/// range 30, and went unanswered under one try, so no leader proposed it and it left no
/// operation.
///
/// Whether a write the trace shows truncated before any apply is evidence for its key is a
/// design question the documents do not settle, asked of the owner in D-127 (Q1, #250); this
/// pin holds the shape and the verdict until then, so the day either moves it says so.
///
/// `Report::check` stops at its first violation, so while this pin stands the checks after the
/// write bound are asked of the run here directly (D-127's second review, F3): the timer check
/// on every live range, the shape, the meta convergence bound, D-092's retries and #45's kinds;
/// and, since the Stage C integration, check 8's right half's clause under reading R, which
/// the sweep's verdict asks after `check` (PROPOSED D-141).
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed: no client writes `k08` after the heal
/// now. So the pin runs the seed as it was found ([`as_found`]: such a request dropped, as before
/// D-195), and asserts that the correct node's run on the same schedule passes, and that no key of
/// it, whichever, has its writes after the heal read as a wedge, so that the day that run reaches
/// it again this says so and the pin is upgraded back to it (CONTRIBUTING.md).
// PROPOSED(D-127): an open question for the owner, the shape held until the ruling.
// D-195: run as found; the situation asserted absent from the correct node's run.
#[test]
fn seed_6773_a_keys_only_post_heal_write_truncated_by_an_election_is_read_as_a_wedge() {
    let (seed, leader, range, index, term) = (6773, 3, 30, 105, 3);
    let report = pinned_as_found(seed);
    // D-195: the situation, absent from the correct node's run, which passes.
    let now = pinned(seed);
    moved_by_d195(
        &report,
        &now,
        "a key none of whose writes after the heal completes",
        |report| {
            report
                .check()
                .is_err_and(|why| why.contains("liveness: no client write to"))
        },
    );
    now.check().unwrap();
    let checked = &report.checked;
    let k08 = shard::key(8);
    let after_heal: Vec<_> = checked
        .history
        .ops
        .iter()
        .filter(|op| op.op.is_write() && op.call >= checked.last_heal)
        .collect();
    let to_k08: Vec<_> = after_heal.iter().filter(|op| *op.op.key() == k08).collect();
    let [write] = to_k08.as_slice() else {
        panic!("seed {seed} no longer has one post-heal write to k08: {to_k08:?}");
    };
    assert_eq!(write.ret, None, "the write never completed");
    let records = report.records();
    let proposed = records
        .iter()
        .position(|record| {
            record.event
                == TraceEvent::RaftProposed {
                    server: leader,
                    range,
                    client: write.process,
                    seq: write.seq,
                    index,
                    term,
                }
        })
        .unwrap_or_else(|| panic!("seed {seed} no longer proposes the write at {index}"));
    assert!(
        records[proposed..]
            .iter()
            .any(|record| matches!(record.event,
            TraceEvent::RaftTruncate { server, range: of, from_index }
                if server == leader && of == range && from_index <= index)),
        "node {leader} truncates the write's entry"
    );
    assert!(
        !records.iter().any(|record| matches!(record.event,
            TraceEvent::RaftApply { range: of, index: at, entry_term, .. }
                if of == range && at == index && entry_term == term)),
        "no node applies the write's entry"
    );
    let served = after_heal.iter().any(|op| {
        [shard::key(9), shard::key(10)].contains(op.op.key())
            && op.call > write.call
            && op.ret.is_some()
    });
    assert!(
        served,
        "range {range} completes other writes after the call"
    );
    assert!(
        checked.ended.duration_since(write.call) > raft::election_max() * raft::LIVENESS_TIMEOUTS,
        "the run ends past the bound of the call"
    );
    let why = report
        .check()
        .expect_err("the per-key reading reads it as a wedge");
    assert!(
        why.contains("liveness: no client write to k08 completed after the last heal"),
        "the verdict this seed is pinned for: {why}"
    );
    // The checks `check` makes after the write bound, which its first violation hides.
    let live = checked.ranges_with_a_majority_up();
    let gaps: Vec<_> = checked
        .timer_gaps(raft::TimerResets::ALL)
        .into_iter()
        .filter(|gap| live.contains(&gap.range))
        .map(|gap| gap.violation())
        .collect();
    assert_eq!(
        gaps,
        Vec::<String>::new(),
        "the timer check on every live range"
    );
    assert_eq!(report.shape(), Ok(()), "the shape");
    assert_eq!(checked.stopped, None, "the run reached its schedule's end");
    assert_eq!(
        report.meta_converges(),
        Ok(()),
        "the meta convergence bound"
    );
    assert_eq!(report.retries_take_effect(), Ok(()), "D-092's retries");
    assert_eq!(report.losses_are_named(), Ok(()), "#45's kinds");
    // PROPOSED(D-141): the Stage C integration, D-127 beside D-141.
    assert_eq!(
        checked.right_half_held(),
        Ok(()),
        "check 8's right half's clause under reading R, which the sweep asks after `check`"
    );
}

/// Seed 8934, the sweep's first failure of the match-starts fold on the correct system, at the
/// nightly's ten thousand. Node 2's placeholder of range 43 answers leader 1 with incarnation 0,
/// node 2 applies the split that makes the replica, and the new store's first answer overtakes
/// the placeholder's. So the leader traces a first rise under the new store's number, a reset to
/// 0 at the placeholder's answer, a reset back at the store's next and a first rise again. D-042
/// names the 0 delayed past a store's first answer as a change that costs a round trip. The
/// fold said a retired incarnation had come back; the fold never read a reset, so with the
/// trace's `RaftProgressReset`s taken out it says so again (D-113 §5).
///
/// **PROPOSED D-127 moved the seed off the shape**: with the node answering the chunks it holds,
/// seed 8934's leader traces no first rise that only a reset excuses, and the fold without the
/// trace's resets passes it, as it passes every plain schedule of the first ten thousand that
/// the correct system passes on D-127's tree. The pin is the absence with its reason, and the day
/// the shape is back this says so.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_8934_a_placeholders_answer_overtaken_by_the_new_stores_begins_the_tracking_afresh() {
    let report = pinned(8934);
    report.check().unwrap();
    let records = report.records();
    let without: Vec<TraceRecord> = records
        .iter()
        .filter(|record| !matches!(record.event, TraceEvent::RaftProgressReset { .. }))
        .cloned()
        .collect();
    assert_eq!(
        raft::match_starts_are_first_rises(&without),
        Ok(()),
        "seed 8934's leader traces a second first rise that only a reset excuses again: the \
         shape may be back, so upgrade the pin back to its mechanism (PROPOSED D-113 §5)"
    );
}

/// Whether some node made a right half by a split's apply, was refused, and made the same right
/// half by a split's apply again: the shape seed 9535 is pinned for, on whichever node and range.
// D-195: the situation, where the pin's absence named node 2.
fn a_right_half_made_again_after_its_nodes_refusal(report: &shard::Report) -> bool {
    let mut made: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut lost: BTreeSet<(u64, u64)> = BTreeSet::new();
    report.records().iter().any(|record| match record.event {
        TraceEvent::RaftRefused { server, .. } => {
            lost.extend(made.iter().filter(|(node, _)| *node == server));
            false
        }
        TraceEvent::RangeCreated {
            range,
            cause: RangeCause::Split,
            ..
        } => node_of(record).is_some_and(|node| {
            made.insert((node, range));
            lost.contains(&(node, range))
        }),
        _ => false,
    })
}

/// Seeds 3870 and 5303, #175's two, on which the correct system lost committed entries at the
/// nightly's ten thousand until D-130. Node 3 applied the split and voted in the right half; it
/// is refused, its parent is re-seeded from a checkpoint below the split, and it replays the
/// split and makes the right half a second time, knowing nothing of the votes the first one
/// cast. That replica takes the parent's quarantine: it is stated quarantined at its creation,
/// grants no vote, leads nothing, and the entries committed on node 3 before its loss are on
/// the next leader and applied at their own term. Under `SplitLeavesQuarantineBehind` it makes
/// the right half with no quarantine, and votes. On 3870 it leads term 4 from last index 106
/// without the 107 committed before its loss: leader completeness, which since PROPOSED D-131
/// reads the store the re-made replica holds, where it had read the store it lost, and so caught
/// this no later than state machine safety did at the apply of a 107 of its own. On 5303 it grants
/// node 1 term 5 with last index 88 against a committed 89: leader completeness. Two seeds of ten
/// thousand are far below D-061's 5 %, so the pair lives on these pins, at every tier.
///
/// **PROPOSED D-127 moved both seeds off the shape**, its answers to the chunks a node holds moving
/// every node schedule: under `SplitLeavesQuarantineBehind` neither fails on leader completeness
/// now, which is asserted, with the reason. Of the plain schedules' first ten thousand on D-127's
/// tree one seed carries it, 9535, the shape of 5303: node 2 applied range 2's split at 72 and voted
/// in right half 19, committed it to 90, is refused, is re-seeded below the split at 70, replays the
/// split and makes 19 a second time, stated quarantined. Under the variant it grants node 1 term 3
/// without the 74 committed before its loss: leader completeness. The pair lives on this pin.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed: no store is refused on it now. So
/// the pin runs the seed as it was found ([`as_found`]: such a request dropped, as before D-195),
/// and asserts a right half made a second time after its node's refusal, on any node and range
/// (`a_right_half_made_again_after_its_nodes_refusal`), absent from the correct node's run on the
/// same schedule, so that the day that run reaches it again this says so and the pin is upgraded
/// back to it (CONTRIBUTING.md).
// D-130
// PROPOSED(D-127): re-pinned from seeds 3870 and 5303, whose schedules D-127 moved.
// D-195: run as found; the situation asserted absent from the correct node's run.
#[test]
fn seed_9535_a_right_half_remade_on_a_quarantined_parent_keeps_its_committed_entries() {
    type Row<'a> = (
        u64,
        u64,
        u64,
        u64,
        u64,
        u64,
        std::ops::RangeInclusive<u64>,
        std::ops::RangeInclusive<u64>,
        &'a str,
    );
    let pins: [Row<'_>; 1] = [(
        9535,
        2,
        2,
        19,
        72,
        70,
        74..=90,
        86..=90,
        "leader completeness: index 74 of group 19 (term 2) was committed in term 2 but server 1, \
         leader of term 3, does not hold it",
    )];
    for (seed, node, parent, right, split, below, committed, reapplied, named) in pins {
        let report = pinned_as_found(seed);
        // D-195: the situation, absent from the correct node's run.
        let now = pinned(seed);
        now.check().unwrap();
        moved_by_d195(
            &report,
            &now,
            "a right half made by a split again after its node's refusal",
            a_right_half_made_again_after_its_nodes_refusal,
        );
        report.check().unwrap();
        let records = report.records();
        let on_node = |record: &TraceRecord| node_of(record) == Some(node);
        let at = |from: usize, what: &str, want: &dyn Fn(&TraceRecord) -> bool| {
            records[from..]
                .iter()
                .position(want)
                .map(|found| from + found)
                .unwrap_or_else(|| panic!("seed {seed} no longer reaches {what}: read its trace"))
        };
        // The loss, and what it lost: the node had made the right half and voted in it.
        let refused = at(
            0,
            "the node's refusal",
            &|record| matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == node),
        );
        let first_made = at(
            0,
            "the node's first creation of the right half",
            &|record| {
                on_node(record)
                    && matches!(record.event, TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Split,
                    ..
                } if range == right)
            },
        );
        assert!(first_made < refused, "seed {seed}: made before its loss");
        assert!(
            records[first_made..refused].iter().any(|record| matches!(
                record.event,
                TraceEvent::RaftVote { server, range, granted: true, .. }
                    if server == node && range == right
            )),
            "seed {seed}: node {node}'s lost replica granted no vote: nothing was lost"
        );
        // The re-seed below the split, the replay, and the second creation, stated quarantined.
        let installed = at(
            refused,
            "the node's parent installed below the split",
            &|record| {
                matches!(record.event, TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } if server == node && range == parent && last_index == below && below < split)
            },
        );
        let replayed = at(installed, "the node's replay of the split", &|record| {
            on_node(record)
                && matches!(record.event, TraceEvent::RangeSplit {
                    range,
                    right: of,
                    index,
                    ..
                } if range == parent && of == right && index == split)
        });
        let remade = at(replayed, "the node's second creation", &|record| {
            on_node(record)
                && matches!(record.event, TraceEvent::RangeCreated {
                    range,
                    cause: RangeCause::Split,
                    floor_index,
                    ..
                } if range == right && floor_index == split)
        });
        let marked = at(remade, "the replica's quarantine", &|record| {
            matches!(record.event, TraceEvent::RaftReseeded { server, range }
                if server == node && range == right)
        });
        let stated = at(remade, "the replica's restatement", &|record| {
            matches!(record.event, TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                state: RecoveredAs::Quarantined,
                ..
            } if server == node && range == right && applied == split)
        });
        assert!(
            remade < marked && marked < stated,
            "seed {seed}: the creation, the mark and the statement in order"
        );
        // It grants no vote and leads nothing, for the rest of its life on that store.
        assert!(
            !records[remade..].iter().any(|record| matches!(
                record.event,
                TraceEvent::RaftVote { server, range, granted: true, .. }
                    | TraceEvent::RaftLeader { server, range, .. }
                    if server == node && range == right
            )),
            "seed {seed}: the quarantined replica granted a vote or led"
        );
        // The committed entries survive: the node had them committed before its loss, the first
        // leader elected after the second creation holds them, no replica applies one at
        // another term, and the third node applies the rest at their own.
        let highest = records[..refused]
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RaftCommit {
                    server,
                    range,
                    index,
                    ..
                } if server == node && range == right => Some(index),
                _ => None,
            })
            .max();
        assert_eq!(
            highest,
            Some(*committed.end()),
            "seed {seed}: what node {node} had committed before its loss"
        );
        let next = at(
            remade,
            "the next leader of the right half",
            &|record| matches!(record.event, TraceEvent::RaftLeader { range, .. } if range == right),
        );
        assert!(
            matches!(records[next].event, TraceEvent::RaftLeader { server, last_index, .. }
                if server != node && last_index >= *committed.end()),
            "seed {seed}: the next leader does not hold them: {:?}",
            records[next].event
        );
        for record in records {
            if let TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                ..
            } = record.event
                && range == right
                && committed.contains(&index)
            {
                assert_eq!(entry_term, 2, "seed {seed}: index {index} changed its term");
            }
        }
        for index in reapplied {
            assert!(
                records[remade..].iter().any(|record| matches!(
                    record.event,
                    TraceEvent::RaftApply {
                        server,
                        range,
                        index: of,
                        entry_term: 2,
                        ..
                    } if server != node && range == right && of == index
                )),
                "seed {seed}: no other node applied index {index} after the second creation"
            );
        }

        // The buggy half: the seed's named failure, and the vote that made it.
        let variant = pinned_of_as_found(
            seed,
            Variants::default(),
            NodeVariants::of(&[NodeVariant::SplitLeavesQuarantineBehind]),
            RangeVariants::correct(),
        );
        let why = variant
            .check()
            .expect_err("the variant fails the seed #175 was found on");
        assert!(
            why.contains(named),
            "seed {seed}: the violation the seed is pinned for: {why}"
        );
        let records = variant.records();
        let remade = records
            .iter()
            .rposition(|record| {
                node_of(record) == Some(node)
                    && matches!(record.event, TraceEvent::RangeCreated {
                        range,
                        cause: RangeCause::Split,
                        ..
                    } if range == right)
            })
            .expect("the variant replays the split");
        assert!(
            records[remade..].iter().any(|record| matches!(
                record.event,
                TraceEvent::RaftVote { server, range, granted: true, .. }
                    if server == node && range == right
            )),
            "seed {seed}: the replica with no quarantine granted no vote under the variant"
        );
        assert!(
            !records[remade..].iter().any(|record| matches!(
                record.event,
                TraceEvent::RaftRecovered { server, range, state: RecoveredAs::Quarantined, .. }
                    if server == node && range == right
            )),
            "seed {seed}: the variant quarantined the replica after all"
        );
    }
    // Seeds 3870 and 5303 carried the shape until PROPOSED D-127 moved their schedules: under
    // the variant neither fails on leader completeness now.
    // PROPOSED(D-127)
    let moved = [3870, 5303].map(|seed| {
        let variant = pinned_of(
            seed,
            Variants::default(),
            NodeVariants::of(&[NodeVariant::SplitLeavesQuarantineBehind]),
            RangeVariants::correct(),
        );
        (seed, VariantOutcome::reported(variant.check()))
    });
    assert_decided(moved.iter().map(|(_, outcome)| outcome));
    for (seed, outcome) in &moved {
        if let Some(why) = outcome.violation() {
            assert!(
                !why.contains("leader completeness"),
                "seed {seed} fails on leader completeness under the variant again: its shape may \
                 be back, so re-audit the pin: {why}"
            );
        }
    }
}

/// Asserts that the run is caught by the vote of `node`'s replica of `range` after the node lost
/// its store, and by nothing before it: [`shard::Report::check`] asks for such a vote last. The
/// checks before it name what a vote does, as on seed 9535, and on the runs asserted here the
/// vote did no harm yet.
// D-212
fn caught_by_its_vote(report: &shard::Report, node: u64, range: u64) {
    let caught = report.check().expect_err("the replica votes");
    assert!(
        caught.contains(&format!("server {node} lost its store and then"))
            && caught.ends_with(&format!("of group {range}")),
        "caught by something else: {caught}"
    );
}

/// Seed 313: a quarantine a right half took at its split's apply is durable and a restart
/// restates it. Node 3 is refused and re-seeded, applies a split of range 2 on its quarantined
/// replica of it, and range 13 takes the quarantine in the split's batch and states it. Node 3
/// then crashes and restarts on the same store, which says quarantined, and the restart says
/// so. Under `SplitLeavesQuarantineBehind` the same restart states range 13 with no quarantine,
/// and the replica has already voted (D-130).
///
/// It was pinned on seed 2097 until PROPOSED D-127 and on seed 329 until D-225. D-195 had moved
/// that one off the shape, and the pin ran it as it was found. Of the first 5,000 plain schedules
/// 56 have the situation, and seed 313 is the lowest whose variant is caught by the replica's vote.
///
/// **D-231 moved seed 313**: a leader serves a confirmed read after a rejection too, and the run
/// parts at the first such read. Node 3's store is refused there still, and no right half that it
/// makes afterwards takes a quarantine. So the pin runs the seed as it was found ([`before_d231`]).
/// Beside it stood the lowest plain schedule of that time with the mechanism and a variant that is
/// caught by the replica's vote, seed 423, of 34 of seeds 0 to 7999: node 1, range 2 split at 132,
/// right half 11.
///
/// **D-249, D-250 and D-251 move both.** Seed 423 parts at the first request that the clients'
/// rules send elsewhere (D-249), and the store refused there is node 4's, which makes no right half
/// afterwards. It runs as it was found too ([`before_d249`]), and that it makes none on node 1 as
/// things stand is asserted. On seed 313 node 3 makes three quarantined right halves again, by
/// other splits, and does not crash once they have stated it. That no node crashes so and starts
/// again is asserted of both. The lowest of the first thousand with the whole mechanism was then
/// 491, node 1's right half 4 of range 2, and 592 had it too (D-252). D-262 brought seed 313 back to it.
///
/// **D-278 and D-279 move all three.** Seed 491 refuses no store. On 423 node 1 crashes and starts again
/// with such right halves, and a second store is refused there. On 313 node 3 does so with one store
/// refused, and it says nothing of that right half after its restart under the variant. So 313 runs as it
/// was found under D-262 too. Of the first thousand 329, 392 and 476 have the whole mechanism as things
/// stand, and the lowest is pinned: node 1, range 28 split at 119, right half 43.
// D-130
// PROPOSED(D-127): re-pinned from seed 2097, whose schedule D-127 moved.
// D-225: re-pinned from seed 329, and on the correct node again.
// D-231: run as found, and seed 423 on the correct node.
// D-278, D-279: seed 329 as things stand, and seed 313 as D-262 left it.
#[test]
fn seed_313_a_restart_restates_the_quarantine_a_right_half_took_at_its_split() {
    let found = [
        (313, before_d231(), 3, (2, 13, 101)),
        (423, before_d249(), 1, (2, 11, 132)),
        (491, before_names(), 1, (2, 4, 109)),
        // D-262
        (313, before_takes(), 3, (2, 12, 107)),
    ];
    for (seed, sets, node, split) in found {
        a_restart_restates_a_quarantine_taken_at_a_split(seed, sets, node, split);
        // D-231, D-252: the situation, absent from the correct node's run as it stands.
        let restarted = |report: &shard::Report| {
            let made = right_halves_made_quarantined(report);
            nodes_restarted_with_a_quarantined_right_half(report, &made)
        };
        assert!(restarted(&pinned_with(seed, sets)).contains(&node));
        // D-278, D-279: what 313 and 423 still have of it, each short of the whole.
        // D-282: before that entry and as things stand, where 313 has nothing of it
        // and 491 has one store refused.
        for (sets, stands) in [(before_walks(), false), (as_it_stands(), true)] {
            let now = pinned_with(seed, sets);
            now.check().unwrap();
            let (nodes, stores) = match (seed, stands) {
                (313, false) => (BTreeSet::from([3]), 1),
                (423, false) => (BTreeSet::from([1]), 2),
                (423, true) => (BTreeSet::from([1]), 1),
                (491, true) => (BTreeSet::new(), 1),
                _ => (BTreeSet::new(), 0),
            };
            assert_eq!(
                (restarted(&now), now.refusals().len()),
                (nodes, stores),
                "seed {seed}, as it stands {stands}: the nodes that crash and start again after a \
                 split made a quarantined right half there, and the stores refused: re-audit the pin \
                 (CONTRIBUTING.md)"
            );
        }
    }
    // D-278, D-279: the lowest seed with the whole mechanism before D-282, on the node of its time.
    a_restart_restates_a_quarantine_taken_at_a_split(329, before_walks(), 1, (28, 43, 119));
    // D-282: the lowest as things stand, of five.
    a_restart_restates_a_quarantine_taken_at_a_split(392, as_it_stands(), 2, (2, 19, 189));
}

/// The nodes that a split made a quarantined right half on ([`right_halves_made_quarantined`]) which
/// stated it, and that crashed after that and started again.
// D-252
fn nodes_restarted_with_a_quarantined_right_half(
    report: &shard::Report,
    made: &[(u64, (u64, u64, u64))],
) -> BTreeSet<u64> {
    let mut stated: BTreeSet<u64> = BTreeSet::new();
    let mut crashed: BTreeSet<u64> = BTreeSet::new();
    let mut restarted: BTreeSet<u64> = BTreeSet::new();
    for record in report.records() {
        match record.event {
            TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                state: RecoveredAs::Quarantined,
                ..
            } if made.iter().any(|(node, (_, right, split))| {
                (*node, *right, *split) == (server, range, applied)
            }) =>
            {
                stated.insert(server);
            }
            TraceEvent::NodeCrashed { node } => {
                crashed.extend(stated.get(&u64::from(node.get())));
            }
            TraceEvent::NodeRestarted { node } => {
                restarted.extend(crashed.get(&u64::from(node.get())));
            }
            _ => {}
        }
    }
    restarted
}

/// The right halves that a node made by a split after its store was refused, and that took the
/// quarantine there: the node, and the parent, the right half and the split's index.
// D-130
// D-231
fn right_halves_made_quarantined(report: &shard::Report) -> Vec<(u64, (u64, u64, u64))> {
    let records = report.records();
    let mut refused = BTreeSet::new();
    let mut made = Vec::new();
    for (at, record) in records.iter().enumerate() {
        match record.event {
            TraceEvent::RaftRefused { server, .. } => {
                refused.insert(server);
            }
            TraceEvent::RangeCreated {
                range: right,
                cause: RangeCause::Split,
                parent: Some(parent),
                floor_index: split,
                ..
            } => {
                let node = node_of(record).filter(|node| refused.contains(node));
                let quarantined = |r: &TraceRecord| {
                    matches!(r.event, TraceEvent::RaftRecovered {
                        server, range, applied, state: RecoveredAs::Quarantined, ..
                    } if (Some(server), range, applied) == (node, right, split))
                };
                if let Some(node) = node
                    && records[at..].iter().any(quarantined)
                {
                    made.push((node, (parent, right, split)));
                }
            }
            _ => {}
        }
    }
    made
}

/// The mechanism of seed 313's pin, on a run with these numbers: the node, and the split of `parent`
/// at `split` that makes `right`.
// D-130
fn a_restart_restates_a_quarantine_taken_at_a_split(
    seed: u64,
    (cores, range): Sets,
    node: u64,
    (parent, right, split): (u64, u64, u64),
) {
    let correct = pinned_of(seed, cores, NodeVariants::correct(), range);
    correct.check().unwrap();
    let records = correct.records();
    assert_eq!(correct.refusals().len(), 1, "one store refused");
    assert_eq!(correct.refusals()[0].0, node, "node {node}'s");
    let at = |from: usize, what: &str, want: &dyn Fn(&TraceRecord) -> bool| {
        records[from..]
            .iter()
            .position(want)
            .map(|found| from + found)
            .unwrap_or_else(|| panic!("seed {seed} no longer reaches {what}: read its trace"))
    };
    let refused = at(
        0,
        "the node's refusal",
        &|record| matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == node),
    );
    let made = at(refused, "the split's apply on the node", &|record| {
        node_of(record) == Some(node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                parent: Some(of),
                floor_index,
                ..
            } if range == right && of == parent && floor_index == split)
    });
    let stated = at(made, "the quarantine stated at the creation", &|record| {
        matches!(record.event, TraceEvent::RaftRecovered {
            server,
            range,
            applied,
            state: RecoveredAs::Quarantined,
            ..
        } if server == node && range == right && applied == split)
    });
    let crashed = at(stated, "the node's crash", &|record| {
        matches!(record.event, TraceEvent::NodeCrashed { node: gone }
            if u64::from(gone.get()) == node)
    });
    let restarted = at(crashed, "the node's restart", &|record| {
        matches!(record.event, TraceEvent::NodeRestarted { node: back }
            if u64::from(back.get()) == node)
    });
    let marked = at(restarted, "the restart's mark", &|record| {
        matches!(record.event, TraceEvent::RaftReseeded { server, range }
            if server == node && range == right)
    });
    let restated = at(restarted, "the restart's statement", &|record| {
        matches!(record.event, TraceEvent::RaftRecovered { server, range, .. }
            if server == node && range == right)
    });
    assert!(marked < restated, "the mark, then the statement");
    assert!(
        matches!(
            records[restated].event,
            TraceEvent::RaftRecovered {
                state: RecoveredAs::Quarantined,
                ..
            }
        ),
        "the restart states the replica as: {:?}",
        records[restated].event
    );
    assert!(
        !records[made..].iter().any(|record| matches!(
            record.event,
            TraceEvent::RaftVote { server, range, granted: true, .. }
                if server == node && range == right
        )),
        "the quarantined replica granted a vote"
    );

    let variant = pinned_of(
        seed,
        cores,
        NodeVariants::of(&[NodeVariant::SplitLeavesQuarantineBehind]),
        range,
    );
    caught_by_its_vote(&variant, node, right);
    let on_variant = variant.records();
    let granted = on_variant.iter().any(|record| {
        matches!(record.event, TraceEvent::RaftVote { server, range, granted: true, .. }
            if server == node && range == right)
    });
    let states: Vec<RecoveredAs> = on_variant
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftRecovered {
                server,
                range,
                state,
                ..
            } if server == node && range == right => Some(state),
            _ => None,
        })
        .collect();
    assert!(granted, "under the variant the replica votes");
    assert_eq!(
        states,
        [RecoveredAs::Neither],
        "under the variant the restart states no quarantine"
    );
}

/// Seed 300: a right half made on a quarantined right half takes the quarantine too, so a chain of
/// splits carries it down. Node 2 is refused, and an install makes its replica of range 2 again,
/// quarantined (D-225). It applies range 2's split at 112 and range 35 takes the quarantine. A live
/// install on range 35 builds no new store and leaves it quarantined. It applies range 35's split
/// at 214 and range 19, the second generation, takes the quarantine from a parent a split made; and
/// it applies range 19's at 245 and range 20 takes it from a parent that took no install. Each is stated quarantined
/// at its creation and, asked for a vote, grants none. Only this pin fails if a split-made parent
/// stops passing the quarantine on: the store's test shows a right half reopens quarantined, the
/// other pins that a quarantined parent passes it on, and the sweep's checks say so only where the
/// next right half votes (D-212).
/// Under `SplitLeavesQuarantineBehind` the first link's replica has no quarantine, and votes,
/// and no right half the node makes by a split after its refusal is quarantined (D-130).
///
/// It was pinned on seed 9 until PROPOSED D-127 and on seed 68 until D-225. D-195 had moved that one
/// off the shape, and the pin ran it as it was found. Seed 300 is the lowest plain schedule with a
/// chain of three, a live install of the first link and none of the second, whose variant is caught
/// by the first link's vote. That vote moves the variant's run, so the variant's half asserts the
/// first link and every right half after.
///
/// **D-231 moved seed 300**: a leader serves a confirmed read after a rejection too, and the run
/// parts at the first such read. No store is refused there now. So the pin runs the seed as it was
/// found ([`before_d231`]). Beside it stood the lowest plain schedule of that time with the whole
/// mechanism, seed 546, of 8 of seeds 0 to 7999: node 3, whose ranges 27, 11 and 12 are split off one
/// another.
///
/// **D-249 and D-251 move seed 546** (D-250 alone leaves it): node 3's store is refused there still
/// and its right halves take the quarantine, and the chain ends after two links. So it runs as it was
/// found too ([`before_d249`]). A chain of three is asserted absent from both seeds as things stand.
/// The lowest of the first thousand with the whole mechanism was then 516, on node 2, and 792 had it
/// too (D-252). Seeds 300 and 516 run as they were found on the node of their time too (D-270). D-262 left
/// one of the first thousand with the whole mechanism, seed 262.
///
/// **D-278 and D-279 move seed 262, and none of the first thousand has the whole mechanism as things
/// stand.** Of the 18 with a chain of three, 9 have a first link that took no live install. On the
/// others a link is never asked for a vote, a second store is refused, the node crashes inside the
/// chain, or the variant's first link does not vote. So the four run as they were found, with the votes
/// and the variant. As things stand the chain itself is asserted, on seed 129, where range 19 is never
/// asked for a vote.
// D-130
// PROPOSED(D-127): re-pinned from seed 9, whose schedule D-127 moved.
// D-225: re-pinned from seed 68, and on the correct node again.
// D-231: run as found, and seed 546 on the correct node.
// D-278, D-279: seed 262 as it was found, and the chain of seed 129 as things stand.
#[test]
fn seed_300_a_right_half_made_on_a_quarantined_right_half_takes_the_quarantine_too() {
    let found = [
        (
            300,
            before_d231(),
            before_offices(),
            2,
            [(2, 35, 112), (35, 19, 214), (19, 20, 245)],
        ),
        (
            546,
            before_d249(),
            NodeVariants::correct(),
            3,
            [(2, 27, 61), (27, 11, 89), (11, 12, 105)],
        ),
        (
            516,
            before_names(),
            before_offices(),
            2,
            [(2, 19, 75), (19, 20, 88), (20, 21, 103)],
        ),
        (
            262,
            before_takes(),
            NodeVariants::correct(),
            2,
            [(2, 3, 139), (3, 4, 166), (4, 59, 195)],
        ),
    ];
    for (seed, sets, on, node, chain) in found {
        a_chain_of_splits_carries_a_quarantine_down(seed, sets, on, node, chain);
        // D-231, D-252, D-270: the situation, absent from the correct node's run as it stands.
        let was = pinned_of(seed, sets.0, on, sets.1);
        assert!(chains_of_quarantined_right_halves(&was).contains(&(node, chain)));
        let now = pinned(seed);
        now.check().unwrap();
        assert_eq!(
            chains_of_quarantined_right_halves(&now),
            vec![],
            "seed {seed} has a chain of splits that takes a quarantine down again: run the pin there \
             (CONTRIBUTING.md)"
        );
    }
    // D-262: seed 516 had such chains still, on a run that refuses two stores and not one.
    let before = pinned_with(516, before_takes());
    before.check().unwrap();
    assert!(!chains_of_quarantined_right_halves(&before).is_empty());
    assert_eq!(before.refusals().len(), 2, "seed 516: run the pin there");
    // D-278, D-279: a chain before D-282, each link stated quarantined where it is made.
    let now = pinned_with(129, before_walks());
    now.check().unwrap();
    assert_eq!(now.refusals().len(), 1, "seed 129: one store refused");
    let chain = [(2, 35, 71), (35, 19, 105), (19, 20, 117)];
    assert!(
        chains_of_quarantined_right_halves(&now).contains(&(3, chain)),
        "seed 129 has no such chain on node 3: re-audit the pin (CONTRIBUTING.md)"
    );
    // D-282: as things stand the whole mechanism is on one seed of the first thousand.
    a_chain_of_splits_carries_a_quarantine_down(
        768,
        as_it_stands(),
        NodeVariants::correct(),
        1,
        [(2, 3, 59), (3, 11, 102), (11, 12, 107)],
    );
}

/// One link of a chain of splits: the parent, the right half that the split makes, and its index.
type Link = (u64, u64, u64);

/// Each node with three of its quarantined right halves ([`right_halves_made_quarantined`]), the
/// second split off the first and the third off the second.
// D-252
fn chains_of_quarantined_right_halves(report: &shard::Report) -> Vec<(u64, [Link; 3])> {
    let made = right_halves_made_quarantined(report);
    let after = |node: u64, right: u64| {
        made.iter()
            .filter(move |(on, (parent, _, _))| (*on, *parent) == (node, right))
            .map(|(_, split)| *split)
    };
    let mut chains = Vec::new();
    for (node, first) in &made {
        for second in after(*node, first.1) {
            for third in after(*node, second.1) {
                chains.push((*node, [*first, second, third]));
            }
        }
    }
    chains
}

/// The mechanism of seed 300's pin, on a run with these numbers: the node, and the links in order,
/// each the parent on the node, the right half it makes and the split's index.
// D-130
fn a_chain_of_splits_carries_a_quarantine_down(
    seed: u64,
    (cores, range): Sets,
    on: NodeVariants,
    node: u64,
    chain: [Link; 3],
) {
    let made_on = |record: &TraceRecord, parent: u64, right: u64, split: u64| {
        node_of(record) == Some(node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                parent: Some(of),
                floor_index,
                ..
            } if range == right && of == parent && floor_index == split)
    };
    let granted_on = |record: &TraceRecord, right: u64| {
        matches!(record.event, TraceEvent::RaftVote { server, range, granted: true, .. }
            if server == node && range == right)
    };
    let correct = pinned_of(seed, cores, on, range);
    correct.check().unwrap();
    let records = correct.records();
    assert_eq!(correct.refusals().len(), 1, "one store refused");
    assert_eq!(correct.refusals()[0].0, node, "node {node}'s");
    let at = |from: usize, what: &str, want: &dyn Fn(&TraceRecord) -> bool| {
        records[from..]
            .iter()
            .position(want)
            .map(|found| from + found)
            .unwrap_or_else(|| panic!("seed {seed} no longer reaches {what}: read its trace"))
    };
    let refused = at(
        0,
        "the node's refusal",
        &|record| matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == node),
    );
    let reseeded = at(
        refused,
        "the first parent marked again",
        &|record| matches!(record.event, TraceEvent::RaftReseeded { server, range } if server == node && range == chain[0].0),
    );
    let mut from = reseeded;
    let mut made_at = Vec::new();
    for (parent, right, split) in chain {
        let made = at(
            from,
            &format!("the split that makes range {right}"),
            &|record| made_on(record, parent, right, split),
        );
        let marked = at(made, &format!("range {right}'s quarantine"), &|record| {
            matches!(record.event, TraceEvent::RaftReseeded { server, range }
                if server == node && range == right)
        });
        let stated = at(marked, &format!("range {right}'s statement"), &|record| {
            matches!(record.event, TraceEvent::RaftRecovered {
                server,
                range,
                applied,
                state: RecoveredAs::Quarantined,
                ..
            } if server == node && range == right && applied == split)
        });
        assert!(
            records[made..].iter().any(|record| matches!(
                record.event,
                TraceEvent::RaftVote { server, range, granted: false, .. }
                    if server == node && range == right
            )),
            "range {right}: never asked for a vote, so its granting none says nothing"
        );
        assert!(
            !records[made..]
                .iter()
                .any(|record| granted_on(record, right)
                    || matches!(record.event, TraceEvent::RaftLeader { server, range, .. }
                    if server == node && range == right)),
            "range {right}: the quarantined replica granted a vote or led"
        );
        made_at.push(made);
        from = stated;
    }
    // Each statement is the creation's and not a restart's, and the chain is the one pinned: the
    // first link's quarantine came through a live install on the store its split built, and the
    // second link's store is the one its split built with no install on it before it split in
    // turn.
    assert!(
        !records[refused..from].iter().any(|record| matches!(
            record.event,
            TraceEvent::NodeCrashed { node: gone } if u64::from(gone.get()) == node
        )),
        "node {node} crashed inside the chain, so a restart may have stated it"
    );
    let installed = |range: u64, between: std::ops::Range<usize>| {
        records[between].iter().any(|record| {
            matches!(record.event, TraceEvent::RaftSnapshot { server, range: of, taken: false, .. }
                if server == node && of == range)
        })
    };
    let (first, second) = (chain[0].1, chain[1].1);
    assert!(
        installed(first, made_at[0]..made_at[1]),
        "range {first} took no live install before its split"
    );
    assert!(
        !installed(second, made_at[1]..made_at[2]),
        "range {second} took an install before its split"
    );

    let variant = pinned_of(
        seed,
        cores,
        on.with(NodeVariant::SplitLeavesQuarantineBehind),
        range,
    );
    caught_by_its_vote(&variant, node, chain[0].1);
    let on_variant = variant.records();
    // The first link is made as on the correct run, and votes with no quarantine; its vote moves
    // the variant's schedule, so the later links are not the correct run's (on seed 9, where
    // this was first pinned, all three were), and what is asserted of them is the variant's
    // effect wherever it lands: no right half the node makes by a split after its refusal is
    // stated quarantined.
    // PROPOSED(D-127)
    let (parent, right, split) = chain[0];
    let made = on_variant
        .iter()
        .rposition(|record| made_on(record, parent, right, split))
        .expect("the variant makes the first link's right half on the node");
    assert!(
        on_variant[made..]
            .iter()
            .any(|record| granted_on(record, right)),
        "range {right}: under the variant the replica votes"
    );
    let variant_refused = on_variant
        .iter()
        .position(|record| {
            matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == node)
        })
        .expect("the variant's node is refused too");
    let halves: Vec<u64> = on_variant[variant_refused..]
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                ..
            } if node_of(record) == Some(node) => Some(range),
            _ => None,
        })
        .collect();
    assert!(
        halves.contains(&right),
        "under the variant the node made no right half by a split after its refusal"
    );
    for half in halves {
        assert!(
            !on_variant[variant_refused..].iter().any(|record| matches!(
                record.event,
                TraceEvent::RaftRecovered { server, range, state: RecoveredAs::Quarantined, .. }
                    if server == node && range == half
            )),
            "range {half}: the variant quarantined a right half after all"
        );
    }
}

// --- The owner's ruling of 2026-11-09 (#220; D-113 §6): a right half the correct system
// leaves wedged for good, excused from the meta convergence bound and from nothing else.

/// What the whole check says of a run as found in which nobody can lead the right half `range`: the
/// meta convergence bound names it, which is that check seeing #220, and every other check holds.
// D-251
fn only_the_meta_bound_names(report: &shard::Report, range: u64) -> String {
    let why = report
        .check()
        .expect_err("as found nobody can lead the range, and meta never names it");
    assert!(
        why.contains(&format!("meta does not name range {range} ")),
        "{why}"
    );
    assert_eq!(report.meta_converges(), Err(why.clone()));
    // `check` stops at the bound: what it asks after it.
    report.retries_take_effect().unwrap();
    report.moves_without_an_end().unwrap();
    report.losses_are_named().unwrap();
    report.checked.no_vote_after_a_loss().unwrap();
    report.new_voters().unwrap();
    why
}

/// `records` as they read had `node` come past the splits that made `halves` (parent, right half and
/// index of each) as node `like` did, by an install of the parent. It holds nothing of a right half
/// then. Where it was the only one that could vote, nobody is left to stand, so no placeholder's
/// vote elects anybody and the exception from the meta bound still stands.
// D-251
fn never_made_by(
    records: &[TraceRecord],
    node: u64,
    like: u64,
    halves: &[(u64, u64, u64)],
) -> Vec<TraceRecord> {
    let is_half = |range: u64| halves.iter().any(|&(_, right, _)| right == range);
    let mut edited = Vec::with_capacity(records.len());
    for record in records {
        let mut record = record.clone();
        if node_of(&record) == Some(node) {
            match record.event {
                TraceEvent::RangeCreated { range, .. } if is_half(range) => continue,
                // It still says what the right half was split from, and of no node that it did.
                TraceEvent::RangeSplit { right, .. } if is_half(right) => record.node = None,
                _ => {}
            }
        }
        if let TraceEvent::RaftSnapshot {
            server,
            range,
            last_index,
            taken: false,
            ..
        } = record.event
            && server == like
            && halves
                .iter()
                .any(|&(parent, _, split)| parent == range && last_index >= split)
        {
            let mut own = record.clone();
            own.node = node_id(node);
            if let TraceEvent::RaftSnapshot { server, .. } = &mut own.event {
                *server = node;
            }
            edited.push(own);
        }
        edited.push(record);
    }
    edited
}

/// Seeds 2272 and 7949, the two seeds of ten thousand on which the correct system fails the meta
/// convergence bound without the exception. Node 3 alone ever leads the right half, crashes
/// before meta applied its update and is refused; node 1 and node 3 hold only placeholders, whose
/// parent reached the split by an install; and node 2 alone is initialised and stays a
/// pre-candidate for ever. Range 36 of seed 7949, a child of its range 35, has voters that hold
/// no parent at all, and meta had named it, so excusing it changes no verdict. Each condition of
/// the ruling is asserted of the reading and the leaders of the trace, each range is live by the
/// majority rule all the same, and the bound says what it said before the ruling.
///
/// **PROPOSED D-127 moved both schedules**, its answers to the chunks a node holds moving every
/// node schedule. Seed 2272 keeps the shape, with node 3's parent past the split at 123 where it
/// was 122, and a child of range 36 now beside it, range 37, made at 123, whose voters hold no
/// parent at all, as 7949's range 36 was. Seed 7949 passes the bound without the exception now,
/// which is asserted. Of the plain schedules' first ten thousand on D-127's tree, 2272 and 7736 fail
/// the bound without the exception, and 7736 with no store refused, so it is not this shape.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed. So the pin runs the seed as it was
/// found ([`as_found`]: such a request dropped, as before D-195).
///
/// **Re-audited under D-221**: D-209 and D-219 together bring the correct node's run back to an
/// excused right half, so the three conditions are asserted of that run too, of whichever range it
/// is. Until D-231 it was range 19, split from range 2 at 146. Node 1 alone holds it, and nodes 2 and 3 hold
/// placeholders, since an install took their range 2 past the split, to 155. Meta had named the
/// range before it was owed it, as 7949's range 36. So the bound holds on that run without the
/// exception too, and what the exception stands in front of is asserted on the seed as found.
///
/// **D-231 moved that run**: a leader serves a confirmed read after a rejection too, and it parts at
/// the first such read. It excuses the two ranges of the seed as found now, and with their numbers:
/// range 36, split from range 2 at 148, which an install took past the split on nodes 1 and 3, to
/// 157; and range 37, split from range 36 at 152, of whose parent nodes 1 and 3 hold nothing. Node 2
/// alone holds both. Meta had named both in time, so the bound holds without the exception still.
///
/// **D-251 ended the exception here.** A placeholder votes now where its engine has never held the
/// range. Node 1's has not, and its vote and node 2's own elect node 2, so #220 wedges neither
/// range any more. The exception takes no right half that can be led so
/// ([`shard::RightHalf::still_excused`]), and [`shard::RightHalf::excused`] goes on saying which
/// ones have the shape. As found no placeholder votes: the server has #220 there, and the bound
/// names range 36 again, as it did before the ruling. That is the check seeing the fault. The
/// server as it stands leaves no right half with the shape on this seed, and the bound holds there
/// without the exception.
// PROPOSED(D-127): seed 7949's schedule moved off the shape; seed 2272 keeps it.
// D-195: run as found.
// D-221, D-231: what the correct node's run excused, until D-251.
// D-251: as found the bound names the range; as things stand there is nothing to excuse.
#[test]
fn seed_2272_a_right_half_with_no_possible_majority_is_excused_from_the_meta_bound() {
    use shard::Stuck::{NoParent, ParentPastTheSplit as Past};
    for (seed, first_failure, pins) in [(
        2272,
        36,
        vec![
            (36, 2, 119, [(1, Past(119)), (3, Past(123))]),
            (37, 36, 123, [(1, NoParent), (3, NoParent)]),
        ],
    )] {
        let report = pinned_as_found(seed);
        // D-251: the server as found has #220, and the bound says so.
        let named = only_the_meta_bound_names(&report, first_failure);
        assert!(
            report.refusals().iter().any(|(node, _)| *node == 3),
            "seed {seed}: node 3's store was not refused: read its trace"
        );
        let live = report.checked.ranges_with_a_majority_up();
        let halves = report.right_halves();
        for (range, parent, split, stuck) in pins {
            let half = &halves[&range];
            assert!(
                live.contains(&range),
                "seed {seed}: range {range} is live by the majority rule, which the exception \
                 leaves alone"
            );
            assert_eq!((half.parent, half.split), (parent, split), "seed {seed}");

            assert_eq!(
                half.able,
                BTreeSet::from([2]),
                "seed {seed}, range {range}: condition one, fewer than two voters able to vote"
            );

            assert_eq!(
                (half.led_since_heal, half.leader_at_end),
                (0, None),
                "seed {seed}, range {range}: condition two, no leader since the heal or at the end"
            );
            let leaders: Vec<_> = report
                .records()
                .iter()
                .filter(
                    |r| matches!(r.event, TraceEvent::RaftLeader { range: of, .. } if of == range),
                )
                .collect();
            assert!(
                !leaders.is_empty() && leaders.iter().all(|r| r.at < report.last_fault_healed),
                "seed {seed}, range {range}: the trace's leaders, all before the last fault healed"
            );

            assert_eq!(
                half.stuck,
                BTreeMap::from(stuck),
                "seed {seed}, range {range}: condition three, every other voter a placeholder no \
                 apply can end"
            );
            assert!(half.others.is_empty(), "seed {seed}, range {range}");

            assert!(half.excused(), "seed {seed}, range {range}");
            // D-251: node 3's store was refused, so its placeholder votes for nobody. Node 1's
            // votes, and with node 2 that is a majority: the exception takes the range no more.
            assert_eq!(
                half.voting,
                BTreeSet::from([1]),
                "seed {seed}, range {range}"
            );
            assert!(
                half.can_elect() && !half.still_excused(),
                "seed {seed}, range {range}"
            );
            let lag_of = |lags: Vec<shard::MetaLag>| lags.iter().any(|lag| lag.range == range);
            assert!(!lag_of(report.meta_lags_excused()), "seed {seed}");
            assert!(lag_of(report.meta_lags_of_live_ranges()), "seed {seed}");
            assert!(lag_of(report.meta_lags_asked()), "seed {seed}");
        }
        assert_eq!(
            report.meta_converges_without_the_exception(),
            Err(named),
            "seed {seed}: the exception hides nothing of the failure that it stood in front of"
        );
    }
    // D-251: on the server as it stands no right half is left that nobody can lead, and meta names
    // each.
    let now = pinned(2272);
    now.check().unwrap();
    assert_eq!(now.meta_converges_without_the_exception(), Ok(()));
    let mut wedged = now.right_halves();
    wedged.retain(|_, half| half.excused());
    assert!(
        wedged.is_empty(),
        "seed 2272 leaves a right half without a leader for good again: {wedged:?}"
    );
    // Seed 7949 carried the shape until PROPOSED D-127 moved its schedule: the bound holds on it
    // without the exception now.
    // PROPOSED(D-127)
    let report = pinned(7949);
    report.check().unwrap();
    assert_eq!(
        report.meta_converges_without_the_exception(),
        Ok(()),
        "seed 7949 fails the meta convergence bound without the exception again: its shape may be \
         back, so re-audit the pin"
    );
}

/// The bound keeps a tripping case with the exception in place, and at the price of one run: seed
/// 2272's own trace with one condition of the ruling broken at a time, and the bound fails on
/// its range 36 again. The last one is the shape of the plant D-113 §6 measures, a voter whose
/// parent reached the split with no install, which is a bug where the wedge is none.
///
/// D-195 moved seed 2272 off the shape (see the pin above): the trace is the seed's as it was found
/// ([`as_found`]). The correct node's run excuses a right half again (D-221), but one that meta had
/// named in time. The bound would not trip there with a condition broken, so a right half that the
/// bound fails without the exception is what is asserted absent from it.
///
/// **D-251 added a condition**: no server of the range can be elected with the votes of its
/// placeholders either. The trace as it was found breaks that one by itself, since node 1's
/// placeholder votes and node 2 can stand, and it is the first case here. The exception still
/// stands on the same trace where node 2 never made the two right halves ([`never_made_by`]), since
/// a range that nobody holds elects nobody, whoever votes. The other conditions are broken on that
/// trace, one at a time. One is not broken here, that a majority could elect were #220 fixed
/// ([`shard::RightHalf::a_majority_were_220_fixed`]): each voter of this range is able or stuck, and
/// it asks nothing of such a range. The cases of `sim/shard.rs` with quarantined replicas hold it.
// D-195: run as found; the situation asserted absent from the correct node's run.
// D-221: the situation is a right half whose excuse decides the verdict.
// D-251: the exception stands where nobody holds the right half, and a vote more ends it.
#[test]
fn seed_2272_the_meta_bound_trips_again_on_any_condition_of_the_exception_broken() {
    let (range, parent, split) = (36, 2, 119);
    let mut report = pinned_as_found(2272);
    // D-195: the situation, absent from the correct node's run.
    let now = pinned(2272);
    now.check().unwrap();
    moved_by_d195(
        &report,
        &now,
        "a right half that fails the meta bound without the exception",
        |report| report.meta_converges_without_the_exception().is_err(),
    );
    // D-251: as found the exception ends, since node 1's placeholder votes. It stands on the same
    // trace where node 2 never made the two right halves, and it alone holds the bound there.
    only_the_meta_bound_names(&report, range);
    let found = report.checked.records.clone();
    let whole = never_made_by(&found, 2, 1, &[(parent, range, split), (range, 37, 123)]);
    report.checked.records = whole.clone().into();
    let half = &report.right_halves()[&range];
    assert!(half.able.is_empty() && half.still_excused(), "{half:?}");
    assert!((report.meta_lags_excused().iter()).any(|lag| lag.range == range));
    report.meta_converges().unwrap();
    report
        .meta_converges_without_the_exception()
        .expect_err("the exception is what holds the bound here");
    let heal = report.last_fault_healed;
    let is_right = |record: &&TraceRecord, node: u64| {
        record.node == node_id(node)
            && matches!(
                record.event, TraceEvent::RangeCreated { range: of, .. } if of == range
            )
    };
    let leader_at_a_time_before_the_heal = whole
        .iter()
        .find(|r| matches!(r.event, TraceEvent::RaftLeader { range: of, .. } if of == range))
        .expect("the range's one leader")
        .clone();
    assert!(leader_at_a_time_before_the_heal.at < heal);

    let mut trips =
        |case: &str, records: Vec<TraceRecord>, broke: &dyn Fn(&shard::RightHalf) -> bool| {
            report.checked.records = records.into();
            let halves = report.right_halves();
            let half = &halves[&range];
            assert!(
                broke(half),
                "{case}: the record edited did not break its condition: {half:?}"
            );
            assert!(!half.still_excused(), "{case}: {half:?}");
            let tripped = report.meta_converges().expect_err(case);
            assert!(
                tripped.contains(&format!("meta does not name range {range} ")),
                "{case}: {tripped}"
            );
        };

    // D-251: one voter able to vote, and a placeholder whose vote makes the majority: the trace as
    // it was found, which has #220's own shape.
    trips("a placeholder's vote", found.to_vec(), &|half| {
        half.excused() && half.can_elect()
    });

    // Condition one, two voters able to vote: node 1 creates the right half node 2 created.
    let mut records = whole.clone();
    let on_node_2 = found
        .iter()
        .find(|record| is_right(record, 2))
        .expect("node 2 created the right half");
    for node in [1, 2] {
        let mut made = on_node_2.clone();
        made.node = node_id(node);
        records.push(made);
    }
    trips("two voters able to vote", records, &|half| {
        half.able.len() == 2 && !half.excused()
    });

    // Condition two, a leader since the heal, gone again by the end.
    let mut records = whole.clone();
    let at = |event| TraceRecord {
        at: heal,
        decided: heal,
        node: node_id(2),
        event,
    };
    records.push(at(TraceEvent::RaftLeader {
        server: 2,
        range,
        term: 9,
        last_index: 0,
    }));
    records.push(at(TraceEvent::RaftTerm {
        server: 2,
        range,
        term: 10,
        role: "follower",
        received: None,
    }));
    trips("a leader since the heal", records, &|half| {
        half.led_since_heal == 1
            && half.leader_at_end.is_none()
            && !half.excused()
            && !half.can_elect()
    });

    // Condition two, a leader from before the heal with its office unended where the trace ends.
    let mut records = whole.clone();
    records.push(leader_at_a_time_before_the_heal);
    trips("a leader standing at the end", records, &|half| {
        half.led_since_heal == 0
            && half.leader_at_end == Some(3)
            && !half.excused()
            && !half.can_elect()
    });

    // Condition three: node 1's parent reached the split with no install, so it should have
    // applied the split: the "only node 1 creates R" plant's shape.
    let mut records = whole.clone();
    let before = records.len();
    records.retain(|record| {
        !matches!(record.event,
        TraceEvent::RaftSnapshot { server: 1, range: of, last_index, taken: false, .. }
            if of == parent && last_index >= split)
    });
    assert!(records.len() < before, "node 1's install past the split");
    trips(
        "a placeholder an apply should have ended",
        records,
        &|half| half.others == BTreeSet::from([1]) && !half.excused() && !half.can_elect(),
    );
}

// --- The owner's ruling of 2026-11-15 (D-142): in #220's exception alone, and until #220 is fixed,
// a replica quarantined under D-130 counts as a voter that cannot vote: one D-130's rule
// quarantined, made by a split's apply on a quarantined replica of its parent.

/// Seed 1137 on the sweep's schedule without moves (`Schedule::without_moves`, which draws
/// `Fault::MetaReorder` on it),
/// which the Stage C integration found failing the correct system on the meta convergence bound
/// (PROPOSED D-135 §5): "meta does not name range 51 at generation 3 where the run stopped, owed
/// since 8.157s". Range 51 is the right half of range 2's split at 215. Node 2 alone holds it able
/// to vote, and pre-votes to the end. Node 1 holds a placeholder: its range 2 was installed past
/// the split, at 216. Node 3 was refused at 1.357 s and re-seeded, its range 2 installed and
/// stated quarantined, and its apply of the split made range 51 on that quarantined parent, which
/// took the quarantine and is stated so (D-130); it grants no vote. #220's exception
/// as the ruling of 2026-11-09 wrote it kept range 51 asked for node 3, a replica that holds the
/// range, and meta never names it, since no leader is there to send the update.
///
/// Under D-142 the range is excused with able {2}, stuck {1} and quarantined {3}: node 3 is still
/// in `others`, which every other reading sees as it did, and only the exception counts it as
/// unable to vote, since D-130's rule quarantined it, and nodes 1 and 2 could elect were #220
/// fixed. With the same replica made by an install instead, quarantined by another route, and with
/// its quarantine ended, by a restatement saying the disk carries no mark, the bound trips on
/// range 51 again. With Q27's wire reads, the drawn final crash loses a table on node 2.
/// Both impaired voters are pinned there. Delaying that same crash by 100 ms restores
/// the one-impaired-voter case above and makes the update due at 8.257 s.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed. So the pin runs the seed as it was
/// found ([`as_found`]: such a request dropped, as before D-195), and asserts the situation, a
/// right half excused from the meta bound by a voter's quarantine under D-130 alone, absent from
/// the correct node's run on the same schedule, so that the day that run reaches it again this
/// says so and the pin is upgraded back to it (CONTRIBUTING.md). The situation is the excuse and
/// not range 51's id: on D-195's tree, with the clients' writes held to a wait for their outcome
/// after a refusal from a node with no replica (K3, as amended), the correct node's run still has
/// node 3 refused, its range 2 stated quarantined, and every range node 3 makes by a split's apply
/// from there on stated quarantined, a range 51 among them, of range 36 at 131; but nodes 1 and 2
/// make that range 51 by the same split, and no right half is excused by the quarantine.
///
/// **No other seed takes its place yet** (D-225). The correct node was searched on the first 17,000
/// seeds, each on the plain schedule and on the sweep's, for a right half that only a voter's
/// quarantine under D-130 excuses (run 51814950202). 27 of these 34,000 runs have one, 31 ranges in
/// all. But meta had named each of them within the bound, so the bound holds there without the
/// exception, and the wedge that this pin is for, a range that meta never names, is on none. So the
/// seed stays as it was found, on a node that makes the user ranges again (`ReseedMakesUserRanges`,
/// in [`node_as_found`]).
///
/// **D-251 ended the exception here too.** Node 1's placeholder votes now, and with node 2 that is a
/// majority, so the range can be led, and the bound asks of it. As found no placeholder votes, and
/// the bound says again what the integration found: that is the check seeing #220. `excused` still
/// reads the range as D-142 does. Where node 2 never made it ([`never_made_by`]), nobody can stand,
/// and the exception stands by D-142's reading alone. That trace carries what the ruling is held by:
/// with the replica made by an install, or with its quarantine ended, the bound trips on it.
// D-142
// D-195: run as found; the situation asserted absent from the correct node's run.
// D-225: how far another seed was looked for.
// D-251: as found the bound names the range; D-142's reading stands where nobody holds it.
#[test]
fn seed_1137_a_right_half_whose_third_voter_is_quarantined_is_excused_from_the_meta_bound() {
    use shard::Stuck::ParentPastTheSplit as Past;
    let (seed, range, parent, split) = (1137, 51, 2, 215);
    // Q27's extra reads move the final crash onto a lost table on node 2.
    // The drawn run therefore ends with two impaired voters. Keep that finding
    // and repeat the same faults with the final crash 100 ms later to isolate
    // the original case, in which node 2 can still vote.
    let drawn = run_as_found(seed);
    drawn.check().unwrap();
    assert_eq!(
        drawn.checked.impaired_voters().get(&range),
        Some(&BTreeSet::from([2, 3]))
    );
    let mut schedule = drawn.schedule.clone();
    assert!(matches!(
        schedule.faults.last(),
        Some(shard::Fault::CrashLeader { .. })
    ));
    let before_last = schedule.gaps.len() - 2;
    schedule.gaps[before_last] += Duration::from_millis(100);
    let run = |cores: Variants, node, ranges| {
        shard::run_with(seed, schedule.clone(), cores, node, ranges)
    };
    let mut report = run(
        raft_as_found(Variants::correct()),
        as_found(NodeVariants::correct()),
        ranges_as_found(RangeVariants::correct()),
    );
    // D-195: the situation, absent from the correct node's run.
    let now = run(
        Variants::correct(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    now.check().unwrap();
    now.meta_converges().unwrap();
    moved_by_d195(
        &report,
        &now,
        "a right half excused from the meta bound by a voter's quarantine under D-130 alone",
        // D-251: as the ruling read it, while no placeholder voted.
        |report| {
            let halves = report.right_halves();
            (report.meta_lags_of_live_ranges().iter())
                .any(|lag| (halves.get(&lag.range)).is_some_and(|h| h.excused_by_the_quarantine()))
        },
    );
    assert!(
        report
            .schedule
            .faults
            .iter()
            .any(|f| matches!(f, shard::Fault::MetaReorder { .. })),
        "seed {seed}: the sweep's schedule draws `Fault::MetaReorder` on it"
    );
    // D-251: the server as found has #220, and the bound says so.
    let named = only_the_meta_bound_names(&report, range);
    let records = report.records().to_vec();
    let at = |what: &str, want: &dyn Fn(&TraceRecord) -> bool| {
        records
            .iter()
            .position(want)
            .unwrap_or_else(|| panic!("seed {seed} no longer reaches {what}: read its trace"))
    };

    // Node 3's quarantine, as D-130 has it: the refusal, range 2 re-seeded and stated quarantined,
    // range 51 made on it by the split's apply, and range 51 stated quarantined.
    let refused = at("node 3's refusal", &|r| {
        matches!(r.event, TraceEvent::RaftRefused { server: 3, .. })
    });
    let parent_stated = at("node 3's range 2 stated quarantined", &|r| {
        matches!(r.event, TraceEvent::RaftRecovered {
            server: 3,
            range: of,
            state: RecoveredAs::Quarantined,
            ..
        } if of == parent)
    });
    let made = at("node 3's range 51 made by the split's apply", &|r| {
        node_of(r) == Some(3)
            && matches!(r.event, TraceEvent::RangeCreated {
                range: of,
                cause: RangeCause::Split,
                parent: Some(from),
                floor_index,
                ..
            } if of == range && from == parent && floor_index == split)
    });
    let stated = at("node 3's range 51 stated quarantined", &|r| {
        matches!(r.event, TraceEvent::RaftRecovered {
            server: 3,
            range: of,
            state: RecoveredAs::Quarantined,
            ..
        } if of == range)
    });
    assert!(
        refused < parent_stated && parent_stated < made && made < stated,
        "seed {seed}: the refusal, the parent's quarantine, the creation and its statement in order"
    );
    // Nothing ends it: no later refusal of node 3, and no restatement of its range 51 with no mark.
    assert!(
        !records[made..]
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RaftRefused { server: 3, .. })),
        "seed {seed}: node 3 refused again"
    );
    assert!(
        !records[made..].iter().any(|r| matches!(r.event,
            TraceEvent::RaftRecovered { server: 3, range: of, state: RecoveredAs::Neither, .. }
                if of == range)),
        "seed {seed}: node 3's range 51 restated with no mark"
    );
    assert!(
        !records[made + 1..].iter().any(|r| node_of(r) == Some(3)
            && matches!(r.event, TraceEvent::RangeCreated { range: of, .. } if of == range)),
        "seed {seed}: node 3's range 51 made again"
    );
    // The wedge: range 51 never has a leader, node 3 grants no vote in it, and node 2 is a
    // pre-candidate where the trace ends.
    assert!(
        !records
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RaftLeader { range: of, .. } if of == range)),
        "seed {seed}: range {range} had a leader"
    );
    assert!(
        !records.iter().any(|r| matches!(r.event,
            TraceEvent::RaftVote { server: 3, range: of, granted: true, .. } if of == range)),
        "seed {seed}: node 3's quarantined replica granted a vote"
    );
    let last_role = records.iter().rev().find_map(|r| match r.event {
        TraceEvent::RaftTerm {
            server: 2,
            range: of,
            role,
            ..
        } if of == range => Some(role),
        _ => None,
    });
    assert_eq!(
        last_role,
        Some("pre-candidate"),
        "seed {seed}: node 2 at the end"
    );

    // The reading: excused under the extended exception, and by it alone.
    assert!(
        report.checked.ranges_with_a_majority_up().contains(&range),
        "seed {seed}: range {range} is live by the majority rule, which D-142 leaves alone"
    );
    let halves = report.right_halves();
    let half = &halves[&range];
    assert_eq!((half.parent, half.split), (parent, split), "seed {seed}");
    assert_eq!(half.able, BTreeSet::from([2]), "seed {seed}: condition one");
    assert_eq!(
        (half.led_since_heal, half.leader_at_end),
        (0, None),
        "seed {seed}: condition two"
    );
    assert_eq!(
        half.stuck,
        BTreeMap::from([(1, Past(216))]),
        "seed {seed}: node 1's placeholder, its parent installed past the split"
    );
    assert_eq!(
        half.quarantined,
        BTreeSet::from([3]),
        "seed {seed}: node 3's replica, quarantined under D-130"
    );
    assert_eq!(
        half.others,
        BTreeSet::from([3]),
        "seed {seed}: `others` as every other reading of it sees it"
    );
    assert!(
        half.a_majority_were_220_fixed(),
        "seed {seed}: nodes 1 and 2 could elect were #220 fixed, so #220 is part of the wedge"
    );
    assert!(half.excused(), "seed {seed}: excused under D-142");
    assert!(half.excused_by_the_quarantine(), "seed {seed}");
    let mut before = half.clone();
    before.quarantined.clear();
    assert!(
        !before.excused(),
        "seed {seed}: the exception as it stood before the ruling asks of range {range}"
    );
    // D-251: node 1's placeholder votes, and with node 2 that is a majority. So the exception takes
    // the range no more, and the bound says what the integration found.
    assert_eq!(half.voting, BTreeSet::from([1]), "seed {seed}");
    assert!(half.can_elect() && !half.still_excused(), "seed {seed}");
    let has = |lags: Vec<shard::MetaLag>| lags.iter().any(|lag| lag.range == range);
    assert!(
        !has(report.meta_lags_excused_by_the_quarantine()),
        "seed {seed}"
    );
    assert!(!has(report.meta_lags_excused()), "seed {seed}");
    assert!(has(report.meta_lags_asked()), "seed {seed}");
    assert!(
        named.contains(&format!(
            "meta does not name range {range} at generation 3 where the run stopped"
        )),
        "seed {seed}: the failure the integration found: {named}"
    );

    // Where node 2 never made the range, nobody is left to stand, and the exception stands by
    // D-142's reading alone: node 3's replica, quarantined under D-130, is one of its voters.
    report.checked.records = never_made_by(&records, 2, 1, &[(parent, range, split)]).into();
    let half = report.right_halves()[&range].clone();
    assert!(
        half.able.is_empty() && half.quarantined == BTreeSet::from([3]) && half.still_excused(),
        "seed {seed}: {half:?}"
    );
    assert!(
        has(report.meta_lags_excused_by_the_quarantine()),
        "seed {seed}"
    );
    report.meta_converges().unwrap();
    let made = (report.checked.records.iter())
        .position(|r| {
            node_of(r) == Some(3)
                && matches!(r.event, TraceEvent::RangeCreated { range: of, .. } if of == range)
        })
        .expect("node 3 made it");

    // The same replica made by an install, as D-109 §2 makes one on a re-seeded node, and stated
    // quarantined just the same: not D-130's rule, so the bound asks of the range. D-142 counts
    // the rule's quarantine and no other.
    let as_run = report.checked.records.clone();
    report.checked.records = as_run.with(|records| {
        if let TraceEvent::RangeCreated { cause, parent, .. } = &mut records[made].event {
            (*cause, *parent) = (RangeCause::Snapshot, None);
        }
    });
    let halves = report.right_halves();
    let half = &halves[&range];
    assert_eq!(
        (&half.others, &half.quarantined),
        (&BTreeSet::from([3]), &BTreeSet::new()),
        "seed {seed}: quarantined, and not under D-130"
    );
    assert!(!half.excused(), "seed {seed}");
    let tripped = report
        .meta_converges()
        .expect_err("the bound asks of range 51 where its third voter is not D-130's");
    assert!(
        tripped.contains(&format!("meta does not name range {range} ")),
        "seed {seed}: {tripped}"
    );
    report.checked.records = as_run;

    // The quarantine ended where the trace ends, by a restatement of node 3's range 51 with no
    // mark: node 3 can vote from there by the trace's account, so the bound asks of the range.
    let mut ended = records[stated].clone();
    if let TraceEvent::RaftRecovered { state, .. } = &mut ended.event {
        *state = RecoveredAs::Neither;
    }
    let last = records.last().expect("a trace");
    (ended.at, ended.decided) = (last.at, last.decided);
    report.checked.records = report.checked.records.with(|records| records.push(ended));
    let halves = report.right_halves();
    let half = &halves[&range];
    assert_eq!(
        half.quarantined,
        BTreeSet::new(),
        "seed {seed}: its quarantine ended"
    );
    assert_eq!(half.others, BTreeSet::from([3]), "seed {seed}");
    assert!(!half.excused(), "seed {seed}");
    let tripped = report
        .meta_converges()
        .expect_err("the bound asks of range 51 once its third voter can vote");
    assert!(
        tripped.contains(&format!("meta does not name range {range} ")),
        "seed {seed}: {tripped}"
    );
}

/// Seed 707, the first shape-drawn seed the correct system failed on, and a defect of the log
/// view and not of the system (PROPOSED D-131). Node 1 restarted with its log of range 19 compacted
/// to 119 and one entry at 120, and its next restart was refused: the re-seed's floor is 112, below
/// both. The store that held 120 is gone, but the view kept that entry with nothing under it, so
/// node 2's restated 120 read as agreeing with a log that differs at 119, though every entry any
/// node traced at 119 and at 120 carries the same hash. The view now forgets a replica's entries at
/// its creation; with node 1's creation taken out of the trace it says what it said before.
///
/// `Fault::MetaReorder` moved it (PROPOSED D-135): drawn second of nine faults, the arm split range
/// 20 on the sweep's schedule and moved every later step, and node 1's log of range 19 is never
/// compacted to 119 there. So the pin ran the schedule it was found on and asserted that absence.
///
/// **PROPOSED D-127 moved the seed off the shape**, its answers to the chunks a node holds
/// moving every node schedule: node 1 restarts with no log compacted to 119 now, and the log view
/// does not need any re-seed's creation on the run. The pin is the absence with its reason: taken
/// out of the trace one at a time, no re-seed's creation leaves the log view failing, as on every
/// seed of the shaped schedules a search of D-127's tree reached. At the Stage C integration (D-127
/// beside D-135) the absence is asserted on both schedules, the shaped one D-127 audited and the
/// sweep's ([`absent_from_both`]).
// PROPOSED(D-131)
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
// PROPOSED(D-135): on both schedules.
#[test]
fn seed_707_a_reseed_below_a_compacted_tail_leaves_nothing_of_the_lost_store_in_the_log_view() {
    absent_from_both(
        707,
        "a re-seed's creation the log view forgets a lost store by",
        |report| {
            let records = report.records();
            let refused: BTreeSet<u64> = report.refusals().iter().map(|(node, _)| *node).collect();
            // Every re-seed's creation on a refused node, taken out of the trace one at a time:
            // the situation is the log view failing without one of them.
            records.iter().enumerate().any(|(at, record)| {
                let reseeded = node_of(record).is_some_and(|node| refused.contains(&node))
                    && matches!(
                        record.event,
                        TraceEvent::RangeCreated {
                            cause: RangeCause::Snapshot,
                            ..
                        }
                    );
                reseeded && {
                    let without: Vec<ananke_raft::invariants::Traced<'_>> = records
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != at)
                        .map(|(_, record)| {
                            ananke_raft::invariants::Traced::new(node_of(record), &record.event)
                        })
                        .collect();
                    ananke_raft::invariants::log_matching(without).is_err()
                }
            })
        },
    );
}

/// Seed 992, the other shape-drawn seed the correct system failed on, and a defect of the asker
/// and not of the system (PROPOSED D-131). The restart arm's split is refused `NoRangeId` on node
/// 1's new run, and its retry is proposed and applied 130 ms later, but the answer to the retry is
/// dropped by the network. A leader answers a split's entry once, at its apply, and a copy with
/// silence, so an asker that sent the same copy heard nothing for 3.2 s and D-092's bound said so
/// (`Report::retries_take_effect`). The bound is unchanged. The asker now asks anew after a silent
/// wait, is refused `KeyOutsideSpan` at once since the split has landed, and stops within it.
///
/// **Pinned on seed 992 until PROPOSED D-127**, whose answers to the chunks a node holds moved its
/// schedule off the shape, and on seed 1314 from then, on `shard::Schedule::shaped`, with its
/// situation asserted absent from the sweep's schedule (PROPOSED D-135).
///
/// **Re-pinned by D-143** on seed 448, on the sweep's schedule without moves. D-143's asker waits
/// `SPLIT_RETRY` for an answer once refused, where it waited `SPLIT_WAIT`'s 600 ms, so on seed 1314
/// it asked anew 450 ms sooner and ended on `KeyOutsideSpan` before the last fault's heal, an asker
/// D-092's check no longer asks of. A search of seeds 0 to 9 999 on both schedules for the
/// situation with the asker asked of found it on the sweep's schedule first on seed 448: node 2,
/// crashed and restarted by the restart arm, is asked to split range 19 at `k12` after the last
/// heal and refuses it `NoRangeId` on its new run; the retry is proposed and applied at 166 and
/// its done is dropped on the way to the asker; the asker waits `SPLIT_RETRY`, asks node 3 anew
/// (that ask is dropped too), waits again, asks node 1 anew, is sent to node 2 and is refused
/// `KeyOutsideSpan`, 470 ms past the heal. Asserted: that mechanism, the split taking effect by the
/// answer, the answer within D-092's bound, each silent wait well short of `SPLIT_WAIT`, and each
/// ask after a silence under a number the leader has not seen. The numbers are read off the trace:
/// on this seed a resend under the old number is answered too, node 2 no longer holding it as a
/// copy of an entry in its log, so the answer alone would not show the asking anew (with
/// `ASK_ANEW` planted out the pin fails there, and with `SPLIT_WAIT` for the wait it fails at the
/// silent wait).
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed. So the pin runs the seed as it was
/// found ([`as_found`]: such a request dropped, as before D-195), and asserts the restart arm's
/// answer lost and its asker asking anew absent from the correct node's run on the same schedule,
/// so that the day that run reaches it again this says so and the pin is upgraded back to it
/// (CONTRIBUTING.md).
// PROPOSED(D-131)
// PROPOSED(D-127): re-pinned from seed 992, whose schedule D-127 moved.
// D-143: re-pinned from seed 1314, on the sweep's schedule, which moved nothing then.
// D-195: run as found; the situation asserted absent from the correct node's run.
#[test]
fn seed_448_an_asker_whose_answer_is_lost_asks_anew_and_is_answered_within_the_bound() {
    let seed = 448;
    let report = run_as_found(seed);
    // D-195: the situation, absent from the correct node's run.
    let now = sweep_without_moves(seed);
    now.check().unwrap();
    moved_by_d195(
        &report,
        &now,
        "the restart arm's split's answer lost and its asker asking anew",
        restart_arms_answer_lost_and_asked_anew,
    );
    report.check().unwrap();
    assert!(
        restart_arms_answer_lost_and_asked_anew(&report),
        "seed {seed} no longer has the restart arm's split's answer lost and its asker asking anew: \
         pin it on its mechanism"
    );
    assert!(
        restart_arms_split_refused_no_range_id(&report),
        "seed {seed}: the restart arm's split is no longer refused `NoRangeId` on its node's new run"
    );
    assert_eq!(report.restart_arms.len(), 1, "{:?}", report.restart_arms);
    let arm = report.restart_arms[0];
    let seq = arm.seq.expect("the arm asked its split");
    assert_eq!(
        report.driver.retried.len(),
        1,
        "{:?}",
        report.driver.retried
    );
    let retried = report.driver.retried[0].clone();
    let empties = report.no_range_ids();
    assert_eq!(empties.len(), 1, "one `NoRangeId`: {empties:?}");
    assert_eq!(empties[0].node, arm.victim);
    assert!(
        empties[0].restarted.is_some(),
        "its node restarted before it"
    );
    assert_eq!(
        report.retries_asked(),
        vec![retried.clone()],
        "the asker is asked of: still asking at the last heal, on a uniform seed with its ranges live"
    );
    let records = report.records();
    let index_of_the_proposal = records
        .iter()
        .find_map(|record| match record.event {
            TraceEvent::RaftProposed {
                server,
                client,
                seq: of,
                index,
                ..
            } if server == arm.victim && client == 96 << 32 && of == seq => Some(index),
            _ => None,
        })
        .unwrap_or_else(|| panic!("seed {seed}'s retry was proposed on the restarted node"));
    assert!(
        records.iter().any(|record| matches!(&record.event,
            TraceEvent::RangeSplit { index, range, .. }
                if *index == index_of_the_proposal && Some(*range) == arm.range)),
        "the split took effect"
    );
    let admin = raft::admin_addr(seq);
    assert!(
        records.iter().any(|record| matches!(&record.event,
            TraceEvent::MessageDropped { from, to, .. }
                if *from == raft::server_addr(arm.victim) && *to == admin)),
        "seed {seed}'s answer was not dropped on the way to its asker: pin it on its mechanism"
    );
    assert_eq!(
        report.driver.refused.get("key-outside-span"),
        Some(&1),
        "the asker asked anew and was refused at once: {:?}",
        report.driver.refused
    );
    // PROPOSED(D-137): the refusal follows from the split's effect, which the check now asks of
    // the trace: the split had applied before the answer came.
    assert_eq!(retried.refusal, Some(SplitRefusal::KeyOutsideSpan));
    assert!(
        report
            .split_fate(&retried)
            .applied
            .is_some_and(|at| at <= retried.ended),
        "the retry took effect by its answer: {retried:?}"
    );
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    assert!(
        retried.took(report.last_fault_healed) <= bound,
        "answered within D-092's bound: {retried:?}"
    );
    // D-143: once refused, a silent wait is about `SPLIT_RETRY`, after which the asker asks anew,
    // where it waited `SPLIT_WAIT`'s 600 ms. Every ask the asker sent: the refused one, the
    // proposed retry, and the asks after it, each anew after a silence until the last.
    let asks: Vec<(Instant, u64)> = records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::MessageSent { from, payload, .. } if *from == admin => {
                let ask = RangedRequest::decode(payload.bytes().clone()).expect("a split's ask");
                Some((record.at, ask.request.seq))
            }
            _ => None,
        })
        .collect();
    let anew = 1 << 16;
    assert_eq!(
        asks.iter().map(|(_, number)| *number).collect::<Vec<_>>(),
        vec![seq, seq, seq + anew, seq + 2 * anew, seq + 2 * anew],
        "the refused ask, the proposed retry, two asks anew after a silence, each under a number \
         the leader has not seen, and the one `NotLeader` sent on: {asks:?}"
    );
    for silent in [
        asks[2].0.duration_since(asks[1].0),
        asks[3].0.duration_since(asks[2].0),
    ] {
        assert!(
            silent < Duration::from_millis(200),
            "a silent wait of {silent:?}, where once refused the asker waits about `SPLIT_RETRY`"
        );
    }
}
/// Seed 156 under `RefusedAfterRefill`, the instrument's pair at every tier (PROPOSED D-137, issue
/// #222): the restart arm's split of range 19, refused `NoRangeId` on its node's new run, is
/// retried after the last fault's heal, and once the refill lands the variant refuses it `NotLive`.
/// The asker stops on that answer and the split never applies. D-092's check names it as taking no
/// effect, and the reading as first written, which took any answer but `NoRangeId` for one, passes
/// the same asker. The correct half is asserted here too, on the same seed and schedule: on the
/// correct node the same asker's retry is proposed and applied, and the split had applied when it
/// was answered.
///
/// Until D-225 it was seed 992, on the schedule before `Fault::MetaReorder` and, since D-195, as it
/// was found. Seed 156 is the lowest with it on the sweep's schedule without moves
/// ([`sweep_without_moves`]), and every run here is on that schedule.
///
/// **D-231 moved seed 156**: a leader serves a confirmed read after a rejection too, and the run
/// parts at the first such read. No retry is refused `NotLive` there now, which is asserted. So the
/// pin runs the seed as it was found ([`before_d231`]). Beside it stood the lowest seed with the
/// mechanism on the correct node of that time, seed 0, of 20 of seeds 0 to 4999.
///
/// **D-249, D-250 and D-251 each move seed 0**, so it runs as it was found too ([`before_d249`]),
/// and its situation is asserted absent as things stand. The lowest seed of the first thousand that
/// has the mechanism now is 228, and 953 has it too (D-252). D-262 moved both, and none of the
/// thousand has it as things stand, so seed 228 runs as it was found.
// PROPOSED(D-137)
// D-225: re-pinned from seed 992, on the sweep's schedule without moves and the correct node.
// D-231: run as found, and seed 0 on the correct node.
#[test]
fn seed_156_a_retry_refused_once_the_refill_lands_takes_no_effect_and_the_check_says_so() {
    let node = NodeVariants::correct();
    a_retry_refused_once_the_refill_lands_takes_no_effect(156, before_d231(), node);
    a_retry_refused_once_the_refill_lands_takes_no_effect(0, before_d249(), node);
    // D-262: none of the first thousand seeds has the mechanism as things stand. The lowest until then.
    // D-270: on the node of its time.
    a_retry_refused_once_the_refill_lands_takes_no_effect(228, before_names(), before_offices());
    // D-231, D-252, D-262: the situation, absent from the variant's runs as they stand.
    for seed in [156, 0, 228] {
        let now = shard::run_without_moves(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::RefusedAfterRefill]),
        );
        let asked = now.retries_asked();
        assert!(
            asked
                .iter()
                .all(|retried| retried.refusal != Some(SplitRefusal::NotLive)),
            "seed {seed} has a retry refused `NotLive` again: run the pin there (CONTRIBUTING.md): {asked:?}"
        );
    }
}

/// The mechanism of seed 156's pin, on `seed` with these sets.
// PROPOSED(D-137)
fn a_retry_refused_once_the_refill_lands_takes_no_effect(
    seed: u64,
    (cores, found): Sets,
    node: NodeVariants,
) {
    let on = |range| shard::run_without_moves(seed, cores, node, range);
    let report = on(found.with(RangeVariant::RefusedAfterRefill));
    let asked = report.retries_asked();
    let retried = asked
        .iter()
        .find(|retried| retried.refusal == Some(SplitRefusal::NotLive))
        .unwrap_or_else(|| {
            panic!(
                "seed {seed}: no retry was refused `NotLive` once the refill landed: {:?}",
                report.driver.retried
            )
        });
    assert_eq!(
        report.split_fate(retried),
        shard::SplitFate::default(),
        "the split never applied, and nothing left its key outside its range"
    );
    let why = report.check().expect_err("the retry took no effect");
    assert!(
        why.contains("was answered `not-live`") && why.contains("and took no effect"),
        "seed {seed}'s catch under the variant is the retry's effect: {why}"
    );
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    assert_eq!(
        retried.took_no_effect(report.last_fault_healed, bound, as_first_written(retried)),
        None,
        "the reading as first written, any answer but `NoRangeId`, passes this asker"
    );
    // The correct half on the same seed and schedule: the same split's asker, asked of, takes
    // effect by its answer.
    let correct = on(found);
    correct.check().unwrap();
    assert!(
        correct.retries_asked().iter().any(|asker| {
            (asker.range, &asker.key) == (retried.range, &retried.key)
                && correct
                    .split_fate(asker)
                    .applied
                    .is_some_and(|at| at <= asker.ended)
        }),
        "seed {seed}: on the correct node the same split's asker is not asked of, or its retry took \
         no effect: {:?}",
        correct.retries_asked()
    );
}

/// Seed 1032, a correct-system failure of D-092's check as #222 first asked it, a defect of the
/// check (PROPOSED D-137): the asker of range 2's split at `k05` is refused `NoRangeId`, and before
/// its retry is answered another asker's split of range 2 at `k04` lands, so `k05` lies in the
/// right half and range 2's leader answers `KeyOutsideSpan`. The split asked for can no longer
/// take effect, and that answer is the true one. The check reads it so: the asker's range had left
/// its key outside before the answer ([`shard::SplitFate`]'s `outside`), and with that reading
/// taken out the same asker reads as taking no effect.
///
/// **The Stage C integration moved the seed off the shape** (D-137 beside PROPOSED D-127 and D-135).
/// D-127's answers to the chunks a node holds moved every node schedule, and on seed 1032 no asker
/// is answered `KeyOutsideSpan` after another split of its range left its key outside now, on the
/// shaped schedule it was found on or on the sweep's. A search of seeds 0 to 2 999 on both
/// schedules and 3 000 to 9 999 on the sweep's found the shape on no seed, so the pin is the
/// absence on its seed, with its reason ([`absent_from_both`]), and the day either schedule reaches
/// it again this says so. The reading itself stays paired by `sim/shard.rs`'s directed cases of
/// `Retried::took_no_effect`, the true `KeyOutsideSpan` among them, which no schedule moves.
// PROPOSED(D-137)
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
// PROPOSED(D-135): on both schedules.
#[test]
fn seed_1032_a_retry_another_split_left_outside_its_range_is_answered_truly() {
    absent_from_both(
        1032,
        "an asker answered `KeyOutsideSpan` after another split left its key outside",
        |report| {
            report.retries_asked().iter().any(|retried| {
                let fate = report.split_fate(retried);
                retried.refusal == Some(SplitRefusal::KeyOutsideSpan)
                    && fate.applied.is_none()
                    && fate.outside.is_some_and(|at| at <= retried.ended)
            })
        },
    );
}

/// Seed 1248, the other correct-system failure of D-092's check as #222 first asked it, and a
/// defect of the check (PROPOSED D-137): the asker of range 35's split at `k10` is answered done,
/// and the records put the split's first apply 12 ms after the answer. The asker reads its times
/// off its own node's clock, which is skewed and drifts, and the records carry global time; read
/// on the asker's clock the split applied 11 ms before the answer, as a leader that answers after
/// its own apply has it. Compared across the two clocks the asker took no effect, as 17 of the 76
/// askers the correct system's ten thousand seeds ask of did.
///
/// Found on the sweep's schedule before `Fault::MetaReorder`, `shard::Schedule::shaped`, and run
/// there (PROPOSED D-135; the Stage C integration, D-137 beside D-135). On the sweep's schedule no
/// asker is asked of on this seed, and the pin asserts that its situation, an asker answered done
/// whose split's first apply in the records' time comes after the answer, is absent there
/// ([`absent_from_the_sweep`]).
///
/// **D-195 moved the seed off the shape on the schedule it was found on too**: with a node
/// answering a request for a range it holds no replica of, the clients' traffic changed. So the pin
/// runs that schedule as the seed was found ([`as_found`]: such a request dropped, as before
/// D-195), and asserts the situation absent from the correct node's runs on both schedules
/// ([`absent_from_the_sweep_and_as_it_stands`]).
// PROPOSED(D-137)
// PROPOSED(D-135): on the shaped schedule it was found on; the situation absent from the sweep's.
// D-195: the shaped schedule as found; the situation absent from both of the correct node's.
#[test]
fn seed_1248_a_retry_answered_done_is_read_on_the_askers_clock() {
    let report = shaped_as_found(1248);
    absent_from_the_sweep_and_as_it_stands(
        &report,
        "an asker answered done before its split's first apply in the records' time",
        |report| {
            let records = report.records();
            report.retries_asked().iter().any(|retried| {
                retried.answered
                    && retried.refusal.is_none()
                    && records
                        .iter()
                        .find_map(|record| match &record.event {
                            TraceEvent::RangeSplit { range, key, .. }
                                if *range == retried.range
                                    && key[..]
                                        == ananke_raft::apply::user_key(&retried.key)[..] =>
                            {
                                Some(record.at)
                            }
                            _ => None,
                        })
                        .is_some_and(|at| at > retried.ended)
            })
        },
    );
    report.check().unwrap();
    let asked = report.retries_asked();
    assert_eq!(asked.len(), 1, "{:?}", report.driver.retried);
    let retried = &asked[0];
    assert_eq!((retried.range, &retried.key[..]), (35, &b"k10"[..]));
    assert_eq!(retried.refusal, None, "answered done");
    let global = report
        .records()
        .iter()
        .find_map(|record| match &record.event {
            TraceEvent::RangeSplit { range: 35, key, .. }
                if key[..] == ananke_raft::apply::user_key(b"k10")[..] =>
            {
                Some(record.at)
            }
            _ => None,
        })
        .expect("the split applied");
    assert!(
        global > retried.ended,
        "the records' time of the apply is past the asker's time of its answer: seed 1248's \
         clocks no longer straddle them, so pin it on its mechanism"
    );
    let fate = report.split_fate(retried);
    assert!(
        fate.applied.is_some_and(|at| at <= retried.ended),
        "on the asker's clock the split applied before the answer: {fate:?}"
    );
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let across = shard::SplitFate {
        applied: Some(global),
        outside: Some(global),
        changing: Duration::ZERO,
    };
    assert!(
        retried
            .took_no_effect(report.last_fault_healed, bound, across)
            .is_some(),
        "read across the two clocks the asker takes no effect"
    );
}

/// Seed 5620, the third shape-drawn seed the correct system failed on, and this one a defect of the
/// system: a data loss D-132 fixes (D-131, D-132). The restart arm leaves node 3 behind on
/// range 3, node 1 takes a snapshot at 113, the index of its split of range 3 at `k05`, and streams
/// it to node 3; and node 3's apply of that split, which makes range 20, lands while the stream's
/// switch is being prepared. The old switch replaced the copy of the span it took at the stream's
/// last chunk, `[k03, k10)`, and range 20's keys went with it.
///
/// **A switch that replaces only the left half is not what this seed shows, and the pin does not
/// claim it.** The fix has two halves and this seed reaches the first: the snapshot is at the
/// split's own index, so at the switch the store holds everything the snapshot carries, and the
/// install is answered installed and switches nothing (`Task::finish`'s second re-check). Replacing
/// `[k03, k05)` is the case of a snapshot past the split, which `a_split_applied_through_the_log_...`
/// in `install.rs` asserts. What stands for the mechanism on the trace, since an answer without a
/// switch traces nothing of its own: the correct run and the variant's are one run, record for
/// record, up to the variant's switch being spawned, and by then range 20 is made, so the correct
/// node stood at that switch with the split landed and did not make it. Range 20's keys stay because
/// nothing on node 3 replaces its span but range 20's own install, at 115.
///
/// `Fault::MetaReorder` moved it (PROPOSED D-135): drawn first of seven faults, the arm found no range
/// to split twice led off the meta range's leader's node and did nothing, but its hold still moved
/// every later step; on the sweep's schedule node 1 takes no snapshot of range 3 at 113. So the pin
/// ran the schedule it was found on, the variant's run too, and asserted that absence.
///
/// **PROPOSED D-127 moved the seed off the shape**, its answers to the chunks a node holds
/// moving every node schedule: node 1's snapshot of range 3 at the split is no longer taken, and
/// under `InstallReplacesCopiedSpan` no install removes a right half's keys on this seed. The
/// pin is the absence with its reason; the variant's catch is the unit tests' in `install.rs`
/// (`InstallReplacesCopiedSpan`, D-132), which no schedule moves. At the Stage C integration
/// (D-127 beside D-135) the absence is asserted on both schedules, the shaped one D-127 audited
/// and the sweep's.
// D-131
// D-132
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
// PROPOSED(D-135): on both schedules.
#[test]
fn seed_5620_an_install_a_split_overtook_switches_nothing_and_leaves_the_right_half_its_keys() {
    let buggy = NodeVariants::of(&[NodeVariant::InstallReplacesCopiedSpan]);
    for (schedule, report, variant) in [
        (
            "the shaped schedule",
            shaped_of(5620, NodeVariants::correct()),
            shaped_of(5620, buggy),
        ),
        (
            "the sweep's schedule without moves",
            sweep_without_moves(5620),
            shard::run_without_moves(5620, Variants::default(), buggy, RangeVariants::correct()),
        ),
    ] {
        report.check().unwrap();
        let outcome = VariantOutcome::reported(variant.check());
        assert_decided([&outcome]);
        if let Some(why) = outcome.violation() {
            assert!(
                !why.contains("and removes that replica's keys"),
                "seed 5620: an install replaces a right half's keys under the variant again on \
                 {schedule}: the shape may be back, so upgrade the pin back to its mechanism \
                 (PROPOSED D-132): {why}"
            );
        }
    }
}

/// Seed 13283, found past the nightly's range on the shaped schedule (#225): route 1 of #225, a split's
/// apply inside an install's switch. Node 2 installs range 44's snapshot at 167, which its leader took
/// after applying range 44's split at 167, and the install is numbered at 8.7545 s, with the split's
/// entry and the one after it, 168, queued to node 2's `apply` task before the hold. Before D-133 the
/// split applied at 8.7845 s, between the numbering and the switch: it made range 3 over `[k09, k14)`
/// and narrowed the table after the switch had read it, the switch at 8.8365 s replaced `[k06, k14)`
/// and range 3's keys with it, and 168, applied inside the switch, was taken back to 167 by it and
/// applied a second time, which is the sweep's own verdict, state machine safety.
///
/// The mechanism the pin asserted until the Stage C integration: the correct run and
/// `SplitAppliesInsideTheSwitch`'s are one run up to the moment node 2's `apply` task reaches the
/// split, with the install numbered and not yet switched; there the variant applies the split inside
/// the switch, and the correct node waits out the switch and the host's `Switched`, which restates
/// range 44's applied index to 167, so the split is the install's and 168 applies once; the variant
/// fails with check 8's install clause and with the sweep's verdict.
///
/// **The Stage C integration moved the seed off the shape** (D-133 beside PROPOSED D-127 and D-135).
/// D-127's answers to the chunks a node holds moved every node schedule, and on seed 13283 no split's
/// apply meets its range's switch now, on the shaped schedule it was found on or on the sweep's:
/// `SplitAppliesInsideTheSwitch`, which changes only what such a meeting does, leaves both runs record
/// for record the correct node's. For this seed the two schedules are one, the plain one: it draws
/// no shape, as one seed in eight does (`shard::PLAIN_ONE_IN`), so the sweep adds no reorder arm to
/// it; the pin names both so that a change to either schedule's draw is still covered. The pin is
/// that absence, with its reason, and the day either schedule reaches the shape again the runs part
/// and this says so. The pair stays D-133's directed test of four cases in `install.rs`, which no
/// schedule moves. The shape was found past the nightly's range, where D-132 counted the window on
/// 2 of 60 226 switches, so the integration did not search for a seed to carry it.
// PROPOSED(D-133)
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
// PROPOSED(D-135): on both schedules.
#[test]
fn seed_13283_a_split_inside_an_install_waits_for_switched_and_nothing_is_applied_twice() {
    let buggy = NodeVariants::of(&[NodeVariant::SplitAppliesInsideTheSwitch]);
    for (schedule, correct, variant) in [
        (
            "the shaped schedule",
            shaped_of(13283, NodeVariants::correct()),
            shaped_of(13283, buggy),
        ),
        (
            "the sweep's schedule without moves",
            sweep_without_moves(13283),
            shard::run_without_moves(13283, Variants::default(), buggy, RangeVariants::correct()),
        ),
    ] {
        correct.check().unwrap();
        assert!(
            correct.records() == variant.records(),
            "seed 13283: `SplitAppliesInsideTheSwitch` changes the run on {schedule}, so a split's \
             apply meets its range's switch again: upgrade the pin back to its mechanism \
             (PROPOSED D-133)"
        );
    }
}

/// The stale-cache shape's writer, found on seed 16725 past the nightly's range
/// (D-131). There node 1 led range 14, proposed the writer's put at index 100, applied it, and
/// crashed before it answered. The writer heard nothing, and asked the next node under the same (client, seq). A
/// leader's record of an applied (client, seq) is that leader's, so node 3, leading next, proposed
/// it at 103 and it applied a second time, over a write the history had between the two. The history
/// closes the call at its first apply and never models the second, so a get of the twice-applied
/// value could not be placed, and linearizability failed a correct system.
///
/// A write now gets one try, as the sweep's own client gives it (`raft::client_over`: a get can be
/// asked again elsewhere, a write cannot). The mechanism asserted: up to the silence the run is what
/// it was, node 1 proposing it at 100 and crashing with it applied and unanswered; the write is
/// asked once, so node 1 is the only proposal of it and its entry applies at one place; the writer
/// stays open, so the shape's reader asks nothing; and linearizability holds over the history.
///
/// On seed 16725 the run's verdict named `timers` (issue #227), which was not that pin's to assert:
/// PROPOSED D-134 holds a hold let go with no switch to its release, and its own pin on seed 16725
/// follows this one.
///
/// **Pinned on seed 16725 until PROPOSED D-127**, whose answers to the chunks a node holds moved
/// that schedule off the shape. Seed 73 is the lowest of the shaped schedules to carry it on
/// D-127's tree: node 2 leads range 21, proposes the writer's put (burst 4) at index 98, applies it
/// and crashes before it answers, and the writer, asked once, stays open. What is asserted is the
/// same: one proposal, one place applied, the crash with it applied and unanswered, no reader, and
/// linearizability over the history. The run's verdict is not this pin's to assert. D-127 searched
/// the shaped schedules, so at the Stage C integration (D-127 beside D-135) the pin runs
/// `shard::Schedule::shaped`, the schedule it was found on, and asserts its situation absent from
/// the sweep's ([`absent_from_the_sweep`]): there node 2 proposes the write at index 113 and the
/// writer is answered.
///
/// **D-195 moved the seed off the shape on the schedule it was found on too**: with a node
/// answering a request for a range it holds no replica of, the clients' traffic changed. So the pin
/// runs that schedule as the seed was found ([`as_found`]: such a request dropped, as before
/// D-195), and asserts the situation absent from the correct node's runs on both schedules
/// ([`absent_from_the_sweep_and_as_it_stands`]).
// PROPOSED(D-127): re-pinned from seed 16725, whose schedule D-127 moved.
// D-131
// PROPOSED(D-135): on the shaped schedule it was found on; the situation absent from the sweep's.
// D-195: the shaped schedule as found; the situation absent from both of the correct node's.
#[test]
fn seed_73_a_write_that_heard_nothing_is_asked_once_and_nothing_reads_a_value_applied_twice() {
    const SEED: u64 = 73;
    const BURST: u64 = 4;
    const WRITER: u64 = (95 << 32) | (1 << 16) | BURST;
    const READER: u64 = (95 << 32) | (2 << 16) | BURST;
    let (node, range, index) = (2, 21, 98);
    let report = shaped_as_found(SEED);
    absent_from_the_sweep_and_as_it_stands(
        &report,
        "the writer's put applied by the node that proposed it, which crashed with the writer unanswered",
        |report| {
            let records = report.records();
            !records.iter().any(|record| {
                matches!(record.event, TraceEvent::ClientReturn { client, .. } if client == WRITER)
            }) && records.iter().any(|record| match record.event {
                TraceEvent::RaftProposed {
                    server,
                    range,
                    client,
                    index,
                    ..
                } if client == WRITER => records
                    .iter()
                    .position(|applied| {
                        matches!(applied.event, TraceEvent::RaftApply {
                            server: s, range: of, index: i, ..
                        } if (s, of, i) == (server, range, index))
                    })
                    .is_some_and(|at| {
                        records[at..].iter().any(|later| {
                            matches!(later.event,
                                TraceEvent::NodeCrashed { node: gone } if Some(gone) == node_id(server))
                        })
                    }),
                _ => false,
            })
        },
    );
    let records = report.records();

    let proposed: Vec<(u64, u64, u64)> = records
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftProposed {
                server,
                range,
                client,
                index,
                ..
            } if client == WRITER => Some((server, range, index)),
            _ => None,
        })
        .collect();
    assert_eq!(
        proposed,
        vec![(node, range, index)],
        "seed {SEED}'s write was proposed by node {node} at index {index} of range {range}, and \
         by no one else"
    );
    let (at, hash) = records
        .iter()
        .enumerate()
        .find_map(|(at, record)| match record.event {
            TraceEvent::RaftApply {
                server,
                range: of,
                index: i,
                hash,
                ..
            } if server == node && of == range && i == index => Some((at, hash)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("seed {SEED}: node {node} applied the write"));
    assert!(
        records[at..].iter().any(|record| matches!(
            record.event,
            TraceEvent::NodeCrashed { node: gone } if Some(gone) == node_id(node)
        )),
        "seed {SEED}: node {node} crashed with the write applied: pin it on its mechanism"
    );
    assert!(
        !records.iter().any(|record| matches!(
            record.event,
            TraceEvent::ClientReturn { client, .. } if client == WRITER
        )),
        "seed {SEED}: the writer heard nothing, so its call stays open"
    );

    assert_eq!(
        records
            .iter()
            .filter(|record| matches!(&record.event,
                TraceEvent::MessageSent { from, .. } if *from == raft::burst_addr(BURST)))
            .count(),
        1,
        "the write is asked once, and the reader, which asks after the writer's answer, not at all"
    );
    assert!(
        !records.iter().any(|record| matches!(
            record.event,
            TraceEvent::ClientInvoke { client, .. } if client == READER
        )),
        "the shape's reader asked with no answer to the writer"
    );

    let elsewhere: Vec<(u64, u64, u64)> = records
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftApply {
                server,
                range,
                index,
                hash: of,
                ..
            } if of == hash => Some((server, range, index)),
            _ => None,
        })
        .filter(|&(_, of, i)| (of, i) != (range, index))
        .collect();
    assert!(
        elsewhere.is_empty(),
        "the write's entry applied at a second place: {elsewhere:?}"
    );
    lin::check(&report.checked.history).unwrap_or_else(|why| {
        panic!(
            "seed {SEED}'s history, every call placed: nothing reads a value applied twice: \
                 {why:?}"
        )
    });
}

/// Seed 16725, issue #227's run (PROPOSED D-134), found past the nightly's range on the shaped
/// schedule. A hold on range 2 of node 3, taken at 7.681 s for an install that ended in `Unusable`
/// at 8.222 s with no switch, was measured against the timer's bound, since the replay's exemption
/// opened only on the switch's read-back (`reads_back`), and the run's verdict was `timers`. The
/// node now traces that release, decided at the hold (`RaftSnapshotReleased`), and the replay holds
/// the replica from the one to the other. On D-134's tree the pin asserted the check as it stood,
/// `TimerResets::WITHOUT_RELEASED_HOLD`, flagging exactly #227's gap inside that hold, the check as
/// it stands, `TimerResets::ALL`, flagging none, and the run passing every check.
///
/// **The Stage C integration moved the seed off the shape** (D-134 beside PROPOSED D-127 and D-135).
/// It was one pin with the stale-cache writer's on this seed; D-127 moved the writer's situation to
/// seed 73, and its answers to the chunks a node holds moved #227's hold too, on the shaped schedule
/// and on the sweep's, which `Fault::MetaReorder` had already moved off it. A search of seeds 0 to
/// 2 999 on both schedules and 3 000 to 9 999 on the sweep's found no run whose timer gaps differ in
/// number with D-134's arm and without it, as D-134 found none in seeds 0 to 999 on its own tree.
/// So the pin is the absence on its seed, with its reason ([`absent_from_both`]), and the day either
/// schedule makes the arm matter on it again this says so; the pair stays D-134's two hand-built
/// replays in `sim/raft.rs`, which no schedule moves.
// PROPOSED(D-134): the timer check exempts a hold however it ends.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
// PROPOSED(D-135): on both schedules.
#[test]
fn seed_16725_a_hold_let_go_with_no_switch_is_held_to_its_release_by_the_timer_check() {
    absent_from_both(
        16725,
        "a timer gap D-134's arm excuses, inside a hold let go with no switch",
        |report| {
            report.checked.timer_gaps(raft::TimerResets::ALL).len()
                != report
                    .checked
                    .timer_gaps(raft::TimerResets::WITHOUT_RELEASED_HOLD)
                    .len()
        },
    );
}

/// Seed 18925, D-092's check on an asker that had not asked, found past the nightly's range
/// (D-131). Right after the restart arm's transfer the split's asker bounced between nodes on
/// `NotLeader`; its twelve asks went on those bounces, and its first `NoRangeId` came on the last, so
/// it made no retry and the check reported it as stopping with no answer: a report of the asker's
/// count, not of the system. Its first `NoRangeId` now starts the count again, so a retry is made.
/// The mechanism asserted: the arm's split's asker sent all twelve asks before its first refusal, the
/// retry came after it, and the answer came within D-092's bound, which is unchanged.
///
/// `Fault::MetaReorder` moved it (PROPOSED D-135): drawn first of eight faults, the arm split range
/// 2 twice and reordered meta's updates, and on the sweep's schedule the restart arm finds no range
/// that can still split and asks no split at all. So the pin runs the schedule it was found on and
/// asserts that absence: of its own situation, the arm's asker spending its asks before its first
/// `NoRangeId`, which here came from node 1, not from the restarted node 3 (corrected after #240's
/// review, where the absence named seed 992's situation and held on either schedule).
///
/// **PROPOSED D-127 moved the seed off the shape**, its answers to the chunks a node holds
/// moving every node schedule: no asker of the restart arm's split spends all its asks before its
/// first `NoRangeId` on this seed now. The pin is the absence with its reason, and the day an asker
/// does again this says so; the asker's count starting again at its first `NoRangeId` is D-131's
/// and no schedule moves it. At the Stage C integration (D-127 beside D-135) the absence is
/// asserted on both schedules, the shaped one D-127 audited and the sweep's.
///
/// **Re-read by D-143**, which ends the count at the first `NoRangeId`: from it the asker asks
/// until its window closes, D-092's bound past the later of the heal and that refusal, so the
/// "twelve asks again" this pin was built on is gone and an asker whose twelve went on bounces
/// retries after its first refusal by the window. The premise "spent its `BOOTSTRAP * 4` asks"
/// now means the asker's whole count before any refusal, which D-143 keeps, the refusal coming
/// on its last ask; the predicate still asks for twelve asks before it and one after. The absence
/// holds on both schedules on D-143's tree. The directed tests in `sim/shard.rs`, which no
/// schedule moves, hold the mechanism:
/// `the_asker_refused_on_the_last_ask_of_its_count_still_retries` an asker whose first
/// `NoRangeId` came on its count's last ask retrying after it, and the others the count before
/// the first refusal and the window after it.
// D-131
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
// PROPOSED(D-135): on both schedules.
// D-143: the count before the first refusal kept; the retries ask until the window closes.
#[test]
fn seed_18925_an_asker_whose_tries_went_on_bounces_still_retries_after_its_first_no_range_id() {
    absent_from_both(
        18925,
        "the restart arm's asker spending its asks before its first `NoRangeId`",
        restart_arms_asker_spent_its_asks_before_its_first_no_range_id,
    );
}

/// Seed 7745: a rejection that a placeholder sends back tells a leader that it can confirm no read.
/// Node 4 leads range 28, which a move brought it. Node 1, a voter of that range, loses its store,
/// comes back as a placeholder and has no address of node 4. Its rejection goes back to where the
/// append came from. In the step that takes it node 4 drops the reads that wait on node 1, and it
/// confirms none after that and refuses the ones that come.
///
/// With `PlaceholderRefusalDropped` node 4 is told nothing. Check 25 names the first rejection that
/// is dropped, at the instant at which the correct node sends it back. In a run that was read to its
/// end node 4 went on registering reads, and stopped with one more than its bound allows. Since D-277
/// the leader of range 0 tells node 1 where node 4 is, though it can confirm no read itself, and node 4
/// is told then. Seed 833 had
/// both on the tree on which D-180 was found, and the schedule moved.
///
/// Of seeds 0 to 9999 this was the only one with all of it. The bound alone is `lost_voter`'s, in
/// `sim/ranges/placeholder.rs`, on every seed.
///
/// **D-249, D-250 and D-251 each move the seed**: node 1's placeholder sends node 4 no rejection of
/// range 28 there now, which is asserted, so the pin runs the seed as it was found ([`before_d249`]).
/// Of the first thousand seeds with one plain move, 2 have all but the node that stops itself, as many
/// as with the three decisions taken out, and the lower of them, seed 647, stood beside it on the node
/// of that time: node 2, a leader on node 5, range 51 (D-252). D-262 left seed 880 alone.
///
/// **D-277 to D-279 move both.** Both run as they were found, with the operator of then
/// ([`before_count`]), who added a node without a look at its record. As things stand 880 has no such
/// rejection, and the two of 647 tell their leader nothing. Of the first thousand seeds 2 have all of
/// it (52280202849). The lower of them, seed 842, stands beside the two: node 3, a leader on node 5,
/// range 27.
// D-180: what it asserts, point by point.
// D-239: the seed, and that check 25 comes before the bound (D-223, D-230).
// D-277 to D-279: seeds 647 and 880 as they were found, and the lowest one as things stand.
#[test]
fn seed_7745_a_rejection_sent_back_tells_a_leader_that_it_can_confirm_no_read() {
    const SEED: u64 = 7745;
    const LEADER: u64 = 4;
    const HOLDER: u64 = 1;
    const RANGE: u64 = 28;
    let first = |records: &[TraceRecord], from: usize, want: &dyn Fn(&TraceEvent) -> bool| {
        let at = records[from..]
            .iter()
            .position(|record| want(&record.event));
        at.map(|at| from + at)
    };
    let tells = |event: &TraceEvent| {
        matches!(
            event,
            TraceEvent::RaftReadsConfirmable {
                server: LEADER,
                range: RANGE,
                follower: HOLDER,
                confirmable: false,
                ..
            }
        )
    };

    // D-252: the seed as it was found.
    let (cores, ranges) = before_d249();
    let run = |node| shard::run_with(SEED, before_count(SEED), cores, node, ranges);
    let report = run(NodeVariants::correct());
    let records = report.records();
    let returned = first(records, 0, &|event| {
        matches!(
            event,
            TraceEvent::PlaceholderRefusalReturned {
                server: HOLDER,
                leader: LEADER,
                range: RANGE,
                ..
            }
        )
    })
    .expect("node 1's placeholder sent no rejection back");
    let heard = first(records, returned, &|event| {
        matches!(event, TraceEvent::MessageDelivered { from, to, .. }
            if (*from, *to) == (raft::server_addr(HOLDER), raft::server_addr(LEADER)))
    })
    .expect("no rejection arrived");
    let told = first(records, returned, &tells).expect("node 4 was not told");
    let reset = first(records, returned, &|event| {
        matches!(
            event,
            TraceEvent::RaftProgressReset {
                server: LEADER,
                range: RANGE,
                follower: HOLDER,
                incarnation: 0,
            }
        )
    })
    .expect("node 4 kept what it knew of the lost store");
    // 1: both in the step that takes the first rejection.
    assert_eq!(records[told].decided, records[heard].at);
    assert_eq!(records[reset].decided, records[heard].at);
    let TraceEvent::RaftReadsConfirmable { dropped, .. } = records[told].event else {
        unreachable!("`tells` finds nothing else")
    };
    assert!(dropped > 0, "no read had waited on node 1");
    // 2: no later read of the range is confirmed, and those that come are refused.
    let later = |want: &dyn Fn(&TraceEvent) -> bool| {
        let after = &records[told..];
        after.iter().filter(|record| want(&record.event)).count()
    };
    let refused = later(&|event| matches!(event, TraceEvent::RaftReadRefused { range: RANGE, .. }));
    let confirmed = later(&|event| matches!(event, TraceEvent::RaftRead { range: RANGE, .. }));
    assert!(refused > 0 && confirmed == 0, "{refused}, {confirmed}");
    // 3: it stays within the bound of its registered reads, which is the reads' of one range.
    let most = |records: &[TraceRecord]| {
        let held = records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftReadsOutstanding {
                range: RANGE,
                outstanding,
                ..
            } => Some(outstanding),
            _ => None,
        });
        held.max().unwrap_or(0)
    };
    let held = most(records);
    assert!(held <= 38, "{held}");
    // 4: the sweep's whole verdict.
    let checked = &report.checked;
    report.check().unwrap();
    checked.right_half_held().unwrap();
    checked.writes_keep_their_seq().unwrap();
    checked.sends_back_to_a_refuser().unwrap();
    lease::promises_kept(SEED, records, &checked.schedule.drifts).unwrap();

    // 5: the node that drops it.
    let node = NodeVariants::of(&[NodeVariant::PlaceholderRefusalDropped]);
    let named = run(node);
    let why = named.check().unwrap_err();
    assert!(
        why.contains(
            "server 1 has no address of server 4, which asked it about range 28: it dropped the \
             answer"
        ),
        "{why}"
    );
    let unrouted =
        |event: &TraceEvent| matches!(event, TraceEvent::FrameUnrouted { answer: true, .. });
    let dropped_at = first(named.records(), 0, &unrouted).expect("check 25 read one");
    assert_eq!(
        named.records()[dropped_at].decided,
        records[returned].decided,
        "check 25 did not name the first rejection that was dropped"
    );
    let whole = shard::run_to_the_end_with(SEED, before_count(SEED), cores, node, ranges);
    let whole = whole.records();
    let dropped_at = first(whole, 0, &unrouted).expect("the same run");
    // D-277: node 1 asks range 0 where node 4 is. Range 0's leader can confirm no read, and tells it all
    // the same. So node 4 is told late, and before D-277 it was never told and passed its bound.
    let address = raft::server_addr(LEADER).to_string();
    let named = first(whole, dropped_at, &|event| {
        let TraceEvent::MessageSent { to, payload, .. } = event else {
            return false;
        };
        *to == raft::server_addr(HOLDER)
            && RangedResponse::decode(payload.bytes().clone()).is_ok_and(|answer| {
                answer.range.get() == 0
                    && matches!(&answer.response.reply, Reply::Outcome(Outcome::Value(Some(of)))
                        if *of == address)
            })
    })
    .expect("range 0's leader did not tell node 1 where node 4 is");
    let late = first(whole, dropped_at, &tells).expect("node 4 was not told in the end");
    assert!(
        named < late,
        "node 4 was told before node 1 knew where it is"
    );
    assert!(most(whole) <= 38, "{}", most(whole));
    println!(
        "shard: seed 7745: {dropped} reads dropped, {refused} refused, {held} held at most; with \
         the rejection dropped {} held at most, and node 4 told {:?} after the first one",
        most(whole),
        whole[late].at.duration_since(whole[dropped_at].at)
    );
    // D-252: the situation, absent from the correct node's run as it stands.
    let now = moved_plainly(SEED, NodeVariants::correct(), RangeVariants::correct());
    now.check().unwrap();
    let returned = |event: &TraceEvent| {
        matches!(
            event,
            TraceEvent::PlaceholderRefusalReturned {
                server: HOLDER,
                leader: LEADER,
                range: RANGE,
                ..
            }
        )
    };
    assert!(
        first(now.records(), 0, &returned).is_none(),
        "node 1's placeholder sends node 4 a rejection of range 28 again: run the pin there (CONTRIBUTING.md)"
    );
    // D-262, D-270, D-277 to D-279: seed 647 as it was found, on the node of its time.
    let of_its_time = (before_count(647), before_offices(), before_names());
    a_rejection_sent_back_ends_the_reads_that_wait(647, of_its_time, (2, 5, 51));
    for seed in [647, 880] {
        let now = moved_plainly(seed, NodeVariants::correct(), RangeVariants::correct());
        now.check().unwrap();
        let told = now.records().iter().enumerate().any(|(at, record)| {
            let TraceEvent::PlaceholderRefusalReturned { server: holder, leader, range, .. } = record.event else {
                return false;
            };
            let tells = |event: &TraceEvent| {
                matches!(event, TraceEvent::RaftReadsConfirmable { server, range: of, follower, confirmable: false, .. }
                    if (*server, *of, *follower) == (leader, range, holder))
            };
            first(now.records(), at, &tells).is_some()
        });
        assert!(
            !told,
            "a rejection that a placeholder of seed {seed} sends back tells its leader again: run the pin there \
             (CONTRIBUTING.md)"
        );
    }
    // D-277 to D-279: seed 880 as it was found, and the lowest as things stand.
    let node = NodeVariants::correct();
    let of_its_time = (before_count(880), node, before_takes());
    a_rejection_sent_back_ends_the_reads_that_wait(880, of_its_time, (3, 4, 2));
    let found = (shard::Schedule::moving_plainly(842), node, before_walks());
    a_rejection_sent_back_ends_the_reads_that_wait(842, found, (3, 5, 27));
    // D-282: the lowest as things stand, of two. The other is 156.
    let stands = (shard::Schedule::moving_plainly(14), node, as_it_stands());
    a_rejection_sent_back_ends_the_reads_that_wait(14, stands, (1, 5, 59));
}

/// Seed 8180: 42 reads of range 2 wait at its leader, node 2, and each of them is answered. Node 3 has
/// lost its store and confirms no read (D-035). Node 1 could, but for 700 ms nothing reaches it from
/// node 2, and a leader keeps the reads that wait for such a follower (D-129). In that time two bursts
/// come to node 2, of 14 reads and of 13, beside those of the clients.
///
/// D-076 measured how many can wait at once, and doubled it, before the sweep had bursts (D-131). So
/// node 2 took itself for failed at the 39th read, on this seed alone of ten thousand. The pin runs that
/// too, with servers that are held to the clients' number. As the sweep stands, a run allows the reads of
/// its bursts on top ([`shard::Schedule::reads_outstanding`]). The pin wants more reads to wait than the
/// clients' number, and as many to be answered in the 50 ms after the link is back as waited then.
// D-289
#[test]
fn seed_8180_the_reads_of_two_bursts_outlast_a_cut_link_and_each_is_answered() {
    const SEED: u64 = 8180;
    const LEADER: u64 = 2;
    const CUT_OFF: u64 = 1;
    const RANGE: u64 = 2;
    let held = shard::run_held_to(SEED, READS_OUTSTANDING).check();
    let why = held.expect_err("38 no longer stops node 2: re-audit the pin (CONTRIBUTING.md)");
    assert!(
        why.contains("range 2 holds 39 registered reads, over the 38"),
        "{why}"
    );

    let report = shard::run(SEED);
    report.check().unwrap();
    let allowed = report.schedule.reads_outstanding();
    let (server, range, waited) = report.checked.reads_outstanding_worst().expect("a read");
    let waited = usize::try_from(waited).expect("small");
    assert!(
        (server, range) == (LEADER, RANGE) && (READS_OUTSTANDING + 1..=allowed).contains(&waited),
        "{waited} reads of range {range} waited on server {server}, and {allowed} are allowed: re-audit \
         the pin (CONTRIBUTING.md)"
    );
    // The answers: a value, or the word that the split which the burst rides on has taken the key away.
    let records = report.records();
    let link = (node_id(LEADER), node_id(CUT_OFF));
    let back = records.iter().find_map(|record| match record.event {
        TraceEvent::LinkUnblocked { from, to } if (Some(from), Some(to)) == link => Some(record.at),
        _ => None,
    });
    let back = back.expect("the link from node 2 to node 1 was cut and came back");
    let answered = records.iter().filter(|record| {
        let answers = match record.event {
            TraceEvent::RaftRead { server, range, .. } => (server, range) == (LEADER, RANGE),
            TraceEvent::RangeMismatchSent {
                range,
                at: MismatchAt::Read,
                ..
            } => (node_of(record), range) == (Some(LEADER), RANGE),
            _ => false,
        };
        answers && (back..back + Duration::from_millis(50)).contains(&record.at)
    });
    let answered = answered.count();
    assert!(
        answered >= waited,
        "{waited} reads waited, and {answered} were answered once the link was back"
    );
}

/// Seed 386: a leader that keeps the reads which no majority can confirm (`UnconfirmableReadKept`, D-129) comes to
/// more than the 38 of the clients and stays below what its run allows, for a burst of reads has gone to another
/// range. So the run's number says nothing, and the check beside it names the reads that it did not answer
/// (`sim/shard/waiting.rs`). The leader as it ships refuses them. 386 is the lowest of two such seeds of the first
/// thousand. The other is 640.
// D-289
#[test]
fn seed_386_reads_that_a_leader_keeps_are_named_below_its_own_bound() {
    let run = |cores| {
        let (node, ranges) = (NodeVariants::correct(), RangeVariants::correct());
        shard::run_with(386, shard::Schedule::draw(386), cores, node, ranges)
    };
    let kept = run(Variants::default().with(Variant::UnconfirmableReadKept));
    let allowed = kept.schedule.reads_outstanding();
    let (server, range, waited) = kept.checked.reads_outstanding_worst().expect("a read");
    let waited = usize::try_from(waited).expect("small");
    assert!(
        (READS_OUTSTANDING + 1..=allowed).contains(&waited),
        "{waited} reads waited, and {allowed} are allowed: re-audit the pin (CONTRIBUTING.md)"
    );
    let why = kept.check().expect_err("the variant fails the seed");
    let words =
        format!("reads of range {range} wait on server {server}, over the {READS_OUTSTANDING}");
    assert!(why.contains(&words), "{why}");

    let ships = run(Variants::default());
    ships.check().unwrap();
    assert!(
        leaves_a_read_no_round_can_confirm(&ships),
        "every read could be confirmed: re-audit the pin (CONTRIBUTING.md)"
    );
}

/// A run with these sets, on the schedule whose only move is the plain one.
// D-252, D-262
fn moved_plainly(seed: u64, node: NodeVariants, range: RangeVariants) -> shard::Report {
    shard::run_with(
        seed,
        shard::Schedule::moving_plainly(seed),
        Variants::default(),
        node,
        range,
    )
}

/// The first half of seed 7745's pin on another seed, on this schedule and with these sets: `holder`'s
/// placeholder sends a rejection back to `leader`, which drops the reads of `range` that wait, confirms
/// none after that and refuses the ones that come. Where the node drops the rejection, check 25 names it.
// D-180, D-252
fn a_rejection_sent_back_ends_the_reads_that_wait(
    seed: u64,
    (schedule, node, (cores, ranges)): (shard::Schedule, NodeVariants, Sets),
    (holder, leader, range): (u64, u64, u64),
) {
    let run = |node| shard::run_with(seed, schedule.clone(), cores, node, ranges);
    let report = run(node);
    report.check().unwrap();
    let records = report.records();
    let returned = records
        .iter()
        .position(|record| {
            matches!(record.event, TraceEvent::PlaceholderRefusalReturned { server, leader: to, range: of, .. }
                if (server, to, of) == (holder, leader, range))
        })
        .unwrap_or_else(|| panic!("seed {seed}: node {holder}'s placeholder sent no rejection back"));
    let (told, dropped) = records[returned..]
        .iter()
        .enumerate()
        .find_map(|(at, record)| match record.event {
            TraceEvent::RaftReadsConfirmable {
                server,
                range: of,
                follower,
                confirmable: false,
                dropped,
                ..
            } if (server, of, follower) == (leader, range, holder) => {
                Some((returned + at, dropped))
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("seed {seed}: node {leader} was not told"));
    assert!(
        dropped > 0,
        "seed {seed}: no read had waited on node {holder}"
    );
    let later = |want: &dyn Fn(&TraceEvent) -> bool| {
        records[told..]
            .iter()
            .filter(|record| want(&record.event))
            .count()
    };
    let refused = later(
        &|event| matches!(event, TraceEvent::RaftReadRefused { range: of, .. } if *of == range),
    );
    let confirmed =
        later(&|event| matches!(event, TraceEvent::RaftRead { range: of, .. } if *of == range));
    assert!(
        refused > 0 && confirmed == 0,
        "seed {seed}: {refused}, {confirmed}"
    );
    let why = run(node.with(NodeVariant::PlaceholderRefusalDropped))
        .check()
        .unwrap_err();
    let named = format!(
        "server {holder} has no address of server {leader}, which asked it about range {range}: it \
         dropped the answer"
    );
    assert!(why.contains(&named), "{why}");
}

/// Seed 612 of the sweep whose only move is the plain one: node 3's old replica of range 36 stands in
/// the way of range 27's new one, and the one question about it gets no answer.
///
/// Range 36 was moved off node 3 before node 3 had applied the split that made range 27. Nobody feeds
/// the old replica any more, and range 27's keys are still its own. Node 1 is the one holder of range
/// 27: node 2 lost its store, and node 3 refuses every snapshot of range 27 for the old replica. It
/// heard range 36's leader last at 6.015 s and asked at 8.160 s. The network lost the answer, and the
/// next question would have come after the run. So range 27 committed nothing, and the sweep's bound on
/// a write after the last heal named it. That is the run with `ReplicaInTheWayWaits`.
///
/// As things stand node 3 asks at the tick after the refusal. The answer proves that range 36 left it
/// out, the old replica goes, range 27's comes, and range 27 commits.
///
/// **D-262 moved the seed.** Without D-255's rule it fails no check any more, which is asserted, and
/// nor does another of the first thousand with this schedule. So both runs are as they were found, also
/// with the operator of then ([`before_count`]).
// D-255
// D-262: run as found.
// D-277: the operator.
#[test]
fn an_old_replica_in_the_way_is_asked_about_at_once_on_the_sharded_sweep() {
    const SEED: u64 = 612;
    const NODE: u64 = 3;
    const OLD: u64 = 36;
    const NEW: u64 = 27;
    /// Range 36's first key, where its node asks the meta range about it.
    const OLD_KEY: &[u8] = b"k02";
    let ran = |range| moved_plainly(SEED, NodeVariants::correct(), range);
    // D-262, D-270, D-277 to D-279: the runs as they were found, on the schedule, the cores and the node of
    // their time.
    let (cores, ranges) = before_names();
    let on = |range| shard::run_with(SEED, before_count(SEED), cores, before_offices(), range);
    let refused = |event: &TraceEvent| {
        matches!(event, TraceEvent::RaftSnapshotStartOver { server: NODE, range: NEW, reason, .. }
            if *reason == StartOver::Overlaps)
    };
    // The client and the number of the question that a record sends about the old replica.
    let question = |event: &TraceEvent| {
        let TraceEvent::MessageSent { from, payload, .. } = event else {
            return None;
        };
        if *from != raft::server_addr(NODE) || !is_ranged(payload.bytes()) {
            return None;
        }
        let request = CollectionRead::decode(payload.bytes().clone())
            .ok()?
            .request;
        matches!(&request.command, Command::Lookup { key } if key == OLD_KEY)
            .then_some((request.client, request.seq))
    };
    let removed = |record: &TraceRecord| {
        record.node == node_id(NODE)
            && matches!(record.event, TraceEvent::RangeRemoved { range: OLD, .. })
    };
    let made = |record: &TraceRecord| {
        record.node == node_id(NODE)
            && matches!(
                record.event,
                TraceEvent::RangeCreated {
                    range: NEW,
                    cause: RangeCause::Snapshot,
                    ..
                }
            )
    };
    let committed = |event: &TraceEvent| matches!(event, TraceEvent::RaftCommit { range: NEW, .. });

    let found = on(ranges.with(RangeVariant::ReplicaInTheWayWaits));
    let why = found.check().unwrap_err();
    assert!(
        why.contains("no client write to k07 completed after the last heal"),
        "{why}"
    );
    let records = found.records();
    let (asked, id) = records
        .iter()
        .enumerate()
        .rev()
        .find_map(|(at, record)| Some((at, question(&record.event)?)))
        .expect("node 3 asked about its old replica");
    let answers: Vec<_> = records[asked..]
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::MessageSent {
                id: message,
                to,
                payload,
                ..
            } if *to == raft::server_addr(NODE) => RangedResponse::decode(payload.bytes().clone())
                .is_ok_and(|answer| (answer.response.client, answer.response.seq) == id)
                .then_some(*message),
            _ => None,
        })
        .collect();
    let lost = |message| {
        records[asked..].iter().any(
            |record| matches!(record.event, TraceEvent::MessageDropped { id, .. } if id == message),
        )
    };
    assert!(
        !answers.is_empty() && answers.iter().all(|answer| lost(*answer)),
        "seed {SEED}: an answer to node {NODE}'s question came: {answers:?}"
    );
    assert!(
        records[asked..].iter().any(|record| refused(&record.event)),
        "seed {SEED}: node {NODE} refused no snapshot of range {NEW} after its question"
    );
    assert!(
        !records.iter().any(|record| removed(record) || made(record)),
        "seed {SEED}: node {NODE}'s old replica went"
    );
    assert!(
        !records[asked..]
            .iter()
            .any(|record| committed(&record.event)),
        "seed {SEED}: range {NEW} committed after the question"
    );

    // D-262: as things stand the seed fails no check without D-255's rule.
    let waits = RangeVariants::of(&[RangeVariant::ReplicaInTheWayWaits]);
    ran(waits).check().unwrap_or_else(|why| {
        panic!("seed {SEED} fails without D-255's rule again: run the pin there (CONTRIBUTING.md): {why}")
    });
    ran(RangeVariants::correct()).check().unwrap();

    let now = on(ranges);
    now.check().unwrap();
    let records = now.records();
    let after = |from: usize, what: &str, is: &dyn Fn(&TraceRecord) -> bool| {
        records[from..]
            .iter()
            .position(is)
            .map(|at| from + at)
            .unwrap_or_else(|| {
                panic!("seed {SEED} as things stand: {what}, not after record {from}")
            })
    };
    let told = after(0, "node 3 refuses range 27", &|record| {
        refused(&record.event)
    });
    let asked = after(told, "node 3 asks about range 36", &|record| {
        question(&record.event).is_some()
    });
    let held = after(asked, "a proof that range 36 left node 3 out", &|record| {
        matches!(
            record.event,
            TraceEvent::RangeCollectionHeld {
                server: NODE,
                range: OLD
            }
        )
    });
    let gone = after(held, "node 3 deletes its replica of range 36", &removed);
    let made = after(gone, "node 3 takes range 27's snapshot", &made);
    after(made, "range 27 commits", &|record| committed(&record.event));
}

fn node_id(node: u64) -> Option<NodeId> {
    Some(NodeId::new(u32::try_from(node).expect("small")))
}
