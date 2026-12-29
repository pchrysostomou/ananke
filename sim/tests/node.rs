//! `sim/raft.rs`'s arms on the node (SHARD.md §12, Stage B's first exit criterion):
//! three nodes, **four ranges on every node**, under the Phase 2 sweep's own fault
//! schedule.
//!
//! `sim/tests/ranges.rs` is the node's *structure* — four replicas a node, frames
//! carrying several ranges, creations that agree — under three arms of its own.
//! This binary is the node under the *raft sweep's* arms: the two lease trials, the
//! isolations, the leader isolation cut per range, the one-way blocks, the crashes,
//! the leader crash, `StaleSender`'s rule-5 shape and the Figure 8 driver, drawn
//! from the same seed and the same streams as the one-group sweep draws them
//! (`raft::Schedule::draw_on_the_node`).
//!
//! What it asserts, at every tier:
//!
//! - the correct node passes every seed, under every check the one-group sweep
//!   makes: the four log invariants keyed by range, linearizability of the
//!   clients' history, pre-vote's property per (range, server), the timer check,
//!   the liveness bound and the write bound per key of a range whose unimpaired
//!   replicas form a majority; and, beside them, check 8's right half's clause under
//!   the owner's reading R of D-107 (PROPOSED D-141);
//! - Phase 2's variants on these arms are caught on the node too, each at the tier
//!   its **measured** rate supports and no stronger than its Phase 2 test asserts
//!   (§10, D-061). Every rate is printed;
//! - the run reaches the shape the keyed checks need: four replicas a node, every
//!   range electing and applying, and frames between two nodes carrying messages
//!   of several ranges;
//! - the paths this node has not got are absent, asserted with their reason: no
//!   snapshot action asked for and no store refused (`raft::Report::check`).
//!
//! It also prints the measurements SHARD.md §12 asks for under the sweeps: the
//! inbox's drops under its byte bound, the apply lag per range against §4's
//! twenty-millisecond threshold, how long one range's applies hold the node's
//! others, and the trace records a run holds per range per virtual second against
//! `TRACE_CAP`.
//!
//! # The membership scenario on the node
//!
//! The second half of this binary is `sim/membership.rs` on the same node (PROPOSED
//! D-084, following D-082): five nodes, **four ranges on every one of them**, 3 → 5 → 3
//! on every range under the partitions the seed draws, each range placed as today's one
//! group is. It is here rather than in a binary of its own for the reason the one-group
//! membership tests sit in `sim/tests/raft.rs`: the scenario shares the sweep's client,
//! its addresses and its schedule's clocks, and a second binary would be a second build
//! of all of it.
//!
//! What it adds to the list above:
//!
//! - the other half of issue #46's extension, the half four ranges make possible and
//!   one group could not have: **a change of a range while another range on the same
//!   node is changing**, asserted on every seed and named on one;
//! - liveness and availability asked of **each range** and not of the cluster, on
//!   bounds measured on the correct node before they were written;
//! - `SingleMajorityInJointConsensus` re-asserted on the node to the standard its
//!   Phase 2 test asserts and no stronger, at the tier it uses today;
//! - the other half of issue #46, a joining server fed by a snapshot in its learner
//!   phase: since the placeholders (D-109) a node that joins holds nothing and
//!   gets every range it is added to through its placeholder's install, asserted on
//!   every seed, joiner by joiner and range by range. Until then a joiner here started
//!   with D-076's interim replicas and the path was asserted absent.
//!
//! # The directed moves
//!
//! The last part is `sim/move.rs`: a replica of a compacted range moved from node 3 to
//! node 4 on the same node, with the fault of SHARD.md §10's shape at the moment the
//! shape names, and the variants that break a move's rules beside the correct run on every
//! seed (D-168, D-169, D-170).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::time::Duration;

use ananke_env::MismatchAt;
use ananke_env::NodeId;
use ananke_env::RecoveredAs;
use ananke_env::StartOver;
use ananke_env::TraceEvent;
use ananke_env::sim::{Trace, TraceRecord};
use ananke_env::{WalStop, WalStopReason};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::invariants::IncomingJudged;
use ananke_shard::invariants::{self, Fold, Judged};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::answers::Judge;
use ananke_sim::collection;
use ananke_sim::folds::{self, ApplyLagFold, CrossRangeHoldFold, NodeCoverage, NodeCoverageFold};
use ananke_sim::raft::slow_clock::{GoesOnFor, few_went_on};
use ananke_sim::raft::{self, Cluster};
use ananke_sim::resets::Resets;
use ananke_sim::split::crash::crash_splitting;
use ananke_sim::switch::SwitchWaits;
use ananke_sim::{
    VariantOutcome, assert_decided, before_due_ticks, lease, node_as_found, raft_as_found,
    ranges_as_found, seeds, sweep, tally, variant_violation, verdict, violations, write_trace,
};
use ananke_storage::engine::Variant as EngineVariant;
use ananke_storage::wal;

/// The correct node, on the seeds this tier runs.
fn correct(seed: u64) -> raft::Report {
    raft::run_on_the_node(
        seed,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// A node whose cores carry `variants`, with the node itself correct.
fn buggy(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    raft::run_on_the_node(
        seed,
        variants,
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

/// D-195: the node set a pin's seed was found on: a node with no replica of a range drops a
/// client's request for it, as before D-195 (`UnheldLocalDropped`), so the clients' traffic and
/// the schedule are those the pin was written against. D-195's answers moved the pins that run
/// it off their situations; each asserts its mechanism on its seed as found and its situation
/// absent from the run on the node as it stands ([`moved_by_d195`]). What later decisions
/// changed is off as well: [`node_as_found`] for the node, [`raft_as_found`] for the cores that
/// such a run takes, and [`ranges_as_found`] for its range set.
// D-195, D-212, D-213, D-215, D-217, D-219, D-220, D-226
fn as_found(node: NodeVariants) -> NodeVariants {
    node_as_found(node).with(NodeVariant::UnheldLocalDropped)
}

/// [`buggy`] as its seed was found ([`as_found`]).
// D-195
fn buggy_as_found(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    raft::run_on_the_node(
        seed,
        raft_as_found(variants),
        as_found(NodeVariants::correct()),
        ranges_as_found(RangeVariants::correct()),
    )
}

/// A run as its seed was found, where that was with D-195's answers on, or where they left the pin
/// in place: what D-209 to D-220 changed is off, as in [`as_found`], and nothing else.
// D-221
fn found_after_d195(
    seed: u64,
    cores: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
) -> raft::Report {
    raft::run_on_the_node(
        seed,
        raft_as_found(cores),
        node_as_found(node),
        ranges_as_found(range),
    )
}

/// The cores of a pin's run whose seed was found before D-231, and on all that came before it: what
/// D-231 changed is off, and what D-279 changed later, and nothing else.
// D-231, D-279
fn before_d231(cores: impl Into<Variants>) -> Variants {
    [
        Variant::ConfirmedReadWaitsForSuccess,
        Variant::JointEntryBesideAnOpenFence,
        Variant::LostStoreEndsTheOpenRound,
        Variant::ReadsBeforeADueTick,
        Variant::WaitingAnswersDoNotCount,
    ]
    .iter()
    .fold(cores.into(), |set, variant| set.with(*variant))
}

/// The cores of a pin's run whose seed was found after D-231 and before D-250: what D-250 changed
/// is off, and what D-279 changed later, and nothing else. The range set of such a run is
/// [`ranges_before_d249`]'s.
// D-252, D-279
fn before_d250(cores: impl Into<Variants>) -> Variants {
    [
        Variant::TakesWhileItStreams,
        Variant::WritesDuringAHandOver,
        Variant::ReadsBeforeADueTick,
        Variant::WaitingAnswersDoNotCount,
    ]
    .iter()
    .fold(cores.into(), |set, variant| set.with(*variant))
}

/// The range set of a pin's run whose seed was found after D-231 and before D-249: what D-249, D-251,
/// D-262, D-278 and D-282 changed is off, and nothing else.
// D-252, D-262, D-278, D-282
fn ranges_before_d249(range: RangeVariants) -> RangeVariants {
    [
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
    ]
    .iter()
    .fold(range, |set, variant| set.with(*variant))
}

/// A run as its seed was found, where that was after D-231 and before D-249: a write that takes
/// effect once around a split (D-249), a leader that takes no snapshot while it streams one (D-250)
/// and a placeholder that votes (D-251) are off, and nothing else is.
// D-252
fn found_before_d249(
    seed: u64,
    cores: impl Into<Variants>,
    node: NodeVariants,
    range: RangeVariants,
) -> raft::Report {
    raft::run_on_the_node(seed, before_d250(cores), node, ranges_before_d249(range))
}

/// The range set of a pin's run whose seed was found after D-252 and before D-262: what D-262,
/// D-278 and D-282 changed is off, and nothing else. The cores of such a run are
/// [`before_due_ticks`]'s.
// D-262, D-278, D-279, D-282
fn ranges_before_names(range: RangeVariants) -> RangeVariants {
    ranges_before_takes(range).with(RangeVariant::OpenSplitsUnnamed)
}

/// [`buggy`] as a seed of it was found before D-262 ([`ranges_before_names`]).
// D-262, D-279
fn buggy_before_names(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    raft::run_on_the_node(
        seed,
        before_due_ticks(variants),
        NodeVariants::correct(),
        ranges_before_names(RangeVariants::correct()),
    )
}

/// The range set of a pin's run whose seed was found after D-262 and before D-278: what D-278 and
/// D-282 changed is off, and nothing else. The cores of such a run are [`before_due_ticks`]'s, for
/// D-279 came with D-278.
// D-278, D-279, D-282
fn ranges_before_takes(range: RangeVariants) -> RangeVariants {
    range
        .with(RangeVariant::TakesInARow)
        .with(RangeVariant::MetaReadAtEachApply)
}

/// [`correct`] as a seed of it was found before D-278 and D-279 ([`ranges_before_takes`]).
// D-278, D-279
fn correct_before_takes(seed: u64) -> raft::Report {
    buggy_before_takes(seed, Variants::default())
}

/// [`buggy`] as a seed of it was found before D-278 and D-279 ([`ranges_before_takes`]).
// D-278, D-279
fn buggy_before_takes(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    raft::run_on_the_node(
        seed,
        before_due_ticks(variants),
        NodeVariants::correct(),
        ranges_before_takes(RangeVariants::correct()),
    )
}

/// The range set of a pin's run whose seed was found after D-278 and D-279 and before D-282: the node
/// reads the records of meta at each apply, its walks enter every table and no install asks for a round
/// of merges, and nothing else is changed.
// D-282
fn ranges_before_walks(range: RangeVariants) -> RangeVariants {
    range.with(RangeVariant::MetaReadAtEachApply)
}

/// [`correct`] as a seed of it was found before D-282 ([`ranges_before_walks`]).
// D-282
fn correct_before_walks(seed: u64) -> raft::Report {
    buggy_before_walks(seed, Variants::default())
}

/// [`buggy`] as a seed of it was found before D-282 ([`ranges_before_walks`]).
// D-282
fn buggy_before_walks(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    let ranges = ranges_before_walks(RangeVariants::correct());
    raft::run_on_the_node(seed, variants, NodeVariants::correct(), ranges)
}

/// The node on which a pin's seed was found, where a later rule for the stream of a snapshot took the
/// situation away: a stream ends there with the office of its leader. All else is as it stands, and the
/// callers give the range set of that time beside it, which has D-278's variant, and the cores of that
/// time ([`before_due_ticks`]).
// D-270, D-279
fn before_offices() -> NodeVariants {
    NodeVariants::of(&[NodeVariant::StreamOfOneOffice])
}

/// [`correct`] as a seed of it was found before D-262 ([`ranges_before_names`]), on that node
/// ([`before_offices`]). A pin that still has its situation
/// without it does not use this.
// D-270
fn correct_before_offices(seed: u64) -> raft::Report {
    buggy_before_offices(seed, Variants::default())
}

/// [`correct`] as a seed of it was found after D-262: on that node ([`before_offices`]), which names
/// the open splits, and takes its snapshots in a row.
// D-270, D-278, D-279
fn correct_with_names(seed: u64) -> raft::Report {
    raft::run_on_the_node(
        seed,
        before_due_ticks(Variants::default()),
        before_offices(),
        ranges_before_takes(RangeVariants::correct()),
    )
}

/// [`buggy_before_names`] on that node ([`before_offices`]).
// D-270, D-279
fn buggy_before_offices(seed: u64, variants: impl Into<Variants>) -> raft::Report {
    raft::run_on_the_node(
        seed,
        before_due_ticks(variants),
        before_offices(),
        ranges_before_names(RangeVariants::correct()),
    )
}

/// A pin's situation, which D-195's answers moved seed `seed` off: `found` is the pin's run as
/// its seed was found ([`as_found`]), where the pin asserts its mechanism and `reaches` must hold
/// first, since a predicate false there would assert no absence at all; `now` is the same run on
/// the node as it stands, where the situation is asserted absent, so that the day it is reached
/// again this says so (CONTRIBUTING.md). The same is asked of the pins that D-209 to D-220 moved,
/// with [`found_after_d195`]'s run (D-221).
// D-195
fn moved_by_d195(
    seed: u64,
    found: &raft::Report,
    now: &raft::Report,
    what: &str,
    reaches: impl Fn(&raft::Report) -> bool,
) {
    assert!(
        reaches(found),
        "seed {seed} does not reach {what} as found: the predicate names something else, and \
         its absence from the node as it stands would assert nothing"
    );
    assert!(
        !reaches(now),
        "seed {seed} reaches {what} again on the node as it stands: run the pin there (CONTRIBUTING.md)"
    );
}

/// The ranges the node hosts.
fn ranges() -> Vec<u64> {
    Cluster::Node.ranges()
}

/// The run's verdict: every check the one-group sweep makes, then the snapshot path
/// asserted **reached on every seed**, and then D-077's fan-out asserted of every
/// refusal the run reached.
///
/// Both halves are the same rule, which is why they sit together. A variant whose
/// situation the run cannot reach is a test that passes because nothing was injected,
/// the one failure mode a sweep cannot report on its own (CONTRIBUTING.md). Until PROPOSED
/// D-083 the node had no `snapshot` task, so this function asserted the *absence* of a
/// snapshot action and of the condition behind one, naming the slice that owed the
/// path. The path is wired now and this slice puts the four stream variants of §10
/// under these arms, so the absence becomes its opposite: a seed that takes no
/// snapshot fails here, because `SnapshotWithoutCurrentLast` and `SharedSnapshotDir`
/// assert nothing on a run with no take and no stream in it.
///
/// The refusal is no longer an absence either. Q15's whole-node refusal and re-seed
/// are in the tree (D-077), and a crash can leave this node an engine its restart
/// cannot open even though its disk does not rot (`Cluster::bitrot`): #123's nightly
/// reached one on 1 of 10 000 seeds (run 35949696476, on 677cad3) and the absence
/// this asserted tripped. So a refusal is counted — its seed, server and reason are
/// printed by the coverage at every tier — and what is asserted of it is what D-077
/// promises: every replica the node held is refused with it, and none of them serves
/// again before its own re-seed is durable (`whole_node_reseed`).
// PROPOSED(D-086): the snapshot path is reached, and the absence becomes a reach.
// PROPOSED(D-086): a refusal is counted, and D-077's fan-out is asserted of it.
fn checked(report: &raft::Report) -> Result<(), String> {
    let seed = report.seed;
    report.check()?;
    // The reach, per seed. `snapshot_actions` counts what a core *asked* for, which
    // the node's host counts whether or not the task served it; the takes and the
    // installs below are what the task actually did, read off the trace. The three
    // are asserted separately on purpose: an action asked for and never served is
    // exactly the shape D-082 found `SendBeforePersist` in — a bit set, carried, and
    // read by nothing — and a count of asks would not have shown it.
    if report.snapshot_actions() == 0 {
        return Err(format!(
            "seed {seed}: no core asked for a snapshot action at all, though \
             `snapshot_threshold` is {}: the stream variants of §10 assert nothing on a \
             run with no take in it, so this seed's evidence is vacuous rather than \
             green",
            raft::NODE_SNAPSHOT_THRESHOLD
        ));
    }
    let takes = report.snapshot_takes();
    if takes.is_empty() {
        return Err(format!(
            "seed {seed}: a core asked for a snapshot action and no take completed, so \
             nothing was checkpointed for a stream to read: `SharedSnapshotDir`'s \
             re-take and `SnapshotWithoutCurrentLast`'s install both assert nothing here"
        ));
    }
    whole_node_reseed(report)
}

/// D-077's promise, asked of every refusal a run reached: the node is refused whole —
/// one `RaftReplicaRefused` for each of the ranges that configuration placed on it, and no
/// other — and no replica of those serves again before its own `RaftReseeded`.
///
/// Those are the user ranges and the two system ranges ([`Cluster::hosted`]). The node hosts
/// ranges 0 and 1 since D-096, and until D-252 this asked for the user ranges alone. So it
/// would have failed the correct node on the first refusal that a run reached, and no run of
/// the correct node in the first thousand seeds reaches one. Seed 233 under
/// `SnapshotWithoutCurrentLast` does. A right half that a split made is in no configuration
/// and no refusal names it (#178), so this asks nothing of it.
///
/// The second half is the one a crash at the run's end cannot fake: a re-seed the run
/// ended inside leaves a replica that never served again, which passes, where a
/// replica that answered anything on a store its node had lost fails naming the
/// range. The violations say `refused its store`, so `mechanism` files them under
/// `a store refused`.
// PROPOSED(D-086): a refusal is counted, and D-077's fan-out is asserted of it.
// D-252: of the system ranges too.
fn whole_node_reseed(report: &raft::Report) -> Result<(), String> {
    let seed = report.seed;
    let ranges: BTreeSet<u64> = Cluster::Node.hosted().into_iter().collect();
    let refusals: Vec<(usize, u64, String)> = report
        .records
        .iter()
        .enumerate()
        .filter_map(|(at, record)| match &record.event {
            TraceEvent::RaftRefused { server, reason } => Some((at, *server, reason.clone())),
            _ => None,
        })
        .collect();
    for (at, server, reason) in refusals {
        let after = &report.records[at + 1..];
        let refused: BTreeSet<u64> = after
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftReplicaRefused { server: s, range } if *s == server => Some(*range),
                _ => None,
            })
            .collect();
        if refused != ranges {
            return Err(format!(
                "seed {seed}: server {server} refused its store ({reason}) and the whole-node \
                 re-seed refused its replicas of ranges {refused:?}, not of every range the \
                 node holds, {ranges:?}: D-077 refuses the node whole"
            ));
        }
        for range in &ranges {
            let reseeded = after.iter().position(|record| {
                matches!(
                    &record.event,
                    TraceEvent::RaftReseeded { server: s, range: r } if *s == server && r == range
                )
            });
            let served = after
                .iter()
                .position(|record| served_by(&record.event) == Some((server, *range)));
            if let Some(served) = served
                && reseeded.is_none_or(|reseeded| reseeded > served)
            {
                return Err(format!(
                    "seed {seed}: server {server} refused its store ({reason}) and its replica \
                     of range {range} served again before its re-seed was durable, where D-077 \
                     writes the refused mark before any replica of a re-seeded node serves: \
                     {:?}",
                    after[served].event
                ));
            }
        }
    }
    Ok(())
}

/// The replica an event says served, for [`whole_node_reseed`]: a restatement, a
/// term, an election, an append, a commit or an apply of (server, range).
fn served_by(event: &TraceEvent) -> Option<(u64, u64)> {
    match event {
        TraceEvent::RaftRecovered { server, range, .. }
        | TraceEvent::RaftTerm { server, range, .. }
        | TraceEvent::RaftLeader { server, range, .. }
        | TraceEvent::RaftAppend { server, range, .. }
        | TraceEvent::RaftCommit { server, range, .. }
        | TraceEvent::RaftApply { server, range, .. } => Some((*server, *range)),
        _ => None,
    }
}

#[test]
fn a_node_under_the_raft_sweeps_arms_runs_every_range() {
    let report = correct(1);
    checked(&report).expect("the correct node passes seed 1");
    let mut leaders: BTreeMap<u64, usize> = BTreeMap::new();
    let mut applies: BTreeMap<u64, usize> = BTreeMap::new();
    for record in &report.records {
        match &record.event {
            ananke_env::TraceEvent::RaftLeader { range, .. } => {
                *leaders.entry(*range).or_default() += 1;
            }
            ananke_env::TraceEvent::RaftApply { range, .. } => {
                *applies.entry(*range).or_default() += 1;
            }
            _ => {}
        }
    }
    println!("node: seed 1 leaders by range {leaders:?}, applies by range {applies:?}");
    for range in ranges() {
        assert!(
            leaders.get(&range).copied().unwrap_or(0) > 0,
            "range {range} never elected a leader: {leaders:?}"
        );
        assert!(
            applies.get(&range).copied().unwrap_or(0) > 0,
            "range {range} applied nothing: {applies:?}"
        );
    }
}

/// What the correct node's sweep saw, and what it must have seen.
///
/// `sim/tests/raft.rs` has had a `Coverage` since Phase 2 for a reason this slice
/// then proved again: a sweep that passes may not have injected anything.
/// `SendBeforePersist` was caught on 0 of 20 seeds here not because the node was
/// right but because nothing on the node read the variant. The counters below are
/// the same idea one level out — not "was the bug caught" but "did the arm fire at
/// all" — and two of them exist because *drawn* is not *reached*: `StaleSender` and
/// `FigureEight` each spend a budget waiting for a shape that may not come, and the
/// Figure 8 driver's burst is the one whose silence would be invisible. The review of
/// this slice aimed the burst at the wrong range entirely; `CountOlderTermForCommit`
/// fell from 14/20 to 11/20 and every test stayed green.
///
/// It carries the node's arms, which are `sim/raft.rs`'s less the four
/// `Schedule::draw_on_the_node` removes.
// PROPOSED(D-082): the node's sweep has a coverage of its own.
#[derive(Default)]
struct Coverage {
    seeds: u64,
    uniform_seeds: u64,
    partitions: usize,
    one_way_blocks: usize,
    crashes: usize,
    isolate_leader_faults: usize,
    leader_crashes: usize,
    stale_sender_faults: usize,
    figure_eight_faults: usize,
    burst_puts: usize,
    drift_exceeded_seeds: u64,
    lease_reads: usize,
    read_index_reads: usize,
    lease_revokes: usize,
    quorum_losses: usize,
    duplicates: usize,
    drops: usize,
    leaders: usize,
    terms_above_one: u64,
    truncations: usize,
    commits: usize,
    applies: usize,
    inbox_drops: BTreeMap<(String, u64), usize>,
    /// The snapshot path, counted so the *reach* is a number and not a hope, and the
    /// one path this node still has not got, counted so the absence is one too. Both
    /// were absences until PROPOSED D-086 lowered this cluster's `snapshot_threshold`
    /// to the one-group sweep's and put the stream variants under these arms.
    snapshot_actions: usize,
    /// The fewest any one seed asked for, beside the tier's total: a mean over the
    /// tier is what the floor is taken on, and this says how thin the thinnest seed
    /// was (PROPOSED D-086).
    least_actions: Option<usize>,
    /// Seeds on which the correct node re-took a range at an index it had already
    /// taken that range at — legitimate after an install — and, of those, the seeds
    /// on which it wrote the re-take into the **same version directory**, which is
    /// what the take counter exists to prevent and `SharedSnapshotDir` turns off
    /// (PROPOSED D-086).
    took_an_index_twice: usize,
    retook_into_one_directory: usize,
    /// Store refusals over the tier, and each one's seed, server and reason. Counted
    /// and printed, not asserted absent: the whole-node re-seed is in the tree (D-077)
    /// and a crash reaches it here about once in ten thousand seeds; what D-077
    /// promises of each is asserted per seed by `whole_node_reseed` (PROPOSED D-086).
    refusals: usize,
    refused: Vec<(u64, u64, String)>,
    /// The most registered reads any one replica held at once over the tier, with its
    /// seed, server and range: the number `READS_OUTSTANDING` is held to, read from
    /// `RaftReadsOutstanding` so the tier has a figure and not a failure string
    /// (PROPOSED D-076, D-086).
    reads_outstanding_worst: Option<(u64, u64, u64, u64)>,
    highest_index: u64,
    puts: u64,
    gets: u64,
    deletes: u64,
    cas: u64,
    completed: u64,
    abandoned: u64,
    redirected: u64,
    /// Tries answered `RangeMismatch`, and where the servers saw them (SHARD.md §3):
    /// at receipt on every seed, since every other client starts stale; at a read's
    /// serving and at apply never on the correct node before the split, asserted
    /// absent with that reason (D-097).
    mismatched: u64,
    mismatches_at: BTreeMap<MismatchAt, usize>,
    client_mismatches: usize,
    /// What nodes with no replica of a range answered clients, a count of its own
    /// beside `mismatches_at`'s replicas' refusals, and what the clients made of them:
    /// the refusals they met, the operations that still returned, the sends to a
    /// refuser later in the same operation, the replies they did not count because
    /// another server or range sent them, and the writes held to a wait for their
    /// outcome: those whose wait lasted to the deadline, and those an outcome ended
    /// (SHARD.md §3; D-195). Printed at every tier.
    unheld_answers: raft::UnheldAnswers,
    unheld_refused: u64,
    completed_after_unheld: u64,
    resent_to_refuser: u64,
    unattributed: u64,
    waited_out: u64,
    returned_waiting: u64,
    /// The meta range in use (SHARD.md §1; D-098): lookups served by the
    /// root and the meta range, the clients' lookup rounds, and the meta applies after
    /// the bootstrap — every leader elected sends its descriptor — of which none wins
    /// anything on this tree, since nothing raises a generation before the split,
    /// asserted absent with that reason.
    lookups_served: usize,
    client_lookups: u64,
    meta_applies: usize,
    meta_took: usize,
    /// Range 0's grants of blocks of range ids (SHARD.md §5, Q17; D-099), by
    /// the first apply of each index, and the fewest on any one seed: every node asks
    /// once at its start and again at every restart, and nothing on this tree takes
    /// an id.
    ids_granted: usize,
    ids_granted_fewest: Option<usize>,
    /// Seeds on which a live install's hold outlasted a replica's timer bound and
    /// D-091's fourth arm answered for it (`timer_gaps_held_by_a_live_install`), and
    /// the first such seed: what the hold's pin is moved to when a schedule move
    /// takes the pinned seed off the hold (D-099, after seed 368).
    live_install_holds: usize,
    live_install_holds_first: Option<u64>,
    /// Replicas the timer check asked no election of, since they may hold none: those that
    /// know that their own configuration in force leaves them out, and those their node
    /// removed (D-174, D-213). This scenario moves no range, so it has none of either.
    timer_skipped_non_voters: usize,
    timer_skipped_removed: usize,
    /// The split arm (SHARD.md §5; D-100): splits the admins asked, answered
    /// done, refused by reason and unanswered; and, read off the trace, splits that
    /// took effect, right halves' replicas created, terms a right half led in and
    /// writes applied through a right half.
    splits: raft::SplitStats,
    split_coverage: raft::SplitCoverage,
    live_half_install_seeds: usize,
    leaders_by_range: BTreeMap<u64, usize>,
    applies_by_range: BTreeMap<u64, usize>,
    multi_range_frames: usize,
    arms_hit: usize,
    arms_fired: usize,
    /// The range each stream arm **aimed** at, counted per range, and how many install
    /// arms reached the final chunk there (PROPOSED D-089).
    ///
    /// The two stream arms draw their victim from one stream and their range from
    /// another, so until this slice an arm reached its situation only where the two
    /// coincided — on 0 of 100 seeds for the install crash. The aim is resolved
    /// against the trace now, at the moment the victim has been cut off and healed,
    /// and lands on a range that victim is behind the leader's compacted prefix of.
    /// These three say what the aim did: which ranges it chose, and how often the
    /// choice carried the arm to the moment it is about.
    install_aims_by_range: BTreeMap<u64, usize>,
    stream_aims_by_range: BTreeMap<u64, usize>,
    installs_fired: usize,
    /// Of all the stream arms' aims, how many kept the range the schedule drew — the
    /// aim does, wherever the victim is behind that range's compacted prefix — and how
    /// many there were (PROPOSED D-089).
    aims_kept_the_draw: usize,
    aims: usize,
    lags_by_range: BTreeMap<u64, Vec<Duration>>,
    holds: Vec<Duration>,
    holds_dropped_for_a_crash: usize,
    records: usize,
    per_range_per_second: f64,
    busiest_range_per_second: f64,
    /// The largest in-memory log any follower replica held, and the distribution in
    /// multiples of the one-group scenario's `snapshot_threshold`: printed, never
    /// asserted, because this node has no follower compaction to bound it.
    largest_follower_log: u64,
    follower_log_multiples: BTreeMap<u64, u64>,
    /// The restatements check 7 reads (SHARD.md §8; D-107): the nodes'
    /// `RangesRestated`, and the descriptors stated at an applied index an apply did
    /// not reach — restated at a start, or changed by an install — which check 7
    /// holds to its map.
    restatements: usize,
    descriptors_stated: usize,
    /// The snapshots a restart restated as the replica's own take, and on how many seeds
    /// (PROPOSED D-118): a restatement says what the record says, and until that entry
    /// the node said an install for all of them.
    takes_restated: usize,
    takes_restated_seeds: u64,
    /// Check 8's right-half clause over the correct node under the owner's reading R,
    /// asserted beside the checker's verdict (PROPOSED D-141): the seeds on which it
    /// tripped, with the violation, which the sweep's verdict fails.
    right_half_not_restated: Vec<(u64, String)>,
    /// The live ranges that no client asked for a write in time after the last heal, judged
    /// from their first write and not from the heal (`raft::Report::first_writes_asked_late`):
    /// the seed, the range and the time from the heal.
    // D-235
    first_writes_asked_late: Vec<(u64, u64, Duration)>,
    /// How much longer each run went on that did, for a range that only a server with a slow
    /// clock can win (`raft::Report::went_on`), by its seed.
    // D-268
    went_on: BTreeMap<u64, Duration>,
    /// The restatements past a split the clause excused, by a voter that had not applied
    /// it and whose P an install had put there since its last refusal, or that had applied it
    /// beside a part of the right half (D-214) (`Excused`), and the seeds on which one was;
    /// then those of them that held no right half at the restatement — the shape D-107 found
    /// the clause tripping on, where reading R passes what §8's reading fails — and their
    /// seeds (PROPOSED D-141, review F2).
    right_half_excused: usize,
    right_half_excused_seeds: Vec<u64>,
    right_half_excused_unheld: usize,
    right_half_excused_unheld_seeds: Vec<u64>,
    /// The installs check 8's fold read off a restatement, a crash having cut the switch
    /// before its read-back, and on how many seeds (PROPOSED D-141, review F5).
    crash_cut_installs: usize,
    crash_cut_install_seeds: usize,
    /// The splits a node applied while it held their right half already, or a part of it, and
    /// on how many seeds (D-214).
    splits_beside_right: usize,
    splits_beside_right_seeds: usize,
    /// The installed voters' waits (PROPOSED D-141), measured and not asserted: ended by
    /// their node's creation of the right half, how long each took; ended by a restatement
    /// holding it, how long each took (round 3); ended by a refusal; still open at the
    /// run's end, how long each had waited; on how many seeds one opened; and the seeds on
    /// which one was late against the candidate bound `raft::RIGHT_HALF_ARRIVAL`, with the
    /// first late voter's words.
    installed_waits: Vec<Duration>,
    installed_restated: Vec<Duration>,
    installed_refused: usize,
    installed_open: Vec<Duration>,
    installed_seeds: usize,
    installed_late: Vec<(u64, String)>,
    /// What the placeholders did over the tier (SHARD.md §5, Q22), summed, and on how
    /// many seeds a placeholder was made, was installed into, and had an install refused
    /// for overlapping a replica (D-109).
    placeholders: raft::PlaceholderCoverage,
    placeholder_seeds: usize,
    placeholder_install_seeds: usize,
    overlap_refusal_seeds: usize,
    /// The ranges that nodes left and came back to (D-211).
    returns: collection::Returns,
    /// The jobs and the installs of a range that waited for each other (D-220).
    waits: SwitchWaits,
}

/// Everything but the two sample vectors, which are summarised.
///
/// `lags_by_range` holds one duration per apply: 133 464 of them at a hundred seeds
/// and **1 327 475 at a thousand**, and `holds` tens of thousands beside it. Deriving
/// `Debug` and printing the struct put all of them in the sweep's output and so into
/// every nightly log — some three hundred kilobytes of durations that no reader was
/// ever going to read. The summary is what the coverage is for: how many samples, and
/// what they came to.
// PROPOSED(D-082): the coverage prints its samples' shape, not its samples.
impl std::fmt::Debug for Coverage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let lag_samples: usize = self.lags_by_range.values().map(Vec::len).sum();
        let (median_lag, per_range) = medians(&self.lags_by_range);
        let mut holds = self.holds.clone();
        holds.sort_unstable();
        let mut installed_open = self.installed_open.clone();
        installed_open.sort_unstable();
        f.debug_struct("Coverage")
            .field("seeds", &self.seeds)
            .field("uniform_seeds", &self.uniform_seeds)
            .field("partitions", &self.partitions)
            .field("one_way_blocks", &self.one_way_blocks)
            .field("crashes", &self.crashes)
            .field("isolate_leader_faults", &self.isolate_leader_faults)
            .field("leader_crashes", &self.leader_crashes)
            .field("stale_sender_faults", &self.stale_sender_faults)
            .field("figure_eight_faults", &self.figure_eight_faults)
            .field("burst_puts", &self.burst_puts)
            .field("drift_exceeded_seeds", &self.drift_exceeded_seeds)
            .field("lease_reads", &self.lease_reads)
            .field("read_index_reads", &self.read_index_reads)
            .field("lease_revokes", &self.lease_revokes)
            .field("quorum_losses", &self.quorum_losses)
            .field("duplicates", &self.duplicates)
            .field("drops", &self.drops)
            .field("leaders", &self.leaders)
            .field("terms_above_one", &self.terms_above_one)
            .field("truncations", &self.truncations)
            .field("commits", &self.commits)
            .field("applies", &self.applies)
            .field("inbox_drops", &self.inbox_drops)
            .field("snapshot_actions", &self.snapshot_actions)
            .field("least_actions", &self.least_actions)
            .field("took_an_index_twice", &self.took_an_index_twice)
            .field("retook_into_one_directory", &self.retook_into_one_directory)
            .field("refusals", &self.refusals)
            .field("refused", &self.refused)
            .field("reads_outstanding_worst", &self.reads_outstanding_worst)
            .field("highest_index", &self.highest_index)
            .field("puts", &self.puts)
            .field("gets", &self.gets)
            .field("deletes", &self.deletes)
            .field("cas", &self.cas)
            .field("completed", &self.completed)
            .field("abandoned", &self.abandoned)
            .field("redirected", &self.redirected)
            .field("mismatched", &self.mismatched)
            .field("mismatches_at", &self.mismatches_at)
            .field("client_mismatches", &self.client_mismatches)
            .field("unheld_answers", &self.unheld_answers)
            .field("unheld_refused", &self.unheld_refused)
            .field("completed_after_unheld", &self.completed_after_unheld)
            .field("resent_to_refuser", &self.resent_to_refuser)
            .field("unattributed", &self.unattributed)
            .field("waited_out", &self.waited_out)
            .field("returned_waiting", &self.returned_waiting)
            .field("lookups_served", &self.lookups_served)
            .field("client_lookups", &self.client_lookups)
            .field("meta_applies", &self.meta_applies)
            .field("meta_took", &self.meta_took)
            .field("ids_granted", &self.ids_granted)
            .field("ids_granted_fewest", &self.ids_granted_fewest)
            .field("live_install_holds", &self.live_install_holds)
            .field("live_install_holds_first", &self.live_install_holds_first)
            .field("timer_skipped_non_voters", &self.timer_skipped_non_voters)
            .field("timer_skipped_removed", &self.timer_skipped_removed)
            .field("splits", &self.splits)
            .field("split_coverage", &self.split_coverage)
            .field("live_half_install_seeds", &self.live_half_install_seeds)
            .field("leaders_by_range", &self.leaders_by_range)
            .field("applies_by_range", &self.applies_by_range)
            .field("multi_range_frames", &self.multi_range_frames)
            .field("arms_hit", &self.arms_hit)
            .field("arms_fired", &self.arms_fired)
            .field("install_aims_by_range", &self.install_aims_by_range)
            .field("stream_aims_by_range", &self.stream_aims_by_range)
            .field("installs_fired", &self.installs_fired)
            .field("aims_kept_the_draw", &self.aims_kept_the_draw)
            .field("aims", &self.aims)
            .field("apply_lag_samples", &lag_samples)
            .field("apply_lag_median", &median_lag)
            .field("apply_lag_median_per_range", &per_range)
            .field("holds", &holds.len())
            .field("hold_median", &median_of(&holds))
            .field("hold_max", &holds.last())
            .field("holds_dropped_for_a_crash", &self.holds_dropped_for_a_crash)
            .field("records", &self.records)
            .field("per_range_per_second", &self.per_range_per_second)
            .field("busiest_range_per_second", &self.busiest_range_per_second)
            .field("largest_follower_log", &self.largest_follower_log)
            .field("follower_log_multiples", &self.follower_log_multiples)
            .field("restatements", &self.restatements)
            .field("descriptors_stated", &self.descriptors_stated)
            .field("takes_restated", &self.takes_restated)
            .field("takes_restated_seeds", &self.takes_restated_seeds)
            .field("first_writes_asked_late", &self.first_writes_asked_late)
            .field("went_on", &self.went_on)
            .field("right_half_not_restated", &self.right_half_not_restated)
            .field("right_half_excused", &self.right_half_excused)
            .field("right_half_excused_seeds", &self.right_half_excused_seeds)
            .field("right_half_excused_unheld", &self.right_half_excused_unheld)
            .field(
                "right_half_excused_unheld_seeds",
                &self.right_half_excused_unheld_seeds,
            )
            .field("crash_cut_installs", &self.crash_cut_installs)
            .field("crash_cut_install_seeds", &self.crash_cut_install_seeds)
            .field("splits_beside_right", &self.splits_beside_right)
            .field("splits_beside_right_seeds", &self.splits_beside_right_seeds)
            .field("installed_waits", &self.installed_waits.len())
            .field("installed_wait_max", &self.installed_waits.iter().max())
            .field("installed_restated", &self.installed_restated.len())
            .field("installed_refused", &self.installed_refused)
            .field("installed_open", &installed_open)
            .field("installed_seeds", &self.installed_seeds)
            .field("installed_late", &self.installed_late.len())
            .field("placeholders_made", &self.placeholders.made)
            .field("placeholders_by_split", &self.placeholders.by_split)
            .field("placeholders_installed", &self.placeholders.installed)
            .field("placeholders_forgotten", &self.placeholders.forgotten)
            .field("placeholders_open_at_end", &self.placeholders.open_at_end)
            .field(
                "placeholder_refused_for_overlap",
                &self.placeholders.refused_for_overlap,
            )
            .field(
                "installed_voters_waited",
                &self.placeholders.installed_voters_waited.len(),
            )
            .field(
                "installed_voters_never",
                &self.placeholders.installed_voters_never,
            )
            .field("placeholder_seeds", &self.placeholder_seeds)
            .field("placeholder_install_seeds", &self.placeholder_install_seeds)
            .field("overlap_refusal_seeds", &self.overlap_refusal_seeds)
            .field("returns", &self.returns)
            .field("waits", &self.waits)
            .finish()
    }
}

impl Coverage {
    /// On a tie between seeds, keep the first seed in the serial sweep.
    fn record_read_peak(&mut self, seed: u64, peak: Option<(u64, u64, u64)>) {
        if let Some((server, range, outstanding)) = peak
            && self
                .reads_outstanding_worst
                .is_none_or(|(previous_seed, _, _, worst)| {
                    outstanding > worst || (outstanding == worst && seed < previous_seed)
                })
        {
            self.reads_outstanding_worst = Some((seed, server, range, outstanding));
        }
    }

    fn add(&mut self, report: &raft::Report) {
        use ananke_env::{ClientOp, DropReason, TraceEvent};
        self.seeds += 1;
        // D-107: the restatements, and the descriptors check 7 holds to its
        // map as statements.
        let checker = invariants::folded(&report.records);
        self.restatements += report.count(|e| matches!(e, TraceEvent::RangesRestated { .. }));
        self.descriptors_stated += checker.descriptors().statements();
        // PROPOSED(D-118): the restatement restates each record's `taken`.
        let takes_restated = report.takes_restated();
        self.takes_restated += takes_restated;
        self.takes_restated_seeds += u64::from(takes_restated > 0);
        // D-268
        if !report.went_on.is_zero() {
            self.went_on.insert(report.seed, report.went_on);
        }
        // D-235
        let late = report.first_writes_asked_late();
        self.first_writes_asked_late.extend(
            late.into_iter()
                .map(|(range, took)| (report.seed, range, took)),
        );
        self.first_writes_asked_late.sort_unstable();
        // D-107: check 8's right-half clause, folded over the correct node.
        // PROPOSED(D-141): under reading R, asserted by the sweep's verdict
        // (`raft::Report::right_half_held`); printed here with what it excused, and the
        // installed voters' waits, measured against the candidate bound and not asserted.
        if let Err(violation) = checker.verdict_of(Fold::RightHalf) {
            self.right_half_not_restated.push((report.seed, violation));
            self.right_half_not_restated.sort();
        }
        let owners = checker.owners();
        let unheld = owners.excused().iter().filter(|e| !e.held).count();
        self.right_half_excused += owners.excused().len();
        self.right_half_excused_unheld += unheld;
        if !owners.excused().is_empty() {
            self.right_half_excused_seeds.push(report.seed);
            self.right_half_excused_seeds.sort_unstable();
        }
        if unheld > 0 {
            self.right_half_excused_unheld_seeds.push(report.seed);
            self.right_half_excused_unheld_seeds.sort_unstable();
        }
        self.crash_cut_installs += owners.crash_cut_installs();
        self.crash_cut_install_seeds += usize::from(owners.crash_cut_installs() > 0);
        // D-214
        let beside = owners.splits_beside_their_right_half();
        self.splits_beside_right += beside;
        self.splits_beside_right_seeds += usize::from(beside > 0);
        self.installed_seeds += usize::from(!owners.installed_voters().is_empty());
        if let Some(late) = raft::right_half_late(
            owners.installed_voters(),
            report.ended,
            raft::RIGHT_HALF_ARRIVAL,
        ) {
            self.installed_late.push((report.seed, late));
            self.installed_late.sort();
        }
        for voter in owners.installed_voters() {
            match voter.ended {
                Some((at, invariants::WaitEnded::Created)) => {
                    self.installed_waits.push(at.duration_since(voter.since));
                }
                Some((at, invariants::WaitEnded::Restated)) => {
                    self.installed_restated.push(at.duration_since(voter.since));
                }
                Some((_, invariants::WaitEnded::Refused)) => self.installed_refused += 1,
                None => self
                    .installed_open
                    .push(report.ended.duration_since(voter.since)),
            }
        }
        // D-109: the placeholders.
        let placeholders = raft::placeholders_of(&report.records);
        self.placeholder_seeds += usize::from(placeholders.made > 0);
        self.placeholder_install_seeds += usize::from(placeholders.installed > 0);
        self.overlap_refusal_seeds += usize::from(placeholders.refused_for_overlap > 0);
        self.placeholders.made += placeholders.made;
        self.placeholders.by_split += placeholders.by_split;
        self.placeholders.installed += placeholders.installed;
        self.placeholders.forgotten += placeholders.forgotten;
        self.placeholders.open_at_end += placeholders.open_at_end;
        self.placeholders.refused_for_overlap += placeholders.refused_for_overlap;
        self.placeholders
            .installed_voters_waited
            .extend(placeholders.installed_voters_waited);
        self.placeholders.installed_voters_never += placeholders.installed_voters_never;
        self.placeholders.answered_for_a_replica += placeholders.answered_for_a_replica;
        self.returns.add(collection::Returns::of(&report.records));
        self.waits.add(SwitchWaits::of(&report.records));
        self.uniform_seeds += u64::from(report.uniform());
        self.partitions += report.count(|e| matches!(e, TraceEvent::PartitionStarted { .. }));
        self.crashes += report.count(|e| matches!(e, TraceEvent::NodeCrashed { .. }));
        for fault in &report.schedule.faults {
            match fault {
                raft::Fault::OneWay { .. } => self.one_way_blocks += 1,
                raft::Fault::IsolateLeader { .. } => self.isolate_leader_faults += 1,
                raft::Fault::CrashLeader { .. } => self.leader_crashes += 1,
                raft::Fault::StaleSender { .. } => self.stale_sender_faults += 1,
                raft::Fault::FigureEight { .. } => self.figure_eight_faults += 1,
                _ => {}
            }
        }
        self.burst_puts += report.burst_puts();
        self.drift_exceeded_seeds += u64::from(report.drift_exceeded());
        self.lease_reads += report.lease_reads();
        self.read_index_reads += report.read_index_reads();
        self.lease_revokes += report.lease_revokes();
        self.quorum_losses += report.quorum_losses();
        self.duplicates +=
            report.count(|e| matches!(e, TraceEvent::MessageDelivered { dup: true, .. }));
        self.drops += report.count(|e| {
            matches!(
                e,
                TraceEvent::MessageDropped {
                    reason: DropReason::Injected,
                    ..
                }
            )
        });
        self.leaders += report.count(|e| matches!(e, TraceEvent::RaftLeader { .. }));
        self.terms_above_one += u64::from(
            report.has(|e| matches!(e, TraceEvent::RaftLeader { term, .. } if *term > 1)),
        );
        self.truncations += report.count(|e| matches!(e, TraceEvent::RaftTruncate { .. }));
        self.commits += report.count(|e| matches!(e, TraceEvent::RaftCommit { .. }));
        self.applies += report.count(|e| matches!(e, TraceEvent::RaftApply { .. }));
        for ((kind, range), count) in report.inbox_drops() {
            *self
                .inbox_drops
                .entry((kind.to_owned(), range))
                .or_default() += count;
        }
        let actions = report.snapshot_actions();
        self.snapshot_actions += actions;
        // PROPOSED(D-086): the asks per seed, and the take counter's property.
        self.least_actions = Some(
            self.least_actions
                .map_or(actions, |least| least.min(actions)),
        );
        self.took_an_index_twice += usize::from(took_an_index_twice_on_the_node(report));
        self.retook_into_one_directory += usize::from(retook_into_one_directory(report));
        self.refusals += report.refused.len();
        if !report.refused.is_empty() {
            for (server, reason) in &report.refused {
                self.refused.push((report.seed, *server, reason.clone()));
            }
            // Both diagnostics print this list. Keep the report's order within a seed.
            self.refused.sort_by_key(|&(seed, _, _)| seed);
        }
        self.record_read_peak(report.seed, report.reads_outstanding_worst());
        self.highest_index = self.highest_index.max(report.highest_index());
        for record in &report.records {
            match &record.event {
                TraceEvent::ClientInvoke { op, .. } => match op {
                    ClientOp::Put { .. } => self.puts += 1,
                    ClientOp::Get { .. } => self.gets += 1,
                    ClientOp::Delete { .. } => self.deletes += 1,
                    ClientOp::Cas { .. } => self.cas += 1,
                },
                TraceEvent::RaftLeader { range, .. } => {
                    *self.leaders_by_range.entry(*range).or_default() += 1;
                }
                TraceEvent::RaftApply { range, .. } => {
                    *self.applies_by_range.entry(*range).or_default() += 1;
                }
                _ => {}
            }
        }
        self.completed += report.clients.completed;
        self.abandoned += report.clients.abandoned;
        self.redirected += report.clients.redirected;
        self.mismatched += report.clients.mismatched;
        for (at, count) in report.mismatches_sent() {
            *self.mismatches_at.entry(at).or_default() += count;
        }
        self.client_mismatches += report.count(|e| matches!(e, TraceEvent::ClientMismatch { .. }));
        self.unheld_answers
            .add(raft::unheld_answers_of(&report.records));
        self.unheld_refused += report.clients.unheld_refused;
        self.completed_after_unheld += report.clients.completed_after_unheld;
        self.resent_to_refuser += report.clients.resent_to_refuser;
        self.unattributed += report.clients.unattributed;
        self.waited_out += report.clients.waited_out;
        self.returned_waiting += report.clients.returned_waiting;
        self.lookups_served += raft::lookups_served_of(&report.records);
        self.client_lookups += report.clients.lookups;
        let (applies, took) = raft::meta_applies_of(&report.records);
        self.meta_applies += applies;
        self.meta_took += took;
        let (granted, _) = raft::ids_leased_of(&report.records);
        self.ids_granted += granted;
        self.ids_granted_fewest = Some(self.ids_granted_fewest.map_or(granted, |f| f.min(granted)));
        self.splits.asked += report.splits.asked;
        self.splits.done += report.splits.done;
        self.splits.unanswered += report.splits.unanswered;
        self.splits.from_restarted += report.splits.from_restarted;
        self.splits.from_restarted_done += report.splits.from_restarted_done;
        for (reason, count) in &report.splits.refused {
            *self.splits.refused.entry(reason).or_default() += count;
        }
        let split = raft::splits_of(&report.records);
        self.split_coverage.applied += split.applied;
        self.split_coverage.right_replicas += split.right_replicas;
        self.split_coverage.right_leaders += split.right_leaders;
        self.split_coverage.right_writes += split.right_writes;
        self.split_coverage.right_reopened += split.right_reopened;
        self.split_coverage.halves_installed += split.halves_installed;
        self.split_coverage.live_half_installs += split.live_half_installs;
        self.live_half_install_seeds += usize::from(split.live_half_installs > 0);
        self.split_coverage.refused_at_apply += split.refused_at_apply;
        if !report.timer_gaps_held_by_a_live_install().is_empty() {
            self.live_install_holds += 1;
            // The lowest seed, not the first folded: the sweep folds its seeds in
            // the order they finish, which two premerges of one tree need not share
            // (D-099's premerge named seed 979 and this tree's two named 979 and 633
            // of the same three; D-100).
            self.live_install_holds_first = Some(
                self.live_install_holds_first
                    .map_or(report.seed, |first| first.min(report.seed)),
            );
        }
        let skips = report.timer_skips();
        self.timer_skipped_non_voters += skips.non_voters.len();
        self.timer_skipped_removed += skips.removed.len();
        self.multi_range_frames += report.frames_of_several_ranges();
        let (hit, fired) = report.arms_hit_their_ranges();
        self.arms_hit += hit;
        self.arms_fired += fired;
        // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
        for (drawn, aimed) in &report.install_aims {
            *self.install_aims_by_range.entry(*aimed).or_default() += 1;
            self.aims_kept_the_draw += usize::from(drawn == aimed);
            self.aims += 1;
        }
        for (drawn, aimed) in &report.stream_aims {
            *self.stream_aims_by_range.entry(*aimed).or_default() += 1;
            self.aims_kept_the_draw += usize::from(drawn == aimed);
            self.aims += 1;
        }
        self.installs_fired += report.aimed_installs;
        for (range, lags) in report.apply_lags() {
            self.lags_by_range.entry(range).or_default().extend(lags);
        }
        let (holds, dropped) = report.cross_range_apply_holds_counted();
        self.holds.extend(holds);
        self.holds_dropped_for_a_crash += dropped;
        self.records += report.records.len();
        self.per_range_per_second = self
            .per_range_per_second
            .max(report.records_per_second_per_range());
        self.busiest_range_per_second = self
            .busiest_range_per_second
            .max(report.busiest_range_records_per_second());
        let (longest, _) = report.largest_follower_log();
        self.largest_follower_log = self.largest_follower_log.max(longest);
        *self
            .follower_log_multiples
            .entry(longest / raft::SNAPSHOT_THRESHOLD)
            .or_default() += 1;
    }

    /// Adds the counts of another coverage. A sweep reads each run's trace into a coverage
    /// of its own, with [`Coverage::add`], and holds the one its workers share only for this
    /// (D-206).
    ///
    /// Whatever order the runs come in, the result is what `add` gives over the same runs one
    /// after another: a count is summed, a largest and a least are kept, and a list that names
    /// seeds stays in the order of the seeds. Every field is named here, without a `..`, so
    /// that a field which a later change adds and this function forgets does not compile.
    fn merge(&mut self, other: Self) {
        fn sum<K: Ord, C: Default + std::ops::AddAssign>(
            into: &mut BTreeMap<K, C>,
            from: BTreeMap<K, C>,
        ) {
            for (key, count) in from {
                *into.entry(key).or_default() += count;
            }
        }
        fn least<T: Ord>(one: Option<T>, other: Option<T>) -> Option<T> {
            one.into_iter().chain(other).min()
        }
        let Self {
            seeds,
            uniform_seeds,
            partitions,
            one_way_blocks,
            crashes,
            isolate_leader_faults,
            leader_crashes,
            stale_sender_faults,
            figure_eight_faults,
            burst_puts,
            drift_exceeded_seeds,
            lease_reads,
            read_index_reads,
            lease_revokes,
            quorum_losses,
            duplicates,
            drops,
            leaders,
            terms_above_one,
            truncations,
            commits,
            applies,
            inbox_drops,
            snapshot_actions,
            least_actions,
            took_an_index_twice,
            retook_into_one_directory,
            refusals,
            refused,
            reads_outstanding_worst,
            highest_index,
            puts,
            gets,
            deletes,
            cas,
            completed,
            abandoned,
            redirected,
            mismatched,
            mismatches_at,
            client_mismatches,
            unheld_answers,
            unheld_refused,
            completed_after_unheld,
            resent_to_refuser,
            unattributed,
            waited_out,
            returned_waiting,
            lookups_served,
            client_lookups,
            meta_applies,
            meta_took,
            ids_granted,
            ids_granted_fewest,
            live_install_holds,
            live_install_holds_first,
            timer_skipped_non_voters,
            timer_skipped_removed,
            splits,
            split_coverage,
            live_half_install_seeds,
            leaders_by_range,
            applies_by_range,
            multi_range_frames,
            arms_hit,
            arms_fired,
            install_aims_by_range,
            stream_aims_by_range,
            installs_fired,
            aims_kept_the_draw,
            aims,
            lags_by_range,
            holds,
            holds_dropped_for_a_crash,
            records,
            per_range_per_second,
            busiest_range_per_second,
            largest_follower_log,
            follower_log_multiples,
            restatements,
            descriptors_stated,
            takes_restated,
            takes_restated_seeds,
            first_writes_asked_late,
            went_on,
            right_half_not_restated,
            right_half_excused,
            right_half_excused_seeds,
            right_half_excused_unheld,
            right_half_excused_unheld_seeds,
            crash_cut_installs,
            crash_cut_install_seeds,
            splits_beside_right,
            splits_beside_right_seeds,
            installed_waits,
            installed_restated,
            installed_refused,
            installed_open,
            installed_seeds,
            installed_late,
            placeholders,
            placeholder_seeds,
            placeholder_install_seeds,
            overlap_refusal_seeds,
            returns,
            waits,
        } = other;
        self.seeds += seeds;
        self.uniform_seeds += uniform_seeds;
        self.partitions += partitions;
        self.one_way_blocks += one_way_blocks;
        self.crashes += crashes;
        self.isolate_leader_faults += isolate_leader_faults;
        self.leader_crashes += leader_crashes;
        self.stale_sender_faults += stale_sender_faults;
        self.figure_eight_faults += figure_eight_faults;
        self.burst_puts += burst_puts;
        self.drift_exceeded_seeds += drift_exceeded_seeds;
        self.lease_reads += lease_reads;
        self.read_index_reads += read_index_reads;
        self.lease_revokes += lease_revokes;
        self.quorum_losses += quorum_losses;
        self.duplicates += duplicates;
        self.drops += drops;
        self.leaders += leaders;
        self.terms_above_one += terms_above_one;
        self.truncations += truncations;
        self.commits += commits;
        self.applies += applies;
        sum(&mut self.inbox_drops, inbox_drops);
        self.snapshot_actions += snapshot_actions;
        self.least_actions = least(self.least_actions, least_actions);
        self.took_an_index_twice += took_an_index_twice;
        self.retook_into_one_directory += retook_into_one_directory;
        self.refusals += refusals;
        self.refused.extend(refused);
        self.refused.sort_by_key(|&(seed, _, _)| seed);
        if let Some((seed, server, range, outstanding)) = reads_outstanding_worst {
            self.record_read_peak(seed, Some((server, range, outstanding)));
        }
        self.highest_index = self.highest_index.max(highest_index);
        self.puts += puts;
        self.gets += gets;
        self.deletes += deletes;
        self.cas += cas;
        self.completed += completed;
        self.abandoned += abandoned;
        self.redirected += redirected;
        self.mismatched += mismatched;
        sum(&mut self.mismatches_at, mismatches_at);
        self.client_mismatches += client_mismatches;
        self.unheld_answers.add(unheld_answers);
        self.unheld_refused += unheld_refused;
        self.completed_after_unheld += completed_after_unheld;
        self.resent_to_refuser += resent_to_refuser;
        self.unattributed += unattributed;
        self.waited_out += waited_out;
        self.returned_waiting += returned_waiting;
        self.lookups_served += lookups_served;
        self.client_lookups += client_lookups;
        self.meta_applies += meta_applies;
        self.meta_took += meta_took;
        self.ids_granted += ids_granted;
        self.ids_granted_fewest = least(self.ids_granted_fewest, ids_granted_fewest);
        self.live_install_holds += live_install_holds;
        self.live_install_holds_first =
            least(self.live_install_holds_first, live_install_holds_first);
        self.timer_skipped_non_voters += timer_skipped_non_voters;
        self.timer_skipped_removed += timer_skipped_removed;
        let raft::SplitStats {
            asked,
            done,
            refused: splits_refused,
            unanswered,
            // What one run's last split left for its next fault: `add` counts neither.
            proposer: _,
            range: _,
            from_restarted,
            from_restarted_done,
        } = splits;
        self.splits.asked += asked;
        self.splits.done += done;
        sum(&mut self.splits.refused, splits_refused);
        self.splits.unanswered += unanswered;
        self.splits.from_restarted += from_restarted;
        self.splits.from_restarted_done += from_restarted_done;
        let raft::SplitCoverage {
            applied,
            right_replicas,
            right_leaders,
            right_writes,
            right_reopened,
            halves_installed,
            live_half_installs,
            refused_at_apply,
        } = split_coverage;
        self.split_coverage.applied += applied;
        self.split_coverage.right_replicas += right_replicas;
        self.split_coverage.right_leaders += right_leaders;
        self.split_coverage.right_writes += right_writes;
        self.split_coverage.right_reopened += right_reopened;
        self.split_coverage.halves_installed += halves_installed;
        self.split_coverage.live_half_installs += live_half_installs;
        self.split_coverage.refused_at_apply += refused_at_apply;
        self.live_half_install_seeds += live_half_install_seeds;
        sum(&mut self.leaders_by_range, leaders_by_range);
        sum(&mut self.applies_by_range, applies_by_range);
        self.multi_range_frames += multi_range_frames;
        self.arms_hit += arms_hit;
        self.arms_fired += arms_fired;
        sum(&mut self.install_aims_by_range, install_aims_by_range);
        sum(&mut self.stream_aims_by_range, stream_aims_by_range);
        self.installs_fired += installs_fired;
        self.aims_kept_the_draw += aims_kept_the_draw;
        self.aims += aims;
        for (range, lags) in lags_by_range {
            self.lags_by_range.entry(range).or_default().extend(lags);
        }
        self.holds.extend(holds);
        self.holds_dropped_for_a_crash += holds_dropped_for_a_crash;
        self.records += records;
        self.per_range_per_second = self.per_range_per_second.max(per_range_per_second);
        self.busiest_range_per_second = self.busiest_range_per_second.max(busiest_range_per_second);
        self.largest_follower_log = self.largest_follower_log.max(largest_follower_log);
        sum(&mut self.follower_log_multiples, follower_log_multiples);
        self.restatements += restatements;
        self.descriptors_stated += descriptors_stated;
        self.takes_restated += takes_restated;
        self.takes_restated_seeds += takes_restated_seeds;
        self.first_writes_asked_late.extend(first_writes_asked_late);
        self.went_on.extend(went_on);
        self.first_writes_asked_late.sort_unstable();
        self.right_half_not_restated.extend(right_half_not_restated);
        self.right_half_not_restated.sort();
        self.right_half_excused += right_half_excused;
        self.right_half_excused_seeds
            .extend(right_half_excused_seeds);
        self.right_half_excused_seeds.sort_unstable();
        self.right_half_excused_unheld += right_half_excused_unheld;
        self.right_half_excused_unheld_seeds
            .extend(right_half_excused_unheld_seeds);
        self.right_half_excused_unheld_seeds.sort_unstable();
        self.crash_cut_installs += crash_cut_installs;
        self.crash_cut_install_seeds += crash_cut_install_seeds;
        self.splits_beside_right += splits_beside_right;
        self.splits_beside_right_seeds += splits_beside_right_seeds;
        self.installed_waits.extend(installed_waits);
        self.installed_restated.extend(installed_restated);
        self.installed_refused += installed_refused;
        self.installed_open.extend(installed_open);
        self.installed_seeds += installed_seeds;
        self.installed_late.extend(installed_late);
        self.installed_late.sort();
        let raft::PlaceholderCoverage {
            made,
            by_split,
            installed,
            forgotten,
            open_at_end,
            refused_for_overlap,
            installed_voters_waited,
            installed_voters_never,
            answered_for_a_replica,
        } = placeholders;
        self.placeholders.made += made;
        self.placeholders.by_split += by_split;
        self.placeholders.installed += installed;
        self.placeholders.forgotten += forgotten;
        self.placeholders.open_at_end += open_at_end;
        self.placeholders.refused_for_overlap += refused_for_overlap;
        self.placeholders
            .installed_voters_waited
            .extend(installed_voters_waited);
        self.placeholders.installed_voters_never += installed_voters_never;
        self.placeholders.answered_for_a_replica += answered_for_a_replica;
        self.placeholder_seeds += placeholder_seeds;
        self.placeholder_install_seeds += placeholder_install_seeds;
        self.overlap_refusal_seeds += overlap_refusal_seeds;
        self.returns.add(returns);
        self.waits.add(waits);
    }

    /// Everything the sweep must have seen, at every tier.
    ///
    /// The floors were measured on the correct node at 100 seeds before they were
    /// written (D-061) and are recorded in the entry; each is set at about a quarter
    /// of its observation, which is what keeps a tier of twenty from failing a tree
    /// with nothing wrong while still failing a tree where an arm stopped firing.
    /// They are scaled by the tier, since every one of them is a per-seed rate.
    ///
    /// **`per_seed` clamps at one**, so a floor whose hundred-seed observation is in the
    /// single figures stops being a quarter of anything at the gate's twenty and becomes
    /// "at least one". The thirteen in the array are all far above that; the install
    /// arm's floor below is not, and is asserted from a hundred seeds for that reason.
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    fn assert_complete(&self) {
        let per_seed = |floor: f64| (floor * self.seeds as f64 / 100.0).max(1.0) as usize;
        let floors: [(&str, usize, usize); 13] = [
            ("partitions", self.partitions, per_seed(108.0)),
            ("crashes", self.crashes, per_seed(69.0)),
            ("one-way blocks", self.one_way_blocks, per_seed(12.0)),
            (
                "leader isolations",
                self.isolate_leader_faults,
                per_seed(14.0),
            ),
            ("leader crashes", self.leader_crashes, per_seed(14.0)),
            (
                "stale-sender arms",
                self.stale_sender_faults,
                per_seed(11.0),
            ),
            ("figure-8 arms", self.figure_eight_faults, per_seed(29.0)),
            ("burst puts", self.burst_puts, per_seed(4200.0)),
            ("truncations", self.truncations, per_seed(620.0)),
            ("quorum losses", self.quorum_losses, per_seed(280.0)),
            ("lease reads", self.lease_reads, per_seed(2000.0)),
            ("read-index reads", self.read_index_reads, per_seed(5400.0)),
            (
                "client redirects",
                self.redirected as usize,
                per_seed(1300.0),
            ),
        ];
        for (what, saw, floor) in floors {
            assert!(
                saw >= floor,
                "the sweep saw {saw} {what} over {} seeds, under the floor of {floor}: an arm \
                 that stops firing is a sweep that passes because it injected nothing",
                self.seeds
            );
        }
        // **Routing's three checks** (SHARD.md §3; D-097). Every other client
        // starts stale, so every seed has requests refused at receipt and merged back
        // into the right range: at least one a seed, and in practice one per stale
        // client per range it first touches. At a read's serving and at apply the
        // correct node refuses nothing on this tree: no split moves a descriptor
        // between a read's receipt and its serving or under a proposal in flight,
        // and no correct server proposes a key its own descriptor does not serve.
        // Both are asserted absent with that reason, so the day the split lands and
        // reaches them this says so and the absence becomes a reach.
        let at = |where_: MismatchAt| self.mismatches_at.get(&where_).copied().unwrap_or(0);
        assert!(
            at(MismatchAt::Receipt) >= self.seeds as usize,
            "the sweep saw {} mismatches at receipt over {} seeds, fewer than one a seed: \
             the clients that start stale are not being refused, or not being traced",
            at(MismatchAt::Receipt),
            self.seeds
        );
        // A split under a read in flight or a proposal in flight is what refuses at
        // serving and at apply (SHARD.md §3, §5; D-100): reached now that the
        // split arm lands one on most seeds, printed at every tier and asserted at
        // the tier its rate supports by the sharded sweep's directed shapes, which
        // aim a burst of right-half writes and gets at a split (D-061).
        println!(
            "node: the correct node refused {} keys at a read's serving and {} at apply \
             over {} seeds, under the split arm",
            at(MismatchAt::Read),
            at(MismatchAt::Apply),
            self.seeds
        );
        assert!(
            self.client_mismatches >= self.seeds as usize,
            "the clients traced {} mismatches over {} seeds: a client that is refused \
             traces what it was told",
            self.client_mismatches,
            self.seeds
        );
        // **The meta range in use** (SHARD.md §1; D-098). Every third client
        // starts knowing range 0 alone, so every seed has lookups through both system
        // ranges; every leader elected sends its descriptor to the meta range, so
        // every seed has meta applies after the bootstrap; and none of them wins
        // anything, since nothing raises a generation before the split — asserted
        // absent with that reason, so the day the split lands this says so.
        assert!(
            self.lookups_served >= 2 * self.seeds as usize,
            "the root and the meta range served {} lookups over {} seeds, fewer than two \
             a seed: the clients that start knowing range 0 alone are not looking up",
            self.lookups_served,
            self.seeds
        );
        assert!(
            self.meta_applies >= self.seeds as usize,
            "the meta range applied {} updates after the bootstrap over {} seeds, fewer \
             than one a seed: leaders taking office are not telling it",
            self.meta_applies,
            self.seeds
        );
        // A split raises both halves' generations, and the leader's update after it
        // is the first the meta range takes (SHARD.md §1, §5; D-100): every
        // split that took effect is a `took` on meta, and a run with no split has none.
        if self.split_coverage.applied > 0 {
            assert!(
                self.meta_took > 0,
                "{} splits took effect over {} seeds and the meta range took no update: \
                 the leader that split is not telling meta, or meta is not raising",
                self.split_coverage.applied,
                self.seeds
            );
        } else {
            assert_eq!(
                self.meta_took, 0,
                "a meta update won something on the correct node with no split applied, \
                 where nothing else raises a generation"
            );
        }
        // The split's coverage (SHARD.md §5; D-100), printed at every tier and
        // asserted where the sample supports it (D-061). Well above 5 % of seeds at the
        // gate's twenty, so asserted at every tier: a split took effect, its right half
        // was created and led and took writes, a restart reopened a right half from
        // its keys, and a live install switched onto a half after its split. A write
        // refused at apply on a parent after its split — proposed under the old span
        // and appended above the split's index — is the schedule's to give and was
        // 1 of 20 at the gate, so it is asserted from the thousand, where the sample
        // sees none about once in 10^22 at that rate; a shape the correct node must
        // reach follows the same rule as a variant's catch (D-061).
        println!(
            "node: splits over {} seeds: {:?}; {:?}; live installs on a split half on {} seeds",
            self.seeds, self.splits, self.split_coverage, self.live_half_install_seeds
        );
        let split = &self.split_coverage;
        assert!(
            split.applied > 0 && split.right_replicas > 0 && split.right_leaders > 0,
            "no split took effect, or no right half was created and led, over {} seeds: \
             {split:?}",
            self.seeds
        );
        assert!(
            split.right_writes > 0,
            "no write was applied through a right half over {} seeds: the clients never \
             found one",
            self.seeds
        );
        assert!(
            split.right_reopened > 0,
            "no restart reopened a right half from its keys over {} seeds (SHARD.md §5: a \
             crash after the batch restarts both replicas)",
            self.seeds
        );
        // D-190: 850 of 1,000 seeds reached a live install on a split half.
        assert!(
            split.live_half_installs > 0,
            "no live install switched onto a half after its split over {} seeds: {split:?}",
            self.seeds
        );
        if self.seeds >= 1000 {
            assert!(
                split.refused_at_apply > 0,
                "no write proposed under a parent's old span reached apply above the \
                 split's index over {} seeds, so §3's apply check refused nothing after a \
                 split",
                self.seeds
            );
        }
        // Range 0 granting blocks of ids (SHARD.md §5, Q17; D-099): every
        // node asks at its start, so every seed has grants; the floor is one a seed,
        // and the fewest on a seed is printed beside it.
        assert!(
            self.ids_granted_fewest.is_some_and(|fewest| fewest >= 1),
            "range 0 granted no block of ids on some seed (fewest {:?}, {} over {} seeds): \
             the nodes are not asking for a refill at their start",
            self.ids_granted_fewest,
            self.ids_granted,
            self.seeds
        );
        // **The install arm reaching the moment it aims at**, which was not a floor
        // before PROPOSED D-089 because it was not a number: the arm drew its victim and
        // its range apart and reached the final chunk of the range it drew on **0 of
        // 100** seeds. Aimed at a range its victim is behind the compacted prefix of,
        // the correct node's arm reaches it on **9 of 100** and **131 of 1 000**. An aim
        // that stops working — a scan that reads the wrong range's prefix, a fallback
        // that swallows every candidate, a range resolved before the lag exists — shows
        // up here as an arm that stopped firing, which is the one failure a sweep cannot
        // otherwise report.
        //
        // **It is asserted from a hundred seeds and not at the gate's twenty**, which is
        // where the review of this slice found it. The floor above is a per-seed rate
        // clamped at one, so at twenty it reads "at least one" against an observation of
        // two — not the quarter of the observation the twelve above it sit at. Twenty
        // seeds draw about **8** install arms and each reaches its final chunk about a
        // **quarter** of the time (131 of 517 at a thousand), so all eight missing is
        // 0.75^8, about **one run in ten**: a worse bound than the one run in twenty
        // this file refuses for `aimed_installs > 0`, and a bound the correct tree trips
        // is one to fix and never one to widen (D-030, D-039). At a hundred seeds the
        // observation is 9 against a floor of 2 and the same arithmetic gives about one
        // run in a hundred thousand. The count is printed at every tier, and both
        // mutations this floor catches fail it at a hundred as well as at twenty.
        // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
        if self.seeds >= 100 {
            let floor = per_seed(2.0);
            assert!(
                self.installs_fired >= floor,
                "the sweep saw {} install arms that reached their range's final chunk over {} \
                 seeds, under the floor of {floor}: an arm that stops firing is a sweep that \
                 passes because it injected nothing",
                self.installs_fired,
                self.seeds
            );
        }
        // **The aim is a per-range one and not a constant** (PROPOSED D-089). The two
        // stream arms resolve their range against the trace now, and an aim that
        // answered one range every time would fire as often as this one, pass every
        // check above, and leave three of the node's four ranges' installs never
        // crashed at and never re-taken under — a fault model narrower than it reads.
        // **A single-range world cannot be wrong about this**: with one range every
        // aim is that range and this assertion is about nothing, which is why it is
        // here and not in `sim/tests/raft.rs`. Measured on the correct node: the
        // install arm's aims land on all four ranges at the gate's twenty
        // (`{2: 3, 3: 2, 4: 1, 5: 2}`) and at a hundred
        // (`{2: 11, 3: 15, 4: 11, 5: 12}`), the re-take arm's on three at twenty and
        // four at a hundred. The sweep runs seeds `0..tier`, so a larger tier holds
        // the gate's seeds and these only grow: the assertion is two, not four.
        for (what, aims) in [
            ("install", &self.install_aims_by_range),
            ("re-take", &self.stream_aims_by_range),
        ] {
            assert!(
                aims.len() > 1,
                "the {what} arm aimed at {} range(s) over {} seeds ({aims:?}): an aim that \
                 answers one range leaves the node's others' streams unreached, which every \
                 check of a single-range world would pass",
                aims.len(),
                self.seeds
            );
        }
        // Every client operation kind, and both outcomes: a history with no
        // abandoned operation is a history the checker never had to leave pending.
        for (what, saw) in [
            ("puts", self.puts),
            ("gets", self.gets),
            ("deletes", self.deletes),
            ("compare-and-swaps", self.cas),
            ("completed operations", self.completed),
            ("abandoned operations", self.abandoned),
        ] {
            assert!(saw > 0, "the sweep invoked no {what}");
        }
        assert!(
            self.duplicates > 0 && self.drops > 0,
            "the network delivered no duplicate or dropped nothing: {self:?}"
        );
        // **The clock guard's path, restored by the merge with
        // `phase-3-stage-b-wiring`.** These two were asserted before that branch turned
        // this sweep's tuples into `Coverage`; the refactor kept both counters as
        // printed fields and stopped asserting them, which is the shape this project
        // treats as a loss — `LeaseTrustsTheClock` is asserted on this cluster from the
        // thousand-seed tier, and it asserts nothing on a run where the bound was never
        // exceeded and the guard never asked. Measured on the merged tree at the gate's
        // twenty: the bound is exceeded on 11 of 20 seeds and the guard revokes 2 607
        // times, so both are far above a floor of one at every tier.
        // PROPOSED(D-086): the drift bound and the guard's revoke are asserted again.
        assert!(
            self.drift_exceeded_seeds > 0,
            "no seed of this tier exceeded the drift bound, so the guard was never asked"
        );
        assert!(
            self.lease_revokes > 0,
            "the correct node never revoked a promise, so the guard's path was not reached"
        );
        assert!(
            self.terms_above_one > 0 && self.leaders > 0 && self.commits > 0,
            "the sweep elected nobody past term 1, or committed nothing"
        );
        // **The reach, and the one absence left.** All three of these were absences
        // until PROPOSED D-086: this cluster held `snapshot_threshold` far above what
        // its clients write, so no core asked for an action and no replica reached the
        // threshold, and the coverage counted the absence so it was a number rather
        // than a hope. That slice lowers the threshold to the one-group sweep's and
        // puts §10's four stream variants under these arms, so the first two invert —
        // a sweep with no take in it is a sweep those variants assert nothing in, which
        // is a vacuous pass and not a green one. `checked` says so per seed; these say
        // so over the tier, which is where an arm that stopped firing shows up.
        // PROPOSED(D-086): the snapshot path is reached, and the absence becomes a reach.
        assert!(
            self.snapshot_actions > 0,
            "no core asked for a snapshot action over {} seeds, so the stream variants under \
             these arms assert nothing at all",
            self.seeds
        );
        assert!(
            self.highest_index >= raft::NODE_SNAPSHOT_THRESHOLD,
            "no replica reached index {}, this cluster's `snapshot_threshold`, over {} seeds, \
             so no core could ask for a take and nothing was checkpointed for a stream",
            raft::NODE_SNAPSHOT_THRESHOLD,
            self.seeds
        );
        // The refusal is counted, not asserted absent (PROPOSED D-086, on the merge
        // with `main`). Q15's whole-node refusal and re-seed are in the tree (D-077),
        // and a crash can leave this node an engine its restart cannot open although
        // its disk does not rot: #123's nightly reached one on 1 of 10 000 seeds (run
        // 35949696476, on 677cad3), where this line asserted none. What D-077 promises
        // of each is asserted per seed in `whole_node_reseed`; here every one is
        // printed with its seed, server and reason at every tier, so a rate that moves
        // is seen. It is not asserted above zero: at about one seed in ten thousand
        // no tier supports a floor (D-061).
        println!(
            "node: {} store refusals over {} seeds, each re-seeded whole (D-077): {:?}",
            self.refusals, self.seeds, self.refused
        );
        // The bound's own figure at this tier (D-076's `READS_OUTSTANDING`), printed
        // and not asserted here: the node fails itself the moment a replica holds more,
        // and `checked` reports that as the node's failure.
        println!(
            "node: the most registered reads one replica held at once over {} seeds was \
             {:?} as (seed, server, range, reads)",
            self.seeds, self.reads_outstanding_worst
        );
    }
}

#[path = "support/worker_counts.rs"]
mod worker_counts;

/// Seeds 2 and 3 tie on the number of registered reads while naming different
/// ranges. The whole 20-seed sweep has a unique higher peak on seed 17.
// D-195: seeds 0 and 1 tied until the clients went past a node with no replica of the range,
// which moved both schedules.
// D-221: the seeds are here for their tie alone, which D-209, D-210, D-215 and D-219 undid. They
// run as they were found, so no later move of the schedules can undo it again.
#[test]
fn the_node_names_the_same_tied_read_peak_with_one_worker_and_four() {
    let test = "the_node_names_the_same_tied_read_peak_with_one_worker_and_four";
    if std::env::var_os(worker_counts::REPLAY).is_some() {
        const FIRST: u64 = 2;
        let coverage = std::sync::Mutex::new(Coverage::default());
        let reports = sweep(2, |nth| {
            let report = raft::run_on_the_node(
                FIRST + nth,
                raft_as_found(Variants::default()),
                node_as_found(NodeVariants::correct()),
                ranges_as_found(RangeVariants::correct()),
            );
            assert_eq!(report.reads_outstanding_worst().unwrap().2, 5);
            let mut mine = Coverage::default();
            mine.add(&report);
            tally(&coverage).merge(mine);
            report
        });
        let coverage = coverage.into_inner().unwrap();
        // The sweep merges its runs' coverages in the order the runs end. That gives the
        // coverage which reads the runs one after another (D-206).
        let mut serial = Coverage::default();
        for report in &reports {
            serial.add(report);
        }
        assert_eq!(format!("{coverage:?}"), format!("{serial:?}"));
        // The sweep asserts that no placeholder answers for a replica, and that no two takes of
        // a range at one index share a directory. No correct run raises these two counts, so
        // comparing correct runs cannot show that `merge` lost one of them (D-206).
        let mut raised = Coverage::default();
        raised.placeholders.answered_for_a_replica = 1;
        raised.retook_into_one_directory = 1;
        let mut merged = Coverage::default();
        merged.merge(raised);
        assert_eq!(merged.placeholders.answered_for_a_replica, 1);
        assert_eq!(merged.retook_into_one_directory, 1);
        // Force seed 3 first. The correct histories have no refusals. Add enough
        // distinct rows to detect reordering within a seed as well as across seeds.
        let refusals: Vec<_> = (0..32)
            .map(|row| (3 - row % 3, format!("fixture {row}")))
            .collect();
        let mut reversed = Coverage::default();
        for mut report in reports.into_iter().rev() {
            assert!(report.refused.is_empty());
            report.refused.clone_from(&refusals);
            let mut mine = Coverage::default();
            mine.add(&report);
            // No node without the range answers a client on these two seeds (D-195), and this
            // scenario moves no range (D-174). Give each count a value of its own, so
            // that one `merge` drops or mixes up is seen.
            mine.unheld_answers = raft::UnheldAnswers {
                empty: 1,
                carrying: 2,
                creating: 3,
            };
            mine.unheld_refused = 4;
            mine.completed_after_unheld = 5;
            mine.resent_to_refuser = 6;
            mine.unattributed = 7;
            mine.waited_out = 8;
            mine.returned_waiting = 9;
            mine.timer_skipped_non_voters = 10;
            mine.timer_skipped_removed = 11;
            reversed.merge(mine);
        }
        let merged = format!("{reversed:?}");
        assert!(
            merged.contains(
                "unheld_answers: UnheldAnswers { empty: 2, carrying: 4, creating: 6 }, \
                 unheld_refused: 8, completed_after_unheld: 10, resent_to_refuser: 12, \
                 unattributed: 14, waited_out: 16, returned_waiting: 18"
            ),
            "{merged}"
        );
        assert!(
            merged.contains("timer_skipped_non_voters: 20, timer_skipped_removed: 22"),
            "{merged}"
        );
        reversed.installed_open = vec![Duration::from_millis(3), Duration::from_millis(1)];
        assert!(format!("{reversed:?}").contains("installed_open: [1ms, 3ms]"));
        assert_eq!(coverage.reads_outstanding_worst, Some((FIRST, 3, 4, 5)));
        assert_eq!(
            reversed.reads_outstanding_worst,
            coverage.reads_outstanding_worst
        );
        let expected: Vec<_> = (FIRST..FIRST + 2)
            .flat_map(|seed| {
                refusals
                    .iter()
                    .map(move |(server, reason)| (seed, *server, reason.clone()))
            })
            .collect();
        assert_eq!(reversed.refused, expected);
        eprintln!(
            "node: tied read peak {:?}",
            coverage.reads_outstanding_worst
        );
    } else {
        let record = |workers| worker_counts::records(test, workers, "node: tied read peak ");
        assert_eq!(record("1"), record("4"));
    }
}

#[test]
fn every_seed_passes_on_the_correct_node_under_the_raft_sweeps_arms() {
    let seeds = seeds();
    let coverage = std::sync::Mutex::new(Coverage::default());
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    // D-237: how long the nodes hold a core for an install.
    let install_holds = std::sync::Mutex::new(Vec::new());
    let verdicts = sweep(seeds, |seed| {
        let report = correct(seed);
        let had = invariants::judged(&report.records);
        // D-251: a leader counts no answer that says more than its own log holds.
        assert_eq!(
            had.beyond, 0,
            "seed {seed}: an answer said more than its leader's log holds"
        );
        *tally(&judged) += had;
        // PROPOSED(D-141): check 8's right half's clause under reading R, asked of the
        // correct node beside the checker's verdict.
        // D-195: and K3 and K4 read off the trace. From the first refusal from a node with no
        // replica its client counted, a write keeps its number and range, and sends nothing
        // more once such a refusal finds a send no such node refused; and no operation goes
        // twice back to a server that had refused it.
        // D-215: and no replica votes while a lease can count on its promise.
        let outcome = checked(&report)
            .and_then(|()| report.right_half_held())
            .and_then(|()| report.writes_keep_their_seq())
            .and_then(|()| report.sends_back_to_a_refuser().map(|_| ()))
            .and_then(|()| lease::promises_kept(seed, &report.records, &report.schedule.drifts))
            // D-237: and every install that replaced a replica had held its core from its decision.
            .and_then(|()| report.install_holds_have_their_start());
        let held = report.install_holds();
        tally(&install_holds).extend(held.into_iter().map(|hold| (hold, seed)));
        let mut mine = Coverage::default();
        mine.add(&report);
        tally(&coverage).merge(mine);
        if outcome.is_err() {
            write_trace(&format!("node-{seed}"), &report.jsonl());
        }
        outcome
    });
    println!(
        "{}",
        raft::holds_of_a_sweep("node", &install_holds.into_inner().expect("the holds"))
    );
    let coverage = coverage.into_inner().expect("the coverage");
    let (median_lag, per_range_median) = medians(&coverage.lags_by_range);
    let worst_range_lag = per_range_median.values().copied().max();
    let mut holds = coverage.holds.clone();
    holds.sort_unstable();
    println!(
        "node: {seeds} seeds, leaders by range {:?}, applies by range {:?}, {} records in all; \
         at most {:.0} trace records per virtual second per range and {:.0} of the busiest \
         range's own, against TRACE_CAP of {}; {} peer frames carried messages of more than \
         one range",
        coverage.leaders_by_range,
        coverage.applies_by_range,
        coverage.records,
        coverage.per_range_per_second,
        coverage.busiest_range_per_second,
        raft::TRACE_CAP,
        coverage.multi_range_frames
    );
    println!("node: coverage {coverage:?}");
    println!("node: {}", judged.into_inner().unwrap());
    println!(
        "node: the inbox dropped {:?} under its byte bound",
        coverage.inbox_drops
    );
    println!(
        "node: apply lag, median over every range {median_lag:?}, per range \
         {per_range_median:?}, worst range {worst_range_lag:?}, against SHARD.md §4's threshold \
         of {HEARTBEAT:?}; {} applies measured",
        coverage.lags_by_range.values().map(Vec::len).sum::<usize>()
    );
    println!(
        "node: one range's applies held another's for a median of {:?} and at most {:?}, over {} \
         waits that crossed a range, with {} windows dropped for holding a crash or a restart \
         of their node",
        median_of(&holds),
        holds.last(),
        holds.len(),
        coverage.holds_dropped_for_a_crash
    );
    println!(
        "node: the largest follower log was {} entries, distribution by multiple of {} {:?} — \
         printed, not asserted: this node has no follower compaction to bound it",
        coverage.largest_follower_log,
        raft::SNAPSHOT_THRESHOLD,
        coverage.follower_log_multiples
    );
    let aimed_rate = if coverage.arms_fired == 0 {
        0.0
    } else {
        coverage.arms_hit as f64 * 100.0 / coverage.arms_fired as f64
    };
    println!(
        "node: {}/{} leader-relative arms ({aimed_rate:.1}%) hit the leader of the range they \
         drew",
        coverage.arms_hit, coverage.arms_fired
    );

    coverage.assert_complete();

    // §8's restatement, which check 7's restatement clause reads: every node restates
    // every replica it holds at every start, its first included, so three nodes give
    // at least three a seed (D-107).
    println!(
        "node: {} restatements and {} descriptors stated at an applied index an apply did \
         not reach, over {seeds} seeds",
        coverage.restatements, coverage.descriptors_stated
    );
    assert!(
        coverage.restatements >= 3 * seeds as usize,
        "{} restatements over {seeds} seeds: a node that starts traces `RangesRestated` once \
         it has restated its replicas (SHARD.md §8)",
        coverage.restatements
    );
    assert!(
        coverage.descriptors_stated >= coverage.restatements,
        "{} descriptors stated against {} restatements: every node restates at least the \
         replicas it hosts from its first start, so check 7's restatement clause was fed \
         nothing to hold (SHARD.md §8)",
        coverage.descriptors_stated,
        coverage.restatements
    );
    // A restatement says what its record says (PROPOSED D-118, #167): the correct node
    // restates a replica's own take as a take. Measured on 995 of 1 000 seeds, 13 083
    // records, and on none where the node restated every record as an install, so every
    // tier asserts it (D-061): a sweep this passes is one whose pre-vote check and state
    // machine safety read the record's own flag.
    println!(
        "node: {} snapshots restated as the replica's own take, on {}/{seeds} seeds",
        coverage.takes_restated, coverage.takes_restated_seeds
    );
    assert!(
        coverage.takes_restated_seeds > 0,
        "no restart restated a replica's own take over {seeds} seeds: the restatement has gone \
         back to tracing every record as an install, or no node restarts onto a take of its \
         own, and `SnapshotWithoutCurrentLast` has nothing to be told apart from"
    );
    // D-235. After the last heal a range has 2 s to complete a client's write. The clients draw
    // their keys, so once in some ten thousand runs a range is asked for no write in that time.
    // It is then judged from its first write, and from its answers until then. A range that
    // the checks see so has to stay the exception.
    println!(
        "node: live ranges judged from their first write after the last heal and not from the \
         heal, since no client asked them for one in time (D-235): {} over {seeds} seeds, as \
         (seed, range, time from the heal): {:?}",
        coverage.first_writes_asked_late.len(),
        coverage.first_writes_asked_late,
    );
    few_went_on("node", seeds, GoesOnFor::ASlowClock, &coverage.went_on);
    assert!(
        coverage.first_writes_asked_late.len()
            <= usize::try_from(2 + seeds / 2_000).expect("a few"),
        "the clients left {} live ranges without a write for too long after the last heal over \
         {seeds} seeds, more than two and one in 2,000 seeds: {:?}",
        coverage.first_writes_asked_late.len(),
        coverage.first_writes_asked_late,
    );
    // Check 8's right-half clause under the owner's reading R of D-107 (2026-11-14) is
    // asserted by the sweep's verdict above (`raft::Report::right_half_held`; PROPOSED
    // D-141): R owed from a voter's apply of the split and kept across its restarts, from
    // a restatement past the split only where no install had put the voter's P there since
    // its last refusal, and from an installed voter's holding R. Printed at every tier:
    // the clause's trips (which the verdict fails), what reading R excused — restatements
    // by a voter that had not applied the split, or had applied it beside a part of R
    // (D-214), where the two readings differ, and of them those without R, where §8's
    // reading fails and reading R passes — and the installs read off a restatement. Reading
    // R's excuse is not asserted reached here: measured on 3 of the correct node's first
    // 1 000 seeds (45, 401, 878) on D-141's own tree, a thousand seeds would see none about
    // one time in 20 (0.997^1000), and on the Stage C integration's tree, D-127 having moved
    // the node's schedules, it is reached on none of the first 1 000; so the sharded sweep,
    // where it is far commoner, asserts it (D-061; review F2). The installed voters' waits are
    // printed against the candidate bound `raft::RIGHT_HALF_ARRIVAL` and **not asserted**:
    // the correct system fails that bound on the sharded sweep, and it waits on the owner
    // (D-141's question).
    let mut waits = coverage.installed_waits.clone();
    waits.sort_unstable();
    println!(
        "node: check 8's right-half clause under reading R (PROPOSED D-141), asserted, tripped \
         on {}/{seeds} seeds: {:?}; it excused {} restatements past a split by a voter that \
         had not applied it, on {}/{seeds} seeds {:?}, {} of them without the right half, on \
         {}/{seeds} seeds {:?}; installs read off a restatement, their switch cut by a crash: \
         {} on {}/{seeds} seeds",
        coverage.right_half_not_restated.len(),
        coverage.right_half_not_restated,
        coverage.right_half_excused,
        coverage.right_half_excused_seeds.len(),
        coverage.right_half_excused_seeds,
        coverage.right_half_excused_unheld,
        coverage.right_half_excused_unheld_seeds.len(),
        coverage.right_half_excused_unheld_seeds,
        coverage.crash_cut_installs,
        coverage.crash_cut_install_seeds,
    );
    // D-214. Printed and not asserted. It takes a lost store, a parent whose leader still has
    // its log from before the split, and a right half that reaches the node before that log does.
    println!(
        "node: splits that found their right half, or a part of it, on their node already \
         (D-214): {} on {}/{seeds} seeds",
        coverage.splits_beside_right, coverage.splits_beside_right_seeds,
    );
    println!(
        "node: installed voters (PROPOSED D-141), measured and not asserted: {} on {}/{seeds} \
         seeds, {} given their right half by its creation, median {:?}, worst {:?}; {} at a \
         restatement holding it, the longest {:?}; {} refused first; {} still waiting at the \
         run's end, counting each whose right half moved off before it held it, the longest \
         {:?}; late against the candidate bound of {:?} on {}/{seeds} seeds, first: {}",
        waits.len()
            + coverage.installed_restated.len()
            + coverage.installed_refused
            + coverage.installed_open.len(),
        coverage.installed_seeds,
        waits.len(),
        waits.get(waits.len() / 2),
        waits.last(),
        coverage.installed_restated.len(),
        coverage.installed_restated.iter().max(),
        coverage.installed_refused,
        coverage.installed_open.len(),
        coverage.installed_open.iter().max(),
        raft::RIGHT_HALF_ARRIVAL,
        coverage.installed_late.len(),
        coverage
            .installed_late
            .first()
            .map_or("none", |(_, late)| late.as_str()),
    );
    // The placeholders (SHARD.md §5, Q22). A split's right half pre-votes at once from
    // the node whose parent led (Q21) and reaches the other replicas of the parent
    // before they apply the split, so most splits make a placeholder on a node for the
    // moment between: measured on 896 of the first thousand seeds (15 of the first 20,
    // 89 of the first 100), and asserted at every tier. An install into one — a voter of
    // the parent installed past the split, which never applies it, fed the right half's
    // snapshot through its placeholder — is rarer: 15 of the thousand, every voter so
    // installed (#170; 0 of the first 20, 1 of the first 100), and a placeholder's
    // install refused as overlapping its node's parent on 10 (Q27; 0 of the first 100).
    // Both are asserted from the thousand (D-061), and their miss rates there are not
    // CONTRIBUTING.md's 10^-13 for 3 %: at 15 in 1 000 a thousand see no install about 3 times
    // in 10^7 (0.985^1000), and at 10 in 1 000 no refusal about once in 23 000
    // (0.99^1000, 4.3e-5). The second is within D-061's letter and is the weakest
    // assertion here (#173's review, N3).
    // Before D-278 the refusal came on 5 of the first thousand and 41 of ten thousand. Since D-278 it comes
    // on none of the first thousand. No cause was found: on none of the five did the refusing node take a
    // snapshot from the split's first apply on to its own, or to the refusal, so no take of its own made it
    // late. At 41 in 10 000 chance alone shows a thousand without one about once in 60. So the refusal
    // is asked of a thousand seeds of the node as it was found, and this sweep prints its own count. On
    // the node as it stands every seed of the directed run meets it
    // (`every_seed_of_the_overlap_shape_passes_on_the_correct_node`, `sim/tests/split.rs`).
    // D-109
    // D-278: the refusal, of the node as it was found.
    let placeholders = &coverage.placeholders;
    let longest_wait = placeholders.installed_voters_waited.iter().max();
    println!(
        "node: placeholders made on {}/{seeds} seeds, {} in all: {} ended by their node's \
         apply of the split, {} by an install into them on {}/{seeds} seeds, {} forgotten by \
         a crash, {} open when the run ended; {} installs refused as overlapping a replica, \
         on {}/{seeds} seeds; {} voters of a parent installed past its split without the \
         right half waited at most {longest_wait:?} for it, and {} never got it (#170)",
        coverage.placeholder_seeds,
        placeholders.made,
        placeholders.by_split,
        placeholders.installed,
        coverage.placeholder_install_seeds,
        placeholders.forgotten,
        placeholders.open_at_end,
        placeholders.refused_for_overlap,
        coverage.overlap_refusal_seeds,
        placeholders.installed_voters_waited.len(),
        placeholders.installed_voters_never,
    );
    println!("node: {} (D-211)", coverage.returns);
    println!("node: {} (D-220)", coverage.waits);
    // No placeholder answers for a replica its node holds: the install puts the range's
    // descriptor in place at the creation's trace, before its store is opened, as a
    // split's apply does, so the host drops the range's messages in between (D-109
    // §1.6). Asserted at every tier as an absence; before that fix it was 11 answers on
    // 9 of the first thousand seeds (45, 221, 375, 401, 466, 579, 595, 604, 915), and
    // the right half's pin (seed 2388 since PROPOSED D-127) asserts it at the gate.
    assert_eq!(
        placeholders.answered_for_a_replica, 0,
        "a placeholder answered for a replica its node had created, on one of {seeds} seeds \
         (SHARD.md §5: the placeholder becomes a replica at its install)"
    );
    assert!(
        coverage.placeholder_seeds > 0,
        "no node made a placeholder on any of {seeds} seeds, though nearly every split's right \
         half pre-votes at once to replicas of its parent that have not applied it (Q21, Q22)"
    );
    if seeds >= 1000 {
        assert!(
            coverage.placeholder_install_seeds > 0,
            "no placeholder was installed into on any of {seeds} seeds: a voter installed past \
             its parent's split gets its right half from no one else (SHARD.md §5, #170)"
        );
        let refused = sweep(1000, |seed| {
            raft::placeholders_of(&correct_before_takes(seed).records).refused_for_overlap > 0
        });
        let refused = refused.into_iter().filter(|refused| *refused).count();
        println!(
            "node: installs refused as overlapping a replica on {refused}/1000 seeds as found"
        );
        assert!(
            refused > 0,
            "no placeholder's install was refused as overlapping a replica on any of 1000 seeds as \
             found, so the overlap rule's refusal was never exercised (SHARD.md §5, Q27)"
        );
    }

    // §4's threshold is on the median apply lag, and it is asked **per range**. The
    // pooled median hides a breach: with the scenario's key map answering one range,
    // three of the four ranges' medians go past 20 ms while the pooled figure still
    // reads 3 ms, because the one busy range carries 85 % of the applies and so 85 %
    // of the samples. Measured at 100 seeds: per range 2.86 / 3.27 / 2.96 / 3.12 ms
    // correct, and 27.6 / 26.8 / 26.0 ms on the three starved ranges mutated.
    // PROPOSED(D-082): the apply lag's threshold is asked per range.
    for (range, median) in &per_range_median {
        assert!(
            *median <= HEARTBEAT,
            "range {range}'s median apply lag is {median:?}, past SHARD.md §4's threshold of \
             {HEARTBEAT:?}: Q14's grouped applies go to the owner"
        );
    }

    // §11, env 8's teeth. An arm that resolved "the leader" without its range would
    // cut off whichever range elected last — a perfectly good fault that no check of
    // the run would report, which is why this is here rather than left to the run's
    // other checks.
    //
    // Both figures were measured before the floor was written (D-061), by planting the
    // mutation: the correct node hits **115 of 115** over a hundred seeds, and a
    // `leader_of_range` that ignores its range argument hits **82 of 115, 71.3 %** —
    // not one in four, because three nodes hold four ranges and the leader of the
    // range that elected last is often the leader of the range the arm drew as well.
    // The floor sits between them with room on both sides. It is a bound the correct
    // system must not trip, so a tier that comes in under it is a model error to take
    // to the owner and not a number to widen (D-030, D-039).
    assert!(coverage.arms_fired > 0, "no leader-relative arm fired");
    assert!(
        aimed_rate >= 90.0,
        "{}/{} leader-relative arms hit the leader of the range they drew ({aimed_rate:.1}%), \
         under the 90% floor: a harness that resolved a leader without its range sits at \
         about 71%",
        coverage.arms_hit,
        coverage.arms_fired
    );

    // The shape the keyed checks need, on every seed: four ranges on every node,
    // each electing and applying. It is what says the sweep can tell a keyed check
    // from a wrongly keyed one at all, so it is asserted at every tier.
    for range in ranges() {
        assert!(
            coverage.leaders_by_range.contains_key(&range),
            "range {range} never led"
        );
        assert!(
            coverage.applies_by_range.contains_key(&range),
            "range {range} never applied"
        );
    }
    // And the work is spread over the four, not piled on one. "Every range applied
    // something" is satisfied by a range that applied only its leader's no-ops, which
    // is what the node looks like when the scenario's key map sends every client key
    // to one range: the sweep would then be a one-range sweep wearing four names, and
    // every check keyed by range would have nothing to be wrong about.
    //
    // Measured before it was asserted (D-061), by planting that mutation. Over a
    // hundred seeds the correct node applies {2: 31 264, 3: 36 021, 4: 32 403,
    // 5: 33 776} — least over busiest, **0.87** — and a key map that answers one range
    // gives {2: 95 986, 3: 16 459, 4: 12 886, 5: 14 353}, **0.13**. The floor is half,
    // between them and far from both.
    // The spread is the user ranges' (D-096): ranges 0 and 1 apply their
    // terms' no-ops and nothing else, since no client writes a system range, and a
    // floor that counted them would read the bootstrap as a key map answering one
    // range. They are printed with the rest of `applies_by_range`.
    let user_applies: Vec<usize> = coverage
        .applies_by_range
        .iter()
        .filter(|(range, _)| ranges().contains(range))
        .map(|(_, applies)| *applies)
        .collect();
    let least = user_applies.iter().copied().min().unwrap_or(0);
    let busiest = user_applies.iter().copied().max().unwrap_or(0);
    let spread = least as f64 / busiest.max(1) as f64;
    println!(
        "node: the least-applied range took {least} entries against the busiest range's \
         {busiest}, a spread of {spread:.2}"
    );
    assert!(
        spread >= 0.5,
        "the least-applied range took {least} entries against the busiest's {busiest} \
         ({spread:.2}), which is what a sweep whose client work all lands on one range looks \
         like"
    );
    // Read off the frames themselves, not off the scenario's parameters: a frame
    // between two nodes carries messages of several ranges, which is what four
    // ranges to a node is the parameter for (SHARD.md §12). A one-range world can
    // never produce one, so this is the owner's class of check, and the floor has a
    // mutant behind it as well as an observation: the correct node sends about 2 707
    // such frames a seed, and an outbox that cuts one frame per (peer, range) instead
    // of one per peer sends **0**. The floor is a hundred a seed.
    assert!(
        coverage.multi_range_frames >= 100 * seeds as usize,
        "{} frames of several ranges over {seeds} seeds is too few to say a frame between two \
         nodes carries several ranges",
        coverage.multi_range_frames
    );
    // **The correct node never writes two takes of one range at one index into one
    // version directory**, over the tier. That is what the directory's take counter is
    // for (D-043, D-075): every take goes to a name of its own, so a stream reading one
    // version is never read out from under. It is the property `SharedSnapshotDir`
    // turns off.
    //
    // The *index* alone is not the property and the figure beside it says so: the
    // correct node re-takes at an index it has already taken at on 52 of 100 seeds (44
    // before the merge with `phase-3-stage-b-wiring`), after an install leaves the
    // core's `taken` naming a snapshot this replica never took (D-078) while the applied
    // index stands still. Asserting the index would have been a bound the correct system
    // trips.
    // PROPOSED(D-086): the take counter's property, keyed by range.
    println!(
        "node: {} snapshot actions over {seeds} seeds, {:.1} a seed, fewest on any one seed {}",
        coverage.snapshot_actions,
        coverage.snapshot_actions as f64 / seeds as f64,
        coverage.least_actions.unwrap_or(0)
    );
    // **A floor on the snapshot actions a seed asks for, on average over the tier.**
    // Nothing else in the tree checks that a replica which asks for a snapshot gets an
    // answer, and D-078's follower compaction has no direct check at all: a `Record` is
    // written between two applies and traces nothing, by design, so the ask and the
    // answer are both invisible. What *is* visible is the consequence — the core sets
    // `take_pending` when it asks and only an answer clears it, so a node that drops
    // the ask stops taking snapshots altogether.
    //
    // Measured, all on the same tiers: the correct node asks **60.4 a seed** over 100
    // seeds (6 041, fewest 26 on any one) and **58.8** over 20 (1 176, fewest 32); after
    // the merge with `phase-3-stage-b-wiring` it asks **58.5** over 100 (5 849, fewest
    // 27), so the floor's margin is unchanged and the mutants below are not re-run. A
    // node whose `Record` goes to the `snapshot` task, which drops it, asks **11.6**
    // over 20; one that routes `Record` to the node's *first* range rather than the
    // range that asked — textually a no-op on one group, and a mutation no
    // single-range world could catch — asks **23.3**.
    //
    // The floor is **30 a seed**: a little under half the correct node's mean, and
    // over both mutants. It is taken over the tier and not per seed because a single
    // heavily-partitioned seed writes little, and a per-seed minimum would be a bound
    // the correct system could trip (D-030, D-039); a mean over the tier moves only
    // when the mechanism does.
    //
    // The range-routing mutant is why the floor is not 20: at 20 it passed, and the
    // node sweep sees it otherwise only from seed 25, so the gate's twenty were green.
    // PROPOSED(D-086): a floor on the snapshot actions a seed asks for.
    const ACTIONS_A_SEED: usize = 30;
    assert!(
        coverage.snapshot_actions >= ACTIONS_A_SEED * seeds as usize,
        "the node asked for {} snapshot actions over {seeds} seeds, under the floor of \
         {ACTIONS_A_SEED} a seed: a replica that asks for a take or a compaction record and \
         is not answered keeps `take_pending` set and never asks again, which is how a range \
         wedges (PROPOSED D-086)",
        coverage.snapshot_actions
    );
    println!(
        "node: the correct node re-took a range at an index it had already taken it at on \
         {}/{seeds} seeds — which is legitimate after an install — and into the **same \
         directory** on {}/{seeds}",
        coverage.took_an_index_twice, coverage.retook_into_one_directory
    );
    assert_eq!(
        coverage.retook_into_one_directory, 0,
        "the correct node took a snapshot of a range at an index it had already taken that \
         range at *and wrote it into the same version directory*, which a stream may have \
         open: that is the behaviour `SharedSnapshotDir` exists to be the opposite of, and \
         the take counter exists to prevent"
    );
    verdict(&verdicts).expect("the correct node passes every seed");
}

/// One heartbeat interval: two ticks (SHARD.md §4), and the threshold §4 sets for
/// the median apply lag.
const HEARTBEAT: Duration = Duration::from_millis(20);

// --- The node's folds under the equivalence test (SHARD.md §11, raft 12; §12) ---

/// The node variants the folds' comparison runs, one per seed in turn: the correct
/// node, the variant the lag's verdict is written for, and two that move
/// the coverage's counters — chunks charged to the inbox, which moves its drops, and
/// persists paid one at a time, which moves every timing — so the comparison sees
/// verdicts of both kinds and counters that differ from the correct node's, and not
/// only `Ok` and one shape of trace.
// D-095: the node's folds under the equivalence test.
const FOLDS_COMPARED: [Option<NodeVariant>; 4] = [
    None,
    Some(NodeVariant::ApplyWaitsForEveryRange),
    Some(NodeVariant::ChunksToTheInbox),
    Some(NodeVariant::PersistsOneAtATime),
];

/// How many prefixes of a run's trace the folds are compared over, and how many
/// records are pushed at a time: the raft test's eight and its prime, so no prefix
/// is a chunk boundary (`sim/tests/raft.rs`).
const FOLD_PREFIXES: usize = 8;
const FOLD_CHUNK: usize = 37;

/// The node variants `variant` names, over the correct node.
fn node_with(variant: Option<NodeVariant>) -> NodeVariants {
    variant.map_or_else(NodeVariants::correct, |v| NodeVariants::correct().with(v))
}

/// The reference verdict, from the whole-prefix reading and the same rule the fold
/// states: each range's median lag at most the threshold.
fn lag_verdict_of(lags: &BTreeMap<u64, Vec<Duration>>, threshold: Duration) -> Result<(), String> {
    let (_, per_range) = folds::medians_of(lags);
    match per_range.iter().find(|(_, median)| **median > threshold) {
        Some((range, median)) => Err(format!(
            "apply lag: range {range}'s median apply lag is {median:?}, past the threshold of \
             {threshold:?}"
        )),
        None => Ok(()),
    }
}

/// What one run's comparison found beside its verdict: whether the lag's verdict was
/// in violation at some prefix, and whether it was over the whole trace.
#[derive(Clone, Copy, Debug, Default)]
struct Compared {
    lag_at_some_prefix: bool,
    lag_over_the_whole: bool,
}

/// One run's comparison: at every prefix, each fold fed the records in chunks
/// against its whole-prefix reading from the first record — the lag's samples,
/// medians and verdict, the hold's holds and dropped count, and the coverage's
/// counters value for value.
fn compare_folds(
    seed: u64,
    variant: Option<NodeVariant>,
    records: &[TraceRecord],
) -> Result<Compared, String> {
    let mut lag = ApplyLagFold::default();
    let mut hold = CrossRangeHoldFold::default();
    let mut coverage = NodeCoverageFold::default();
    let mut fed = 0;
    let mut found = Compared::default();
    let differ = |what: &str, stop: usize| {
        format!(
            "seed {seed}: under {variant:?}, over the first {stop} of {} records, the {what} fold \
             fed in chunks differs from its reading over the whole prefix",
            records.len()
        )
    };
    for step in 1..=FOLD_PREFIXES {
        let stop = records.len() * step / FOLD_PREFIXES;
        while fed < stop {
            let next = (fed + FOLD_CHUNK).min(stop);
            lag.extend(&records[fed..next]);
            hold.extend(&records[fed..next]);
            coverage.extend(&records[fed..next]);
            fed = next;
        }
        let prefix = &records[..stop];

        let read = raft::apply_lags_of(prefix);
        if lag.lags() != &read || lag.medians() != folds::medians_of(&read) {
            return Err(differ("apply-lag", stop));
        }
        let whole = lag_verdict_of(&read, HEARTBEAT);
        if lag.verdict(HEARTBEAT) != whole {
            return Err(format!(
                "{}: the fold said {:?} and the reading {whole:?}",
                differ("apply-lag", stop),
                lag.verdict(HEARTBEAT)
            ));
        }
        found.lag_at_some_prefix |= whole.is_err();
        found.lag_over_the_whole = whole.is_err();

        let (holds, dropped) = raft::cross_range_apply_holds_of(prefix);
        if hold.holds() != (holds.as_slice(), dropped) {
            return Err(differ("cross-range hold", stop));
        }

        let read = NodeCoverage::read(prefix);
        if coverage.coverage() != &read {
            return Err(format!(
                "{}: the fold read {:?} and the reading {read:?}",
                differ("coverage", stop),
                coverage.coverage()
            ));
        }
    }
    Ok(found)
}

/// The node's three measurement folds under the equivalence test the checker's
/// checks run under (D-046; SHARD.md §11, raft 12): the apply lag per range, the
/// cross-range hold and the coverage's counters, each fed a run's records in chunks
/// and read at every prefix, say exactly what their whole-prefix readings say — the
/// same samples, the same holds, the same counters, and for the lag, the one with a
/// verdict, the same `Ok` or `Err` with the same words. Stage B's tag names these
/// three as measurements that had never run under the test. A quarter of the compared
/// seeds run the variant that trips the lag's verdict over the whole run, and the
/// count of seeds found in violation is printed per variant, at some prefix and over
/// the whole trace, so a comparison that saw only `Ok` is visible — and so is what
/// the per-run verdict says of the correct node, which is why the sweep asserts the
/// pooled median and not this one.
// D-095: the node's folds under the equivalence test.
#[test]
fn the_node_folds_agree_with_their_whole_trace_readings() {
    let compared = seeds().min(100);
    let outcomes: Vec<(Option<NodeVariant>, Result<Compared, String>)> = sweep(compared, |seed| {
        let variant = FOLDS_COMPARED[seed as usize % FOLDS_COMPARED.len()];
        let report = raft::run_on_the_node(
            seed,
            Variants::default(),
            node_with(variant),
            RangeVariants::correct(),
        );
        (variant, compare_folds(seed, variant, &report.records))
    });
    let mut by_variant: BTreeMap<String, (usize, usize, usize)> = BTreeMap::new();
    for (variant, outcome) in &outcomes {
        let name = variant.map_or_else(|| "Correct".to_owned(), |v| v.to_string());
        let entry = by_variant.entry(name).or_default();
        entry.0 += 1;
        if let Ok(found) = outcome {
            entry.1 += usize::from(found.lag_at_some_prefix);
            entry.2 += usize::from(found.lag_over_the_whole);
        }
    }
    println!(
        "node folds: {compared} seeds compared at {FOLD_PREFIXES} prefixes each; the apply-lag \
         verdict in violation, per variant as (seeds, at some prefix, over the whole run): \
         {by_variant:?}"
    );
    let tripped = outcomes
        .iter()
        .filter(|(variant, outcome)| {
            *variant == Some(NodeVariant::ApplyWaitsForEveryRange)
                && matches!(outcome, Ok(found) if found.lag_over_the_whole)
        })
        .count();
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(_, o)| o.map(|_| ())).collect();
    if let Err(mismatch) = verdict(&verdicts) {
        panic!("{mismatch}");
    }
    assert!(
        tripped > 0,
        "no compared seed under ApplyWaitsForEveryRange reached a violation of the lag verdict \
         over the whole run: the comparison saw only Ok of the variant it runs for"
    );
}

/// The variant the lag fold's verdict is written for, caught by it: an `apply` task
/// that waits for a job of every range before it runs any stalls the node's applies
/// behind its quietest range, and every range's median lag goes past SHARD.md §4's
/// heartbeat. What else catches it — the liveness bound on uniform seeds, where a
/// range with no leader holds every other — is counted and printed beside it, since a
/// variant caught only by something it does not break would be no evidence for the
/// fold (D-091's attribution). The hold fold's figures under it are printed too: the
/// wait a stalled apply spends is the lag's to see, not the hold's, which measures
/// one job's duration (D-082), and the figure says so.
// D-095: the variant the apply-lag fold trips on.
#[test]
fn an_apply_task_that_waits_for_every_range_is_caught_by_the_lag_fold_on_the_node() {
    /// What one run under the variant showed: the lag verdict's violation, the run's
    /// other checks' failure, the worst range median, and the hold fold's median and
    /// longest.
    struct Caught {
        by_lag: Option<String>,
        by_other: Option<String>,
        worst: Option<Duration>,
        hold_median: Option<Duration>,
        hold_longest: Option<Duration>,
    }
    let seeds = seeds();
    let outcomes: Vec<Caught> = sweep(seeds, |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct().with(NodeVariant::ApplyWaitsForEveryRange),
            RangeVariants::correct(),
        );
        let mut lag = ApplyLagFold::default();
        lag.extend(&report.records);
        let mut hold = CrossRangeHoldFold::default();
        hold.extend(&report.records);
        let (hold_median, hold_longest) = hold.median_and_longest();
        Caught {
            by_lag: lag.verdict(HEARTBEAT).err(),
            by_other: variant_violation(checked(&report)),
            worst: lag.medians().1.into_values().max(),
            hold_median,
            hold_longest,
        }
    });
    let by_lag = outcomes.iter().filter(|o| o.by_lag.is_some()).count();
    let by_other = outcomes.iter().filter(|o| o.by_other.is_some()).count();
    let worst = outcomes.iter().filter_map(|o| o.worst).max();
    let mut hold_medians: Vec<Duration> = outcomes.iter().filter_map(|o| o.hold_median).collect();
    hold_medians.sort_unstable();
    let longest_hold = outcomes.iter().filter_map(|o| o.hold_longest).max();
    println!(
        "ApplyWaitsForEveryRange: the apply-lag verdict caught it on {by_lag} of {seeds} seeds; \
         the run's other checks failed it on {by_other}; the worst range median lag was \
         {worst:?} against {HEARTBEAT:?}; the hold fold read a median hold of {:?} over the \
         seeds' medians and a longest of {longest_hold:?}; first by lag: {}",
        median_of(&hold_medians),
        outcomes
            .iter()
            .find_map(|o| o.by_lag.as_deref())
            .unwrap_or("none")
    );
    assert!(
        by_lag > 0,
        "ApplyWaitsForEveryRange was never caught by the lag fold over {seeds} seeds"
    );
}

// --- The bootstrap (SHARD.md §2; D-096) ---

/// A node that takes a fresh store for a bootstrap (`AnyFreshNodeBootstraps`), caught
/// by check 7 on the membership scenario's five nodes, whose nodes 4 and 5 are not
/// bootstrap nodes: each writes the initial state with the address book as every
/// range's voters, so its creations disagree with the three bootstrap nodes' on every
/// range, and check 7 says so — read since D-109 as the range layer folds it,
/// and not as `creations_agree_of`, its first step, which takes a replica created by an
/// install for a mistake and so fails the correct node's joiners now that they hold
/// nothing until their placeholders' installs. The run's own
/// checks are counted beside it, since what they make of two clusters bootstrapping
/// where configuration named one is not this test's claim. Measured before asserted
/// (D-061): the variant writes at every start, so the catch is every seed — 1 000 of
/// 1 000 over a whole thousand in release — and the test runs [`high_rate_share`], a
/// tenth of the tier, as every variant caught at a high rate on the node does
/// (D-082): over the whole tier it weighed 404 cpu s, two clusters' traffic on every
/// seed, and a catch on every seed needs no more of a tier than the share.
///
/// On a cluster of three, every node is a bootstrap node and the variant has nothing
/// to do: its run is byte-identical to the correct node's, which is the absence
/// asserted with its reason (CONTRIBUTING.md), rather than a sweep passed by injecting
/// nothing.
///
/// The variant is a range-layer instrument outside §10's count since PROPOSED D-108,
/// which moved it out of the node's set and measured the move: every verdict, catch
/// and trace hash of this test's runs is the same on both sides of it.
// D-096: the bootstrap nodes named in configuration.
// PROPOSED(D-108): the instrument in the range layer's set.
#[test]
fn a_fresh_node_that_bootstraps_itself_is_caught_by_check_7_where_it_is_not_a_bootstrap_node() {
    let seeds = high_rate_share();
    let taken = RangeVariants::of(&[RangeVariant::AnyFreshNodeBootstraps]);
    // Check 7 as the range layer folds it, which holds an install's creation to its
    // map as well as a bootstrap's: since the placeholders the correct membership
    // node's joiners are created by installs into their placeholders (D-109),
    // which `ranges::creations_agree_of` — check 7's first step, written for a
    // scenario that bootstraps every replica — rejects on sight, so the pair is read
    // on the fold that both systems are judged by.
    let check_7 = |records: &[TraceRecord]| {
        let mut descriptors = ananke_shard::invariants::Descriptors::default();
        for record in records {
            descriptors.push(record);
        }
        descriptors.verdict()
    };
    let outcomes: Vec<(Option<String>, Option<String>, Option<String>)> = sweep(seeds, |seed| {
        let report = membership::run_on_node(
            Cluster::Node,
            seed,
            Variants::default(),
            NodeVariants::correct(),
            taken,
        );
        (
            check_7(&report.records).err(),
            variant_violation(report.check()),
            invariants::folded(&report.records)
                .verdict_of(Fold::RangeIds)
                .err(),
        )
    });
    let by_check_7 = outcomes.iter().filter(|o| o.0.is_some()).count();
    let by_others = outcomes.iter().filter(|o| o.1.is_some()).count();
    let by_range_ids = outcomes.iter().filter(|o| o.2.is_some()).count();
    println!(
        "AnyFreshNodeBootstraps: check 7 caught it on {by_check_7} of {seeds} membership seeds, \
         the run's other checks on {by_others}; check 18's grants (`range ids:`), read fold \
         by fold, on {by_range_ids}; first: {}; first by the grants: {}",
        outcomes
            .iter()
            .find_map(|o| o.0.as_deref())
            .unwrap_or("none"),
        outcomes
            .iter()
            .find_map(|o| o.2.as_deref())
            .unwrap_or("none")
    );
    assert_eq!(
        by_check_7, seeds as usize,
        "AnyFreshNodeBootstraps was not caught by check 7 on every membership seed"
    );
    // Check 18's half that no §10 variant trips (D-106, a question for the
    // owner): every replica of range 0 grants at an index what its first apply granted.
    // Two clusters' replicas of range 0 grant two blocks at one index, read fold by fold
    // since the run's verdict names check 7 first. Measured over seeds 0 to 999 in
    // release: 0 of 20, 4 of 100, 34 of 1 000 — under D-061's 5 %, so asserted from the
    // nightly's share of a thousand, which sees none about once in 10^15; printed at
    // every tier.
    if ananke_sim::seeds() >= 10_000 {
        assert!(
            by_range_ids > 0,
            "check 18's grants tripped on no membership seed of AnyFreshNodeBootstraps's \
             share: no two clusters' replicas of range 0 granted different blocks at one index"
        );
    }
    // And the correct node passes the same check on the same scenario, which D-096's
    // version of this test never asked, and which was false: a node not named at
    // bootstrap traced its interim replica's creation with its own empty Raft
    // configuration as the voters, so nodes 4 and 5 disagreed with the bootstrap
    // nodes on every range and the "catch" told the two systems apart on nothing.
    // The creation named the range's voters on every node from D-097; since
    // D-109 a node that joins holds nothing and its replicas are its
    // placeholders' installs, which check 7 holds to its map.
    let honest = membership::run_on_node(
        Cluster::Node,
        1,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    check_7(&honest.records).expect("the correct membership node passes check 7");

    let correct = raft::run_on_the_node(
        1,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    let pretending = raft::run_on_the_node(1, Variants::default(), NodeVariants::correct(), taken);
    assert_eq!(
        correct.jsonl(),
        pretending.jsonl(),
        "on three nodes every node is a bootstrap node, so the variant should have had \
         nothing to do and the trace should not have moved"
    );
}

/// The routing variants of §10 on the node, with the clients that start stale
/// (D-097): what each is caught by, over `high_rate_share` seeds, printed and
/// asserted.
///
/// **`TrustStaleDescriptor`** takes a stale client's range as proof and checks neither
/// at receipt nor at serving. Its reads are served from the wrong range — a key of
/// range 3 read from range 2's state, which never holds it — and check 9 sees the
/// `RaftRead` outside the serving descriptor; its writes are proposed in the wrong
/// range and the apply check, which the variant keeps, refuses them: `RangeMismatch`
/// at apply, the client's resend under a fresh `seq`, the history pairing the two.
/// That is the whole of Q10's path, run on the correct apply code where the correct
/// server never reaches it before the split, and the test asserts it reached.
///
/// **The pair `{TrustStaleDescriptor, ApplyIgnoresSpan}`** applies those writes in the
/// wrong range: check 9 catches it on every seed, at the first read served wrongly or
/// the first write applied outside its span, whichever the schedule reaches first; and
/// what the second half turns off is read straight off the trace — the apply check
/// refuses nothing, and the trusted writes land in the wrong range. `ApplyIgnoresSpan`
/// alone has no path on this tree — no correct server proposes a key outside its span,
/// and no split lands under a proposal in flight — so it is caught on no seed, asserted
/// as that absence with its reason; the sharded sweep's split under a pending
/// right-half burst is where §10 catches it.
///
/// **`ClientIgnoresMismatch`** resends to the range and generation it had: check 17 at
/// the first resend, on every seed, since every other client starts stale.
// D-097
fn routing_variant(name: &str, variants: &[RangeVariant]) -> Vec<Routed> {
    routing_variant_on(name, variants, high_rate_share())
}

/// [`routing_variant`] over `seeds` seeds rather than the share.
fn routing_variant_on(name: &str, variants: &[RangeVariant], seeds: u64) -> Vec<Routed> {
    let taken = RangeVariants::of(variants);
    let outcomes: Vec<Routed> = sweep(seeds, |seed| {
        let report =
            raft::run_on_the_node(seed, Variants::default(), NodeVariants::correct(), taken);
        let at_apply = report
            .mismatches_sent()
            .get(&MismatchAt::Apply)
            .copied()
            .unwrap_or(0);
        // Writes applied outside the span of the descriptor in force before their
        // index: what `ApplyIgnoresSpan` lets through, read against check 7's map
        // rather than the scenario's fixed map, which a split moves off
        // (D-100).
        let misapplied = {
            let mut descriptors = ananke_shard::invariants::Descriptors::default();
            let mut count = 0usize;
            for record in &report.records {
                descriptors.push(record);
                if let TraceEvent::RaftApply {
                    range,
                    index,
                    key: Some(key),
                    effect: ananke_env::ApplyEffect::Applied,
                    ..
                } = &record.event
                    && let Some(held) = descriptors.before(*range, *index)
                {
                    let encoded = ananke_raft::apply::user_key(key);
                    if !(held.start <= encoded && encoded < held.end) {
                        count += 1;
                    }
                }
            }
            count
        };
        Routed {
            seed,
            outcome: VariantOutcome::reported(report.check()),
            at_apply,
            misapplied,
            splits: raft::splits_of(&report.records).applied,
            resumed: report.splits.from_restarted_done,
            // D-224: with what waited until the run's end.
            tripped: invariants::folded(&report.records)
                .ends()
                .into_iter()
                .filter_map(|(fold, verdict)| verdict.is_err().then_some(fold))
                .collect(),
        }
    });
    let caught = outcomes
        .iter()
        .filter(|o| o.outcome.violation().is_some())
        .count();
    let mut by_check: BTreeMap<&str, usize> = BTreeMap::new();
    for outcome in &outcomes {
        if let Some(why) = outcome.outcome.violation() {
            *by_check.entry(mechanism(why)).or_default() += 1;
        }
    }
    let reached_apply = outcomes.iter().filter(|o| o.at_apply > 0).count();
    let misapplied = outcomes.iter().filter(|o| o.misapplied > 0).count();
    let at_a_read = outcomes
        .iter()
        .filter(|o| {
            o.outcome
                .violation()
                .is_some_and(|why| why.contains("served a read"))
        })
        .count();
    let split = outcomes.iter().filter(|o| o.splits > 0).count();
    println!(
        "node: {name} caught on {caught}/{seeds} seeds by {by_check:?}, {at_a_read} of them at \
         a read; the apply check refused a write on {reached_apply}/{seeds}; a write was \
         applied in the wrong range on {misapplied}/{seeds}; the split landed on \
         {split}/{seeds}; first: {}",
        first_violation(&outcomes)
    );
    outcomes
}

/// What a routing variant's print shows of its sweep's first violation: the first 200
/// characters of the verdict of the first seed that has one, or "none". The cut is on a
/// character boundary ([`head`]): a cut at byte 200 panicked inside a `§` or a `—` and
/// failed the variant's test on a print, not on a check (issue #168).
// PROPOSED(D-124)
fn first_violation(outcomes: &[Routed]) -> &str {
    outcomes
        .iter()
        .find_map(|o| o.outcome.violation())
        .map_or("none", |why| head(why, 200))
}

/// One seed of a routing variant's sweep.
struct Routed {
    seed: u64,
    outcome: VariantOutcome,
    /// `RangeMismatchSent { at: apply }` on the run.
    at_apply: usize,
    /// Applied writes in a range the fixed map does not give the key to.
    misapplied: usize,
    /// Splits that took effect on the run (D-100).
    splits: usize,
    /// Splits done by a proposer restarted after its last (`Fault::SplitFromRestarted`).
    resumed: u64,
    /// The range layer's folds in violation over the whole run, each read on its own
    /// (D-106): the run's verdict names only the first in check order.
    tripped: BTreeSet<Fold>,
}

/// Issue #168: [`first_violation`] was a cut at byte 200, and a verdict names `§` (two
/// bytes) and `—` (three), so a verdict with either across that byte panicked the print and
/// failed its variant's test on a print, not on a check. No sweep can be relied on to land a
/// verdict there, so these verdicts are built to: each character at every offset that puts
/// byte 200 inside it. On the byte cut every one of them panics.
// PROPOSED(D-124)
#[test]
fn the_first_violation_print_cuts_a_verdict_on_a_character_boundary() {
    let routed = |why: Option<String>| Routed {
        seed: 0,
        outcome: VariantOutcome::reported(why.map_or(Ok(()), Err)),
        at_apply: 0,
        misapplied: 0,
        splits: 0,
        resumed: 0,
        tripped: BTreeSet::new(),
    };
    let mut built = 0;
    for character in ['§', '—'] {
        for inside in 1..character.len_utf8() {
            let verdict = format!(
                "{}{character} and the rest of the verdict",
                "x".repeat(200 - inside)
            );
            assert!(
                !verdict.is_char_boundary(200),
                "byte 200 is not inside {character} at offset {inside}: this case tests nothing"
            );
            let outcomes = [routed(None), routed(Some(verdict.clone()))];
            let printed = first_violation(&outcomes);
            assert_eq!(printed.chars().count(), 200, "{printed}");
            assert!(verdict.starts_with(printed), "{printed}");
            // The character byte 200 fell inside is printed whole, not cut or dropped.
            assert!(printed.contains(character), "{printed}");
            built += 1;
        }
    }
    // `§`'s one offset and `—`'s two: a loop that stopped building cases says so.
    assert_eq!(built, 3);

    // A verdict the cut does not reach is printed whole, multibyte characters and all; a
    // verdict of more than 200 characters is cut to 200 of them, not 200 bytes; the verdict
    // shown is the first seed's that has one; and a sweep with none says so.
    let short = "check 9 (§6) — a read served outside the span";
    let outcomes = [
        routed(None),
        routed(Some(short.to_string())),
        routed(Some("a later seed's verdict".to_string())),
    ];
    assert_eq!(first_violation(&outcomes), short);
    assert_eq!(
        first_violation(&[routed(Some("§—".repeat(150)))]),
        "§—".repeat(100)
    );
    assert_eq!(first_violation(&[routed(None)]), "none");
}

#[test]
fn a_server_that_trusts_a_stale_descriptor_is_caught_by_check_9_on_the_node() {
    let outcomes = routing_variant(
        "TrustStaleDescriptor",
        &[RangeVariant::TrustStaleDescriptor],
    );
    let caught = outcomes
        .iter()
        .filter(|o| o.outcome.violation().is_some())
        .count();
    // A rate, not every seed: 20 of 20 at the gate and in CI, 100 of 100 at the
    // premerge's share and 998 of 1 000 at the nightly's, and the test prints the seeds
    // it misses. The variant is caught when a range serves a read of a key outside its
    // span. At the nightly's share that happens three ways. On 992 seeds it is through
    // client 1's stale range-2 entry, before a write to the key's range has corrected
    // it: the apply check refuses the write, and the client merges the descriptors its
    // `RangeMismatch` carries. On five it is through a client's cached entry for a
    // range that split: range 2's on seeds 503, 579, 660 and 759, range 3's on 999. On
    // 282 it is a read sent to range 3 just before its split applied and served just
    // after. On the two misses, seeds 184 and 819, no read is served through a stale
    // entry at all. Every operation through one, client 1's range-2 entry or a client's
    // entry for a range that split (ranges 3 and 5 on 184, range 4 on 819), is a write
    // refused at apply, with two exceptions: on 184 client 1's cas of `k3` after range
    // 3's split, abandoned unanswered, and on 819 client 1's first operation, a read of
    // `k4` sent before range 2 had a leader, then only to followers, and abandoned
    // unserved. Seed 48, which an earlier comment named as the miss, is caught. The
    // seeds were re-derived from both clients' records in release. The variant's harm
    // is the schedule's to give (D-061: far above 5 %).
    // PROPOSED(D-108): the misses re-derived (#156), and printed.
    let missed: Vec<u64> = outcomes
        .iter()
        .filter(|o| o.outcome == VariantOutcome::Passed)
        .map(|o| o.seed)
        .collect();
    println!("node: TrustStaleDescriptor not caught on seeds {missed:?}");
    assert!(
        caught > 0,
        "TrustStaleDescriptor was caught on no seed: a stale client's read served from \
         the wrong range goes unseen"
    );
    assert_decided(outcomes.iter().map(|o| &o.outcome));
    for outcome in &outcomes {
        let Some(why) = outcome.outcome.violation() else {
            continue;
        };
        assert!(
            why.contains("serving within span") || why.contains("linearizability"),
            "seed {}: caught by something other than check 9 or the history: {why}",
            outcome.seed
        );
    }
    // The apply check refusing the trusted writes, and the resend that follows:
    // Q10's path reached on the correct apply code. A rate and not every seed,
    // because the incremental checker stops the run at check 9's first violation —
    // a read served from the wrong range — and on some seeds that read comes before
    // any trusted write reaches apply: measured at 15 of 20 at the gate and in CI, 72
    // of 100 at the premerge's share and 720 of 1 000 at the nightly's, far above
    // D-061's 5 %, so it is asserted at every tier and printed. No write was applied in
    // the wrong range: the apply check, kept by this variant, refused every one.
    let reached = outcomes.iter().filter(|o| o.at_apply > 0).count();
    assert!(
        reached > 0,
        "the apply check refused no trusted write on any seed, so Q10's path was not \
         reached: the resend under a fresh seq and its pairing were exercised on nothing"
    );
    assert!(
        outcomes.iter().all(|o| o.misapplied == 0),
        "a trusted write was applied in the wrong range, which the apply check this \
         variant keeps must refuse"
    );
}

/// `ApplyIgnoresSpan` with `TrustStaleDescriptor`, where the trusted writes land in
/// the wrong range, and alone, where its path is the split's (SHARD.md §5;
/// D-100): a write proposed under P's span before the split and appended above the
/// split's index applies as nothing on the correct node, since the apply check reads
/// the descriptor in force before its index, and applies in P under the variant —
/// check 9's "serving within span". A rate, since the schedule has to put the split's
/// index under a proposal already checked: 1 of 20 at the gate and 5 of 100 at the
/// thousand's share, D-061's 5 % on the nose, so the catch is asserted from the
/// nightly's ten thousand, whose share of a thousand sees none about once in 10^22,
/// where the thousand's share of a hundred would miss about one premerge in 170.
#[test]
fn a_server_that_ignores_the_span_at_apply_is_caught_with_trust_and_after_a_split_alone() {
    let pair = routing_variant(
        "{TrustStaleDescriptor, ApplyIgnoresSpan}",
        &[
            RangeVariant::TrustStaleDescriptor,
            RangeVariant::ApplyIgnoresSpan,
        ],
    );
    let caught = pair
        .iter()
        .filter(|o| o.outcome.violation().is_some())
        .count();
    assert_eq!(
        caught,
        pair.len(),
        "the pair was not caught on every seed: a stale client's read is served from the \
         wrong range on every seed it starts on, and its writes land there"
    );
    let by_check_9 = pair
        .iter()
        .filter(|o| {
            o.outcome
                .violation()
                .is_some_and(|why| why.contains("serving within span"))
        })
        .count();
    assert!(
        by_check_9 > 0,
        "check 9 caught the pair on no seed, so the applied write outside the span went \
         unseen by the fold written for it"
    );
    // What the second half of the pair turns off, seen directly: the apply check
    // refuses nothing on any seed, and the trusted writes land in the wrong range —
    // the writes `TrustStaleDescriptor` alone has refused at apply. The run stops at
    // check 9's first violation, which on most seeds is a read served wrongly before
    // any such write, so the misapplied writes are read off the trace against check
    // 7's map rather than waited for as the first violation; measured before
    // asserted, and printed.
    assert!(
        pair.iter().all(|o| o.at_apply == 0),
        "the apply check refused a write under ApplyIgnoresSpan, which turns it off"
    );
    let misapplied = pair.iter().filter(|o| o.misapplied > 0).count();
    assert!(
        misapplied > 0,
        "no trusted write was applied in the wrong range on any seed of the pair, so the \
         apply check's absence changed nothing the trace can see"
    );
    // Alone: the split's path. Every catch is check 9's, at a write applied in P for
    // a key the split moved to R, and the trace shows the write applied outside the
    // span on that seed; the apply check refuses nothing, since the variant turns it
    // off. The shape the variant needs, a split landed on the share, is well above
    // D-061's 5 % and asserted at every tier; the catch itself is the schedule's —
    // 1 of 20 at the gate, 5 of 100 at the thousand's share — and asserted where the
    // sample supports it, the nightly's share of a thousand (D-061; D-086's aimed arm
    // is the precedent for a 5 % catch's tier).
    let alone = routing_variant("ApplyIgnoresSpan", &[RangeVariant::ApplyIgnoresSpan]);
    assert!(
        alone.iter().all(|o| o.at_apply == 0),
        "the apply check refused a write under ApplyIgnoresSpan alone, which turns it off"
    );
    assert!(
        alone.iter().any(|o| o.splits > 0),
        "no split landed on the share, so ApplyIgnoresSpan alone had no path to be caught on"
    );
    assert_decided(alone.iter().map(|o| &o.outcome));
    for outcome in &alone {
        let Some(why) = outcome.outcome.violation() else {
            continue;
        };
        assert!(
            why.contains("serving within span"),
            "seed {}: ApplyIgnoresSpan alone was caught by something other than check 9: {why}",
            outcome.seed
        );
        assert!(
            outcome.misapplied > 0,
            "seed {}: check 9 caught a write applied outside its span that the trace read \
             against check 7's map does not show",
            outcome.seed
        );
    }
    let caught = alone
        .iter()
        .filter(|o| o.outcome.violation().is_some())
        .count();
    // Check 10 behind check 9, read fold by fold (D-106): the misapplied write
    // breaks check 9, and where the right half writes the key at the same generation, or
    // had, check 10 on the same run, which the run's verdict never names. Measured over
    // seeds 0 to 999 in release: none of 20, 2 of 100 and 25 of 1 000, every one on a seed
    // check 9 tripped too — under D-061's 5 %, so asserted from the nightly's share of a
    // thousand, which sees none about once in 10^11, beside the catch; printed at every tier.
    let by_check_10 = alone
        .iter()
        .filter(|o| o.tripped.contains(&Fold::GenerationsRise))
        .count();
    println!(
        "node: ApplyIgnoresSpan alone: check 10 in violation on {by_check_10}/{} seeds, read \
         fold by fold",
        alone.len()
    );
    for outcome in &alone {
        if outcome.tripped.contains(&Fold::GenerationsRise) {
            assert!(
                outcome.tripped.contains(&Fold::ServingWithinSpan),
                "seed {}: check 10 tripped under ApplyIgnoresSpan alone without check 9, \
                 where a key two ranges wrote at one generation needs a write applied \
                 outside its span first",
                outcome.seed
            );
        }
    }
    if seeds() >= 10_000 {
        assert!(
            caught > 0,
            "ApplyIgnoresSpan alone was caught on no seed of the share: no write proposed \
             before a split reached apply above the split's index, or the fold for it is \
             silent"
        );
        assert!(
            by_check_10 > 0,
            "check 10 tripped on no seed of ApplyIgnoresSpan alone's share: no key was \
             written by a split's two halves at one generation"
        );
    }
}

/// §10's `MetaOverwritesByArrival` on the node, whose path is the split's
/// (D-100): the split's update names P and R at generation g + 1, and an update of P's
/// old descriptor that arrives after it — a resend of a `MetaUpdate` the meta task
/// was still carrying — is left alone by the correct meta range (§1's maximum by
/// generation) and stored by the variant, where check 16 sees the generation fall.
/// Before the split every update named the first generation and the variant had no
/// path (D-098). A rate, the schedule's to give, and a low one since check 16
/// reads "from one meta index to the next" by index (D-109). It is lower still since an
/// update whose answer is lost is answered at the next copy, so that few old ones are on
/// their way when the split's lands (D-210): 5 of 1 000, where 32 were. So the catch is
/// asserted over a thousand seeds, at the premerge and the nightly (D-061). At 0.5 %
/// another thousand would see none about seven times in 1 000. If a change of the schedule
/// brings that, measure it again and do not drop it. The sharded sweep, which draws the
/// order as a fault (`Fault::MetaReorder`), asserts the catch at every tier. Below the
/// premerge this test runs the share. The split landing is asserted at every tier, and
/// the variant is seen injected by its updates each winning their whole span where the
/// correct meta range's win nothing but the split's.
#[test]
fn a_meta_range_that_stores_updates_as_they_arrive_is_caught_by_check_16_after_a_split() {
    let run = if seeds() >= 1000 {
        high_rate_share().max(1000)
    } else {
        high_rate_share()
    };
    let outcomes = routing_variant_on(
        "MetaOverwritesByArrival",
        &[RangeVariant::MetaOverwritesByArrival],
        run,
    );
    assert!(
        outcomes.iter().any(|o| o.splits > 0),
        "no split landed on the share, so MetaOverwritesByArrival had no path to be caught on"
    );
    assert_decided(outcomes.iter().map(|o| &o.outcome));
    for outcome in &outcomes {
        let Some(why) = outcome.outcome.violation() else {
            continue;
        };
        assert!(
            why.contains("meta never goes back"),
            "seed {}: MetaOverwritesByArrival was caught by something other than check 16: {why}",
            outcome.seed
        );
        assert!(
            outcome.splits > 0,
            "seed {}: check 16 saw meta's generation fall on a seed with no split, where \
             every update names the first generation",
            outcome.seed
        );
    }
    let caught = outcomes
        .iter()
        .filter(|o| o.outcome.violation().is_some())
        .count();
    if seeds() >= 1000 {
        assert!(
            caught > 0,
            "MetaOverwritesByArrival was caught on no seed of the thousand: no update of a \
             split's parent at its old generation arrived after the split's, or check 16 \
             is silent"
        );
    }
    let variant = raft::run_on_the_node(
        1,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]),
    );
    let correct = correct(1);
    let (applies, took) = raft::meta_applies_of(&variant.records);
    let (applies_correct, took_correct) = raft::meta_applies_of(&correct.records);
    let splits_correct = raft::splits_of(&correct.records).applied;
    println!(
        "node: MetaOverwritesByArrival on seed 1: {applies} meta applies after the \
         bootstrap, {took} of them winning their span, against {took_correct} of \
         {applies_correct} on the correct node, whose {splits_correct} split is what they \
         are"
    );
    assert!(
        applies > 0 && took == applies && took_correct < applies_correct,
        "the variant was not seen injected: its updates should each win their whole span \
         where the correct meta range's resends win nothing"
    );
}

/// §10's `IdBlockResumed` on the node, caught by check 18's range-id clause at the
/// first apply of a split whose right half was named before (SHARD.md §5, Q17; §10;
/// D-100), on the schedule's shape for it: the node that proposed the last
/// split done, crashed and restarted, handed the lead of a range that split did not
/// cut and asked to split it (`Fault::SplitFromRestarted`). The correct node's new run
/// draws a fresh block for the second split; the variant resumes its record's block
/// from the first id, the one the first split took. Caught at every tier — 14 of 20 at
/// the gate, 71 of 100 at the thousand's share, a sample of twenty at that rate
/// seeing none about once in 10^10; the shape reached — a second split done by the restarted
/// proposer — is asserted at every tier too; and the variant is seen injected by
/// range 0 granting its nodes fewer blocks than the correct node's over the same
/// crashes, since a restarted node that resumes a block asks for no refill.
///
/// Re-measured on D-137's tree, where check 18 compares the run that led the split and
/// not only its node: caught by any check on 18 of 20, 85 of 100 and 783 of 1 000, by
/// check 18's range-id clause on 17, 77 and 712, and the restarted proposer's second split
/// done on 9, 37 and 306. The schedules have moved since the figures above were taken, so they are not this
/// tree's before; the sharded sweep's, taken on one tree, are (PROPOSED D-137).
#[test]
fn a_node_that_resumes_another_runs_block_of_ids_is_caught_after_a_split() {
    let outcomes = routing_variant("IdBlockResumed", &[RangeVariant::IdBlockResumed]);
    let resumed = outcomes.iter().filter(|o| o.resumed > 0).count();
    println!(
        "node: IdBlockResumed: a restarted proposer's second split was done on {resumed}/{} \
         seeds",
        outcomes.len()
    );
    assert!(
        resumed > 0,
        "no restarted proposer's second split was done on the share, so IdBlockResumed had \
         no id to take twice: the schedule's shape for it (SHARD.md §10) was not reached"
    );
    // The catch is check 18's range-id clause's — a right half a creation or a split
    // named before, or two grants of one id — and not any `descriptor lineage:`
    // violation, which a wrong generation or wrong voters also begin with (issue #141).
    // Re-measured over seeds 0 to 999 in release, the shares of the gate, the premerge
    // and the nightly: 12 of the first twenty, 58 of the first hundred and 499 of the
    // thousand, the loose predicate's own figures, since every `descriptor lineage:`
    // verdict of the variant's runs is the freshness failure; the narrowing moves no count
    // and makes the attribution what it says. The run's verdict names another check
    // first on 129 of the 628 seeds the variant is caught on — state machine safety on
    // 90, check 9 on 16, log matching on 11, commit by current term on 8, check 7 on 3,
    // check 16 on 1 — and check 18's clause trips beneath every one of them, read fold by
    // fold (`the_range_layers_folds_agree_one_by_one_and_checks_18_and_8_trip_under_id_block_resumed`).
    // With the run compared (PROPOSED D-137), the run's words are that clause too, and the
    // figures on its tree are above.
    // D-106: IdBlockResumed's catch narrowed to check 18's range-id clause.
    let by_check_18 = outcomes
        .iter()
        .filter(|o| o.outcome.violation().is_some_and(by_the_range_id_clause))
        .count();
    println!(
        "node: IdBlockResumed: caught by check 18's range-id clause on {by_check_18}/{}, \
         by any check on {}",
        outcomes.len(),
        outcomes
            .iter()
            .filter(|o| o.outcome.violation().is_some())
            .count()
    );
    assert!(
        by_check_18 > 0,
        "IdBlockResumed was caught by check 18's range-id clause on no seed of the share: \
         the second split's right half is not the id the first took, or the clause is silent \
         (SHARD.md §12's wrong-if: no variant ships uncaught)"
    );
    // Seen injected: over the first seeds of the share, the variant's nodes are
    // granted fewer blocks than the correct node's, and its restarted nodes with a
    // record to resume ask for none.
    let seeds = high_rate_share().min(20);
    let (variant_grants, correct_grants, restarts): (usize, usize, usize) = sweep(seeds, |seed| {
        let variant = raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::IdBlockResumed]),
        );
        let correct = correct(seed);
        let restarts = correct.count(|e| matches!(e, TraceEvent::NodeCrashed { .. }));
        (
            raft::ids_leased_of(&variant.records).0,
            raft::ids_leased_of(&correct.records).0,
            restarts,
        )
    })
    .into_iter()
    .fold((0, 0, 0), |a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2));
    println!(
        "node: IdBlockResumed over {seeds} seeds: range 0 granted {variant_grants} blocks to \
         the variant's nodes against {correct_grants} to the correct node's, over {restarts} \
         crashes"
    );
    assert!(
        variant_grants < correct_grants,
        "the variant was not seen injected: its restarted nodes should resume their \
         record's block and ask for no refill, so range 0 should grant them fewer blocks \
         ({variant_grants}) than the correct node's ({correct_grants})"
    );
}

/// One right half a split created on a voter of its parent, read off its
/// `RangeCreated { cause: split }`, against the draws of its node's stream for it.
struct RightHalfDraw {
    /// The node that created it.
    node: ananke_env::NodeId,
    /// The right half.
    range: u64,
    /// The incarnation it was created with.
    incarnation: u64,
    /// Which of the stream's draws the incarnation is, counting from 1, among the draws
    /// the creation could have taken (see [`right_half_draws`]); `None` for none of them.
    position: Option<usize>,
}

/// Every right half a split created over `records`, each matched against the draws
/// that its node's stream for it, `n{id}/r{range}/protocol` (`Environment::range_rng`),
/// gives under `seed`.
///
/// The stream is read off a fresh simulation of the same seed, through the call the
/// node makes, and a fresh one for each creation since `range_rng` hands back one shared
/// stream: a range's stream is made from the seed and its name the first time it is
/// asked for and draws from no other stream (D-017, PROPOSED D-057), so its values are
/// the run's whatever else the run drew.
///
/// Under `IncarnationPerRangeStream` the split's draw is the stream's first on the
/// node. The right half's id is fresh from a block (Q17), and nothing on a node draws
/// from its stream before that node's apply of the split: a placeholder draws nothing,
/// and a placeholder's install, which does, is refused while the node's parent still
/// covers the right half (Q27). In the apply the incarnation is drawn before the core's
/// seed (`ServerApplier::split`). The one way past it is an apply that drew and never
/// reached its synced batch, which only a crash of the node interrupts: the restarted
/// node applies the split again and draws again, and only the second is traced. So a
/// creation is matched against the stream's first `1 + c` draws, `c` the crashes of its
/// node the trace holds before it.
fn right_half_draws(seed: u64, records: &[TraceRecord]) -> Vec<RightHalfDraw> {
    use ananke_env::{Environment, Rng};
    let mut crashes: BTreeMap<ananke_env::NodeId, usize> = BTreeMap::new();
    let mut out = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::NodeCrashed { node } => *crashes.entry(*node).or_default() += 1,
            TraceEvent::RangeCreated {
                range,
                cause: ananke_env::RangeCause::Split,
                incarnation,
                ..
            } => {
                let Some(node) = record.node else {
                    continue;
                };
                let mut sim = ananke_env::sim::Sim::new(ananke_env::sim::SimConfig::new(seed));
                let mut at = sim.add_node();
                while at < node {
                    at = sim.add_node();
                }
                let stream = sim.env(at).range_rng(*range);
                // The floor the apply puts under every draw (Q26).
                let draws: Vec<u64> = (0..=crashes.get(&node).copied().unwrap_or(0))
                    .map(|_| {
                        stream
                            .next_u64()
                            .max(ananke_raft::store::FIRST_INCARNATION + 1)
                    })
                    .collect();
                out.push(RightHalfDraw {
                    node,
                    range: *range,
                    incarnation: *incarnation,
                    position: draws
                        .iter()
                        .position(|draw| draw == incarnation)
                        .map(|at| at + 1),
                });
            }
            _ => {}
        }
    }
    out
}

/// `IncarnationPerRangeStream` at a split's right half: every right half a split
/// creates on a voter of its parent restates the incarnation its node's stream for it,
/// `n{id}/r{range}/protocol`, draws first, and the correct node's restates a number no
/// such draw gives, the node generator's (SHARD.md §8, Q26; issue #160).
///
/// The variant is read at three sites of a creation. The directed refusal scenario
/// asserts the first, Q15's re-seed (`sim/tests/ranges.rs`). This is the second, a
/// split's apply (`ServerApplier::split`, D-100), which only a scenario that
/// splits reaches and which no test ran until now: D-108's M6, the split's draw reading
/// the correct set, failed nothing. The third, a placeholder's install
/// (D-109), this test does not read (D-123). Nothing downstream can see what the
/// variant draws at a split: `range_rng` continues across draws, handles and restarts,
/// so it repeats no incarnation, and a right half is new on every node anyway. So what
/// is asserted is the draw itself, as the refusal test asserts the re-seed's, on both
/// systems: the variant's draw is the stream's, and the correct node's is not.
///
/// Measured before asserted (D-061), in release over seeds 0 to 999 on both systems: a
/// split creates a right half on 20 of the first twenty seeds, 100 of the first hundred
/// and 999 of the thousand (seed 680 lands no split). That is far above D-061's 5 %, so
/// the reach is asserted at every tier, over [`high_rate_share`] as every instrument on
/// the node caught at a high rate runs. The draws are asserted of every creation, at no
/// rate: every one of the variant's 4 871 creations is its stream's first draw, 2 442 of
/// them on a node that had crashed before it, and none of the correct node's 4 854 is a
/// draw of that stream. So no seed of the thousand needs [`right_half_draws`]'s allowance
/// for a crash: it is reasoned from the apply, for the schedule that lands a crash there.
// PROPOSED(D-108): the instrument at its second site.
// D-123
#[test]
fn a_splits_right_half_draws_its_incarnation_from_its_ranges_stream_under_the_instrument() {
    let seeds = high_rate_share();
    let instrument = RangeVariants::of(&[RangeVariant::IncarnationPerRangeStream]);
    let runs: Vec<(Vec<RightHalfDraw>, Vec<RightHalfDraw>)> = sweep(seeds, |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            instrument,
        );
        (
            right_half_draws(seed, &report.records),
            right_half_draws(seed, &correct(seed).records),
        )
    });
    let variant_seeds = runs.iter().filter(|(of, _)| !of.is_empty()).count();
    let correct_seeds = runs.iter().filter(|(_, of)| !of.is_empty()).count();
    let mut positions: BTreeMap<Option<usize>, usize> = BTreeMap::new();
    for draw in runs.iter().flat_map(|(of, _)| of) {
        *positions.entry(draw.position).or_default() += 1;
    }
    let correct_created = runs.iter().map(|(_, of)| of.len()).sum::<usize>();
    let correct_on_the_stream = runs
        .iter()
        .flat_map(|(_, of)| of)
        .filter(|draw| draw.position.is_some())
        .count();
    println!(
        "node: IncarnationPerRangeStream: right halves created by a split on {variant_seeds}/\
         {seeds} seeds, {} in all, by which draw of their node's stream for them {positions:?}; \
         the correct node's on {correct_seeds}/{seeds} seeds, {correct_created} in all, \
         {correct_on_the_stream} of them a draw of that stream",
        positions.values().sum::<usize>(),
    );
    assert!(
        variant_seeds > 0 && correct_seeds > 0,
        "no split created a right half on a voter on any of {seeds} seeds (the variant's on \
         {variant_seeds}, the correct node's on {correct_seeds}), so the split's draw was not \
         reached and this test asserts nothing"
    );
    for (seed, (variant, correct)) in (0u64..).zip(&runs) {
        for draw in variant {
            assert!(
                draw.position.is_some(),
                "seed {seed}: under IncarnationPerRangeStream node {} created right half {} with \
                 incarnation {}, which no draw of its stream for the range gives: the split's \
                 draw does not read the variant (issue #160)",
                draw.node,
                draw.range,
                draw.incarnation
            );
        }
        for draw in correct {
            assert!(
                draw.position.is_none(),
                "seed {seed}: the correct node {} created right half {} with incarnation {}, its \
                 stream's draw {:?} for the range, where SHARD.md §8 draws it from the node's \
                 generator (Q26)",
                draw.node,
                draw.range,
                draw.incarnation,
                draw.position
            );
        }
    }
}

#[test]
fn a_client_that_ignores_a_mismatch_is_caught_by_check_17_on_the_node() {
    let outcomes = routing_variant(
        "ClientIgnoresMismatch",
        &[RangeVariant::ClientIgnoresMismatch],
    );
    let seeds = outcomes.len();
    let by_check_17 = outcomes
        .iter()
        .filter(|o| {
            o.outcome
                .violation()
                .is_some_and(|why| why.contains("client refreshes"))
        })
        .count();
    assert_eq!(
        by_check_17, seeds,
        "ClientIgnoresMismatch was not caught by check 17 on every seed: every other \
         client starts stale and resends without merging"
    );
}

// --- The range layer's folds under the equivalence test, fold by fold (SHARD.md §11,
// raft 12; §12 Stage C's exit; D-106) ---

/// How many seeds a pair's comparison runs: the hundred the one-group checker is
/// compared over (D-046), the gate's twenty at the gate.
// D-106: the range layer's folds compared fold by fold, per pair.
fn range_folds_compared() -> u64 {
    seeds().min(100)
}

/// What one seed's comparison found: the folds in violation over the whole run, each
/// with its own words, the folds its checker asks, and whether a split took effect on the
/// run — the shape the split's variants need before any of them has anything to break.
#[derive(Debug, Default)]
struct FoldsFound {
    tripped: BTreeMap<Fold, String>,
    /// A fold the checker does not ask says `Ok` having judged nothing, and is printed as
    /// not asked ([`invariants::Checker::asks`], D-168).
    asked: BTreeSet<Fold>,
    split: bool,
}

/// A checker folded over a prefix of a run from its first record: [`invariants::folded`],
/// or [`invariants::folded_for_moves`] where the run places or moves replicas, which asks
/// check 15 too (D-168).
type WholeFold = fn(&[TraceRecord]) -> invariants::Checker;

/// One run's comparison, **fold by fold**: at eight prefixes, a checker fed the
/// records thirty-seven at a time against the checker folded over the whole prefix from
/// the first record (`invariants::folded`) — each fold's own verdict the same `Ok` or
/// `Err` in the same words, and the checker's verdict, which stops a run, the same too.
/// A fold's violation is in its own words ([`Fold::words`]) and latched: once a prefix
/// shows it, every later prefix shows the same one.
///
/// Until D-106 the comparison was of the checker's one verdict, the first
/// violation in check order, so a fold behind another — check 10 behind check 9 on the
/// same misapplied write — was compared on nothing but the first fold's words.
// D-106: the range layer's folds compared fold by fold, per pair.
fn compare_range_folds(
    seed: u64,
    system: &str,
    records: &[TraceRecord],
) -> Result<FoldsFound, String> {
    compare_range_folds_with(seed, system, records, invariants::folded)
}

/// [`compare_range_folds`] with `whole_fold` as the fold over a prefix. Over no record it is
/// the checker fed in chunks, so the two ask the same folds.
// D-168
fn compare_range_folds_with(
    seed: u64,
    system: &str,
    records: &[TraceRecord],
    whole_fold: WholeFold,
) -> Result<FoldsFound, String> {
    let mut incremental = whole_fold(&[]);
    let mut fed = 0;
    let mut found = FoldsFound {
        asked: Fold::ALL
            .into_iter()
            .filter(|fold| incremental.asks(*fold))
            .collect(),
        split: raft::splits_of(records).applied > 0,
        ..FoldsFound::default()
    };
    for step in 1..=FOLD_PREFIXES {
        let stop = records.len() * step / FOLD_PREFIXES;
        while fed < stop {
            let next = (fed + FOLD_CHUNK).min(stop);
            incremental.extend(&records[fed..next]);
            fed = next;
        }
        let whole = whole_fold(&records[..stop]);
        let at = |what: String| {
            format!(
                "seed {seed}: under {system}, over the first {stop} of {} records, {what}",
                records.len()
            )
        };
        for fold in Fold::ALL {
            let in_chunks = incremental.verdict_of(fold);
            let over_the_prefix = whole.verdict_of(fold);
            if in_chunks != over_the_prefix {
                return Err(at(format!(
                    "{fold} fed in chunks said {in_chunks:?} and folded over the whole prefix \
                     said {over_the_prefix:?}"
                )));
            }
            match (over_the_prefix, found.tripped.get(&fold)) {
                (Err(words), _) if !words.starts_with(fold.words()) => {
                    return Err(at(format!(
                        "{fold} reported a violation in words not its own: {words}"
                    )));
                }
                (Err(words), Some(before)) if words != *before => {
                    return Err(at(format!(
                        "{fold}'s violation moved from {before:?} to {words:?}: a fold \
                         returns at its first violation"
                    )));
                }
                (Err(words), None) => {
                    found.tripped.insert(fold, words);
                }
                (Ok(()), Some(before)) => {
                    return Err(at(format!(
                        "{fold} was in violation at an earlier prefix ({before:?}) and is not \
                         at this one"
                    )));
                }
                _ => {}
            }
        }
        if incremental.verdict() != whole.verdict() {
            return Err(at(format!(
                "the checker fed in chunks said {:?} and folded over the whole prefix said {:?}",
                incremental.verdict(),
                whole.verdict()
            )));
        }
    }
    Ok(found)
}

/// Runs `system` over `seeds` seeds, compares the range layer's folds fold by fold on
/// every run, fails on any disagreement, and prints each fold's trip count over the
/// seeds compared, with the first violation of each, so a comparison that saw only
/// `Ok` of a fold is visible at every tier. A fold the checker does not ask is printed as
/// not asked, and not as `Ok` on every seed (D-168). `run` gives a run's records as its scenario
/// holds them: shared, or a vector of its own (D-264).
// D-106: the range layer's folds compared fold by fold, per pair.
fn range_folds_under<T: Deref<Target = [TraceRecord]>>(
    system: &str,
    seeds: u64,
    run: impl Fn(u64) -> T + Sync + Send,
) -> Vec<FoldsFound> {
    range_folds_with(system, seeds, invariants::folded, run)
}

/// [`range_folds_under`] with check 15 asked too, as the sharded sweep asks it for the moves
/// it will draw. It draws none yet, so the check has nothing there that it could catch.
// D-168
fn range_folds_for_moves<T: Deref<Target = [TraceRecord]>>(
    system: &str,
    seeds: u64,
    run: impl Fn(u64) -> T + Sync + Send,
) -> Vec<FoldsFound> {
    range_folds_with(system, seeds, invariants::folded_for_moves, run)
}

/// [`range_folds_under`] and [`range_folds_for_moves`], by the fold over a prefix.
fn range_folds_with<T: Deref<Target = [TraceRecord]>>(
    system: &str,
    seeds: u64,
    whole_fold: WholeFold,
    run: impl Fn(u64) -> T + Sync + Send,
) -> Vec<FoldsFound> {
    let outcomes: Vec<Result<FoldsFound, String>> = sweep(seeds, |seed| {
        compare_range_folds_with(seed, system, &run(seed), whole_fold)
    });
    let mismatches: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    if let Err(mismatch) = verdict(&mismatches) {
        panic!("{mismatch}");
    }
    let found: Vec<FoldsFound> = outcomes.into_iter().map(Result::unwrap).collect();
    let tripped: Vec<String> = Fold::ALL
        .iter()
        .map(|fold| {
            if !found.iter().any(|seed| seed.asked.contains(fold)) {
                return format!("{fold} not asked");
            }
            format!("{fold} {}/{seeds}", tripped_on(&found, *fold))
        })
        .collect();
    let first: BTreeMap<Fold, &str> = Fold::ALL
        .iter()
        .filter_map(|fold| {
            found.iter().find_map(|seed| {
                seed.tripped
                    .get(fold)
                    .map(|words| (*fold, head(words, 160)))
            })
        })
        .collect();
    println!(
        "range folds: {system}: {seeds} seeds compared fold by fold at {FOLD_PREFIXES} prefixes; \
         in violation over the run: {}; a split took effect on {}/{seeds}; first of each: \
         {first:?}",
        tripped.join(", "),
        found.iter().filter(|seed| seed.split).count()
    );
    found
}

/// The first `chars` characters of `words`, cut on a character boundary: a verdict
/// names `§` and `—`, which a cut by bytes can split.
fn head(words: &str, chars: usize) -> &str {
    words
        .char_indices()
        .nth(chars)
        .map_or(words, |(at, _)| &words[..at])
}

/// How many of `found` show `fold` in violation.
fn tripped_on(found: &[FoldsFound], fold: Fold) -> usize {
    found
        .iter()
        .filter(|seed| seed.tripped.contains_key(&fold))
        .count()
}

/// The records of the raft sweep's arms on the node under the range layer's `taken`.
fn node_records(seed: u64, taken: &[RangeVariant]) -> Trace {
    raft::run_on_the_node(
        seed,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::of(taken),
    )
    .records
}

/// The range layer's folds fold by fold on the correct node (SHARD.md §12, Stage C's
/// exit: "check 7 runs under the test over the correct system and this stage's
/// variants"), each fed in chunks against its fold over the whole prefix; and no fold
/// that stops a run trips ([`Fold::VERDICT`]), which the correct node's sweep asserts
/// of the checker's one verdict on every seed. Check 7 runs here and under every pair
/// below; no variant of Stage C's §10 set trips it. `SplitNotAtomicWithDescriptor` does, on a
/// crash at a split's apply, and `AnyFreshNodeBootstraps`, D-096's instrument, on the
/// membership scenario, both below.
///
/// **Check 8** runs here and under every pair below too, its clauses a fold each
/// (D-107, D-116, D-128). Its install clause trips on no run of the correct node; its
/// tripping variant is `ReseedMakesUserRanges`, on a directed case of `ranges::ways`
/// (`the_range_layers_folds_agree_one_by_one_and_check_8_trips_under_reseed_makes_user_ranges`).
/// Its created-twice clause stops a run and is asserted absent
/// here with the others ([`Fold::VERDICT`]), and its comparison in violation comes with
/// `IdBlockResumed`
/// (`the_range_layers_folds_agree_one_by_one_and_checks_18_and_8_trip_under_id_block_resumed`).
/// Its right half's clause, under the owner's reading R, stops no run and is asserted
/// absent here beside the stopping folds, as the correct node's sweep asserts it
/// (PROPOSED D-141); its pinned seeds, 2388 as it was found and 263
/// ([`right_half_runs`]), planted, are compared fold by fold whatever the tier, out of the tier's own
/// comparison at the gate's twenty and inside it from CI's hundred, asserting the clause's
/// words there: the comparison is held in violation, where a fold fed in chunks that lost
/// its state between them reads `Ok` (#166's review, N7). Its comparison in violation under
/// a variant comes with its instrument, `RestartDropsRightHalves`
/// (`the_range_layers_folds_agree_one_by_one_and_check_8_trips_under_restart_drops_right_halves`,
/// PROPOSED D-141), on these same seeds: the absence asserted here is that pair's correct
/// half. Its overlap
/// clause trips on no run of this tree, so its comparison in violation comes with its
/// tripping variant, S9's `SnapshotOverlapsReplica` (SHARD.md §12), on `sim/split.rs` (i)
/// (`the_range_layers_folds_agree_one_by_one_and_check_8_trips_under_snapshot_overlaps_replica`,
/// D-110).
///
/// **Check 19** runs here and under every pair below, and stops a run, so it is asserted absent
/// on every compared seed with the others ([`Fold::VERDICT`]); its comparison in violation comes
/// with its instrument, `SplitLeavesGap`, as the owner ruled on D-093
/// (`the_range_layers_folds_agree_one_by_one_and_check_19_trips_under_split_leaves_gap`,
/// PROPOSED D-140).
///
/// No tier compares a thousand seeds. That was done once by hand: over seeds 0 to 999 both forms say the
/// same of every fold, and no fold trips (D-262).
// D-106: the range layer's folds compared fold by fold, per pair.
// D-107: check 8's two clauses among them.
// PROPOSED(D-140): and check 19.
#[test]
fn the_range_layers_folds_agree_one_by_one_on_the_correct_node() {
    let compared = range_folds_compared();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let found = range_folds_under("the correct node", compared, |seed| {
        let records = node_records(seed, &[]);
        let had = invariants::judged(&records);
        *tally(&judged) += had;
        records
    });
    println!(
        "range folds, the correct node: {}",
        judged.into_inner().unwrap()
    );
    for (seed, outcome) in found.iter().enumerate() {
        let stopping = stopping_folds(outcome);
        assert!(
            stopping.is_empty(),
            "seed {seed}: the correct node tripped {stopping:?}"
        );
    }
    assert!(
        found.iter().any(|seed| seed.split),
        "no split took effect on the correct node's compared seeds, so check 18's split \
         clause and every fold reading a split's descriptors compared nothing of one"
    );
    // PROPOSED(D-141): under reading R the clause is asserted absent on the correct node:
    // the correct half of `RestartDropsRightHalves`'s pair, on these same seeds. Asked
    // before the pinned seed's planting below (seed 2388 since PROPOSED D-127), so a node
    // that trips the clause fails here, in the clause's words.
    let on: Vec<usize> = found
        .iter()
        .enumerate()
        .filter(|(_, outcome)| outcome.tripped.contains_key(&Fold::RightHalf))
        .map(|(seed, _)| seed)
        .collect();
    println!(
        "range folds: the correct node: check 8's right half's clause under reading R \
         (PROPOSED D-141), asserted absent, in violation on seeds {on:?} of the {compared} \
         compared"
    );
    assert!(
        on.is_empty(),
        "the correct node tripped check 8's right half's clause under reading R on seeds \
         {on:?}, first: {:?} (PROPOSED D-141)",
        on.first()
            .and_then(|seed| found[*seed].tripped.get(&Fold::RightHalf))
    );
    // D-107: check 8's right half's clause, compared in violation at every
    // tier.
    // With the placeholders the correct node's pinned seed holds the clause: its voter gets
    // its right half through its placeholder before its restart
    // (`seed_2388_a_voter_installed_past_a_split_gets_its_right_half_through_its_placeholder`;
    // seed 45 until PROPOSED D-127). So the shape is planted on that seed's own trace, the
    // voter's creation and restatements of the right half taken out, and compared there at
    // every tier (D-109). Under reading R that voter, installed past the split, owes
    // no R at its restatement, so the planting also takes out its installs of the parent: its
    // restatement past the split then reads as an apply of it (PROPOSED D-141).
    for (pin, run) in right_half_runs() {
        let (seed, node, parent, _, right) = pin;
        let planted = without_the_right_half(&run.records, node, parent, right);
        let words = compare_range_folds(
            seed,
            "the correct node's pinned seed with its voter's right half taken out",
            &planted,
        )
        .unwrap_or_else(|mismatch| panic!("{mismatch}"))
        .tripped
        .get(&Fold::RightHalf)
        .cloned();
        assert_eq!(
            words.as_deref(),
            Some(right_half_pinned_words(pin).as_str()),
            "seed {seed} with node {node}'s right half {right} taken out: check 8's right half's \
             clause was not compared in violation in its pin's shape, so the planting no longer \
             makes the shape it was written for"
        );
        println!(
            "range folds: the correct node: check 8's right half's clause compared in violation on \
             the pinned seed {seed} planted, at every tier"
        );
    }
}

/// The folds of `outcome` in violation that stop a run ([`Fold::VERDICT`]): every one
/// but check 8's right half's clause, which is not in the checker's verdict and is asserted
/// apart where a scenario asks it (PROPOSED D-107, D-141).
// D-107
fn stopping_folds(outcome: &FoldsFound) -> BTreeMap<Fold, &str> {
    outcome
        .tripped
        .iter()
        .filter(|(fold, _)| Fold::VERDICT.contains(fold))
        .map(|(fold, words)| (*fold, words.as_str()))
        .collect()
}

/// Whether check 9's violation is at an apply — a write applied outside the span of
/// its range's descriptor in force before its index — and not at a read's serving.
fn at_apply(violation: &str) -> bool {
    violation.contains("(SHARD.md §3, at apply)")
}

/// Checks 9 and 10 against `ApplyIgnoresSpan` (SHARD.md §12, Stage C's exit), which
/// turns the apply check off, compared on two systems:
///
/// - **With `TrustStaleDescriptor`**, D-097's instrument: the server proposes a stale
///   client's write in the range the client named, and with the apply check off it
///   applies there, outside that range's span — check 9 at the apply, where the read
///   check `TrustStaleDescriptor` also turns off has not tripped it first, and check 10
///   once the key's owner and the wrong range have both written it at the first
///   generation. `TrustStaleDescriptor` alone applies no such write (its own test
///   asserts it) and trips check 10 on no seed (asserted beside it), so every check-10
///   trip here, and every check-9 trip at an apply, is the apply check's absence.
/// - **Alone**, §10's path through the split: a write proposed under P's span and
///   appended above the split's index applies in P — check 9 — and where R has written
///   the key at the same generation, or writes it next, check 10. Before D-106
///   every such catch read as check 9's, the first in check order, and check 10 had
///   never been seen to trip on any run.
///
/// Measured before asserted, over seeds 0 to 999 of this tree in release (the first
/// twenty, the first hundred, all thousand). With trust: check 9 at an apply on 2, 9 and
/// 112, check 10 on 4, 25 and 210 — so both are asserted from CI's hundred compared
/// seeds, which miss them about once in 10^5 and 10^10 redraws, and not at the gate's
/// twenty, which would miss check 9's about once in ten (D-061). Alone: check 9 on 1, 5
/// and 82, check 10 on 1, 3 and 26, every one of the 26 on a seed check 9 tripped too;
/// check 10's 2.6 % is under D-061's 5 % and the comparison never sees a thousand seeds
/// of it, so alone's trips are printed at every tier and not asserted, and the variant's
/// own catch stays asserted from the nightly's share (D-100); the split it needs, which
/// took effect on 999 of the 1 000, is asserted at every tier. On the sharded sweep's
/// trace the variant alone trips both far more often, and the comparison there asserts
/// them at every tier (the test below, PROPOSED D-148).
// D-106: the range layer's folds compared fold by fold, per pair.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_checks_9_and_10_trip_under_apply_ignores_span() {
    let compared = range_folds_compared();
    let with_trust = range_folds_under(
        "{TrustStaleDescriptor, ApplyIgnoresSpan}",
        compared,
        |seed| {
            node_records(
                seed,
                &[
                    RangeVariant::TrustStaleDescriptor,
                    RangeVariant::ApplyIgnoresSpan,
                ],
            )
        },
    );
    let at_an_apply = with_trust
        .iter()
        .filter(|seed| {
            seed.tripped
                .get(&Fold::ServingWithinSpan)
                .is_some_and(|words| at_apply(words))
        })
        .count();
    println!(
        "range folds: {{TrustStaleDescriptor, ApplyIgnoresSpan}}: check 9 at an apply on \
         {at_an_apply}/{compared}"
    );
    if seeds() >= 100 {
        assert!(
            at_an_apply > 0,
            "check 9 tripped at an apply on no compared seed of {{TrustStaleDescriptor, \
             ApplyIgnoresSpan}}'s {compared}: the misapplied writes went unseen by the fold \
             written for them"
        );
        assert!(
            tripped_on(&with_trust, Fold::GenerationsRise) > 0,
            "check 10 tripped on no compared seed of {{TrustStaleDescriptor, \
             ApplyIgnoresSpan}}'s {compared}: a key written by two ranges at one generation \
             went unseen"
        );
    }
    let alone = range_folds_under("ApplyIgnoresSpan", compared, |seed| {
        node_records(seed, &[RangeVariant::ApplyIgnoresSpan])
    });
    assert!(
        alone.iter().any(|seed| seed.split),
        "no split took effect on the compared seeds, so ApplyIgnoresSpan alone had no write \
         to misapply"
    );
    for (seed, found) in alone.iter().enumerate() {
        if let Some(words) = found.tripped.get(&Fold::ServingWithinSpan) {
            assert!(
                at_apply(words),
                "seed {seed}: ApplyIgnoresSpan alone tripped check 9 at a read, which it does \
                 not touch: {words}"
            );
        }
    }
}

/// Checks 9 and 10 against `ApplyIgnoresSpan` **alone**, over the sharded sweep's own trace
/// (SHARD.md §12, Stage C's exit), what §10's row says the variant needs: the sharded
/// sweep's split under a pending right-half burst. A write proposed under P's span and
/// appended above the split's index applies in P, outside its span — check 9 at the apply
/// — and where R has written the key at the same generation, or writes it next, check 10.
/// Each run is taken to its end (`shard::run_to_the_end`), since check 9 would otherwise
/// stop it at the first misapplied write, before R writes the key where R writes it next:
/// stopped there, check 10 trips on 1 of the gate's twenty and 9 of the first hundred.
/// On the node sweep's arms, whose runs stop at their first violation, the variant alone
/// trips check 9 at an apply on 2 of the first twenty, 12 of the first hundred and 74 of
/// the thousand of this tree, and check 10 on 2, 5 and 22; the comparison above asserts
/// neither catch of it, and both only with `TrustStaleDescriptor` and from CI's hundred.
///
/// Measured before asserted, on this tree in release, the compared seeds being the tier's
/// first hundred at most: check 9 at an apply on 17 of the gate's twenty and 83 of the
/// first hundred, check 10 on 17 and 78, every check-10 trip on a seed check 9 tripped at
/// an apply too; check 9 first at a read and every other fold on none; a split on every
/// seed. Both catches are asserted at every tier, where twenty seeds at check 10's 78 %
/// miss it about once in 10^13 redraws (D-061). That check 9 never trips first at a read
/// is asserted of every compared seed, as the comparison above asserts it of its own runs
/// of the variant alone: the variant does not touch the read path, so a read served out
/// of span here is the read path's defect. Check 9 keeps its first violation only, so a
/// read out of span after a misapplied write on the same seed is not seen here.
// PROPOSED(D-148)
#[test]
fn the_range_layers_folds_agree_one_by_one_and_checks_9_and_10_trip_under_apply_ignores_span_on_the_sharded_sweep()
 {
    let compared = range_folds_compared();
    let found = range_folds_for_moves("ApplyIgnoresSpan on the sharded sweep", compared, |seed| {
        ananke_sim::shard::run_to_the_end(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::ApplyIgnoresSpan]),
        )
        .checked
        .records
    });
    let at_an_apply = found
        .iter()
        .filter(|seed| {
            seed.tripped
                .get(&Fold::ServingWithinSpan)
                .is_some_and(|words| at_apply(words))
        })
        .count();
    let by_check_10 = tripped_on(&found, Fold::GenerationsRise);
    println!(
        "range folds: ApplyIgnoresSpan on the sharded sweep: check 9 at an apply on \
         {at_an_apply}/{compared}, check 10 on {by_check_10}/{compared}"
    );
    for (seed, seen) in found.iter().enumerate() {
        if let Some(words) = seen.tripped.get(&Fold::ServingWithinSpan) {
            assert!(
                at_apply(words),
                "seed {seed}: ApplyIgnoresSpan alone tripped check 9 at a read on the sharded \
                 sweep, which the variant does not touch: {words}"
            );
        }
    }
    assert!(
        at_an_apply > 0,
        "check 9 tripped at an apply on no compared seed of ApplyIgnoresSpan's {compared} on \
         the sharded sweep: the writes applied outside their range's span went unseen by the \
         fold written for them"
    );
    assert!(
        by_check_10 > 0,
        "check 10 tripped on no compared seed of ApplyIgnoresSpan's {compared} on the sharded \
         sweep: a key written by two ranges at one generation went unseen"
    );
}

/// Check 9 against `TrustStaleDescriptor` (SHARD.md §12, Stage C's exit): a stale
/// client's read served from the wrong range. Measured: 998 of seeds 0 to 999, 100 of
/// the first hundred, 20 of the first twenty — asserted at every tier; and check 10 on
/// none of the thousand, asserted on every seed.
// D-106: the range layer's folds compared fold by fold, per pair.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_9_trips_under_trust_stale_descriptor() {
    let seeds = range_folds_compared();
    let found = range_folds_under("TrustStaleDescriptor", seeds, |seed| {
        node_records(seed, &[RangeVariant::TrustStaleDescriptor])
    });
    assert!(
        tripped_on(&found, Fold::ServingWithinSpan) > 0,
        "check 9 tripped on no compared seed of TrustStaleDescriptor's {seeds}"
    );
    // The apply check this variant keeps refuses every write it trusts, so no key is
    // written by a range that does not own it: check 10 trips on no seed (0 of 1 000
    // measured), which is what makes check 10's trips under the pair with
    // `ApplyIgnoresSpan` the pair's second half's.
    assert_eq!(
        tripped_on(&found, Fold::GenerationsRise),
        0,
        "check 10 tripped under TrustStaleDescriptor alone, whose apply check refuses every \
         trusted write"
    );
}

/// Check 9 against `ReadCheckAtReceiptOnly` (SHARD.md §12, Stage C's exit), over the sharded
/// sweep's own trace, since it is that sweep's read burst that reaches the variant: a read let in
/// at receipt, served past the split that took its key. Compared fold by fold on the tier's first
/// hundred at most, as every pair here is; caught on 57 of the hundred and 13 of the gate's
/// twenty, so asserted at every tier. `Fault::MetaReorder` moved the schedule: 63 of the hundred
/// and 12 of the twenty since (PROPOSED D-135).
// D-131
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_9_trips_under_read_check_at_receipt_only() {
    let seeds = range_folds_compared();
    let found = range_folds_for_moves("ReadCheckAtReceiptOnly", seeds, |seed| {
        ananke_sim::shard::run_of(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::ReadCheckAtReceiptOnly]),
        )
        .records()
        .to_vec()
    });
    assert!(
        tripped_on(&found, Fold::ServingWithinSpan) > 0,
        "check 9 tripped on no compared seed of ReadCheckAtReceiptOnly's {seeds}"
    );
}

/// Check 16 against `MetaOverwritesByArrival` over the sharded sweep's own trace (SHARD.md §12,
/// Stage C's exit), where `Fault::MetaReorder` builds what the variant breaks: the first split's
/// update held back from meta while the left half splits again through a third node, and applied
/// after the second's. Compared fold by fold on the tier's first hundred at most; caught on 30 of
/// the hundred and 6 of the gate's twenty, so asserted at every tier, where the node sweep's
/// comparison below sees the variant on two pinned seeds of a hundred.
// PROPOSED(D-135)
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_16_trips_under_the_sharded_meta_reorder() {
    let seeds = range_folds_compared();
    let found = range_folds_for_moves("MetaOverwritesByArrival, sharded", seeds, |seed| {
        ananke_sim::shard::run_of(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]),
        )
        .records()
        .to_vec()
    });
    println!(
        "range folds: MetaOverwritesByArrival on the sharded sweep: check 16 tripped on {} of \
         the {seeds} compared",
        tripped_on(&found, Fold::MetaNeverGoesBack)
    );
    assert!(
        tripped_on(&found, Fold::MetaNeverGoesBack) > 0,
        "check 16 tripped on no compared seed of MetaOverwritesByArrival's {seeds} on the sharded \
         sweep, where `Fault::MetaReorder` reorders meta's updates"
    );
}

/// The compared seeds on which `MetaOverwritesByArrival` trips check 16, among the first
/// hundred, since check 16 reads one meta index against the next by index
/// (D-109): 48 and 66 until PROPOSED D-127 moved the node's schedules, and 12 and 20 on its
/// tree, each a resend of a split parent's first generation applied at an index above the
/// split's update.
///
/// D-209, D-210, D-215 and D-219 moved 12 and 30 off the shape. They are compared as they were
/// found, and beside them the two lowest seeds that trip check 16 on the node as it stands
/// ([`META_REORDER_PINNED`]), of four in the first thousand: 69, 142, 184 and 421. Before D-270 they
/// were six, 20, 146, 421, 482, 669 and 702, and before D-262 six too: 159, 195, 332, 482, 511 and 577.
// PROPOSED(D-127): 48 and 66 moved off the shape; 12, 20 and 30 trip among the hundred.
// Q27 moves seed 20 off its second split. Seed 30 keeps the index-ordered resend.
// D-221: run as found.
const META_REORDER_FOUND: [u64; 2] = [12, 30];

/// [`META_REORDER_FOUND`]'s shape on the node as it stands. Seeds 15 and 327 until D-231 moved
/// their schedules, and seeds 53 and 238 until D-249, D-250 and D-251 together moved theirs. None
/// of the four trips check 16 now, which is asserted.
// D-221
// D-231: moved from seeds 15 and 327.
// D-252: moved from seeds 53 and 238, which D-249, D-250 and D-251 moved.
// D-262: moved from seeds 159 and 195.
// D-270: moved from seeds 20 and 146.
// D-278, D-279: moved from seeds 69 and 142.
const META_REORDER_PINNED: [u64; 2] = [73, 120];

/// The two seeds before [`META_REORDER_PINNED`]'s, which D-282 moved off the shape, on the node of their
/// time.
// D-282
const META_REORDER_BEFORE_WALKS: [u64; 2] = [99, 284];

/// The two that stood there until D-278 and D-279, on the node before them.
// D-278, D-279
const META_REORDER_BEFORE_TAKES: [u64; 2] = [69, 142];

/// The two seeds before [`META_REORDER_PINNED`]'s, which D-270 moved off the shape. They are compared as
/// they were found, on [`before_offices`].
// D-270
const META_REORDER_BEFORE_OFFICES: [u64; 2] = [20, 146];

/// The two seeds before [`META_REORDER_BEFORE_OFFICES`]'s, which D-262 moved off the shape. They are compared as
/// they were found.
// D-262
const META_REORDER_BEFORE_NAMES: [u64; 2] = [159, 195];

/// Check 16 against `MetaOverwritesByArrival` (SHARD.md §12, Stage C's exit): a resend
/// of a split parent's old descriptor that the variant's meta range stores after the
/// split's update. Measured, by trace order (D-106): 149 of seeds 0 to 999, 18 of the
/// first hundred, 3 of the first twenty, asserted from CI's hundred compared seeds. By
/// index (D-109): 19, 2 (seeds 48 and 66) and 0; on PROPOSED D-127's tree, 3 of
/// the first hundred (seeds 12, 20 and 30) and 1 of the first twenty. The comparison never sees more
/// than a hundred seeds, and two in a hundred is under D-061's 5 %, so the tier's catch
/// is printed and not asserted; the comparison is held in violation on the seeds
/// pinned ([`META_REORDER_FOUND`], [`META_REORDER_PINNED`]) at every tier, as check 18's grants
/// clause is on its pins, and the variant's own catch is asserted over a thousand seeds from the
/// premerge
/// (`a_meta_range_that_stores_updates_as_they_arrive_is_caught_by_check_16_after_a_split`).
/// The split it needs, on 999 of the 1 000, at every tier.
///
/// Both forms were compared once over seeds 0 to 999 under this variant too. They say the same of every
/// fold, and no other fold trips (D-262).
// D-106: the range layer's folds compared fold by fold, per pair.
// D-109: check 16 by index; its comparison in violation on two pins.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_16_trips_under_meta_overwrites_by_arrival() {
    let compared = range_folds_compared();
    let found = range_folds_under("MetaOverwritesByArrival", compared, |seed| {
        node_records(seed, &[RangeVariant::MetaOverwritesByArrival])
    });
    assert!(
        found.iter().any(|seed| seed.split),
        "no split took effect on the compared seeds, so MetaOverwritesByArrival had no \
         update to reorder"
    );
    let on: Vec<usize> = found
        .iter()
        .enumerate()
        .filter(|(_, outcome)| outcome.tripped.contains_key(&Fold::MetaNeverGoesBack))
        .map(|(seed, _)| seed)
        .collect();
    println!(
        "range folds: MetaOverwritesByArrival: check 16 tripped on seeds {on:?} of the \
         {compared} compared"
    );
    // Before Q27, seed 20 split range 4 and reapplied its first generation
    // at meta index 57 after generation 2 at 55. After Q27 only range 3 split. D-209, D-210 and
    // D-215 each brought range 4's split back, and no first generation was applied after it (D-221).
    // D-231 takes that split away again, and D-262 brings it back, and the first generation with it: it
    // is applied at 65 after the split's update. So the seed is one of the pins below.
    // D-270, D-278, D-279: on the node of its time.
    let old = raft::run_on_the_node(
        20,
        before_due_ticks(Variants::default()),
        before_offices(),
        ranges_before_takes(RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival])),
    )
    .records;
    let parents: BTreeSet<_> = old
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::RangeSplit { range, .. } => Some(range),
            _ => None,
        })
        .collect();
    assert_eq!(parents, BTreeSet::from([3, 4]));
    let words = invariants::folded(&old)
        .verdict_of(Fold::MetaNeverGoesBack)
        .expect_err("seed 20 trips check 16");
    assert!(
        words.contains("meta apply of 65 names") && words.contains("for range 4 at generation 1"),
        "seed 20: {words}"
    );
    // D-231, D-252, D-262: and they move the seeds pinned before them off the shape.
    // D-278, D-279: seeds 69 and 142 too.
    // D-282: and seeds 99 and 284.
    for seed in [15, 327, 53, 238, 159, 195, 20, 146, 69, 142, 99, 284] {
        let moved = node_records(seed, &[RangeVariant::MetaOverwritesByArrival]);
        let words = invariants::folded(&moved).verdict_of(Fold::MetaNeverGoesBack);
        assert_eq!(
            words,
            Ok(()),
            "seed {seed} trips check 16 again: compare it there (CONTRIBUTING.md)"
        );
    }
    // D-221: the seeds as they were found, and the node as it stands.
    // D-262: and as found after D-252.
    // D-270: and as found after D-262.
    // D-282: and as found after D-279.
    #[derive(Clone, Copy, PartialEq)]
    enum When {
        Found,
        BeforeNames,
        BeforeOffices,
        BeforeTakes,
        BeforeWalks,
        Now,
    }
    let pins = [
        META_REORDER_FOUND.map(|seed| (seed, When::Found)),
        META_REORDER_BEFORE_NAMES.map(|seed| (seed, When::BeforeNames)),
        META_REORDER_BEFORE_OFFICES.map(|seed| (seed, When::BeforeOffices)),
        META_REORDER_BEFORE_TAKES.map(|seed| (seed, When::BeforeTakes)),
        META_REORDER_BEFORE_WALKS.map(|seed| (seed, When::BeforeWalks)),
        META_REORDER_PINNED.map(|seed| (seed, When::Now)),
    ]
    .concat();
    let pinned: Vec<(u64, Option<String>)> = sweep(pins.len() as u64, |at| {
        let (seed, when) = pins[usize::try_from(at).expect("twelve pins")];
        let taken = [RangeVariant::MetaOverwritesByArrival];
        let compared = found
            .get(usize::try_from(seed).expect("a small seed"))
            .filter(|_| when == When::Now);
        let words = match compared {
            Some(compared) => compared.tripped.get(&Fold::MetaNeverGoesBack).cloned(),
            None => compare_range_folds(
                seed,
                "MetaOverwritesByArrival, pinned",
                &match when {
                    When::Found => {
                        let ranges = RangeVariants::of(&taken);
                        let node = NodeVariants::correct();
                        found_after_d195(seed, Variants::default(), node, ranges).records
                    }
                    When::BeforeNames => {
                        let ranges = ranges_before_names(RangeVariants::of(&taken));
                        let cores = before_due_ticks(Variants::default());
                        raft::run_on_the_node(seed, cores, before_offices(), ranges).records
                    }
                    When::BeforeOffices => {
                        let ranges = ranges_before_takes(RangeVariants::of(&taken));
                        let cores = before_due_ticks(Variants::default());
                        raft::run_on_the_node(seed, cores, before_offices(), ranges).records
                    }
                    When::BeforeTakes => {
                        let ranges = ranges_before_takes(RangeVariants::of(&taken));
                        let cores = before_due_ticks(Variants::default());
                        let node = NodeVariants::correct();
                        raft::run_on_the_node(seed, cores, node, ranges).records
                    }
                    When::BeforeWalks => {
                        let ranges = ranges_before_walks(RangeVariants::of(&taken));
                        let node = NodeVariants::correct();
                        raft::run_on_the_node(seed, Variants::default(), node, ranges).records
                    }
                    When::Now => node_records(seed, &taken),
                },
            )
            .unwrap_or_else(|mismatch| panic!("{mismatch}"))
            .tripped
            .get(&Fold::MetaNeverGoesBack)
            .cloned(),
        };
        (seed, words)
    });
    for (seed, words) in &pinned {
        let words = words.as_deref().unwrap_or_else(|| {
            panic!(
                "seed {seed}: check 16 did not trip under MetaOverwritesByArrival, where it was \
                 pinned for a resend applied at an index above the split's update: a schedule \
                 move took it off that shape, so re-audit the pin to the shape's absence with \
                 its reason (CONTRIBUTING.md)"
            )
        });
        assert!(
            words.contains("before it: the generation meta names never falls"),
            "seed {seed}: check 16 tripped in a shape other than its pin's, a later meta index \
             naming a lower generation: {words}"
        );
    }
}

/// Check 20 against `UninitialisedReplicaVotes` (SHARD.md §12, Stage C's exit): a
/// placeholder that grants every vote and pre-vote it receives. Measured on this tree,
/// release: 15 of the first 20 compared seeds and 89 of the first 100, every one a
/// placeholder's grant — asserted at every tier, where twenty seeds at 75 % miss it about
/// once in 10^12 (D-061). The correct node's comparison above asserts check 20 green on
/// every compared seed.
// D-109
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_20_trips_under_uninitialised_replica_votes() {
    let compared = range_folds_compared();
    let found = range_folds_under("UninitialisedReplicaVotes", compared, |seed| {
        node_records(seed, &[RangeVariant::UninitialisedReplicaVotes])
    });
    let tripped = tripped_on(&found, Fold::PlaceholderGrants);
    println!(
        "range folds: UninitialisedReplicaVotes: check 20 tripped on {tripped}/{compared} \
         compared seeds"
    );
    assert!(
        tripped > 0,
        "check 20 tripped on no compared seed of UninitialisedReplicaVotes's {compared}"
    );
    for (seed, outcome) in found.iter().enumerate() {
        if let Some(words) = outcome.tripped.get(&Fold::PlaceholderGrants) {
            assert!(
                words.contains("from its placeholder"),
                "seed {seed}: check 20 tripped on a grant that was not a placeholder's: {words}"
            );
        }
    }
}

/// §10's `UninitialisedReplicaVotes` on the node, caught by check 20 at the first grant
/// (SHARD.md §8, §10; D-109), and its pair: the correct node's sweep, which runs
/// the same checks, asserts every seed green. A placeholder is made on most seeds — a
/// split's right half pre-votes at once to replicas of its parent that have not applied
/// the split (Q21, Q22) — and the variant grants that pre-vote. Measured on this tree,
/// release: 15 of the gate's share of 20, 89 of the premerge's 100 and 896 of the
/// nightly's 1 000, as before the install's window was closed (#173's review, B1: that
/// window followed the creation, and every catch here precedes it), each check 20's at a
/// right half's first pre-vote reaching a node that had not applied its split. Asserted
/// as a catch at every tier (D-061: far above 5 %), and check 20 trips on every caught seed.
///
/// **The verdict beside it may be election safety** (D-278). The raft checks are asked before the range
/// layer's, so where both trip a run is named by theirs. With D-278 alone that was so on seed 512: node 3
/// grants range 22's pre-vote and vote of term 2 out of its placeholder, which check 20 sees, and later the
/// range has two leaders in that term. With D-279 beside it 919 of the first thousand are caught, and check
/// 20 names each. No third verdict is taken for a catch.
// D-109
// D-278: asked of the fold itself, with election safety beside it.
#[test]
fn a_placeholder_that_grants_votes_is_caught_by_check_20() {
    let outcomes = routing_variant(
        "UninitialisedReplicaVotes",
        &[RangeVariant::UninitialisedReplicaVotes],
    );
    let caught = outcomes
        .iter()
        .filter(|o| o.outcome.violation().is_some())
        .count();
    assert_decided(outcomes.iter().map(|o| &o.outcome));
    for outcome in &outcomes {
        if let Some(why) = outcome.outcome.violation() {
            assert!(
                outcome.tripped.contains(&Fold::PlaceholderGrants),
                "seed {}: UninitialisedReplicaVotes was caught and check 20 did not trip: {why}",
                outcome.seed
            );
            let by = mechanism(why);
            assert!(
                ["placeholder votes once", "election safety"].contains(&by),
                "seed {}: UninitialisedReplicaVotes was caught by something other than check \
                 20, and than the election safety that it guards: {why}",
                outcome.seed
            );
            if by == "election safety" {
                println!("UninitialisedReplicaVotes: seed {}: {why}", outcome.seed);
            }
        }
    }
    assert!(
        caught > 0,
        "UninitialisedReplicaVotes was caught on no seed of the share: no placeholder \
         received a vote request, or check 20 is silent"
    );
}

/// Check 19 against `SplitLeavesGap` (SHARD.md §12, Stage C's exit: "check 19 runs under
/// the test the same way, and is asserted against a tripping variant as question 2
/// settles"), the instrument the owner's ruling on D-093 chose (option A): every replica of
/// a split's parent writes the right half one key short, `[succ(k), y)`, and the split key
/// lies in no range from the split's apply on. Check 19 sees the gap at the first `RaftApply`
/// of a range command after the split's values are traced, the split's own on its first
/// replica; check 18's split clause sees the short right half at that same apply, and the
/// run's verdict names check 18, check 19 being asked last.
///
/// D-093 has the fold trip on every seed on which a split takes effect, and D-104 §2
/// corrects what that rests on: no per-seed assertion holds that a split takes effect, only
/// the aggregate. So the test reads the set of compared seeds on which a split took effect
/// under the instrument and asserts it non-empty, then asserts check 19 in violation on
/// every seed of that set, in its gap's words, and on no seed outside it. Measured on this
/// tree, release, over the first hundred compared seeds: a split took effect on all hundred
/// and check 19 tripped on all hundred; over the gate's twenty, twenty of twenty — so the
/// catch is asserted at every tier (D-061). On the Stage C integration's tree it is 99 of the
/// hundred, check 19 tripping on the same 99, and twenty of twenty. The correct node's
/// comparison above holds check 19 green on every compared seed, as a fold that stops a run
/// (PROPOSED D-140).
// PROPOSED(D-140)
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_19_trips_under_split_leaves_gap() {
    let compared = range_folds_compared();
    let found = range_folds_under("SplitLeavesGap", compared, |seed| {
        node_records(seed, &[RangeVariant::SplitLeavesGap])
    });
    let split: Vec<usize> = found
        .iter()
        .enumerate()
        .filter(|(_, outcome)| outcome.split)
        .map(|(seed, _)| seed)
        .collect();
    let tripped: Vec<usize> = found
        .iter()
        .enumerate()
        .filter(|(_, outcome)| outcome.tripped.contains_key(&Fold::Tiling))
        .map(|(seed, _)| seed)
        .collect();
    println!(
        "range folds: SplitLeavesGap: a split took effect on {}/{compared} compared seeds and \
         check 19 tripped on {}/{compared}",
        split.len(),
        tripped.len()
    );
    assert!(
        !split.is_empty(),
        "no split took effect on SplitLeavesGap's {compared} compared seeds, so the instrument \
         wrote no right half short and check 19 was compared on nothing of it (D-104 §2: splits \
         are asserted in aggregate, so the set of seeds a split took effect on is read here)"
    );
    assert_eq!(
        tripped, split,
        "check 19 did not trip on exactly the compared seeds on which a split took effect \
         under SplitLeavesGap: every such split leaves its key in no range (D-093)"
    );
    for seed in &tripped {
        let words = &found[*seed].tripped[&Fold::Tiling];
        assert!(
            words.contains("no range's latest span holds") && words.contains("range command"),
            "seed {seed}: check 19 tripped under SplitLeavesGap in words other than a gap at a \
             range command's apply: {words}"
        );
        assert!(
            found[*seed].tripped.contains_key(&Fold::SplitLineage),
            "seed {seed}: check 18's split clause did not see the right half SplitLeavesGap \
             wrote short"
        );
    }
}

/// Check 8 against `SnapshotOverlapsReplica` (SHARD.md §12, Stage C's exit: "check 8
/// against `SnapshotOverlapsReplica`"), the overlap clause's tripping variant, deferred
/// here from S6 (D-107, D-110). Compared on `sim/split.rs` (i), where the
/// variant's install of R over `x`'s lagging P lands on every seed (1 000 of 1 000
/// measured), rather than on the node sweep, whose correct node refuses an install for
/// overlap on about one seed in a hundred (D-109) and whose variant runs reach
/// the shape about as rarely. Every compared seed's folds agree fold by fold, and check
/// 8's overlap clause is in violation on every one, in its own words, at every tier
/// (D-061: every seed). The correct system's shape (i) holds check 8 green on every seed
/// through the run's verdict (`sim/tests/split.rs`).
// D-110
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_8_trips_under_snapshot_overlaps_replica() {
    let compared = range_folds_compared();
    let found = range_folds_under("SnapshotOverlapsReplica on split (i)", compared, |seed| {
        ananke_sim::split::run_overlap(
            seed,
            RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]),
        )
        .records
    });
    assert_eq!(
        tripped_on(&found, Fold::Overlap),
        found.len(),
        "check 8's overlap clause did not trip on every compared seed of \
         SnapshotOverlapsReplica on split (i)"
    );
    for (seed, outcome) in found.iter().enumerate() {
        let words = &outcome.tripped[&Fold::Overlap];
        assert!(
            words.contains("overlaps its replica of range"),
            "seed {seed}: check 8's overlap clause tripped in other words: {words}"
        );
    }
}

/// Check 8's install clause against `ReseedMakesUserRanges` (D-225), compared on the case `Worse`
/// of `ranges::ways`: the log of a range gives it a descriptor over its right half, which the node
/// has already, and the range's next install removes the right half's keys. The overlap clause
/// names the descriptor, and the install clause the switch, on every seed, and no other fold that
/// stops a run is in violation. On every compared seed the folds agree fold by fold.
// D-128
// D-225: `InstallReplacesHostedSpan`, on the re-seed after a split, until then.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_8_trips_under_reseed_makes_user_ranges() {
    use ananke_sim::ranges::ways;

    let compared = range_folds_compared();
    let found = range_folds_under(
        "ReseedMakesUserRanges, a range's install over its right half",
        compared,
        |seed| {
            let replays = NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges]);
            let (_, records) = ways::traced(seed, ways::Case::Worse, replays).expect("is built");
            records
        },
    );
    assert_eq!(
        tripped_on(&found, Fold::InstallSpan),
        found.len(),
        "check 8's install clause trips on every compared seed"
    );
    for (seed, outcome) in found.iter().enumerate() {
        let stopping = stopping_folds(outcome);
        if let Some(words) = outcome.tripped.get(&Fold::InstallSpan) {
            assert!(
                words.contains("replaced") && words.contains("its replica of range"),
                "seed {seed}: check 8's install clause tripped in other words: {words}"
            );
        }
        assert!(
            stopping
                .keys()
                .all(|fold| matches!(fold, Fold::InstallSpan | Fold::Overlap)),
            "seed {seed}: a fold other than check 8's two clauses tripped: {stopping:?}"
        );
    }
}

/// Check 8's right half's clause against `RestartDropsRightHalves` (PROPOSED D-141), its
/// instrument: node 1's restart reopens none of the replicas no configuration names, so
/// every right half a split's apply made there is gone at its next start, and so is every
/// replica an install made there. Under the owner's reading R of D-107 the clause owes R
/// from node 1's apply of the split, or from its holding R as an installed voter, and
/// keeps it across the restart, so the restatement after the drop is its catch. Compared
/// fold by fold on the node sweep's seeds (D-106: each of the range layer's folds runs
/// under the equivalence test against the variant that trips it). Measured in release:
/// caught on 10 of the gate's 20 and 52 of the 100 on D-141's own tree, and on 7 and 44 on
/// the Stage C integration's, D-127 having moved the node's schedules, so asserted at
/// every tier (D-061: far above 5 %), every catch node 1's at its restatement. The pair's
/// other half is the correct node's fold-by-fold test on the same `range_folds_compared()`
/// seeds (`the_range_layers_folds_agree_one_by_one_on_the_correct_node`), which asserts the
/// clause absent on every one of them, as the sibling instruments' tests leave it
/// (CONTRIBUTING.md's pair rule; review F6).
///
/// Check 23's fourth clause trips too, at the first start that leaves out a replica which
/// node 1's own records had shown, whoever is a voter of what (D-211, D-216).
// PROPOSED(D-141)
// D-216
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_8_trips_under_restart_drops_right_halves() {
    let compared = range_folds_compared();
    let found = range_folds_under("RestartDropsRightHalves", compared, |seed| {
        node_records(seed, &[RangeVariant::RestartDropsRightHalves])
    });
    let caught = tripped_on(&found, Fold::RightHalf);
    for (seed, outcome) in found.iter().enumerate() {
        if let Some(words) = outcome.tripped.get(&Fold::RightHalf) {
            assert!(
                words.contains("node 1 is a voter") && words.contains("at its restatement"),
                "seed {seed}: check 8's right half's clause caught RestartDropsRightHalves in \
                 other words: {words}"
            );
        }
    }
    println!(
        "node: RestartDropsRightHalves caught by check 8's right half's clause under reading R \
         on {caught}/{compared} seeds"
    );
    assert!(
        caught > 0,
        "check 8's right half's clause did not trip on any of {compared} seeds of \
         RestartDropsRightHalves (PROPOSED D-141)"
    );
    let by_the_start = tripped_on(&found, Fold::ReturnAfterRemoval);
    for (seed, outcome) in found.iter().enumerate() {
        if let Some(words) = outcome.tripped.get(&Fold::ReturnAfterRemoval) {
            assert!(
                words.contains("node 1 had a replica of range")
                    && words.contains("its start neither holds it"),
                "seed {seed}: check 23's fourth clause caught RestartDropsRightHalves in other \
                 words: {words}"
            );
        }
    }
    println!(
        "node: RestartDropsRightHalves caught by check 23's fourth clause on \
         {by_the_start}/{compared} seeds"
    );
    assert!(
        by_the_start > 0,
        "check 23's fourth clause did not trip on any of {compared} seeds of \
         RestartDropsRightHalves"
    );
}

/// Check 17 against `ClientIgnoresMismatch` (SHARD.md §12, Stage C's exit): a resend to
/// the range and generation a mismatch has already corrected. Measured: 1 000 of seeds
/// 0 to 999 — asserted on every compared seed.
// D-106: the range layer's folds compared fold by fold, per pair.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_17_trips_under_client_ignores_mismatch() {
    let seeds = range_folds_compared();
    let found = range_folds_under("ClientIgnoresMismatch", seeds, |seed| {
        node_records(seed, &[RangeVariant::ClientIgnoresMismatch])
    });
    assert_eq!(
        tripped_on(&found, Fold::ClientRefreshes),
        found.len(),
        "check 17 did not trip on every compared seed of ClientIgnoresMismatch"
    );
}

/// The membership seeds on which `AnyFreshNodeBootstraps` trips check 18's grants clause
/// among the first hundred (D-106, #163's review): 41, 74, 81 and 82, measured
/// over seeds 0 to 999 in release, where it trips on 34, every one the clause's agreement
/// branch at index 2 of range 0. Two groups of range 0 run side by side — the bootstrap
/// nodes' and the one the variant's fresh nodes bootstrap beside it, whose leaders of term
/// 1 the run's own verdict names first (election safety) — each leases the first block of
/// its own counter, 6..=13, to some node's refill at index 2, and a replica of the one
/// applies at index 2 what a replica of the other applied first. The clause's other two
/// branches, two blocks sharing an id and an empty block, are reached by no variant and no
/// instrument.
///
/// D-209 and D-210 moved all four off the shape. They are compared as they were found, and beside
/// them the four lowest seeds that trip the clause on the node as it stands ([`GRANTS_PINNED`]),
/// of 20 in the first thousand.
// D-221: run as found.
const GRANTS_FOUND: [u64; 4] = [41, 74, 81, 82];

/// [`GRANTS_FOUND`]'s shape on the node as it stands.
// D-221
const GRANTS_PINNED: [u64; 4] = [66, 113, 117, 123];

/// The two nodes a violation of the grants clause's agreement branch at index 2 of range 0
/// names — the first apply's grantee and the other replica's — when both were granted the
/// block 6..=13: "range ids: index 2 of range 0 granted node A's run … the block 6..=13
/// at its first apply and node B's run … the block 6..=13 on …".
fn grants_at_index_2_of(violation: &str) -> Option<(u64, u64)> {
    let after = violation.strip_prefix("range ids: index 2 of range 0 granted node ")?;
    let (first, after) = after.split_once("'s run ")?;
    let (_, after) = after.split_once(" the block 6..=13 at its first apply and node ")?;
    let (second, after) = after.split_once("'s run ")?;
    if !after.contains(" the block 6..=13 on ") {
        return None;
    }
    Some((first.parse().ok()?, second.parse().ok()?))
}

/// Whether `violation` is check 18's **range-id clause**: a right half whose id a
/// creation or a split had named before (the freshness failure, in
/// [`Fold::SplitLineage`]'s words), a right half out of a block of another run of the
/// node that led its split (the run compared, PROPOSED D-137), or two grants of one id
/// ([`Fold::RangeIds`]) — and not a split's values, a wrong generation or wrong voters,
/// which a node that resumes another run's block does not break and `descriptor
/// lineage:` alone also names (issue #141). Read off a fold's own verdict or a run's,
/// which names its seed first.
// D-106: IdBlockResumed's catch narrowed to check 18's range-id clause.
// PROPOSED(D-137): and the run compared, which is that clause too.
fn by_the_range_id_clause(violation: &str) -> bool {
    violation.contains(Fold::RangeIds.words())
        || (violation.contains(Fold::SplitLineage.words())
            && (violation.contains("which a creation or a split had named before it")
                || violation.contains("a node takes ids only from a block of its current run")))
}

/// Check 18 against `IdBlockResumed` (SHARD.md §12, Stage C's exit): the restarted
/// proposer's second split takes the id its record's block gave the first, and check
/// 18's range-id clause sees the right half named before. Measured, fold by fold: check
/// 18's split clause in violation on 628 of seeds 0 to 999, 71 of the first hundred and
/// 14 of the first twenty, every one the freshness failure — which is every seed the
/// variant is caught on: the run's own verdict names another check first on 129 of the
/// 628 (state machine safety, check 9, log matching and others, D-105's table), and the
/// fold shows check 18 tripped beneath each. Asserted at every tier.
///
/// **With the run compared** (PROPOSED D-137), re-measured on its tree, whose schedules have
/// moved since the figures above: check 18's split clause in violation on 85 of the first
/// hundred and 18 of the first twenty, the run's words latched first on 40 and 8 and an id
/// taken twice on 45 and 10. Check 8's created-twice clause, which D-137 does not change, is on
/// 45 of the hundred (42 over a restatement) and 10 of the twenty (9) on that tree.
///
/// **Check 8's created-twice clause** against the same variant (D-116): a voter
/// of the second split that holds the right half the first made, created there or
/// restated there after the restart the variant needs, creates it again at its apply,
/// which is SHARD.md §5's "R already initialised here". Measured fold by fold over seeds 0
/// to 999 of this tree in release: in violation on 630 of the thousand, 71 of the first
/// hundred and 14 of the first twenty, on exactly the seeds check 18's range-id clause
/// trips on there, each a `RangeCreated { cause: split }` of a range its node held,
/// restated after a restart on 605 and created by the first split on 25. Asserted at
/// every tier (D-061: 70 %), each trip a split's creation on a seed check 18's range-id
/// clause trips on too, so that what the clause sees here is the reused id. It is the
/// clause's tripping variant because no other variant reaches it at a rate a tier can
/// assert: `SnapshotOverlapsReplica`, whose harm §5 names, creates a range twice on few
/// seeds of the node sweep's thousand (seed 219 until PROPOSED D-127 and seed 522 since,
/// pinned: `seed_522_a_split_and_an_install_create_one_range_twice_and_check_8_sees_the_second`)
/// and on none of `sim/split.rs` (i)'s. The run's own verdict names check 18 or an
/// earlier check on every one of the 630, since the clause is asked last.
// D-106: the range layer's folds compared fold by fold, per pair.
// D-116: and check 8's created-twice clause, its tripping variant.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_checks_18_and_8_trip_under_id_block_resumed() {
    let seeds = range_folds_compared();
    let found = range_folds_under("IdBlockResumed", seeds, |seed| {
        node_records(seed, &[RangeVariant::IdBlockResumed])
    });
    let reused = |seed: &FoldsFound| {
        [Fold::RangeIds, Fold::SplitLineage].iter().any(|fold| {
            seed.tripped
                .get(fold)
                .is_some_and(|words| by_the_range_id_clause(words))
        })
    };
    let by_clause = found.iter().filter(|seed| reused(seed)).count();
    println!("range folds: IdBlockResumed: check 18's range-id clause on {by_clause}/{seeds}");
    // PROPOSED(D-137): which of the clause's words the split clause latched first.
    let lineage = |words: &str| {
        found
            .iter()
            .filter(|seed| {
                seed.tripped
                    .get(&Fold::SplitLineage)
                    .is_some_and(|said| said.contains(words))
            })
            .count()
    };
    println!(
        "range folds: IdBlockResumed: check 18's split clause by the run compared on {}/{seeds}, \
         by an id taken twice on {}",
        lineage("a node takes ids only from a block of its current run"),
        lineage("which a creation or a split had named before it"),
    );
    assert!(
        by_clause > 0,
        "check 18's range-id clause tripped on no compared seed of IdBlockResumed's {seeds}"
    );
    // D-116
    let twice: Vec<(usize, &str)> = found
        .iter()
        .enumerate()
        .filter_map(|(seed, outcome)| {
            outcome
                .tripped
                .get(&Fold::CreatedTwice)
                .map(|words| (seed, words.as_str()))
        })
        .collect();
    println!(
        "range folds: IdBlockResumed: check 8's created-twice clause on {}/{seeds}",
        twice.len()
    );
    assert!(
        !twice.is_empty(),
        "check 8's created-twice clause tripped on no compared seed of IdBlockResumed's \
         {seeds}: no voter created again the right half whose id the second split took"
    );
    // What the node held the range by: on most seeds the restatement after the restart
    // the variant needs, so the clause's holding is seen to include a restatement on a
    // real trace (605 of the 630 trips of the thousand; the rest, the first split's
    // creation).
    let over_a_restatement = twice
        .iter()
        .filter(|(_, words)| words.contains("initialised, stated at applied index"))
        .count();
    println!(
        "range folds: IdBlockResumed: check 8's created-twice clause over a restatement on \
         {over_a_restatement} of those"
    );
    assert!(
        over_a_restatement > 0,
        "check 8's created-twice clause tripped under IdBlockResumed over no restatement on \
         {seeds} compared seeds: a range a restarted node restated is not held"
    );
    for (seed, words) in twice {
        assert!(
            words.contains("traced a `RangeCreated { cause: split }`"),
            "seed {seed}: check 8's created-twice clause tripped under IdBlockResumed at a \
             creation that is not a split's: {words}"
        );
        assert!(
            reused(&found[seed]),
            "seed {seed}: check 8's created-twice clause tripped under IdBlockResumed where \
             check 18's range-id clause did not, so what it saw is not the reused id: {words}"
        );
    }
}

/// Check 7 against `AnyFreshNodeBootstraps` on the membership scenario's five nodes,
/// whose nodes 4 and 5 are not bootstrap nodes and create every range with themselves
/// among its voters (D-096): a second value at index 0 of every range. Measured: every
/// seed (D-096: 1 000 of 1 000), so asserted on every compared seed. This is check 7
/// seen to trip under the test, by D-096's instrument; §12 asserts check 7 against
/// `SplitNotAtomicWithDescriptor` (below, D-181). The pair's correct half is the
/// correct membership node on the same seeds, compared fold by fold too, on which no
/// fold trips.
///
/// **Check 18's grants clause** (`IdsUnique`), which no variant of §10 trips, is compared
/// here on a violation at every tier: the variant trips it on 1 of the first hundred
/// seeds and none of the first twenty, so eight are pinned ([`GRANTS_FOUND`],
/// [`GRANTS_PINNED`]) and compared fold by fold whatever the tier, each asserting its mechanism.
// D-106: the range layer's folds compared fold by fold, per pair.
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_7_trips_under_any_fresh_node_bootstraps() {
    let compared = range_folds_compared();
    // An instrument of the range layer's own set since PROPOSED D-108 (#151).
    let taken = RangeVariants::of(&[RangeVariant::AnyFreshNodeBootstraps]);
    let membership_run = |seed: u64| {
        membership::run_on_node(
            Cluster::Node,
            seed,
            Variants::default(),
            NodeVariants::correct(),
            taken,
        )
        .records
    };
    let found = range_folds_under(
        "AnyFreshNodeBootstraps on the membership scenario",
        compared,
        membership_run,
    );
    assert_eq!(
        tripped_on(&found, Fold::DescriptorAgreement),
        found.len(),
        "check 7 did not trip on every compared membership seed of AnyFreshNodeBootstraps"
    );
    // The pins: each seed's comparison is the one above where the tier compared it, and
    // is run here where it did not, so the grants clause is compared fold by fold on a
    // violation at the gate's twenty too (#163's review).
    // D-221: the seeds as they were found, and the node as it stands.
    let as_it_was_found = |seed: u64| {
        membership::run_on_node(
            Cluster::Node,
            seed,
            raft_as_found(Variants::default()),
            node_as_found(NodeVariants::correct()),
            ranges_as_found(taken),
        )
        .records
    };
    let pins = [
        GRANTS_FOUND.map(|seed| (seed, true)),
        GRANTS_PINNED.map(|seed| (seed, false)),
    ]
    .concat();
    let pinned: Vec<(u64, Option<String>)> = sweep(pins.len() as u64, |at| {
        let (seed, as_found) = pins[usize::try_from(at).expect("eight pins")];
        let compared = found
            .get(usize::try_from(seed).expect("a small seed"))
            .filter(|_| !as_found);
        let words = match compared {
            Some(compared) => compared.tripped.get(&Fold::RangeIds).cloned(),
            None => compare_range_folds(
                seed,
                "AnyFreshNodeBootstraps on the membership scenario, pinned",
                &if as_found {
                    as_it_was_found(seed)
                } else {
                    membership_run(seed)
                },
            )
            .unwrap_or_else(|mismatch| panic!("{mismatch}"))
            .tripped
            .get(&Fold::RangeIds)
            .cloned(),
        };
        (seed, words)
    });
    for (seed, words) in &pinned {
        let words = words.as_deref().unwrap_or_else(|| {
            panic!(
                "seed {seed}: check 18's grants clause did not trip under \
                 AnyFreshNodeBootstraps on the membership scenario, where it was pinned for \
                 two clusters' replicas of range 0 granting the block 6..=13 at index 2 to \
                 two runs: a schedule move took it off that shape, so re-audit the pin to the \
                 shape's absence with its reason (CONTRIBUTING.md)"
            )
        });
        let granted = grants_at_index_2_of(words);
        assert!(
            granted.is_some_and(|(first, second)| first != second),
            "seed {seed}: check 18's grants clause tripped in a shape other than its pin's, \
             two clusters' replicas of range 0 granting the block 6..=13 at index 2 to the \
             runs of two nodes: {words}"
        );
    }
    println!(
        "range folds: AnyFreshNodeBootstraps: check 18's grants clause compared in violation \
         on the pinned seeds {GRANTS_FOUND:?} as found and {GRANTS_PINNED:?} as the node stands, \
         each the agreement branch at index 2 of range 0"
    );
    // D-216: how often the checks that can have nothing to judge had something. The run asks
    // check 13 itself as it goes, and this test compares the range layer's folds.
    let judged = std::sync::Mutex::new(Judged::default());
    let incoming = std::sync::Mutex::new(IncomingJudged::default());
    let correct = range_folds_under("the correct membership node", compared, |seed| {
        let report = membership::run_on_node(
            Cluster::Node,
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        if let Ok(voters) = report.checked() {
            *tally(&incoming) += voters;
        }
        report.records
    });
    println!(
        "range folds, the correct membership node: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "range folds, the correct membership node: {}",
        incoming.into_inner().unwrap()
    );
    for (seed, outcome) in correct.iter().enumerate() {
        // D-107: check 8's right half's clause is compared and printed above,
        // and not asserted absent on a correct system.
        let stopping = stopping_folds(outcome);
        assert!(
            stopping.is_empty(),
            "seed {seed}: the correct membership node tripped {stopping:?}"
        );
    }
}

/// Check 14's clause on what a leader answers against `CollectionAnswersNamedAsker` (SHARD.md §8,
/// §12), over two directed runs of the collector (`sim/collection.rs`): the blocked leader, whose
/// change in flight names the node that asks it, and the learner restarted behind its log, which
/// its leader's configuration in force names. Each has the leader asked on every seed, so the
/// clause is compared in violation, by both of the things it reads, on every compared seed: the
/// sweeps ask a leader that names its asker on 4 seeds in a hundred. The pair's correct half is
/// the correct node on the same runs, which trips no fold.
// D-166
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_14_trips_under_collection_answers_named_asker()
{
    let compared = range_folds_compared();
    let taken = RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker]);
    for (shape, named_by) in [
        (collection::Shape::Blocked, "its change in flight"),
        (collection::Shape::Restarted, "its configuration in force"),
    ] {
        let system = format!("CollectionAnswersNamedAsker on {}", shape.name());
        let found = range_folds_under(&system, compared, |seed| {
            collection::run(seed, shape, taken).records
        });
        let by_it = found
            .iter()
            .filter(|seed| {
                seed.tripped
                    .get(&Fold::RemovalProof)
                    .is_some_and(|words| words.contains(named_by))
            })
            .count();
        assert_eq!(
            by_it,
            found.len(),
            "check 14 did not trip by {named_by} on every compared seed of {system}"
        );
        let system = format!("the correct node on {}", shape.name());
        let correct = range_folds_under(&system, compared, |seed| {
            collection::run(seed, shape, RangeVariants::correct()).records
        });
        for (seed, outcome) in correct.iter().enumerate() {
            assert!(
                outcome.tripped.is_empty(),
                "seed {seed}: {system} tripped {:?}",
                outcome.tripped
            );
        }
    }
}

/// Check 23 against the three variants that break what it holds (SHARD.md §8, §12), over the runs
/// of `sim/collection.rs` in which a range comes back to a node that left it. Each run has one
/// variant, and trips the clause that the variant breaks:
///
/// - `ReturnsBelowRemoval` makes a replica from before the removal, by each of the four ways in
///   which a checkpoint of that age reaches the node: the clause on a replica's creation.
/// - `LeaseAnswersACollector` answers a collector by the leader's lease alone: the clause on the
///   removal that rests on such an answer.
/// - `ReturnsInTheStreamsTerm` starts the new replica below the term that the old one had stated:
///   the clause on its first term.
///
/// So the check is compared in violation on every compared seed, by each of the three, and it is
/// the only fold in violation there. Check 22 is one of the folds that are compared, so this is
/// its comparison under these three variants too. The correct half of each pair is the correct
/// node on the same run, which trips no fold.
// D-258
#[test]
fn the_range_layers_folds_agree_one_by_one_and_check_23_trips_under_its_three_variants() {
    let compared = range_folds_compared();
    let made = "made a replica of range 2 at generation 1 (cause: snapshot), and it had left the \
                range at generation 2";
    for (variant, how, says) in [
        (
            RangeVariant::ReturnsBelowRemoval,
            collection::Back::TakenInTheMove,
            made,
        ),
        (
            RangeVariant::ReturnsBelowRemoval,
            collection::Back::TakenBefore,
            made,
        ),
        (
            RangeVariant::ReturnsBelowRemoval,
            collection::Back::LateStream,
            made,
        ),
        (
            RangeVariant::ReturnsBelowRemoval,
            collection::Back::LateAppend,
            made,
        ),
        (
            RangeVariant::LeaseAnswersACollector,
            collection::Back::SlowLeader,
            "left range 2 at generation 2 on an answer that its leader gave by its lease",
        ),
        (
            RangeVariant::ReturnsInTheStreamsTerm,
            collection::Back::LaterTerm,
            "'s new replica of range 2 starts in term",
        ),
    ] {
        let shape = collection::Shape::Back(how);
        let taken = RangeVariants::of(&[variant]);
        let system = format!("{variant:?} on {}", shape.name());
        let found = range_folds_under(&system, compared, |seed| {
            collection::run(seed, shape, taken).records
        });
        for (seed, outcome) in found.iter().enumerate() {
            let by_it = outcome
                .tripped
                .get(&Fold::ReturnAfterRemoval)
                .is_some_and(|words| words.contains(says));
            assert!(
                by_it && outcome.tripped.len() == 1,
                "seed {seed}: check 23 is not in violation alone, and by \"{says}\", under \
                 {system}: {:?}",
                outcome.tripped
            );
        }
        let system = format!("the correct node on {}", shape.name());
        let correct = range_folds_under(&system, compared, |seed| {
            collection::run(seed, shape, RangeVariants::correct()).records
        });
        for (seed, outcome) in correct.iter().enumerate() {
            assert!(
                outcome.tripped.is_empty(),
                "seed {seed}: {system} tripped {:?}",
                outcome.tripped
            );
        }
    }
}

/// Checks 7, 8 and 9 against `SplitNotAtomicWithDescriptor` (SHARD.md §12) on shape (iii) of
/// `sim/split.rs`, where node 4 crashes after the first of the two batches in which the variant
/// applies a split, the one with P's applied index. Without the second one node 4 comes back with
/// P past the split and with its old span, and with no right half. Check 7 trips on the first and
/// check 8 on the second, both at that start. Node 4 leads P then and takes a write to a key of
/// the right half from a client with the route from before the split. Check 9 trips at its apply.
///
/// Whether the second batch is on the disk at the crash is the disk's draw. The three trip
/// together on 990 of seeds 0 to 999, on 98 of the first hundred and on each of the first twenty,
/// so they are asserted at every tier (D-061), and on the other seeds nothing trips. The pair's
/// correct half is the correct node on the same shape, which trips no fold.
// D-181
#[test]
fn the_range_layers_folds_agree_one_by_one_and_checks_7_8_and_9_trip_under_split_not_atomic() {
    let compared = range_folds_compared();
    let correct = range_folds_for_moves(
        "the correct node on a crash at its apply of a split",
        compared,
        |seed| crash_splitting(seed, RangeVariants::correct()).records,
    );
    for (seed, outcome) in correct.iter().enumerate() {
        assert!(
            outcome.split && outcome.tripped.is_empty(),
            "seed {seed}: the correct node tripped {:?}",
            outcome.tripped
        );
    }
    let two = RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor]);
    let found = range_folds_for_moves(
        "SplitNotAtomicWithDescriptor on the same crash",
        compared,
        |seed| crash_splitting(seed, two).records,
    );
    let words = BTreeMap::from([
        (
            Fold::DescriptorAgreement,
            ["node Some(4)'s replica of range 2 was restated at", "Held"],
        ),
        (
            Fold::RightHalf,
            [
                "node 4 is a voter of range 2's configuration at its split",
                "at its restatement it holds no replica of the right half",
            ],
        ),
        (
            Fold::ServingWithinSpan,
            ["server 4 applied index", "(SHARD.md §3, at apply)"],
        ),
    ]);
    let caught = found.iter().filter(|seed| !seed.tripped.is_empty());
    for outcome in caught.clone() {
        assert!(
            outcome.tripped.keys().eq(words.keys())
                && words
                    .iter()
                    .all(|(fold, of)| of.iter().all(|of| outcome.tripped[fold].contains(of))),
            "SplitNotAtomicWithDescriptor tripped other folds, or in other words: {:?}",
            outcome.tripped
        );
    }
    assert!(
        caught.count() > 0,
        "node 4 had the second batch at each crash of {compared} compared seeds"
    );
}

/// A pin of check 8's right half's clause: (seed, node, parent, the split's index, the right half).
// D-221
type RightHalfPin = (u64, u32, u64, u64, u64);

/// The correct node's seed on which check 8's right half's clause tripped before the
/// placeholders, and on whose trace its shape is now planted (`without_the_right_half`;
/// D-109): (seed, node, parent, the split's index, the right half). Seed 45 until
/// PROPOSED D-127 moved its schedule off the install past the split; seed 2388 carries the
/// shape on D-127's tree, the install past the split, the right half through its placeholder
/// and a restatement after it, where none of seeds 0 to 1999 does.
// D-107
// PROPOSED(D-127): moved from seed 45, whose schedule D-127 moved.
// D-221: run as found.
const RIGHT_HALF_FOUND: RightHalfPin = (2388, 1, 5, 35, 30);

/// [`RIGHT_HALF_FOUND`]'s shape on the same seed, node, range and right half after D-249 and D-250, and
/// before D-262 moved it.
// D-252: moved from seed 263.
// D-262: run as found.
const RIGHT_HALF_BEFORE_NAMES: RightHalfPin = (2388, 1, 5, 39, 30);

/// [`RIGHT_HALF_FOUND`]'s shape after D-262, and before D-270 moved it: one of two in the first thousand
/// seeds then. Seed 538 until D-231 moved its schedule, seed 263 until D-249, D-250 and D-251 did, and
/// seed 2388 until D-262. As things stand none of the first thousand has it.
// D-221
// D-231: moved from seed 538.
// D-252: moved from seed 263.
// D-262: moved from seed 2388.
// D-270: run as found.
const RIGHT_HALF_BEFORE_OFFICES: RightHalfPin = (420, 2, 3, 155, 14);

/// The three pins with their runs: seed 2388 as it was found, and before D-262, and seed 420 before
/// D-270.
// D-221, D-262, D-270
fn right_half_runs() -> [(RightHalfPin, raft::Report); 3] {
    let found = found_after_d195(
        RIGHT_HALF_FOUND.0,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    [
        (RIGHT_HALF_FOUND, found),
        (
            RIGHT_HALF_BEFORE_NAMES,
            correct_before_offices(RIGHT_HALF_BEFORE_NAMES.0),
        ),
        (
            RIGHT_HALF_BEFORE_OFFICES,
            correct_with_names(RIGHT_HALF_BEFORE_OFFICES.0),
        ),
    ]
}

/// Check 8's right half's clause's violation on a pin of [`right_half_runs`], word for word.
// D-107
fn right_half_pinned_words((_, node, parent, index, right): RightHalfPin) -> String {
    format!(
        "one owner per key: node {node} is a voter of range {parent}'s configuration at its \
         split at index {index}, its replica of range {parent} has applied it, and at its \
         restatement it holds no replica of the right half {right} (SHARD.md §8, check 8)"
    )
}

/// `records` with `node`'s replica of `right` taken out from its creation on: the
/// creation, the restatements of its descriptor, and its name in every `RangesRestated`
/// of `node` — the trace of a voter that never gets its right half, which is what check
/// 8's right half's clause exists to see and what the placeholders keep the correct node
/// from tracing (D-109) — and, since the owner's reading R of D-107, the
/// switches and read-backs of `node`'s installs of `parent`, so that its restatement past
/// the split reads as an apply of it with no install that excuses it: the crash between
/// a split's durable batch and its trace, which the restated form is there for
/// (PROPOSED D-141).
fn without_the_right_half(
    records: &[TraceRecord],
    node: u32,
    parent: u64,
    right: u64,
) -> Vec<TraceRecord> {
    let parents_raft_keys = ananke_raft::store::KeyPrefix::group(parent).span().start;
    records
        .iter()
        .filter(|record| {
            !(record.node.is_some_and(|n| n.get() == node)
                && match &record.event {
                    TraceEvent::RangeCreated { range, .. }
                    | TraceEvent::RangeDescriptor { range, .. } => *range == right,
                    TraceEvent::RaftSnapshot {
                        range,
                        taken: false,
                        ..
                    } => *range == parent,
                    TraceEvent::SpanInstalled { spans, .. } => {
                        spans.iter().any(|(start, _)| *start == parents_raft_keys)
                    }
                    _ => false,
                })
        })
        .cloned()
        .map(|mut record| {
            if record.node.is_some_and(|n| n.get() == node)
                && let TraceEvent::RangesRestated { ranges, .. } = &mut record.event
            {
                ranges.retain(|range| *range != right);
            }
            record
        })
        .collect()
}

/// **Seed 45 is where check 8's right-half clause tripped on the correct node, and the
/// placeholders are what close it** (D-107, D-109). Node 2's replica of range 4
/// lagged the split at index 165 (key `k5`, right half 14) and was installed P's
/// post-split snapshot at 165 — the install's `RangeDescriptor`, at generation 2 —
/// without applying the split or creating 14. Before the placeholders nothing gave it 14,
/// and after its next restart its `RangesRestated` named no 14. Now a message of 14
/// reaches it first and it makes a placeholder of 14 (`RangeReplicaCreated`), whose
/// refused server's answer has 14's leader stream it 14's snapshot, and the install
/// creates node 2's replica of 14 (`RangeCreated { cause: snapshot }`) before node 2
/// crashes; its restatement after the restart names 14, and the clause holds. What is
/// asserted is that mechanism, step by step, and that the shape the pin had is absent,
/// with the reason: the day a schedule moves the seed off it, this says so.
///
/// **PROPOSED D-127 moved seed 45 off the install past the split**, its answers to the chunks a
/// node holds moving every node schedule, and the pin moved with [`RIGHT_HALF_FOUND`] to seed
/// 2388: node 1's replica of range 5 lags the split at index 35 (right half 30) and is installed
/// past it, makes a placeholder of 30 whose install creates node 1's replica of 30, crashes, and
/// restates both. Under the owner's reading R of D-107 (PROPOSED D-141) node 1 is an installed
/// voter from its install's switch to 30's creation, and its restatement past the split is read
/// as installed and not as an apply of it: both asserted, the wait printed (on seed 45's node 2
/// on D-141's own tree, moved to seed 2388 at the Stage C integration).
///
/// **D-209 and D-219 moved seed 2388 off the shape** (D-221): no voter is installed past any split
/// there now, which is asserted. The pin runs that seed as it was found, and beside it the lowest
/// seed that has the shape on the node as it stands.
///
/// **D-231 moved that seed, 538**: a leader serves a confirmed read after a rejection too, and the
/// run parts at the first such read. No voter is installed past a split there now, which is
/// asserted. The lowest was seed 263: node 3, range 2 split at 72, right half 38.
///
/// **D-249, D-250 and D-251 moved that seed too** (D-252), and moved seed 2388 back onto the shape:
/// node 1 is installed past range 5's split at 39, and gets the right half 30 by its placeholder.
/// So the pin is that seed twice, as found and as it stands. It takes the rules of D-249 and of
/// D-250 together: with either's off the seed does not have it. No voter is installed past a split
/// on 263 now, which is asserted.
///
/// **D-262 moved seed 2388 off the shape again.** It runs as it was found at both places. As things
/// stand no voter is installed past a split there, which is asserted, and seed 420 has the shape: node
/// 2 is installed past range 3's split at 155, and gets the right half 14 by its placeholder. One
/// more of the first thousand had it, seed 810.
///
/// **D-270 moved seed 420 off it too, and none of the first thousand has it now.** On four of them a voter
/// is installed past a split, 393, 524, 860 and 912, and none of the four has a restatement past the
/// split that is read as installed. So the pin stands on these three runs as they were found, and no
/// voter is installed past a split on seed 420 as things stand, which is asserted.
// D-107: the right half's clause's STOP, pinned where the thousand found it.
// D-109: and closed by a placeholder, on the same seed.
// PROPOSED(D-127): moved from seed 45, whose schedule D-127 moved.
// PROPOSED(D-141): and read under reading R.
// D-221: seed 2388 as found, and a seed on the node as it stands.
// D-231: seed 263 is that seed, in place of 538.
// D-252: seed 2388 is that seed again, in place of 263.
// D-262: seed 420 is that seed, in place of 2388.
// D-270: run as found, and no seed of the first thousand in its place.
#[test]
fn seed_2388_a_voter_installed_past_a_split_gets_its_right_half_through_its_placeholder() {
    for (pin, report) in right_half_runs() {
        gets_its_right_half_through_its_placeholder(pin, &report);
    }
    // D-231, D-252, D-262, D-270: the seeds that a later decision moved off the shape.
    for seed in [538, 263, 2388, 420] {
        let now = correct(seed);
        now.check()
            .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
        let checker = invariants::folded(&now.records);
        assert!(
            checker.owners().installed_voters().is_empty(),
            "seed {seed} installs a voter past a split again on the node as it stands: run the pin \
             there (CONTRIBUTING.md): {:?}",
            checker.owners().installed_voters()
        );
    }
}

/// The mechanism of seed 2388's pin, step by step, on one of [`right_half_runs`].
// D-107, D-109
// PROPOSED(D-141)
fn gets_its_right_half_through_its_placeholder(
    (seed, node, parent, index, right): RightHalfPin,
    report: &raft::Report,
) {
    report
        .check()
        .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
    let checker = invariants::folded(&report.records);
    assert_eq!(
        checker.verdict_of(Fold::Overlap),
        Ok(()),
        "seed {seed}: check 8's overlap clause"
    );
    // The shape D-107 pinned is gone, and this is why: the voter holds the right half
    // at its restatement.
    assert_eq!(
        checker.verdict_of(Fold::RightHalf),
        Ok(()),
        "seed {seed}: check 8's right-half clause"
    );
    // PROPOSED(D-141): under reading R the voter, installed past the split, is an installed
    // voter from its install's switch until its placeholder's install creates the right
    // half, and its restatement after its crash is read past the split as installed, not as
    // an apply of it, holding the right half (node 2 and 14 on seed 45, D-141's own tree;
    // node 1 and 30 on seed 2388 since the Stage C integration). The wait is printed: its
    // bound is not asserted until the owner rules.
    let voter = checker
        .owners()
        .installed_voters()
        .iter()
        .find(|voter| {
            (voter.node, voter.parent, voter.index, voter.right)
                == (u64::from(node), parent, index, right)
        })
        .unwrap_or_else(|| {
            panic!(
                "seed {seed}: node {node} is not an installed voter of range {parent}'s split at \
                 {index}: {:?}",
                checker.owners().installed_voters()
            )
        });
    let Some((given, invariants::WaitEnded::Created)) = voter.ended else {
        panic!(
            "seed {seed}: node {node}'s wait for {right} did not end in its creation: {voter:?}"
        );
    };
    println!(
        "seed {seed}: node {node} waited {:?} for {right}, from its install's switch at {:?} \
         (PROPOSED D-141, measured and not asserted)",
        given.duration_since(voter.since),
        voter.since
    );
    assert!(
        checker.owners().excused().contains(&invariants::Excused {
            node: u64::from(node),
            parent,
            index,
            right,
            held: true,
        }),
        "seed {seed}: node {node}'s restatement past range {parent}'s split at {index} was not \
         excused as installed holding {right}: {:?}",
        checker.owners().excused()
    );
    let on = |record: &TraceRecord| record.node.is_some_and(|n| n.get() == node);
    let find = |what: &str, from: usize, matches: &dyn Fn(&TraceEvent) -> bool| {
        from + report.records[from..]
            .iter()
            .position(|record| on(record) && matches(&record.event))
            .unwrap_or_else(|| panic!("seed {seed}: node {node} never traced {what}"))
    };
    let installed = find("the install past the split", 0, &|event| {
        matches!(event, TraceEvent::RangeDescriptor { range, applied, generation: 2, .. }
            if (*range, *applied) == (parent, index))
    });
    assert!(
        matches!(
            &report.records[installed - 1].event,
            TraceEvent::RaftRecovered { range, applied, .. } if (*range, *applied) == (parent, index)
        ),
        "seed {seed}: the install's descriptor does not follow its switch's restatement"
    );
    assert!(
        !report.records.iter().any(|record| on(record)
            && matches!(&record.event, TraceEvent::RangeSplit { range, .. } if *range == parent)),
        "seed {seed}: node {node} applied range {parent}'s split itself"
    );
    let placeholder = find(
        "a placeholder of the right half",
        0,
        &|event| matches!(event, TraceEvent::RangeReplicaCreated { range } if *range == right),
    );
    let created = find(
        "the right half's creation",
        placeholder,
        &|event| matches!(event, TraceEvent::RangeCreated { range, .. } if *range == right),
    );
    assert!(
        matches!(
            &report.records[created].event,
            TraceEvent::RangeCreated {
                cause: ananke_env::RangeCause::Snapshot,
                ..
            }
        ),
        "seed {seed}: node {node}'s right half was not created by its placeholder's install: \
         {:?}",
        report.records[created].event
    );
    assert!(
        !report.records[..created].iter().any(|record| on(record)
            && matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == right)),
        "seed {seed}: node {node} created the right half {right} before its placeholder did"
    );
    // The install's window (D-109 §1.6): before the descriptor was put in place at the
    // creation's trace, seed 45's node 2's placeholder answered two AppendEntries of 14
    // as a refused server, 0.2 ms and 18.8 ms after 14's creation, and 14's leader
    // restarted the stream from offset 0 to a node that held the replica.
    let answered = raft::placeholders_of(&report.records).answered_for_a_replica;
    assert_eq!(
        answered, 0,
        "seed {seed}: {answered} placeholder answers were sent for a replica its node had \
         created"
    );
    let crashed = find(
        "a crash after the right half's creation",
        created,
        &|event| matches!(event, TraceEvent::NodeCrashed { node: n } if n.get() == node),
    );
    let restated = report.records[crashed..]
        .iter()
        .find_map(|record| match &record.event {
            TraceEvent::RangesRestated { ranges, .. } if on(record) => Some(ranges.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("seed {seed}: node {node} never restated after its crash"));
    assert!(
        restated.contains(&parent) && restated.contains(&right),
        "seed {seed}: node {node}'s restatement after its crash named {restated:?}"
    );
    println!(
        "seed {seed}: node {node}'s replica of range {parent} installed past the split at \
         {index} at {:?}, made a placeholder of {right} at {:?}, installed it at {:?}, crashed \
         at {:?}, and restated {restated:?}",
        report.records[installed].at,
        report.records[placeholder].at,
        report.records[created].at,
        report.records[crashed].at
    );
}

/// **Seed 219 under `SnapshotOverlapsReplica`: one range created twice on one node, by
/// a split's apply and then an install, and check 8's created-twice clause sees the
/// second creation** (D-116, #181; found by D-110 §4). Node 3 made a placeholder
/// of range 62 at 17.653 s, before its replica of range 5 applied the split at index 346
/// that makes 62. A stream of 62 reached the placeholder, and the variant let its install
/// past the overlap check while node 3's 5 still covered 62's span. Node 3's apply of the
/// split then created 62 at 18.211 s (`RangeCreated { cause: split }`, floor 346), and the
/// install's switch, landing after it, created 62 again at 18.289 s (`RangeCreated {
/// cause: snapshot }`, floor 347). Node 3 then applied 347 again at 18.305 s, which is
/// what the run's own verdict names: Raft's state machine safety, the raft checker being
/// asked before the range layer's at every look. No two of node 3's spans overlapped when
/// the install was traced, since the split had shrunk 5 first, so check 8's overlap clause
/// is green; before this clause no check of the range layer saw the run. On the correct
/// node node 3 refuses 62's install for overlap at 18.192 s, while its 5 still covers 62,
/// and its apply of the split creates 62 once.
///
/// What is asserted: under the variant, the two creations on node 3 in that order with
/// nothing between that lets node 3 drop 62, the placeholder before both; the clause,
/// fed one record at a time, first in violation at the install's creation, in its own
/// words; the overlap clause green; and the raft checker, fed the same way, first in
/// violation after that record. On the correct node: green, the refusal for overlap
/// before the split's apply, and 62 created on node 3 once. The day a schedule moves
/// the seed off either, this says which, and the pin is re-audited (CONTRIBUTING.md).
///
/// **Pinned on seed 219 until PROPOSED D-127**, whose answers to the chunks a node holds moved
/// every node schedule and that seed off the shape. Seed 522 carries it on D-127's tree, the
/// lowest of seeds 0 to 1499 whose created-twice clause trips under the variant with the
/// split's creation first: node 1 makes a placeholder of range 14, its replica of the parent
/// applies the split at index 48 that makes 14, and the install the variant let past the overlap
/// check creates 14 a second time. Seed 1278 trips the clause the other way round, the install's
/// creation first. On seed 219 the raft checker tripped after the second creation and named
/// the run; on seed 522 it never trips, and the created-twice clause is the only check that
/// sees the run, its verdict, which is asserted in place of the raft checker's. And the
/// correct node refuses the install for overlap after its split's apply made 14, the refusal
/// of a range made here meanwhile, where on seed 219 it refused it before the apply.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed, and node 1 created range 14 once
/// under the variant. The pin then ran the seed as it was found ([`as_found`]: such a request
/// dropped, as before D-195).
///
/// **D-166 moved it again**, since a node asks the leader of a range it hears nothing from whether
/// the range dropped it. On the drawn schedule node 1 creates range 14 once under the variant, by
/// the split at index 54, which is asserted, and none of the first thousand seeds gives the
/// variant a second creation of any range. With every fault as drawn, and the quiet before the
/// first split cut from 608 to 1.5 ms, the node as it stands reaches the shape by the split at
/// index 50, so the pin runs there and no longer as found (CONTRIBUTING.md). With 12.5 ms the
/// variant makes the range twice too, and the correct node refuses the install before the split's
/// apply, as on seed 219.
///
/// **D-214 took the situation out of the node.** A split leaves a right half that is here, and an
/// install into a placeholder asks once more, right before its switch, whether its range is here.
/// So the later of the two finds what the earlier one made, under `SnapshotOverlapsReplica` too.
/// The runs under that variant have the split as built (`ranges_as_found`), and the node and its
/// cores as they were then (`node_as_found`, `raft_as_found`).
///
/// **D-209, D-210 and D-215 moved the correct half off the shape** (D-221). With either quiet no
/// install is refused there beside a split's apply, which is asserted. So the correct half runs
/// seed 522 as it was found, and two seeds as they are drawn, on the node as it stands, one for each
/// order: seed 8 for a refusal before the split's apply, and seed 568, where node 2 refuses range 6's
/// install after it.
///
/// **D-226 turned the order on seed 8**: a node that restarts empties the staging directory that it
/// finds before the next stream begins in it, so it answers that stream's first chunk later.
/// Node 3 refuses range 54's install behind its split's apply now, which is asserted. On seed 47 node 2
/// refuses range 46's install before its split's apply makes the range, the lowest of seeds 0 to 2999.
///
/// **D-231 moved those three seeds**: a leader serves a confirmed read after a rejection too, and
/// each run parts at the first such read. None of them refuses an install beside a split now, which
/// is asserted. The lowest seed of each order is pinned in their place: on seed 1889 node 3 refuses
/// range 54's install before its split's apply makes the range, and on seed 3 node 1 refuses range
/// 22's after it.
///
/// **D-249, D-250 and D-251 together moved those two** (D-252). Neither refuses an install beside a
/// split now, which is asserted. Seed 955 stands for the first order: node 3 refuses range 46's
/// install before its split's apply makes the range. Seed 229 stands for the second, where node 3
/// refuses range 14's after it. Each is the only one of the first thousand with its order.
///
/// **D-262 moved both.** Neither refuses an install beside a split as things stand, which is asserted,
/// and the two run as they were found. The lowest seed of each order stands beside them: on seed 58
/// node 1 refuses range 14's install before its split's apply makes the range, and on seed 865 node 2
/// refuses range 22's after it. One more of the first thousand has the first order, seed 413, and none
/// the second.
///
/// **D-270 moved those two, and D-278 and D-279 moved seed 345**, which had the first order after D-270. The
/// three run as they were found. A node does what waits between two takes of snapshots, so a split's apply
/// waits less and an install seldom comes before it. No seed of the first thousand had the first order then.
/// Seed 31 had the second, where node 2 refuses range 46's install after its split's apply, the only one of
/// them.
///
/// **D-282 moved seed 31**, which runs as it was found. Seed 245 has the second order as things stand, on node
/// 2 with range 22, the only one of the first thousand, and none has the first.
/// On the node as it stands every seed of a directed run meets the refusal
/// (`every_seed_of_the_overlap_shape_passes_on_the_correct_node`, `sim/tests/split.rs`).
// D-116
// PROPOSED(D-127): re-pinned from seed 219, whose schedule D-127 moved.
// D-195: run as found, until D-166.
// D-166: on the node as it stands, with one quiet of the schedule cut short.
// D-214: with the split's apply as built under the variant.
// D-221: the correct half as found, and a seed for each order on the node as it stands.
// D-226: seeds 47 and 568, and seed 8 with its order turned.
// D-231: seeds 1889 and 3 in their place.
// D-252: seeds 955 and 229 in theirs, since D-249, D-250 and D-251.
// D-262: the two run as found, and seeds 58 and 865 beside them.
// D-278, D-279: seed 345 as found, and seed 31.
// D-282: seed 31 as found, and seed 245.
#[test]
fn seed_522_a_split_and_an_install_create_one_range_twice_and_check_8_sees_the_second() {
    let (seed, node, index, right) = (522u64, 1u32, 50u64, 14u64);
    let on = |record: &TraceRecord| record.node.is_some_and(|n| n.get() == node);
    let buggy = ranges_as_found(RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]));
    // The seed's schedule, with `quiet` between its stale sender and its first split.
    let run = |quiet, cores: Variants, nodes: NodeVariants, variants| {
        let mut schedule = raft::Schedule::draw_on_the_node(seed);
        assert!(matches!(
            schedule.faults[3],
            raft::Fault::StaleSender { .. }
        ));
        assert!(matches!(schedule.faults[4], raft::Fault::Split { .. }));
        assert_eq!(schedule.gaps[3], Duration::from_millis(608));
        schedule.gaps[3] = quiet;
        raft::run_on(Cluster::Node, seed, schedule, cores, nodes, variants)
    };
    let under_the_variant = |quiet| {
        run(
            quiet,
            raft_as_found(Variants::correct()),
            node_as_found(NodeVariants::correct()),
            buggy,
        )
    };
    // D-166: the situation, absent from the drawn schedule even with the variant.
    let drawn = under_the_variant(Duration::from_millis(608));
    drawn
        .check()
        .unwrap_or_else(|violation| panic!("seed {seed} as drawn: {violation}"));
    let drawn_creations: Vec<_> = drawn
        .records
        .iter()
        .filter(|record| on(record))
        .filter_map(|record| match record.event {
            TraceEvent::RangeCreated {
                range,
                cause,
                floor_index,
                ..
            } if range == right => Some((cause, floor_index)),
            _ => None,
        })
        .collect();
    assert_eq!(
        drawn_creations,
        [(ananke_env::RangeCause::Split, 54)],
        "seed {seed} as drawn: node {node}'s creations of {right} under SnapshotOverlapsReplica"
    );
    let variant = under_the_variant(Duration::from_micros(1_500));
    let records = &variant.records;
    // The range whose split at `index` makes the right half.
    // PROPOSED(D-127)
    let parent = records
        .iter()
        .find_map(|record| match record.event {
            TraceEvent::RangeSplit {
                range,
                right: made,
                index: at,
                ..
            } if made == right && at == index => Some(range),
            _ => None,
        })
        .unwrap_or_else(|| panic!("seed {seed}: no split at {index} made range {right}"));
    let find = |what: &str, from: usize, matches: &dyn Fn(&TraceEvent) -> bool| {
        from + records[from..]
            .iter()
            .position(|record| on(record) && matches(&record.event))
            .unwrap_or_else(|| {
                panic!(
                    "seed {seed} under SnapshotOverlapsReplica: node {node} never traced {what}; \
                     the schedule has moved off the pin's shape, so re-audit it (CONTRIBUTING.md)"
                )
            })
    };
    let placeholder = find(
        "a placeholder of the right half",
        0,
        &|event| matches!(event, TraceEvent::RangeReplicaCreated { range } if *range == right),
    );
    let by_split = find(
        "the right half's creation by the split",
        placeholder,
        &|event| {
            matches!(event, TraceEvent::RangeCreated {
            range, cause: ananke_env::RangeCause::Split, parent: Some(p), floor_index, ..
        } if (*range, *p, *floor_index) == (right, parent, index))
        },
    );
    let by_install = find(
        "a second creation of the right half",
        by_split + 1,
        &|event| matches!(event, TraceEvent::RangeCreated { range, .. } if *range == right),
    );
    let floor = match &records[by_install].event {
        TraceEvent::RangeCreated {
            cause: ananke_env::RangeCause::Snapshot,
            floor_index,
            ..
        } => *floor_index,
        other => panic!(
            "seed {seed}: node {node}'s second creation of {right} is not an install's: {other:?}"
        ),
    };
    assert!(
        !records[..by_split].iter().any(|record| on(record)
            && matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == right)),
        "seed {seed}: node {node} created {right} before its split's apply did"
    );
    let dropped = records[by_split + 1..by_install].iter().find(|record| {
        matches!(&record.event, TraceEvent::NodeCrashed { node: n } if n.get() == node)
            || (on(record)
                && matches!(
                    &record.event,
                    TraceEvent::RaftRefused { .. } | TraceEvent::RangeRemoved { .. }
                ))
    });
    assert!(
        dropped.is_none(),
        "seed {seed}: between node {node}'s two creations of {right} it let it go: {dropped:?}"
    );
    // The clause, one record at a time: first in violation at the install's creation.
    let mut owners = invariants::OneOwnerPerKey::default();
    let tripped = records.iter().position(|record| {
        owners.push(record);
        owners.created_twice_verdict().is_err()
    });
    assert_eq!(
        tripped,
        Some(by_install),
        "seed {seed}: check 8's created-twice clause did not first trip at node {node}'s \
         second creation of {right}"
    );
    let checker = invariants::folded(records);
    assert_eq!(
        checker.verdict_of(Fold::CreatedTwice),
        Err(format!(
            "one owner per key: node {node} traced a `RangeCreated {{ cause: snapshot }}` of \
             range {right} at floor index {floor} while it holds range {right} initialised, \
             created by a split at floor index {index}, with no `RangeRemoved` of it, crash or \
             refusal of the node between: a replica created twice on one node (SHARD.md §5, \
             the apply's \"R already initialised here\"; §8, check 8)"
        )),
        "seed {seed}: check 8's created-twice clause"
    );
    assert_eq!(
        checker.verdict_of(Fold::Overlap),
        Ok(()),
        "seed {seed}: check 8's overlap clause, which the split's shrinking of {parent} keeps \
         green here"
    );
    // Raft's state machine safety sees the harm later, at the re-apply.
    // On seed 219 the raft checker tripped after the second creation, node 3 applying an
    // index again, and that was the run's verdict. On this seed it never trips: the
    // created-twice clause is the only check that sees the run, and the run's verdict.
    // PROPOSED(D-127)
    let mut log = ananke_sim::judging(
        ananke_raft::invariants::Checker::new(raft::SERVERS as usize),
        variant.variants,
    );
    let raft_tripped = records.iter().position(|record| {
        log.extend(ananke_sim::traced(std::slice::from_ref(record)));
        log.verdict().is_err()
    });
    assert_eq!(
        raft_tripped, None,
        "seed {seed}: the raft checker tripped, at record {raft_tripped:?}: re-read what sees \
         node {node}'s second creation of {right} at {by_install}"
    );
    let why = variant
        .check()
        .expect_err("the seed fails under SnapshotOverlapsReplica");
    assert!(
        why.contains("a replica created twice on one node"),
        "seed {seed}: the run's verdict under SnapshotOverlapsReplica: {why}"
    );
    // The correct node: the install refused for overlap, and one creation.
    // On seed 219 the correct node refused the install while its parent still covered the
    // right half, before the split's apply; on this seed the stream completes after the
    // apply made the range, and the refusal is the one of a range made here meanwhile
    // (`a_placeholders_install_of_a_range_made_here_meanwhile_is_refused`, D-110).
    // PROPOSED(D-127)
    // D-166: with a longer quiet the refusal is seed 219's, where the variant makes it twice too.
    let longer = under_the_variant(Duration::from_micros(12_500));
    let why = invariants::folded(&longer.records)
        .verdict_of(Fold::CreatedTwice)
        .expect_err("the variant makes a range twice with the longer quiet too");
    assert!(
        why.contains(&format!(
            "node {node} traced a `RangeCreated {{ cause: snapshot }}` of range {right} "
        )) && why.contains(&format!("created by a split at floor index {index}")),
        "seed {seed}: with the longer quiet: {why}"
    );
    // D-221: absent from the node as it stands.
    let refuses_none = |what: &str, now: &raft::Report| {
        checked(now).unwrap_or_else(|violation| panic!("{what} fails: {violation}"));
        assert_eq!(
            refused_beside_a_split(now),
            BTreeSet::new(),
            "{what}: a node refuses an install of a range that its split makes again: run the \
             correct half there (CONTRIBUTING.md)"
        );
    };
    let mut refusals = Vec::new();
    for (quiet, after) in [(1_500, true), (12_500, false)] {
        let quiet = Duration::from_micros(quiet);
        let (cores, nodes) = (Variants::correct(), NodeVariants::correct());
        let found = run(
            quiet,
            raft_as_found(cores),
            node_as_found(nodes),
            ranges_as_found(RangeVariants::correct()),
        );
        let (refused, at) = made_once_beside_a_refusal(&found, node, right, after);
        assert_eq!(at, index, "seed {seed}, {quiet:?}: the split's index");
        refusals.push(refused);
        let now = run(quiet, cores, nodes, RangeVariants::correct());
        refuses_none(&format!("seed {seed}, {quiet:?}"), &now);
    }
    // D-231, D-262: and from the seeds that had one of the two orders before it.
    for seed in [47, 8, 568, 1889, 3, 955, 229, 58, 865, 345, 31] {
        refuses_none(&format!("seed {seed}"), &correct(seed));
    }
    // D-221: each order on the drawn schedule.
    // D-262, D-270: the two before it as found, and the two that D-262 left, on the node of their time.
    // D-278, D-279: seed 345 as found. The second order was seed 31's alone, and no seed had the first
    // (52350866408, 1,000 seeds).
    // D-282: seed 31 as found. As things stand seed 245 alone has the second, and no seed has the first
    // (52359619565, 1,000 seeds).
    for (report, node, right, after) in [
        (correct_before_offices(955), 3, 46, false),
        (correct_before_offices(229), 3, 14, true),
        (correct_with_names(58), 1, 14, false),
        (correct_with_names(865), 2, 22, true),
        (correct_before_takes(345), 3, 70, false),
        (correct_before_walks(31), 2, 46, true),
        (correct(245), 2, 22, true),
    ] {
        let seed = report.seed;
        let (refused, at) = made_once_beside_a_refusal(&report, node, right, after);
        println!(
            "seed {seed}: the correct node {node} created {right} once, by the split at {at}, and \
             refused its install for overlap at {refused:?}"
        );
    }
    println!(
        "seed {seed}: under SnapshotOverlapsReplica node {node} made a placeholder of {right} at \
         {:?}, created it by the split at {:?} and by the install at {:?}, which check 8's \
         created-twice clause trips at and the run's verdict names; the correct node created \
         {right} once and refused the install for overlap at {:?}, and with the longer quiet at \
         {:?}",
        records[placeholder].at,
        records[by_split].at,
        records[by_install].at,
        refusals[0],
        refusals[1]
    );
}

/// The nodes that refused an install for overlap, each with the range, where the node made that
/// range by its split's apply.
// D-221
fn refused_beside_a_split(report: &raft::Report) -> BTreeSet<(u32, u64)> {
    let on = |record: &TraceRecord| record.node.map(ananke_env::NodeId::get);
    let made: BTreeSet<(u32, u64)> = report
        .records
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RangeCreated {
                range,
                cause: ananke_env::RangeCause::Split,
                ..
            } => Some((on(record)?, range)),
            _ => None,
        })
        .collect();
    report
        .records
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftSnapshotStartOver {
                range,
                reason: ananke_env::StartOver::Overlaps,
                ..
            } => Some((on(record)?, range)),
            _ => None,
        })
        .filter(|refused| made.contains(refused))
        .collect()
}

/// The correct half of seed 522's pin: `node` created `right` once, by a split, and refused an
/// install into its placeholder for overlap, after that creation if `after` and before it if not.
/// When it refused, and the split's index.
// D-116
fn made_once_beside_a_refusal(
    report: &raft::Report,
    node: u32,
    right: u64,
    after: bool,
) -> (ananke_env::Instant, u64) {
    let seed = report.seed;
    checked(report).unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
    let on = |record: &TraceRecord| record.node.is_some_and(|n| n.get() == node);
    let records = report.records.iter().enumerate();
    let created: Vec<(usize, &TraceEvent)> = records
        .clone()
        .filter(|(_, record)| {
            on(record)
                && matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == right)
        })
        .map(|(at, record)| (at, &record.event))
        .collect();
    let [
        (
            made,
            TraceEvent::RangeCreated {
                cause: ananke_env::RangeCause::Split,
                floor_index,
                ..
            },
        ),
    ] = created[..]
    else {
        panic!("seed {seed}: node {node} did not create {right} once, by a split: {created:?}");
    };
    let refused = records
        .clone()
        .find(|(_, record)| {
            on(record)
                && matches!(record.event, TraceEvent::RaftSnapshotStartOver {
                    range, reason: ananke_env::StartOver::Overlaps, ..
                } if range == right)
        })
        .map(|(at, _)| at);
    assert!(
        refused.is_some_and(|refused| (refused > made) == after),
        "seed {seed}: node {node} was to refuse {right}'s install for overlap {} its split's apply \
         created it ({refused:?}, {made})",
        if after { "after" } else { "before" }
    );
    let refused = &report.records[refused.expect("asserted")];
    (refused.at, *floor_index)
}

fn median_of(sorted: &[Duration]) -> Option<Duration> {
    (!sorted.is_empty()).then(|| sorted[(sorted.len() - 1) / 2])
}

fn medians(by_range: &BTreeMap<u64, Vec<Duration>>) -> (Option<Duration>, BTreeMap<u64, Duration>) {
    let mut all: Vec<Duration> = Vec::new();
    let mut per_range = BTreeMap::new();
    for (range, lags) in by_range {
        let mut lags = lags.clone();
        all.extend(lags.iter().copied());
        lags.sort_unstable();
        if let Some(median) = median_of(&lags) {
            per_range.insert(*range, median);
        }
    }
    all.sort_unstable();
    (median_of(&all), per_range)
}

/// The seeds a variant caught at a high rate runs: a tenth of the tier and never
/// fewer than twenty, `sim/tests/engine.rs`'s `high_rate_share` (D-055, D-061).
///
/// The rate the assertion rests on is over the share, as D-061 requires, and the
/// share is what keeps this binary's cost near the sweeps beside it. Every variant
/// run on the share was measured over the share before the assertion was written,
/// and the lowest of them is `ResetTimerOnAnyRpc`: at its rate a share of twenty
/// catches none with probability about 1e-6 and a share of a hundred about 1e-30.
// PROPOSED(D-082): the high-rate variants on the node run a share of the tier.
fn high_rate_share() -> u64 {
    (seeds() / 10).max(seeds().min(20))
}

/// The violations a sweep found, split by the check that reported each: the ones
/// the variant is **about**, and the ones some other check made.
///
/// **A catch is the variant's only when the check that reported it is a check the
/// variant breaks** (RAFT.md §5's table, the `What catches it` column). Until
/// PROPOSED D-091 every test here read `checked(...).err()` and counted whatever came
/// back, so a violation by an unrelated check propped up a positive assertion —
/// "caught" — and, in the absence tests, was reported as the variant being caught at
/// all. One gap in the **correct** node's own run did exactly that: the timer bound
/// PROPOSED D-089's per-range aim reached was reported on three different variants,
/// on seeds where each of the three injects nothing, and the quoted violations were
/// the timer strings word for word. Attribution is what tells those apart, and it is
/// the shape `sim/tests/raft.rs` already uses for `NoPreVote`, whose catch is counted
/// by the pre-vote check and not by whichever check a run failed first.
// PROPOSED(D-082): a catch on the node is attributed, not counted.
// PROPOSED(D-091): a catch is attributed to the variant's own violation, and a catch
// by an unrelated violation fails rather than passes.
#[derive(Debug, Default)]
struct Caught {
    /// Violations by one of the checks named for this variant: its catch.
    own: Vec<String>,
    /// Violations by any other check. These are real failures and they are reported
    /// as themselves — never as this variant's catch.
    other: Vec<String>,
}

impl Caught {
    /// Splits `violations` by whether the check that made each is one of `checks`,
    /// named as [`mechanism`] names them.
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    fn split(violations: Vec<String>, checks: &[&str]) -> Self {
        let mut caught = Self::default();
        for violation in violations {
            if checks.contains(&mechanism(&violation)) {
                caught.own.push(violation);
            } else {
                caught.other.push(violation);
            }
        }
        caught
    }
}

/// The violations `variants` was caught by over the share, split by [`Caught`]
/// against the `checks` this variant's catch is attributed to, with the rate and the
/// mechanisms printed.
///
/// §12 asks each variant to be re-asserted "to the standard its Phase 2 test asserts
/// and no stronger", and `checks` is that standard: RAFT.md §5's `What catches it`
/// for the variant, which is what its Phase 2 test asserts against.
// PROPOSED(D-082): a catch on the node is attributed, not counted.
// PROPOSED(D-091): a catch is attributed to the variant's own violation.
fn caught_on(
    name: &str,
    variants: impl Into<Variants> + Copy + Send + Sync,
    checks: &[&str],
) -> Caught {
    let seeds = high_rate_share();
    let violations: Vec<String> = sweep(seeds, |seed| {
        variant_violation(checked(&buggy(seed, variants)))
    })
    .into_iter()
    .flatten()
    .collect();
    let mut by_check: BTreeMap<&str, usize> = BTreeMap::new();
    for violation in &violations {
        *by_check.entry(mechanism(violation)).or_default() += 1;
    }
    let caught = Caught::split(violations, checks);
    let rate = caught.own.len() as f64 * 100.0 / seeds as f64;
    println!(
        "node: {name} caught on {}/{seeds} seeds ({rate:.1}%) by {checks:?}, its own checks; \
         {} more violations came from other checks and are not its catch; every violation by \
         {by_check:?}, first of its own: {}",
        caught.own.len(),
        caught.other.len(),
        caught.own.first().map_or("", String::as_str)
    );
    caught
}

/// Which check a violation came from, for the attribution [`Caught`] rests on.
///
/// The names are the checks' own words. `the node failed` is not a check at all: it
/// is the node telling the scenario its own apply stream had a hole, which is a real
/// catch of a real bug and a different statement from a safety fold's. The last two
/// are `checked`'s own, not `Report::check`'s: what a run must reach for the stream
/// variants to assert anything, and the one path this node has not got.
// PROPOSED(D-082): a catch on the node is attributed, not counted.
fn mechanism(violation: &str) -> &'static str {
    for (needle, name) in [
        ("pre-vote:", "pre-vote"),
        ("timers:", "timers"),
        ("state machine safety", "state machine safety"),
        ("committed entries", "committed entries stay"),
        ("commit majority:", "commit by majority"),
        ("commit by current term", "commit by current term"),
        ("match starts:", "match starts"),
        ("log matching", "log matching"),
        ("election safety", "election safety"),
        ("leader completeness", "leader completeness"),
        ("linearizability", "linearizability"),
        ("descriptor agreement", "descriptor agreement"),
        ("serving within span", "serving within span"),
        ("owners' generations", "owners' generations"),
        ("client refreshes", "client refreshes"),
        // D-109: check 20.
        ("placeholder votes once", "placeholder votes once"),
        // D-216: check 24.
        ("installed state:", "installed state"),
        ("liveness", "liveness"),
        ("follower log:", "the follower-log bound"),
        ("failed:", "the node failed"),
        // PROPOSED(D-091): `checked`'s own, which were "something else" before and
        // are named now that a name decides where a violation is counted. Since the
        // merge with `main` the first is `whole_node_reseed`'s: D-077's fan-out
        // broken, which is a refusal not made durable after the next crash.
        ("refused its store", "a store refused"),
        ("this seed's evidence is vacuous", "no snapshot action"),
        ("nothing was checkpointed for a stream", "no take completed"),
    ] {
        if violation.contains(needle) {
            return name;
        }
    }
    "something else"
}

/// Whether the run's ranges wedged by the liveness check's own reading: the fold,
/// asked as `check()` asks it, of uniform schedules only (D-016).
fn wedged(report: &raft::Report) -> bool {
    report.uniform() && report.liveness().is_err()
}

/// Whether `liveness`'s own per-range answer (`raft::Report::liveness_of_the_ranges`, the
/// code `liveness` asks) fails a run that D-076's reading from the heal, over the map the run
/// started with, passes: so what fails it is a range a split cut, read from its first
/// post-heal write, wedged or slow beside a sibling whose completion the starting map took
/// for its own (#148), on a run that reading passes on every range. Read whatever the per-key
/// reading says of the run, which in the node sweep reports every such run first and names
/// only the key. With the halves not asked, as `liveness` asked none before PROPOSED D-121, it
/// holds of no run. A run whose reading from the heal fails some other range already failed
/// the per-range answer before the halves were asked, and is not counted (seed 137, seed 76
/// until the Stage C integration).
// PROPOSED(D-121): `liveness`'s per-range answer, where the starting map's passes.
fn a_half_alone_fails_the_per_range_answer(report: &raft::Report) -> bool {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let live = report.ranges_with_a_majority_up();
    let from_the_heal = report
        .writes_after_heal_by_starting_range()
        .into_iter()
        .all(|(range, took)| !live.contains(&range) || took.is_some_and(|took| took <= bound));
    from_the_heal && report.liveness_of_the_ranges().is_err()
}

/// Whether a violation is the read bound's (`READS_OUTSTANDING`, D-076 point 12).
fn by_the_read_bound(violation: &str) -> bool {
    mechanism(violation) == "the node failed" && violation.contains("registered reads")
}

/// Whether a read-bound trip on this run is the **wedge's second reporter**: the
/// liveness fold, asked of the run regardless of its schedule, reports that a range's
/// clients stopped completing writes after the heal.
///
/// The difference matters since the merge with `main`. A wedged range's clients retry
/// their reads, each retry is registered again (issue #125), and `READS_OUTSTANDING` —
/// sized on the correct node, which never wedges — fails the node before `check()`
/// reaches its liveness clause, or on a schedule `check()` never asks liveness of
/// (D-016 asks it of uniform schedules only). Either way a run the wedge caught would
/// read as the node's own failure, which is how `main`'s nightly on c178682 read one
/// read-bound trip as five catches. The fold's reading is used here only to attribute
/// a trip the bound has already reported; it asserts nothing on its own, so D-016's
/// rule that liveness is a claim about uniform schedules is untouched.
// PROPOSED(D-086): a read-bound trip downstream of a wedge is attributed to the wedge.
fn read_bound_reports_a_wedge(report: &raft::Report, violation: &str) -> bool {
    by_the_read_bound(violation) && report.liveness().is_err()
}

/// Whether a read-bound trip with **no** wedge the fold reports is the **variant's
/// load** and not the node's failure: the correct node, run on the same seed, passes.
///
/// `SharedSnapshotDir`'s stream never completes, and on a run whose writes still
/// complete within the liveness bound its leader's reads can still wait past the
/// clients' retries, each retry registered again (issue #125), until the replica
/// holds more than `READS_OUTSTANDING` — a bound sized on the correct node, which
/// holds at most 16 over a thousand seeds of these arms. That is the variant's doing
/// through a check RAFT.md §5 does not name for it, so it is neither its catch nor
/// the node's failure; it is counted and printed as what it is. A seed the correct
/// node trips the bound on too is the node's, and stays a failure.
// PROPOSED(D-086): a read-bound trip with no wedge is the variant's load only where the
// correct node passes the seed.
fn read_bound_is_the_variants_load(report: &raft::Report, violation: &str) -> bool {
    by_the_read_bound(violation)
        && report.liveness().is_ok()
        && VariantOutcome::reported(correct(report.seed).check()) == VariantOutcome::Passed
}

// Phase 2's variants on `sim/raft.rs`'s arms, re-asserted on the node (§10, §12).
// Each is caught on some seed at every tier on the one-group server; the rate on
// the node was measured before the assertion was written (D-061) and is in the
// entry. Where a rate falls under 5 % the assertion moves to the thousand-seed
// tier, as D-061 requires, and says so.

#[test]
fn a_server_that_sends_before_it_persists_is_caught_on_the_node() {
    // Against Q41's round the one that matters most: a send that follows a core's
    // persist leaves when that persist resolves, and the variant sends it first
    // (§10). On the node the round submits four ranges' persists together, so the
    // send the variant lets out early races a sync that carries other ranges' work.
    // Attributed to the checks RAFT.md §5 names for it: commit by majority, and
    // leader completeness where a crash falls between the send and the persist.
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    let caught = caught_on(
        "SendBeforePersist",
        Variant::SendBeforePersist,
        &["commit by majority", "leader completeness"],
    );
    assert!(
        !caught.own.is_empty(),
        "SendBeforePersist was never caught on the node by a check it breaks, which is what \
         RAFT.md §5 names for it: {caught:?}"
    );
}

#[test]
fn a_server_that_applies_before_commit_is_caught_on_the_node() {
    // Its Phase 2 test asserts a bare catch, so this does too (§12, "no stronger").
    // The attribution is printed rather than asserted, and it is worth reading: on
    // this tier three of the twenty catches are the **node failing**, not a safety
    // fold — `server 1 failed: range 2: apply of 189 after 186`, the node's own apply
    // task refusing a hole in its applied stream. That is a real catch of the real
    // bug by the node's own oracle, and it is a different statement from state
    // machine safety's, which is why the entry says so rather than leaving it in the
    // count.
    // PROPOSED(D-091): a catch is attributed to the variant's own violation. The
    // node's own oracle is named beside RAFT.md §5's two, for the reason above: a
    // hole in the applied stream is this bug and nothing else's.
    let caught = caught_on(
        "ApplyBeforeCommit",
        Variant::ApplyBeforeCommit,
        &["state machine safety", "linearizability", "the node failed"],
    );
    assert!(
        !caught.own.is_empty(),
        "ApplyBeforeCommit was never caught on the node by a check it breaks: {caught:?}"
    );
}

#[test]
fn a_server_without_pre_vote_is_caught_on_the_node() {
    // Its Phase 2 test asserts the **mechanism**, not a bare catch: `by_pre_vote > 0`
    // (`sim/tests/raft.rs`). §12 asks for that standard and no stronger, so a bare
    // catch here would be weaker than Phase 2's and this asserts the same thing — the
    // catch is pre-vote's own property, a server raising its term while cut off.
    // PROPOSED(D-082): a catch on the node is attributed, not counted.
    let caught = caught_on("NoPreVote", Variant::NoPreVote, &["pre-vote"]);
    assert!(
        !caught.own.is_empty(),
        "NoPreVote was never caught on the node by pre-vote's own property, which is what \
         its Phase 2 test asserts: {caught:?}"
    );
}

#[test]
fn a_leader_that_commits_an_older_terms_entry_by_count_is_caught_on_the_node() {
    // The Figure 8 driver's window (D-031), on the node: the burst writes a key of
    // the range the arm drew, so the backlog the restarted leader re-sends is that
    // range's.
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    let caught = caught_on(
        "CountOlderTermForCommit",
        Variant::CountOlderTermForCommit,
        &["commit by current term", "leader completeness"],
    );
    assert!(
        !caught.own.is_empty(),
        "CountOlderTermForCommit was never caught on the node by a check it breaks: {caught:?}"
    );
}

#[test]
fn a_follower_that_truncates_on_every_append_is_caught_on_the_node() {
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    let caught = caught_on(
        "TruncateOnEveryAppend",
        Variant::TruncateOnEveryAppend,
        &["committed entries stay"],
    );
    assert!(
        !caught.own.is_empty(),
        "TruncateOnEveryAppend was never caught on the node by committed entries staying, \
         which is what RAFT.md §5 names for it: {caught:?}"
    );
}

#[test]
fn a_server_that_resets_its_timer_on_any_message_is_caught_on_the_node() {
    // PROPOSED(D-091): a catch is attributed to the variant's own violation — the
    // timer check, which is the one this variant is written for. That matters more
    // here than anywhere else on this binary: PROPOSED D-091's fourth arm narrows
    // the timer check, and a variant whose catch *is* the timer check is where a
    // narrowing would show up as a loss. It does not: the rate is in the entry,
    // measured before and after.
    let caught = caught_on(
        "ResetTimerOnAnyRpc",
        Variant::ResetTimerOnAnyRpc,
        &["timers"],
    );
    assert!(
        !caught.own.is_empty(),
        "ResetTimerOnAnyRpc was never caught on the node by the timer check, which is the \
         check it is written for: {caught:?}"
    );
}

#[test]
fn a_leader_that_trusts_the_clock_is_caught_on_the_node() {
    // The lease trial on the node hands **every** range to the slowest clock, so a
    // node cut off with the reading client holds four leases and not one. What the
    // correct node does — revoke — and that some seed exceeds the drift bound at all
    // are asserted where the correct node is already run, in the sweep above; here
    // the buggy node runs alone, which is what keeps this test to one run a seed.
    //
    // The catch is a stale read, found by linearizability. On the node it is asserted
    // from the **nightly's ten thousand**, not from the thousand-seed tier the
    // one-group test asserts it at, and the reason is the node's own rate: the stale
    // read is caught on **78 of 10 000 seeds, 0.78 %** here, and 6 of the first 1 000,
    // 0.6 %, against one group's 4.0 % on the same arms.
    //
    // D-061 reasons with P(none) = (1 − p)^n, n the seeds the assertion sees at the
    // lowest tier it is asserted at. At 0.78 % a **thousand** seeds catch none with
    // probability 0.9922^1000 = 4.0e-4, about one run in 2 500, and at the 0.6 % the
    // thousand itself measured, 0.994^1000 = 2.4e-3, one run in 410 — either way a
    // tier that reddens a tree with nothing wrong, against the 0.96^1000 = 1.9e-18 of
    // the one-group assertion this was copied from. At the **nightly's ten thousand**
    // the same arithmetic gives 0.9922^10000 = 9.8e-35, and 7.3e-27 at the thinner
    // rate. So the tier moves to where the statistics are, as `SharedSnapshotDir`'s
    // liveness catch already is (D-061; `sim/tests/raft.rs`). The owner ruled it on
    // 2026-09-23; PROPOSED(D-088) has the measurement and its machine.
    //
    // It is **not** a narrower window: the node's lease trial hands over *every* range
    // the node holds, so the window is wider than the one-group trial's, not
    // narrower. The rate keeps printing at every tier, which is D-061's other half —
    // a tier that asserts nothing still has to say what it saw, or the day the rate
    // collapses nobody learns of it until the nightly. The one-group assertion is
    // untouched at its own tier, where 4.0 % belongs.
    // PROPOSED(D-088): the node's stale read asserts at the nightly's ten thousand.
    //
    // The catch is counted by the check that makes it — the linearizability search,
    // which is where a stale lease read is reported — and not by whichever check a
    // run failed first (PROPOSED D-091).
    let seeds = seeds();
    let violations: Vec<String> = sweep(seeds, |seed| {
        variant_violation(checked(&buggy(seed, Variant::LeaseTrustsTheClock)))
    })
    .into_iter()
    .flatten()
    .collect();
    let caught = Caught::split(violations, &["linearizability"]);
    let rate = caught.own.len() as f64 * 100.0 / seeds as f64;
    println!(
        "node: LeaseTrustsTheClock caught on {}/{seeds} seeds ({rate:.1}%) by the \
         linearizability search, its own check; {} more violations came from other checks \
         and are not its catch, first of its own: {}",
        caught.own.len(),
        caught.other.len(),
        caught.own.first().map_or("", String::as_str)
    );
    // The tier, not a share of it: this test sweeps `seeds()` itself, so the gate is
    // reached at exactly the seed count the nightly sets and not a tenth of it.
    if seeds >= 10_000 {
        assert!(
            !caught.own.is_empty(),
            "LeaseTrustsTheClock was never caught on the node over {seeds} seeds by the \
             linearizability search, which is the check RAFT.md §5 names for it; at the \
             0.78 % PROPOSED(D-088) measured over ten thousand, ten thousand seeds catch \
             none with probability 9.8e-35, so this is the node having changed and not a \
             draw: {caught:?}"
        );
    }
}

/// The pair rule for the registration a refused read leaves behind
/// (`NodeVariant::RefusedReadLeft`, D-076), **under the raft arms**: the node exactly
/// as it was before D-076, whose `reads` map grows by one on every read a replica
/// refuses and never shrinks.
///
/// D-076 caught it on `sim/ranges.rs` at a bound of 8, on 535 of 1 000 seeds. The
/// bound is 38 since PR #109's merge with `main` re-measured it by D-076's own rule
/// (point 12), and at 38 `sim/ranges.rs`'s runs are too short for the leak to reach
/// it — **0 of 1 000** there, in release — so the catch is asserted here, where a run
/// holds four ranges' leaders through crashes, isolations and streams for long enough
/// that the refused reads pile up past the bound; `sim/ranges.rs`'s pair keeps the
/// fault's firing and prints its rate. The bound is the only oracle for this leak
/// (D-076's review, R2), so the catch and the firing are one measurement here: the
/// most reads the leaking node held is printed beside the rate at every tier.
///
/// Measured before it was asserted (D-061), on the merged tree in release: caught on
/// **108 of 1 000 seeds (10.8 %)**, 8 of 100 and 2 of 20, every one by the bound, the
/// leaking replica holding up to **61** reads at once against the correct node's 16.
/// At 10.8 % the gate's twenty see none about one run in ten (0.892^20 = 0.10), which
/// is a flake, and a hundred see none about once in ninety thousand (1.1e-5), so the
/// catch is asserted **from the hundred-seed tier** and printed at every tier — the
/// tier D-089 put `SnapshotWithoutCurrentLast`'s injection at, for the same arithmetic.
// PROPOSED(D-086): the read leak's catch moves to the arms, where the bound of 38 sees it.
#[test]
fn a_node_that_leaves_a_refused_reads_registration_behind_is_caught_on_the_node() {
    /// One seed under the leaking node: whether it failed, whether the bound named
    /// it, and the most reads one replica held at once.
    struct Leak {
        seed: u64,
        failed: bool,
        named: bool,
        worst: Option<u64>,
        /// What the checks said, for the catch the bound did not make.
        outcome: VariantOutcome,
    }
    let seeds = seeds();
    let outcomes: Vec<Leak> = sweep(seeds, |seed| {
        let report = raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::of(&[NodeVariant::RefusedReadLeft]),
            RangeVariants::correct(),
        );
        let outcome = VariantOutcome::reported(report.check());
        let named = outcome
            .violation()
            .is_some_and(|violation| violation.contains("registered reads"));
        Leak {
            seed,
            failed: outcome.violation().is_some(),
            named,
            worst: report
                .reads_outstanding_worst()
                .map(|(_, _, outstanding)| outstanding),
            outcome,
        }
    });
    let caught = outcomes.iter().filter(|leak| leak.failed).count();
    let named = outcomes.iter().filter(|leak| leak.named).count();
    let worst = outcomes.iter().filter_map(|leak| leak.worst).max();
    let rate = caught as f64 * 100.0 / seeds as f64;
    println!(
        "node: RefusedReadLeft caught on {caught}/{seeds} seeds ({rate:.1}%), {named} of them \
         by the outstanding-reads bound; the most reads a leaking replica held at once was \
         {worst:?}"
    );
    // The tier, not a share of it: this sweeps `seeds()` itself.
    if seeds >= 100 {
        assert!(
            caught > 0,
            "the node that keeps every read it refuses passed every one of {seeds} seeds under \
             the raft arms; at the 10.8 % measured over a thousand, a hundred seeds catch none \
             with probability 1.1e-5, so this is the node or the bound having changed and not \
             a draw"
        );
    }
    assert_decided(outcomes.iter().map(|leak| &leak.outcome));
    let others: Vec<String> = outcomes
        .iter()
        .filter(|leak| leak.failed && !leak.named)
        .map(|leak| {
            leak.outcome
                .violation()
                .map_or_else(|| format!("seed {}", leak.seed), str::to_owned)
        })
        .collect();
    assert_eq!(
        named,
        caught,
        "{} of the {caught} seeds caught were caught by something other than the \
         outstanding-reads bound, which is not what this pair is for: {others:?}",
        caught - named
    );
}

#[test]
fn the_nodes_arms_aim_at_every_range_and_not_at_one() {
    // §11, env 8: a leader-relative arm on a node of many ranges chooses its range
    // from its own stream. What says the draw is spent is the set of ranges the
    // schedules of a run of seeds aim at — one range would mean three of the four
    // never saw a leader isolation, a leader crash or a Figure 8 burst at all.
    //
    // This reads `Schedule::range_of`, which is the range each fault **draws**, and for
    // every arm but two that is also the range it aims at. `Fault::CrashInstalling` and
    // `Fault::RetakeUnderStream` resolve theirs against the trace at the arm
    // (`lagging_range`), preferring this draw where it qualifies; what those two aimed
    // at is `Report::install_aims` and `Report::stream_aims`, asserted on the correct
    // node's sweep. So what this measures is the **draw**, which is still what §11 asks
    // about: a range the draw never reaches is one an arm aims at only by the accident
    // of no other range qualifying.
    // PROPOSED(D-089): the stream arms aim their victim at a range it lags.
    let mut aimed: BTreeSet<u64> = BTreeSet::new();
    for seed in 0..64 {
        let schedule = raft::Schedule::draw_on_the_node(seed);
        assert_eq!(schedule.range_picks.len(), schedule.faults.len());
        for i in 0..schedule.faults.len() {
            aimed.insert(schedule.range_of(Cluster::Node, i));
        }
    }
    println!("node: over 64 seeds the arms aimed at ranges {aimed:?}");
    assert_eq!(
        aimed,
        ranges().into_iter().collect::<BTreeSet<u64>>(),
        "the arms do not reach every range of the node"
    );
}

#[test]
fn a_seed_replays_to_the_same_trace_on_the_node() {
    // The node's schedule is the simulator's: one engine, one socket and four cores
    // on one ticker, with the persists of a round resolved in the order the
    // scheduling stream draws (D-073). Two runs of one seed must still be the same
    // run, records and all (SPEC.md §1.6).
    let first = correct(2);
    let second = correct(2);
    assert_eq!(first.records.len(), second.records.len());
    for (a, b) in first.records.iter().zip(&second.records) {
        assert_eq!(a.at, b.at);
        assert_eq!(a.event, b.event);
    }
}

// --- The sharded check-quorum scenario (PROPOSED D-085, D-049, D-077) ---

use ananke_sim::quorum::{self, NodeReport};

/// What a sweep of the sharded scenario saw, printed at every tier.
#[derive(Debug, Default)]
struct QuorumNodeFigures {
    seeds: u64,
    ranges_refused: usize,
    ranges_reseeded: usize,
    ranges_on_the_keepers_majority: usize,
    ranges_on_the_cut_off_leader: usize,
    commits_through_a_reseeded_replica: usize,
    step_downs: usize,
    /// The answers D-049's rule is about: rejections **carrying the refused mark**
    /// (PROPOSED D-087). Under the key this figure was written for — a rejection
    /// stamped incarnation 0 — it was 0 on every seed at every tier, because the
    /// node has no store-less state. It is not 0 now. Counted from the refusal on: the cut
    /// waits for the refused node's fences, and most of these answers come before it (D-212).
    refused_rejections: usize,
    /// Answers from **no store at all**, stamped incarnation 0, where only a store can
    /// answer. D-077's node has none, which is the half of PROPOSED D-085's finding that
    /// D-087 leaves standing, and `NodeReport::check` fails the seed if it ever does.
    store_less_answers: usize,
    /// The answers of the victim's placeholders, which have no store: what a user range's
    /// leader hears until an install makes the replica again. And those of them that
    /// acknowledged something or lacked one of the two marks of the loss: 0, and
    /// `NodeReport::check` fails the seed on it (D-225).
    placeholder_answers: usize,
    placeholder_without_a_mark: usize,
    /// The victim's replicas that an install made: one for each user range of each seed.
    made_by_an_install: usize,
    /// The longest wait between the refused node's restart and the cut, and the seeds on which
    /// a replica was not back when the wait ended: 0, and `NodeReport::check` fails the seed.
    longest_wait_for_the_replicas: Duration,
    seeds_a_replica_was_missing_at_the_cut: u64,
    /// Marked rejections the victim **sent** once its replica of the same range held
    /// something (send order, since delays reorder deliveries): the figure a
    /// mark read per node rather than per replica moves when it is set too **widely**,
    /// and `NodeReport::check` fails the seed on it.
    marked_after_filled: usize,
    /// Its dual: **unmarked** rejections the victim sent after that range's replica
    /// was refused and before anything of that range had landed there — what
    /// the same per-node mark does when it is set too **narrowly**, which is what a
    /// mark read off one replica and stamped on the others looks like.
    /// `refused_rejections` above is a sweep-wide total and sees only the mark's
    /// complete disappearance; this sees most of it go. Also 0, and
    /// `NodeReport::check` fails the seed on it, naming the range.
    // m1 of the review of this slice.
    unmarked_before_filled: usize,
    /// The node's other answers: rejections a caught-up re-seeded replica sends,
    /// carrying its store's own incarnation and no mark, and answers that fitted.
    store_rejections: usize,
    fitted: usize,
    step_downs_naming_anyone_uncounted: usize,
    streams: usize,
    seeds_carrying_both_outcomes: u64,
    /// The root and the meta range, asked the hold's clauses since D-119
    /// (issue #143), counted apart from the user ranges so the figures above read as
    /// D-085 and D-101 measured them: the system ranges on the keeper's majority, those
    /// of them that had an entry of the keeper's term to commit — which nothing in the
    /// scenario drives, and which `NodeReport::check` then requires committed — those
    /// that committed in the hold, and those on the cut-off leader.
    system_ranges_on_the_keepers_majority: usize,
    system_ranges_with_an_entry_to_commit: usize,
    system_commits_in_the_hold: usize,
    system_ranges_on_the_cut_off_leader: usize,
    /// Seeds on which the root, and seeds on which the meta range, had its leader left
    /// on the far side of the cut and a vote or pre-vote of the keeper's campaign refused
    /// by the victim's re-seeded replica in the hold: the situation the "elected in the
    /// hold" clause decides on that range, and the one a re-seeded replica that votes
    /// gets wrong.
    seeds_a_cut_off_root_was_refused_a_vote: u64,
    seeds_a_cut_off_meta_range_was_refused_a_vote: u64,
    /// Votes the victim's re-seeded replicas granted in the hold, every range's: 0 on a
    /// node that keeps D-035.
    votes_granted_by_the_victim: usize,
    /// Seeds on which the fan-out clause, asked on its own (`NodeReport::fan_out`), named
    /// a replica the node's refusal left unrefused, whatever `NodeReport::check` asks
    /// before it: 0 on the correct node, every seed under `RefuseOneRangeOnly` (the review
    /// of PROPOSED D-136, N1).
    seeds_the_fan_out_fell_short: u64,
}

impl QuorumNodeFigures {
    fn add(&mut self, report: &NodeReport) {
        self.seeds += 1;
        self.seeds_carrying_both_outcomes += u64::from(report.both_outcomes);
        self.longest_wait_for_the_replicas = self.longest_wait_for_the_replicas.max(report.settled);
        self.seeds_a_replica_was_missing_at_the_cut += u64::from(!report.missing.is_empty());
        let (Some(cast), Some(holds)) = (report.cast.as_ref(), report.holds()) else {
            return;
        };
        // PROPOSED(D-136): the clause asked on its own, not behind the checks before it.
        self.seeds_the_fan_out_fell_short += u64::from(report.fan_out().is_err());
        // The answers, the streams and the step-downs are every range's, the system
        // ranges' with the user ranges' (D-119); the sides are counted apart.
        let user_ranges = ranges();
        for hold in holds.values() {
            self.ranges_refused += usize::from(hold.replica_refused);
            self.ranges_reseeded += usize::from(hold.reseeded);
            self.refused_rejections += hold.refused_rejections + hold.refused_before_the_cut;
            self.store_less_answers += hold.store_less_answers;
            self.placeholder_answers += hold.placeholder_answers;
            self.placeholder_without_a_mark += hold.placeholder_without_a_mark;
            self.made_by_an_install += hold.made_by_an_install;
            self.marked_after_filled += hold.marked_after_filled;
            self.unmarked_before_filled += hold.unmarked_before_filled;
            self.store_rejections += hold.store_rejections;
            self.fitted += hold.fitted;
            self.streams += hold.streams;
            self.votes_granted_by_the_victim += hold.votes_granted;
            let user = user_ranges.contains(&hold.range);
            if hold.leader == cast.keeper && user {
                self.ranges_on_the_keepers_majority += 1;
                self.commits_through_a_reseeded_replica +=
                    usize::from(hold.commit_after_cut.is_some());
            } else if hold.leader == cast.keeper {
                self.system_ranges_on_the_keepers_majority += 1;
                self.system_ranges_with_an_entry_to_commit += usize::from(hold.entry_to_commit);
                self.system_commits_in_the_hold += usize::from(hold.commit_after_cut.is_some());
            } else if hold.leader == cast.other && user {
                self.ranges_on_the_cut_off_leader += 1;
            } else if hold.leader == cast.other {
                self.system_ranges_on_the_cut_off_leader += 1;
                let refused = u64::from(hold.votes_refused > 0);
                if hold.range == ananke_sim::ranges::ROOT_RANGE {
                    self.seeds_a_cut_off_root_was_refused_a_vote += refused;
                } else {
                    self.seeds_a_cut_off_meta_range_was_refused_a_vote += refused;
                }
            }
            if let Some((_, uncounted)) = &hold.quorum_lost {
                self.step_downs += 1;
                self.step_downs_naming_anyone_uncounted += usize::from(!uncounted.is_empty());
            }
        }
    }
}

/// The sharded scenario over the tier's seeds under `variants` and `node`: every
/// seed's outcome, the figures, and how often the checks that can have nothing to judge had
/// something (D-216).
fn quorum_node_sweep(
    variants: impl Into<Variants> + Copy + Send + Sync,
    node: NodeVariants,
) -> (Vec<VariantOutcome>, QuorumNodeFigures, Judged) {
    let figures = std::sync::Mutex::new(QuorumNodeFigures::default());
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds(), |seed| {
        let report = quorum::node_run(seed, variants, node);
        tally(&figures).add(&report);
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        VariantOutcome::reported(report.check())
    });
    let (figures, judged) = (figures.into_inner().unwrap(), judged.into_inner().unwrap());
    (outcomes, figures, judged)
}

/// The sharded check-quorum scenario's positive control (PROPOSED D-085): **one
/// fault, an answer per range**.
///
/// One `mark_store_lost` at the victim's restart refuses the node and every replica
/// it holds (D-077), each re-seeded with a store incarnation of its own; the third
/// node is then cut off, and check quorum is asked separately of each range's leader
/// about that one refused node, the root's and the meta range's with the four user
/// ranges' (D-119, issue #143). On nearly every seed the run carries **both**
/// outcomes at once, which no single-range scenario can: the ranges the keeper leads
/// keep their leader through the hold and commit what they are given past their commit
/// index at the cut, on a majority of the keeper and the node the refusal re-seeded;
/// the ranges the cut-off node leads lose theirs within two windows and three ticks and
/// stay leaderless, because a re-seeded replica neither votes nor campaigns (D-035) and
/// the keeper alone is no majority.
///
/// The figures print what D-049's own halves need of the node;
/// `d_049s_rule_has_a_site_on_the_node_now_and_its_pair_waits_on_the_scenarios_own_threshold` is
/// where they are asserted.
///
/// Every counter asserted above zero here is well above D-061's 5 % at every tier: the
/// per-range ones run about one seed in two (one in three for a system range with an
/// entry to commit, D-119's table), so the gate's twenty asserts them too.
// PROPOSED(D-085): sharded is one fault and four answers, not the scenario four times.
// D-119: the hold clauses ask the system ranges too.
#[test]
fn the_sharded_quorum_scenario_asks_every_ranges_leader_about_one_refused_node() {
    let (outcomes, figures, judged) =
        quorum_node_sweep(Variants::default(), NodeVariants::correct());
    let violations = violations(&outcomes);
    eprintln!("sharded quorum, correct: {judged}");
    eprintln!(
        "sharded quorum, correct: {} of {} seeds failed, {figures:?}, first: {}",
        violations.len(),
        seeds(),
        violations.first().map_or("", String::as_str)
    );
    assert!(violations.is_empty(), "{}", violations[0]);
    assert_decided(&outcomes);
    // The shape the checks need, asserted rather than assumed: every replica the node
    // hosts refused and re-seeded a seed — six, the root's and the meta range's with
    // the user ranges' (D-119) — both outcomes reached, and the answers that
    // carried the keeper's office actually delivered.
    let ranges = u64::try_from(Cluster::Node.hosted().len()).expect("small");
    assert_eq!(
        figures.ranges_refused as u64,
        figures.seeds * ranges,
        "the one refusal did not fan out to every range on every seed"
    );
    assert_eq!(figures.ranges_reseeded as u64, figures.seeds * ranges);
    // D-225: each user range came back by one install, and its placeholder was heard before.
    let user_ranges = u64::try_from(Cluster::Node.ranges().len()).expect("small");
    assert_eq!(
        figures.made_by_an_install as u64,
        figures.seeds * user_ranges,
        "a user range of the refused node came back other than by one install"
    );
    assert!(
        figures.placeholder_answers > 0,
        "no placeholder of the refused node answered, so the clause on its marks asked nothing"
    );
    // PROPOSED(D-136): the fan-out clause asked on its own is green on the correct node,
    // the pair's other half of `RefuseOneRangeOnly`'s every seed below.
    assert_eq!(
        figures.seeds_the_fan_out_fell_short, 0,
        "the fan-out clause, asked on its own, named the correct node's refusal"
    );
    assert!(
        figures.ranges_on_the_keepers_majority > 0 && figures.ranges_on_the_cut_off_leader > 0,
        "the sweep reached only one of the scenario's two outcomes"
    );
    assert!(
        figures.seeds_carrying_both_outcomes > 0,
        "no seed carried both outcomes at once, which is the whole of what a sharded \
         scenario says over a single-range one"
    );
    assert!(
        figures.fitted > 0,
        "no answer of a re-seeded replica fitted, so no keeper's office was kept on one"
    );
    // The system ranges reached both outcomes too, so their clauses asked something.
    assert!(
        figures.system_ranges_on_the_keepers_majority > 0
            && figures.system_ranges_on_the_cut_off_leader > 0,
        "the system ranges reached only one of the scenario's two outcomes"
    );
    assert!(
        figures.system_ranges_with_an_entry_to_commit > 0
            && figures.system_commits_in_the_hold >= figures.system_ranges_with_an_entry_to_commit,
        "no keeper's system range had an entry to commit, or fewer committed than had one, \
         so the commit clause asked of them asked nothing"
    );
    // The situation D-035 decides, reached on each system range, and decided: the
    // keeper asked and the re-seeded replica said no, on this half of the pair; its other
    // half is `a_reseeded_system_replica_that_votes_is_caught`.
    assert!(
        figures.seeds_a_cut_off_root_was_refused_a_vote > 0,
        "on no seed did the keeper ask the victim's root replica for a vote and get refused"
    );
    assert!(
        figures.seeds_a_cut_off_meta_range_was_refused_a_vote > 0,
        "on no seed did the keeper ask the victim's meta replica for a vote and get refused"
    );
    assert_eq!(
        figures.votes_granted_by_the_victim, 0,
        "a re-seeded replica granted a vote in the hold, which D-035 says it never does"
    );
}

/// The system ranges' half of the pair (D-119, issue #143): a re-seeded replica
/// of `range` that grants votes past its quarantine, and no other replica of the node
/// doing so. D-035 broken where the cluster's routing lives, which until now passed ten
/// thousand seeds: the hold's clauses iterated the four user ranges, and on none of those
/// seeds does the vote break an invariant the run reaches.
///
/// **The catch.** On a seed where the cut leaves `range`'s leader on the far side, the
/// keeper campaigns, the victim's replica grants the vote that is the second of three
/// (the mechanism, asserted per seed), and the keeper is elected in the hold, where its
/// office needed a majority it should not have had. The clause that names it is the one
/// the user ranges have always had: "became leader of it in the hold".
///
/// **The second witness** is the check of D-035's promise itself (D-212): a server that lost
/// its store gives no vote and no pre-vote. It is asked last, so it speaks on the seeds where
/// the replica's word elected nobody in the hold. It must name `range`.
///
/// Any other verdict fails this test: the variant is one range's, and every other replica
/// still keeps D-035. The vote could elect a candidate without an entry the range committed
/// before the crash, as `RefuseOneRangeOnly`'s amnesiac vote once did on seed 2994, but no
/// seed of ten thousand shows it here, so that witness is not admitted: D-101's
/// rule is to admit what is measured and to read the rest before admitting it.
///
/// Measured before it was asserted (Q39, D-061): see D-119's table. The range's
/// leader is on the far side on about one seed in two and the catch is about as often,
/// so the catch is asserted at every tier and the rate printed at every tier.
// D-119: the hold clauses ask the system ranges too.
fn a_reseeded_system_replica_that_votes_is_caught(variant: Variant, range: u64) {
    let outcomes: Vec<(VariantOutcome, bool, bool)> = sweep(seeds(), |seed| {
        let report = quorum::node_run(seed, variant, NodeVariants::correct());
        let (cut_off, voted) =
            report
                .cast
                .as_ref()
                .zip(report.holds())
                .map_or((false, false), |(cast, holds)| {
                    let hold = &holds[&range];
                    (hold.leader == cast.other, hold.votes_granted > 0)
                });
        (VariantOutcome::reported(report.check()), cut_off, voted)
    });
    let elected_in_the_hold = format!(": range {range}: ");
    let by_the_clause = |verdict: &str| {
        verdict.contains(&elected_in_the_hold)
            && verdict.contains("became leader of it in the hold")
    };
    // D-212
    let of_the_range = format!(" of group {range}");
    let by_the_promise =
        |verdict: &str| verdict.contains(": a lost store: ") && verdict.ends_with(&of_the_range);
    let caught: Vec<&str> = outcomes
        .iter()
        .filter_map(|(o, ..)| o.violation())
        .collect();
    let by_clause = caught.iter().filter(|v| by_the_clause(v)).count();
    let by_promise = caught.iter().filter(|v| by_the_promise(v)).count();
    eprintln!(
        "sharded quorum, {:?}: {by_promise} seeds caught by a vote after the loss that elected \
         nobody in the hold",
        Variants::from(variant)
    );
    eprintln!(
        "sharded quorum, {:?}: caught on {} of {} seeds ({by_clause} by the hold's election \
         clause on range {range}); the cut left its leader on the far side on {} seeds and the \
         victim's replica granted a vote in the hold on {}, first: {}",
        Variants::from(variant),
        caught.len(),
        seeds(),
        outcomes.iter().filter(|(_, cut_off, _)| *cut_off).count(),
        outcomes.iter().filter(|(.., voted)| *voted).count(),
        caught.first().unwrap_or(&"")
    );
    assert!(
        by_clause > 0,
        "the hold's election clause caught {variant:?} on no seed: {caught:?}"
    );
    assert_decided(outcomes.iter().map(|(outcome, ..)| outcome));
    assert_eq!(
        by_clause + by_promise,
        caught.len(),
        "{variant:?} was caught by something other than the hold's election clause and a vote \
         after the loss on range {range}, where every other replica keeps D-035; read it before \
         admitting it: {caught:?}"
    );
    // The mechanism, on every seed the clause caught: the vote that made the majority.
    for (outcome, cut_off, voted) in &outcomes {
        let verdict = outcome.violation();
        if verdict.is_some_and(by_the_clause) {
            assert!(
                *cut_off && *voted,
                "{verdict:?} named the clause, but the range's leader was on the far side: \
                 {cut_off}, and the victim's replica granted a vote in the hold: {voted}"
            );
        }
    }
}

/// `a_reseeded_system_replica_that_votes_is_caught` on the root.
// D-119: the hold clauses ask the system ranges too.
#[test]
fn a_reseeded_root_replica_that_votes_is_caught_on_the_sharded_quorum_scenario() {
    a_reseeded_system_replica_that_votes_is_caught(
        Variant::ReseededRootReplicaVotes,
        ananke_sim::ranges::ROOT_RANGE,
    );
}

/// `a_reseeded_system_replica_that_votes_is_caught` on the meta range.
// D-119: the hold clauses ask the system ranges too.
#[test]
fn a_reseeded_meta_replica_that_votes_is_caught_on_the_sharded_quorum_scenario() {
    a_reseeded_system_replica_that_votes_is_caught(
        Variant::ReseededMetaReplicaVotes,
        ananke_sim::ranges::META_RANGE,
    );
}

/// The node's own variant beside the correct node (the pair rule, CONTRIBUTING.md):
/// `RefuseOneRangeOnly` (D-077) marks down only the range whose store open failed,
/// where a loss in the shared engine is every replica's.
///
/// **This is the catch a single-range world cannot make.** On one group, refusing the
/// one range *is* refusing the node, so the variant does nothing there and D-077
/// catches it on its own scenario's shape. Here it is caught from this scenario's
/// side, by the clause that asks the fan-out per range: the store that opens first is
/// range 0's (D-096), so the variant refuses the root alone, and none of the
/// five other replicas the clause asks about — the meta range's first, since
/// D-119 — was refused, so none was re-seeded either.
///
/// Measured before it was asserted (Q39, D-061): caught on every seed of the gate's
/// twenty, and the rate is printed at every tier.
///
/// **`NodeReport::check` asks the ranges' invariants before the fan-out clause**, so
/// on a seed where the lost state already broke one of them, the catch is named by
/// the invariant and not by the clause. The variant's replicas left unrefused are
/// re-created empty in the fresh engine, at incarnation 1 and quarantine clear, and
/// that state has two witnesses beside the clause, both the one bug — the node's other
/// replicas serving over an engine that lost state (D-077):
///
/// - **state machine safety on the meta range** (D-098): the replica of range 1,
///   never refused and so never given the index-0 state the re-seed writes a refused
///   system range, applies the first `MetaUpdate` over nothing and takes every span;
/// - **leader completeness** on a range the variant left unrefused (D-101): the
///   empty replica votes again on state its node lost (D-035), and its vote elects a
///   candidate missing an entry the range committed before the victim's crash. It was
///   one seed in ten thousand (seed 2994), and since D-119 moved the cut it is
///   none of seeds 0 to 19 999, so its firing is asserted at no tier. It stays admitted
///   because the vote that makes it is still there: seed 2994's pin below asserts the vote
///   and the harm's absence. Group 0 is excluded: the variant refuses range 0 exactly as
///   the correct node does, so a violation there is not this bug and fails the test.
///
/// The fan-out clause, asked on its own, is asserted to fall short on every seed at every
/// tier, and as the verdict it is asserted seen from the thousand (both since PROPOSED
/// D-136, below); every catch is one of the three or check 20's below, and each one's share
/// is printed at every tier.
///
/// `NodeReport::check` asks the range layer's checks too, after the ranges' invariants
/// and before the history and the fan-out clause (D-106, issue #140). Until
/// PROPOSED D-136 none of their folds was in violation under the variant on any of seeds
/// 0 to 999, and at ten thousand the split was D-101's to the seed (3 338 / 6 661 / 1;
/// 3 338 / 6 662 / 0 since D-119 moved seed 2994). D-136 has check 20 forget at a
/// node's refusal what the node held (issue #221), and that gives the bug a **fourth
/// witness**: the variant's unrefused replicas, empty and with no descriptor, are neither
/// created nor restated after the refusal, and each grant of theirs is check 20's "from a
/// node that holds no replica of it". Measured on this tree, release, at the premerge's
/// thousand: 655 by the meta range's state machine, as before, and 332 by check 20 of the
/// 345 the fan-out clause named before D-136, which now names 13. Those are the verdicts;
/// check 20's fold itself is in violation on 987 of the thousand, the 655 among them.
/// Check 20 on range 0, which the variant refuses as the correct node does, is not this bug
/// and fails the test as leader completeness of group 0 does. The fan-out clause's catch as
/// the verdict, at 1.3 %, is under D-061's 5 %, so it is asserted from the thousand. It is
/// rare only because check 20 is asked before it on the same seeds, so every tier asserts
/// the clause asked on its own (`NodeReport::fan_out`), which falls short on every seed,
/// and the variant's firing, one range refused per seed where the correct node refuses six
/// (the review of D-136, N1). A fold that names any other catch fails this test as "caught
/// by something other than", and is read before it is admitted.
///
/// D-212 gives the bug a **fifth witness**. The commit check asks which store holds an entry
/// and not only which server. The variant's unrefused replicas stand in the engine that the
/// re-seed built, carry no quarantine and so answer without the re-seeded mark, and a leader
/// counts them at once: "on [2] only in a store built after its first was lost". The check is
/// asked before the ranges' folds, so some seeds that check 20 or the meta range named are
/// this one's now. Of group 0 it is not this bug, for that range is refused and its loss is
/// fenced, and it fails the test.
// PROPOSED(D-085): sharded is one fault and four answers, not the scenario four times.
// D-101: leader completeness off group 0 is the third witness of the one bug.
// PROPOSED(D-136): check 20 off group 0 is the fourth.
// D-212: the commit check off group 0 is the fifth.
#[test]
fn a_node_that_refuses_only_one_range_is_caught_on_the_sharded_quorum_scenario() {
    let (outcomes, figures, _) = quorum_node_sweep(
        Variants::default(),
        NodeVariants::of(&[NodeVariant::RefuseOneRangeOnly]),
    );
    let caught = violations(&outcomes);
    let by_fan_out = caught
        .iter()
        .filter(|v| v.contains("but not this range's replica"))
        .count();
    let by_meta = caught
        .iter()
        .filter(|v| v.contains("state machine safety") && v.contains("of group 1 "))
        .count();
    let by_vote = caught
        .iter()
        .filter(|v| leader_completeness_group(v).is_some_and(|group| group != 0))
        .count();
    let on_the_root: Vec<&String> = caught
        .iter()
        .filter(|v| leader_completeness_group(v) == Some(0))
        .collect();
    let by_check_20 = caught
        .iter()
        .filter(|v| unheld_grant_range(v).is_some_and(|range| range != 0))
        .count();
    let check_20_on_the_root: Vec<&String> = caught
        .iter()
        .filter(|v| unheld_grant_range(v) == Some(0))
        .collect();
    let by_store = caught
        .iter()
        .filter(|v| rebuilt_store_group(v).is_some_and(|group| group != 0))
        .count();
    let store_on_the_root: Vec<&String> = caught
        .iter()
        .filter(|v| rebuilt_store_group(v) == Some(0))
        .collect();
    eprintln!(
        "sharded quorum, RefuseOneRangeOnly: caught on {} of {} seeds ({by_fan_out} by the \
         fan-out clause, {by_meta} by state machine safety on the meta range, {by_vote} by \
         leader completeness off group 0, {} by leader completeness of group 0, \
         {by_check_20} by check 20 off group 0, {} by check 20 on group 0, {by_store} by the \
         commit check off group 0, {} by the commit check on group 0), {figures:?}, \
         first: {}",
        caught.len(),
        seeds(),
        on_the_root.len(),
        check_20_on_the_root.len(),
        store_on_the_root.len(),
        caught.first().map_or("", String::as_str)
    );
    assert_eq!(
        caught.len() as u64,
        seeds(),
        "RefuseOneRangeOnly was not caught on every seed: {caught:?}"
    );
    // PROPOSED(D-136): the variant's firing and the fan-out clause asked on its own at every
    // tier, the clause as the verdict from the thousand (D-061: 13 of 1 000).
    assert_eq!(
        figures.ranges_refused as u64, figures.seeds,
        "RefuseOneRangeOnly refused other than one range per seed, so the fan-out the clause \
         asks for did not fall short on every seed: {figures:?}"
    );
    assert_eq!(
        figures.seeds_the_fan_out_fell_short, figures.seeds,
        "the fan-out clause, asked on its own, did not name RefuseOneRangeOnly on every seed: \
         {figures:?}"
    );
    if seeds() >= 1000 {
        assert!(
            by_fan_out > 0,
            "the fan-out clause caught it on no seed of the thousand: {caught:?}"
        );
    }
    assert!(
        on_the_root.is_empty(),
        "leader completeness failed on group 0, the range the variant refuses exactly as \
         the correct node does, so it is not the variant's amnesia: {on_the_root:?}"
    );
    assert!(
        check_20_on_the_root.is_empty(),
        "check 20 named a grant of group 0, the range the variant refuses exactly as the \
         correct node does, so it is not the variant's unrefused replicas: \
         {check_20_on_the_root:?}"
    );
    assert!(
        store_on_the_root.is_empty(),
        "a leader of group 0 counted a rebuilt store before its loss was settled. The variant \
         refuses that range exactly as the correct node does, so its fence failed: \
         {store_on_the_root:?}"
    );
    assert_eq!(
        by_fan_out + by_meta + by_vote + by_check_20 + by_store,
        caught.len(),
        "caught by something other than the fan-out, the meta range's state machine, leader \
         completeness off group 0, check 20 off group 0 or the commit check off group 0: \
         {caught:?}"
    );
}

/// The group of a commit that counted a store built after its server's first was lost, read
/// off the words `ananke_raft::invariants` writes, "commit majority: leader {leader} committed
/// index {index} of group {group} (term {entry_term}) in term {term} with it durable on
/// {holders} of voters {voters}, and on {rebuilt} only in a store built after its first was
/// lost", or `None` for any other verdict.
// D-212: the commit check off group 0 is the fifth witness of the one bug.
fn rebuilt_store_group(verdict: &str) -> Option<u64> {
    let (_, after) = verdict.split_once(": commit majority: leader ")?;
    let (_, after) = after.split_once(" of group ")?;
    let (group, after) = after.split_once(" (term ")?;
    if !after.contains(" only in a store built after its first was lost") {
        return None;
    }
    group.parse().ok()
}

/// The range a check 20 verdict names when the grant is from a node that holds no replica
/// of it, read off the words `PlaceholderVotesOnce` writes — "placeholder votes
/// once: node {node} granted range {range}'s {what} in term {term} to node {candidate}
/// from a node that holds no replica of it, ..." — or `None` for any other verdict,
/// a placeholder's grant among them.
// PROPOSED(D-136): check 20 off group 0 is the fourth witness of the one bug.
fn unheld_grant_range(verdict: &str) -> Option<u64> {
    let (_, after) = verdict.split_once(": placeholder votes once: node ")?;
    let (_, after) = after.split_once(" granted range ")?;
    let (range, after) = after.split_once("'s ")?;
    if !after.contains(" from a node that holds no replica of it,") {
        return None;
    }
    range.parse().ok()
}

/// The group a leader-completeness verdict names, read off the words
/// `ananke_raft::invariants` writes — "leader completeness: index {index} of group
/// {group} (term {entry_term}) was committed in term {in_term} but server {server},
/// leader of term {term}, does not hold it" — or `None` for any other verdict.
// D-101: leader completeness off group 0 is the third witness of the one bug.
fn leader_completeness_group(verdict: &str) -> Option<u64> {
    let (_, after) = verdict.split_once(": leader completeness: index ")?;
    let (_, after) = after.split_once(" of group ")?;
    let (group, after) = after.split_once(" (term ")?;
    if !after.contains(" but server ") {
        return None;
    }
    group.parse().ok()
}

/// **Seed 2994 is the variant's amnesiac vote, and since D-119 the vote without its
/// harm.** It was the one seed of the nightly's ten thousand on fdc5fc0 (run 38082122222) that
/// `RefuseOneRangeOnly` was caught on by leader completeness, which the pair's attribution did
/// not then admit (D-101).
///
/// The mechanism, asserted rather than the verdict alone, as it was until D-221. Before the
/// victim's crash the leader of range 4's term 1 committed index 14 on a majority that held the victim and not server 2.
/// The victim restarts on a store marked lost; the variant refuses range 0 alone, so the
/// victim's replica of range 4 is re-created in the fresh engine as a first start creates it —
/// term 0, nothing in its log, incarnation 1, neither refused nor quarantined. With server 3
/// cut off, server 2 asks for votes in term 3, and the victim's empty replica grants one: it is
/// the only vote server 2 is given, and with its own it is the majority of three that elects it.
///
/// **The harm is absent, asserted, with the reason.** Until D-119 the cut came at 1.32 s, 8 ms
/// after server 3 took range 4 in term 2, with the root still naming the victim as its leader.
/// Server 2 was then elected with index 13 as its last, without index 14, and leader
/// completeness named it ahead of the fan-out clause. D-119's cut waits for the root's new
/// leader, at 1.354 s, so it comes at 1.37 s; in those 50 ms server 3 catches server 2 up, server
/// 2 is elected at index 15, and nothing is lost. The verdict is now the other witness, state
/// machine safety on the meta range. No seed of 0 to 19 999 reaches the harm on this tree, so
/// there is no seed to move this pin to. The day this one does, the verdict and the last index
/// below both say so, and the pin can go back to asserting it.
///
/// The correct node on the same seed is the other half: the same victim, its replica of the range
/// refused with its node, made again by the install of a stream and quarantined there (D-225),
/// asked for votes and granting none (D-035), and the seed green.
///
/// **D-209 and D-212 moved the run** (D-221), and it keeps the shape with other numbers. The victim
/// is server 2. Its empty replicas of ranges 5, 2 and 1 each grant server 1 the one vote that
/// elects it in term 2. The test reads range 2: index 9 was committed with the victim holding it,
/// and server 1 is elected with index 9 as its last, so nothing is lost. The scenario takes no
/// range set, so the seed is not run as it was found. D-221 counted such a vote on 978 of seeds 0
/// to 999, and the harm on none.
///
/// **D-249 moved it again** (D-252), and only the number changed: index 8 was committed with the
/// victim holding it, not yet 9, and server 1 is elected in term 2 with index 9 as its last. None
/// of seeds 0 to 999 has the harm now either: the last index of every leader that such a vote
/// elects is at or past the largest one that the victim held ([run
/// 51968804979](https://github.com/pchrysostomou/ananke/actions/runs/51968804979)).
// D-101: the amnesiac vote, pinned where the nightly found it.
// D-119: the hold clauses ask the system ranges too.
// D-221: the numbers since D-209 and D-212.
// D-252: index 8, since D-249.
#[test]
fn seed_2994_is_an_unrefused_empty_replicas_vote_electing_a_leader_that_holds_the_entry() {
    let report = quorum::node_run(
        2994,
        Variants::default(),
        NodeVariants::of(&[NodeVariant::RefuseOneRangeOnly]),
    );
    an_empty_replicas_vote_elects_a_leader_that_holds_the_entry(2994, &report, (2, 8, 1, 2));
}

/// The mechanism of seed 2994's pin on `report`, its run under `RefuseOneRangeOnly`: the victim's
/// empty replica of `group` alone elects `candidate` in `term`, which holds `index`, the entry that
/// the victim held when it was committed.
// D-101
// D-252: a function, so that a search can ask it of any vote.
fn an_empty_replicas_vote_elects_a_leader_that_holds_the_entry(
    seed: u64,
    report: &quorum::NodeReport,
    (group, index, candidate, term): (u64, u64, u64, u64),
) {
    let violation = report
        .check()
        .expect_err("the seed is no longer caught under RefuseOneRangeOnly");
    assert_eq!(
        violation,
        format!(
            "seed {seed}: state machine safety: index 2 of group 1 was applied to effect none \
             on one server and took on server 2"
        ),
        "seed {seed}'s schedule has moved again. If this is leader completeness of group \
         {group}, the amnesiac vote's harm is back: assert it here as D-101 did"
    );
    assert_eq!(leader_completeness_group(&violation), None);
    let cast = report.cast.as_ref().expect("the cast was taken");
    let victim = cast.victim;
    assert_ne!(
        cast.leaders[&ananke_sim::ranges::ROOT_RANGE],
        victim,
        "seed {seed}: the cut left the root naming the victim, which is what D-119's wait stops"
    );
    let records = &report.records;
    let refusal = records
        .iter()
        .position(|r| matches!(r.event, TraceEvent::RaftRefused { server, .. } if server == victim))
        .expect("the victim was refused");
    // Before the crash: the entry was committed, and the victim held it.
    let before = &records[..refusal];
    assert!(
        before.iter().any(|r| matches!(
            r.event,
            TraceEvent::RaftCommit { range, index: i, .. } if range == group && i >= index
        )),
        "seed {seed}: index {index} of group {group} was not committed before the refusal"
    );
    assert!(
        before.iter().any(|r| matches!(
            r.event,
            TraceEvent::RaftAppend { server, range, index: i, entry_term: 1, .. }
                if server == victim && range == group && i == index
        )),
        "seed {seed}: the victim did not hold index {index} of group {group} before its crash"
    );
    // The refusal: range 0 alone, and the victim's replica of the group re-created
    // empty and unmarked.
    let after = &records[refusal..];
    let refused: BTreeSet<u64> = after
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::RaftReplicaRefused { server, range } if server == victim => Some(range),
            _ => None,
        })
        .collect();
    assert_eq!(
        refused,
        BTreeSet::from([0]),
        "seed {seed}: the variant refused {refused:?}, not the root alone"
    );
    let recovered = after
        .iter()
        .find_map(|r| match &r.event {
            TraceEvent::RaftRecovered {
                server,
                range,
                term,
                last_index,
                incarnation,
                state,
                ..
            } if *server == victim && *range == group => {
                Some((*term, *last_index, *incarnation, *state))
            }
            _ => None,
        })
        .expect("the victim's replica of the group restated after the refusal");
    assert_eq!(
        recovered,
        (0, 0, 1, RecoveredAs::Neither),
        "seed {seed}: the victim's replica of group {group} did not come back empty, at \
         incarnation 1 and unmarked"
    );
    // The vote, and the leader it made.
    let elected = after
        .iter()
        .position(|r| {
            matches!(
                r.event,
                TraceEvent::RaftLeader { server, range, term: t, .. }
                    if server == candidate && range == group && t == term
            )
        })
        .expect("the candidate was elected");
    let TraceEvent::RaftLeader { last_index, .. } = after[elected].event else {
        unreachable!("found as a leader record")
    };
    assert!(
        last_index >= index,
        "seed {seed}: server {candidate} was elected with index {last_index} as its last, \
         without index {index}: the amnesiac vote's harm is back, so upgrade this pin"
    );
    let granted: BTreeSet<u64> = after[..elected]
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::RaftVote {
                server,
                range,
                term: t,
                candidate: c,
                granted: true,
                pre: false,
            } if range == group && t == term && c == candidate && server != candidate => {
                Some(server)
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        granted,
        BTreeSet::from([victim]),
        "seed {seed}: server {candidate}'s term {term} of group {group} was granted by \
         {granted:?}, where the pin asserts the victim's empty replica alone made its \
         majority"
    );
    // The correct node on the same seed: the same victim, its replica refused, no vote
    // granted after the refusal, and the seed green.
    let control = quorum::node_run(seed, Variants::default(), NodeVariants::correct());
    control
        .check()
        .unwrap_or_else(|violation| panic!("the correct node fails seed {seed}: {violation}"));
    assert_eq!(
        control.cast.as_ref().expect("the cast was taken").victim,
        victim,
        "seed {seed}: the correct node's run chose another victim"
    );
    let refusal = control
        .records
        .iter()
        .position(|r| matches!(r.event, TraceEvent::RaftRefused { server, .. } if server == victim))
        .expect("the victim was refused");
    let after = &control.records[refusal..];
    assert!(
        after.iter().any(|r| matches!(
            r.event,
            TraceEvent::RaftReplicaRefused { server, range } if server == victim && range == group
        )),
        "seed {seed}: the correct node did not refuse the victim's replica of group {group}"
    );
    let (at, restated) = after
        .iter()
        .enumerate()
        .find_map(|(at, r)| match &r.event {
            TraceEvent::RaftRecovered {
                server,
                range,
                incarnation,
                state,
                ..
            } if *server == victim && *range == group => Some((at, (*incarnation, *state))),
            _ => None,
        })
        .expect("the victim's replica of the group restated after the refusal");
    assert!(
        restated.0 != 1 && restated.1 == RecoveredAs::Quarantined,
        "seed {seed}: the correct node's replica of group {group} restated as {restated:?}, \
         not quarantined on an incarnation of its own"
    );
    // D-225: an install made it. The node makes no replica of a user range itself.
    assert!(
        after[..at].iter().any(|r| matches!(
            r.event,
            TraceEvent::RangeCreated { range, cause: ananke_env::RangeCause::Snapshot, .. }
                if range == group && r.node.is_some_and(|node| u64::from(node.get()) == victim)
        )),
        "seed {seed}: the correct node's replica of group {group} was there before an install \
         made it"
    );
    let votes: Vec<bool> = after
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::RaftVote {
                server,
                range,
                granted,
                ..
            } if server == victim && range == group => Some(granted),
            _ => None,
        })
        .collect();
    assert!(
        !votes.is_empty(),
        "seed {seed}: the correct node's refused replica of group {group} was asked for no \
         vote, so the control no longer reaches the situation the variant's vote decided"
    );
    assert!(
        !votes.contains(&true),
        "seed {seed}: the correct node's refused replica of group {group} granted a vote"
    );
    println!(
        "seed {seed}: server {victim}'s empty, unmarked replica of group {group} granted the \
         one vote that elected server {candidate} in term {term} with index {last_index} as \
         its last, so holding index {index}; the correct node refused it and it voted {} \
         times, granting none",
        votes.len()
    );
}

/// D-049's rule **has a site on the node now**, and its pair is measured there:
/// what the mark buys, and the one thing the pair still waits for.
///
/// This replaces the absence PROPOSED D-085 asserted here. D-085 measured that
/// D-049's rule was keyed on *a rejection stamped incarnation 0* — a server with no
/// store — that the one-group server's re-seed loop is such a server and D-077's
/// node never is, and that `Progress::refused_answered` was therefore never set on
/// the node, on any seed, for any range. PROPOSED D-087 changed the key: the answer
/// carries a refused mark ([`ananke_raft::Raft::refused`]), which the node's
/// re-seeded replicas send on a store of their own, and the leader reads the mark
/// instead of inferring the absence of a store from a stamp. What this test asserts
/// now, per variant, over the tier's seeds:
///
/// 1. **The refusal landed** — six replicas a seed, the root's and the meta range's with
///    the four user ranges' (D-119), or nothing below is evidence.
/// 2. **The node sends the mark**: `refused_rejections` is not 0. This is the
///    assertion that would fail if the key were reverted, if the mark stopped being
///    set where a re-seed builds the store, or if it stopped surviving the wire, and
///    it is the whole of what D-087 buys on this cluster. It is a **sweep-wide
///    total**, so on its own it sees the mark disappearing and nothing short of
///    that: a mark read once per node and stamped on its other three replicas only
///    took it from 282 to 72 at a thousand seeds. What sees *that* is
///    `NodeReport::check`'s pair of per-range clauses — no marked rejection sent
///    once that range's replica held something, and no **unmarked** one sent after its
///    refusal and before it did — which fail the seed naming the range, and which the
///    figures `marked_after_filled` and `unmarked_before_filled` print at every tier.
///    Both are 0 here.
/// 3. **And the node answers from no store only as a placeholder** (D-225):
///    `store_less_answers` is 0, which counts such answers of ranges 0 and 1, and of a user
///    range once its replica has answered. That half of D-085's finding stands for the
///    replicas that the re-seed builds. A user range has no replica until an install makes one,
///    and its placeholder answers for it with both marks of the loss, which
///    `NodeReport::check` asks of every such answer.
/// 4. **The pair is still caught on 0 seeds, and the rate is printed at every tier.** The
///    rule has its site; what it does not have here is a *window the site decides*. The leaders
///    of ranges 0 and 1 fill the re-seeded replica from index 1, so it answers a refused
///    rejection and then a success **inside the same check-quorum window**, and `active` settles
///    the window whichever way the variant counts the rejection. A user range's placeholder
///    answers nothing but refused rejections for as long as its stream runs, but the third
///    server is there meanwhile: the cut waits until every replica is back (D-225).
///
/// **Nothing is lowered.** §10's standard for this pair — caught on every seed at
/// every tier — is asserted where the pair is caught, `sim/tests/raft.rs`'s four
/// D-049 tests on the one-group server, whose every figure D-087 left unmoved. What
/// this says is why it is not caught here: **the cut falls into no stream**. Cut while a user
/// range's stream runs, the third server would leave the leader with the refused rejections as
/// the only answers in the window, and the rule would decide. The bare core does decide it —
/// `crates/ananke-raft/tests/paper.rs` steps a leader down naming a follower that
/// answers a refused rejection on a store of its own. This test fails the day the scenario cuts
/// there, and says so.
// PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
// D-225: the user ranges' streams, which the cut waits for.
#[test]
fn d_049s_rule_has_a_site_on_the_node_now_and_its_pair_waits_on_the_scenarios_own_threshold() {
    // Every replica the node hosts, the system ranges' with the user ranges'
    // (D-119).
    let ranges = u64::try_from(Cluster::Node.hosted().len()).expect("small");
    for variant in [Variant::RefusedCountsForQuorum, Variant::RefusedNeverCounts] {
        let (outcomes, figures, _) = quorum_node_sweep(variant, NodeVariants::correct());
        let caught = violations(&outcomes);
        eprintln!(
            "sharded quorum, {:?}: caught on {} of {} seeds, {figures:?}",
            Variants::from(variant),
            caught.len(),
            seeds()
        );
        assert_eq!(
            figures.ranges_reseeded as u64,
            figures.seeds * ranges,
            "the refusal did not land, so nothing below is evidence"
        );
        assert!(
            figures.store_rejections + figures.fitted > 0,
            "the refused node answered nothing at all, so nothing below is evidence"
        );
        // The site: the node's re-seeded replicas say they hold nothing of the log.
        assert!(
            figures.refused_rejections > 0,
            "no answer of the node carried the refused mark, so D-049's rule has no \
             site here after all: PROPOSED D-087's key is not reaching the leader, and \
             the entry's claim that it does is wrong"
        );
        // Its replicas say it on a store of their own, and its placeholders have none (D-225).
        assert_eq!(
            figures.store_less_answers, 0,
            "the node answered from no store where only a store can: D-077 rebuilds those of \
             ranges 0 and 1 before any replica serves, and a user range has a placeholder only \
             until its replica is made"
        );
        assert!(
            figures.placeholder_answers > 0,
            "no placeholder of the refused node answered, so nothing was read of its marks"
        );
        assert_decided(&outcomes);
        assert_eq!(
            caught.len(),
            0,
            "{:?} is caught on the node: the rule's site now decides a window here, so \
             assert the catch at §10's standard instead of this: {caught:?}",
            Variants::from(variant)
        );
    }
}

// Phase 2's four **stream** variants, re-asserted on the node (§10, §12's Stage B).
//
// These four were the part of Stage B's variant criterion that PROPOSED D-082 recorded
// as blocked: "until [the install path] exists a variant on that path cannot be
// re-asserted on the node at all". PROPOSED D-083 built the wiring and left them owed,
// by name. This slice puts them under `sim/raft.rs`'s arms, with the node's
// `snapshot_threshold` at the one-group sweep's 12 and `Fault::CrashInstalling` and
// `Fault::RetakeUnderStream` back in `Schedule::draw_on_the_node`.
//
// Each is asserted to the standard its Phase 2 test asserts and no stronger, at the
// tier that test uses today (Q39). Every rate below was measured on the node before its
// assertion was written (D-061) and is printed at every tier.

/// The install that makes its switch without the range's repair (RAFT.md:694, D-066),
/// on the node — **caught by state machine safety, from the thousand-seed tier**.
///
/// Phase 2's standard is `is_caught`: caught on some seed at every tier
/// (`a_server_that_installs_without_current_last_is_caught`, sim/tests/raft.rs), by
/// state machine safety after a crash mid-install (RAFT.md §5's table; SHARD.md §12,
/// question 2: "its catch and need stay Phase 2's"). On the node two things are
/// asserted, each at the tier its measured rate supports (Q39, D-061):
///
/// - **the variant injected at the moment it is about**, from the hundred-seed tier
///   since PROPOSED D-089: `Fault::CrashInstalling` reaches the final chunk of the range
///   it aims at and crashes its victim there on **19 of 100** seeds and **169 of 1 000**.
///   Until D-089 the arm drew its victim and its range from two streams and reached that
///   moment on 0 of 100: on a node the victim was drawn without regard to which of its
///   ranges it was behind on. At 16.9 % a hundred see none about nine times in a billion;
///   the gate's twenty would see none about one run in forty, which is a bound the correct
///   tree trips (D-030, D-039);
/// - **the catch, by state machine safety and nothing else, from the thousand** (PROPOSED
///   D-118, #126, #167): **19 of 1 000 (1.9 %)**, every one of them a recovered applied
///   index the restated log does not hold. A switch made without the repair keeps the
///   leader's snapshot record, `taken: true`, and the leader's applied index under the
///   replica's prefix; a crash between the switch's durability and its trace restarts onto
///   both, and the restatement now says so: the record's own flag, which moves no floor, and
///   an applied index the replica's log, which the switch removed, cannot hold. Until D-118
///   the node restated every snapshot as an install, so the floor rose to the leader's
///   record, the applied index needed no log, and the catch was **0 of 1 000** (PROPOSED
///   D-089). At 1.9 % a hundred see none about one run in seven and a thousand about five
///   times in a billion, so the catch is asserted where `seeds() >= 1000` and printed at
///   every tier (D-061). On the Stage C integration's tree the catch is 26 of 1 000 (2.6 %),
///   and the same holds. `seed_12_…` below pins one catch at every tier (seed 91's until the
///   Stage C integration), on that seed as found: with a node with no replica of a range silent,
///   as before D-195, which moved the seed off it.
///
/// A catch is the variant's only when state machine safety made it (PROPOSED D-091). Any
/// other violation is printed by its check and is not the variant's catch.
// PROPOSED(D-086): Phase 2's stream variants re-asserted on the node.
// PROPOSED(D-089): the stream arms aim their victim at a range it lags.
// PROPOSED(D-118): the restatement restates each record's `taken`, and the catch is
// asserted from the thousand.
#[test]
fn a_server_that_installs_without_current_last_is_caught_on_the_node() {
    let seeds = seeds();
    let outcomes: Vec<(u64, Option<String>, usize, usize)> = sweep(seeds, |seed| {
        let report = buggy(seed, Variant::SnapshotWithoutCurrentLast);
        (
            seed,
            variant_violation(checked(&report)),
            report.aimed_installs,
            report.snapshot_actions(),
        )
    });
    let fired = outcomes
        .iter()
        .filter(|(_, _, aimed, _)| *aimed > 0)
        .count();
    let actions: usize = outcomes.iter().map(|(_, _, _, a)| a).sum();
    let mut by_check: BTreeMap<&str, usize> = BTreeMap::new();
    for (_, violation, _, _) in &outcomes {
        if let Some(violation) = violation {
            *by_check.entry(mechanism(violation)).or_default() += 1;
        }
    }
    // Attributed (PROPOSED D-091): the catch is state machine safety's, the check RAFT.md
    // §5 names for the variant; a run the node failed on its own, or any other check's
    // violation, is reported as itself and never as this variant's catch.
    let own_seeds: Vec<u64> = outcomes
        .iter()
        .filter(|(_, violation, _, _)| {
            violation
                .as_deref()
                .is_some_and(|v| mechanism(v) == "state machine safety")
        })
        .map(|(seed, _, _, _)| *seed)
        .collect();
    let caught = Caught::split(
        outcomes
            .iter()
            .filter_map(|(_, violation, _, _)| violation.clone())
            .collect(),
        &["state machine safety"],
    );
    let unheld = caught
        .own
        .iter()
        .filter(|v| v.contains("recovered an applied index") && v.contains("its log does not hold"))
        .count();
    let rate = caught.own.len() as f64 * 100.0 / seeds as f64;
    println!(
        "node: SnapshotWithoutCurrentLast caught on {}/{seeds} seeds ({rate:.1}%) by state \
         machine safety, its own check, on seeds {own_seeds:?}, {unheld} of them a recovered \
         applied index the restated log does not hold; {} more violations came from other \
         checks and are not its catch; every violation by {by_check:?}; the install crash \
         reached the final chunk of the range it aimed at and crashed there on \
         {fired}/{seeds} seeds, {actions} snapshot actions asked for; first of its own: {}",
        caught.own.len(),
        caught.other.len(),
        caught.own.first().map_or("", String::as_str)
    );
    // **The arm's own firing, from the hundred-seed tier** (PROPOSED D-089). Until D-086's
    // review the test asserted `actions > 0` instead, which `checked()` already asserts
    // on every seed of every sweep, so the test could not fail at all.
    if seeds >= 100 {
        assert!(
            fired > 0,
            "`Fault::CrashInstalling` never crashed its victim at the final chunk of the \
             range it aimed at over {seeds} seeds, so `SnapshotWithoutCurrentLast` was not \
             injected at the moment it is about"
        );
    }
    // **The catch, from the thousand** (PROPOSED D-118, D-061): under 5 %, so neither the
    // gate's twenty nor CI's hundred asserts it.
    if seeds >= 1000 {
        assert!(
            !caught.own.is_empty(),
            "SnapshotWithoutCurrentLast was never caught on the node by state machine \
             safety over {seeds} seeds, the check RAFT.md §5 names for it, where PROPOSED \
             D-118 measured 19 of the first 1 000: the restatement no longer says \
             the leader's record is the leader's (`taken`), or the window the crash lands in \
             has gone: {caught:?}"
        );
    }
}

/// **Seed 12 of `SnapshotWithoutCurrentLast` on the node: one range's switch made without
/// its repair, the ranges beside it live, and state machine safety at the restart**
/// (PROPOSED D-118, #126, #167). The mechanism, asserted as this seed has it:
///
/// - node 2 restarted at 12.281 s and restated range 22 at index 48, `RaftRecovered` at applied
///   50;
/// - `Fault::CrashInstalling` fired: the stream of range 22 at index 59 was durable on node 2
///   when the arm crashed it at 12.789 s, with no record of the switch traced, and the node
///   applied entries of its other ranges in that incarnation, so this is the install of one
///   range while the ranges beside it are live, which a world of one range cannot have;
/// - the next start, at 12.992 s, restates range 22's record as the store holds it: the
///   leader's, `taken: true` at 59, and an applied index of 59, with a log that holds nothing
///   the replica applied past its old floor, because the switch removed it. The replicas beside
///   it restate their own records at the same start: range 1 `taken: false` at 40, and range 3
///   `taken: true` at 54. Restated by one flag for the node they could not say both;
/// - and state machine safety reports exactly that, in the words RAFT.md §5's table gives.
///
/// Until PROPOSED D-118 the restatement traced `taken: false`, the floor rose to the snapshot,
/// the applied index needed no log, and such a run was green. The correct node on the same seed
/// passes: the pair (CONTRIBUTING.md).
///
/// **Pinned on seed 91 until the Stage C integration** (D-118 beside PROPOSED D-127, whose
/// answers to the chunks a node holds moved every node schedule): on seed 91 the variant is no
/// longer caught. A search of seeds 0 to 399 under the variant found the catch with the aimed
/// arm at the range's final chunk on seed 12 alone, and the pin moved there.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed: the variant is not caught on it now.
/// So the pin runs the seed as it was found ([`as_found`]: such a request dropped, as before
/// D-195). Until D-231 it asserted the catch absent from the variant's run on the node as it stands.
///
/// **D-231 brought the shape back**: a leader serves a confirmed read after a rejection too, and the
/// run parts at the first such read. So the pin is upgraded (CONTRIBUTING.md) and asserts the same
/// mechanism on the node as it stands, with that run's numbers: node 1 crashes at 12.814 s with range
/// 3's switch to index 61 durable and untraced, and its restart restates that record beside those of
/// ranges 1 and 2.
///
/// **D-249, D-250 and D-251 moved it off again** (D-252): the variant's run of seed 12 passes,
/// which is asserted. Seed 720 stands there, the lowest of three in the first thousand: node 3
/// crashes at 14.412 s with range 6's switch to index 51 durable and untraced.
///
/// **D-262 moved the crash of seed 720 to another switch.** The seed runs as it was found. As things
/// stand node 3 crashes at 14.432 s with range 3's switch to index 46 durable and untraced, which is
/// asserted. Seed 695 stands beside it, the lowest of the first thousand with the shape: node 3 crashes
/// at 18.949 s with range 38's switch to index 185 so. The others are 876 and 911.
///
/// **D-270 moved seed 12 back onto the shape.** Seeds 720 and 695 run as they were found. As things
/// stand node 1 crashes on seed 12 at 12.799 s with range 30's switch to index 58 durable and untraced.
///
/// **D-278 and D-279 moved seed 12 off the shape again**, which runs as it was found; the variant is not
/// caught on it as things stand, which is asserted. Seed 509 stands beside it, the lower of two in the first
/// thousand, with 828: node 2 crashes at 21.043 s with range 22's switch to index 208 durable and untraced.
///
/// **D-282 moved seed 509 off it**, which runs as it was found, and the variant is not caught on it as things
/// stand. 16 seeds of the first thousand are. On three of them, 308, 381 and 684, the aimed crash has reached
/// the final chunk, and seed 308 stands beside it: node 1 crashes at 12.251 s with range 4's switch to index
/// 43 durable and untraced.
///
/// Seed 233 under the variant is no catch of it: a crash tears node 1's log, and the node is
/// refused whole ([`a_torn_log_refuses_node_1_whole`]).
// PROPOSED(D-118): the restatement restates each record's `taken`.
// D-195: run as found.
// D-231: and on the node as it stands.
// D-252: there on seed 720, and seed 233 beside it.
// D-262: there on seeds 695 and 720.
// D-278, D-279: seed 12 as found, and there on seed 509.
// D-282: seed 509 as found, and there on seed 308.
#[test]
fn seed_12_restarts_onto_one_ranges_switch_without_its_repair_and_state_machine_safety_reports_it()
{
    const SEED: u64 = 12;
    restarts_onto_a_switch_without_its_repair(
        &buggy_as_found(SEED, Variant::SnapshotWithoutCurrentLast),
        SwitchWithoutRepair {
            how: "as found",
            server: 2,
            range: 22,
            crashed: 12_789_000_000,
            before: (50, 50),
            after: (59, 59),
            unheld: 51,
            others: &[(1, (40, false)), (3, (54, true))],
        },
    );
    // D-231, D-252: after D-252, and before D-262.
    restarts_onto_a_switch_without_its_repair(
        &buggy_before_offices(720, Variant::SnapshotWithoutCurrentLast),
        SwitchWithoutRepair {
            how: "as found before D-262",
            server: 3,
            range: 6,
            crashed: 14_412_000_000,
            before: (50, 50),
            after: (51, 51),
            unheld: 51,
            others: &[(1, (36, false)), (3, (54, true))],
        },
    );
    // D-262, D-270: the two before D-270, on the node of their time.
    let of_its_time = |seed| {
        raft::run_on_the_node(
            seed,
            before_due_ticks(Variant::SnapshotWithoutCurrentLast),
            before_offices(),
            ranges_before_takes(RangeVariants::correct()),
        )
    };
    restarts_onto_a_switch_without_its_repair(
        &of_its_time(695),
        SwitchWithoutRepair {
            how: "as found before D-270",
            server: 3,
            range: 38,
            crashed: 18_949_000_000,
            before: (184, 184),
            after: (185, 185),
            unheld: 185,
            others: &[(1, (55, false)), (3, (172, true))],
        },
    );
    restarts_onto_a_switch_without_its_repair(
        &of_its_time(720),
        SwitchWithoutRepair {
            how: "as found before D-270",
            server: 3,
            range: 3,
            crashed: 14_432_000_000,
            before: (45, 45),
            after: (46, 46),
            unheld: 46,
            others: &[(1, (36, false)), (5, (61, true))],
        },
    );
    // D-270: as things stand the variant is not caught on seed 695, and it is again on seed 12, below.
    checked(&buggy(695, Variant::SnapshotWithoutCurrentLast))
        .expect("seed 695 is a catch again: run the pin there (CONTRIBUTING.md)");
    checked(&correct(695)).expect("the correct node passes seed 695");
    checked(&correct(720)).expect("the correct node passes seed 720");
    a_torn_log_refuses_node_1_whole();
    // D-252: no catch on the first seed, until D-270.
    // D-278, D-279: its numbers on the node before them. As things stand the variant is not caught on it.
    checked(&buggy(SEED, Variant::SnapshotWithoutCurrentLast))
        .expect("seed 12 is a catch again: run the pin there (CONTRIBUTING.md)");
    restarts_onto_a_switch_without_its_repair(
        &buggy_before_takes(SEED, Variant::SnapshotWithoutCurrentLast),
        SwitchWithoutRepair {
            how: "as found before D-278",
            server: 1,
            range: 30,
            crashed: 12_799_000_000,
            before: (57, 57),
            after: (58, 58),
            unheld: 58,
            others: &[(1, (40, false)), (3, (47, true))],
        },
    );
    // D-278, D-279: the lowest seed before D-282, on the node of its time.
    checked(&buggy(509, Variant::SnapshotWithoutCurrentLast))
        .expect("seed 509 is a catch again: run the pin there (CONTRIBUTING.md)");
    restarts_onto_a_switch_without_its_repair(
        &buggy_before_walks(509, Variant::SnapshotWithoutCurrentLast),
        SwitchWithoutRepair {
            how: "as found before D-282",
            server: 2,
            range: 22,
            crashed: 21_043_000_000,
            before: (207, 207),
            after: (208, 208),
            unheld: 208,
            others: &[(1, (57, false)), (2, (61, true))],
        },
    );
    // D-282: the lowest seed on the node as it stands.
    restarts_onto_a_switch_without_its_repair(
        &buggy(308, Variant::SnapshotWithoutCurrentLast),
        SwitchWithoutRepair {
            how: "as it stands",
            server: 1,
            range: 4,
            crashed: 12_251_000_000,
            before: (41, 41),
            after: (43, 43),
            unheld: 42,
            others: &[(1, (39, true)), (2, (54, false))],
        },
    );

    // The pair.
    for seed in [SEED, 509, 308] {
        checked(&correct(seed)).expect("the correct node passes the seed the variant is caught on");
    }
}

/// Seed 233 under `SnapshotWithoutCurrentLast` reaches a refusal of a node's store, and no catch of
/// the variant. The crash at 26.724 s tears the first record of node 1's log segment 31, and the
/// next start refuses the store. Node 1 holds configuration's six ranges and range 14, the right
/// half of range 2's split. The refusal names the six. Range 14 is in no configuration, so nothing
/// names it (#178); it comes back by a snapshot, in quarantine before it serves.
///
/// No run of the correct node in the first thousand seeds refuses a store. So here
/// [`whole_node_reseed`] is seen to pass a whole refusal, and to name one range refused alone
/// (`RefuseOneRangeOnly`) and a replica that serves before its mark (`ServeBeforeRefusedMark`).
///
/// **D-262 moved the seed.** No node of it refuses a store as things stand, which is asserted. No other
/// of seeds 0 to 999 under the variant refuses one either, and before D-262 this seed was the only one.
/// So all of this runs as it was found.
///
/// **D-266 took the cause away.** The store was refused because the log's first record counted as
/// damage whatever its number. It is the one that the node was writing when it crashed. So the runs
/// here have the log's old rule (`TornFirstRecordIsDamage`). With the rule as it stands the same crash
/// tears the same record, the start cuts it off, and node 1 comes back on its own disk.
// D-252
// D-262: run as found.
// D-266: under the log's old rule.
fn a_torn_log_refuses_node_1_whole() {
    let over = |log: fn(u64) -> wal::Variant, node: NodeVariants| {
        let cores = before_due_ticks(Variant::SnapshotWithoutCurrentLast);
        let ranges = ranges_before_names(RangeVariants::correct());
        let schedule = raft::Schedule::draw_on_the_node(233);
        // D-270, D-279: on the node of its time.
        let node = node.with(NodeVariant::StreamOfOneOffice);
        raft::run_on_engine(log, Cluster::Node, 233, schedule, cores, node, ranges)
    };
    let run = |node: NodeVariants| over(|_| wal::Variant::TornFirstRecordIsDamage, node);
    let now = buggy(233, Variant::SnapshotWithoutCurrentLast);
    let refuses = |r: &TraceRecord| matches!(r.event, TraceEvent::RaftRefused { .. });
    assert!(
        !now.records.iter().any(refuses),
        "seed 233 refuses a store again: run the pin there (CONTRIBUTING.md)"
    );
    // The first record of node 1's log is torn, and cut off, where the log's rule is today's.
    let mended = over(|_| wal::Variant::Correct, NodeVariants::correct());
    assert!(
        !mended.records.iter().any(refuses),
        "seed 233: node 1 comes back"
    );
    let torn = WalStop {
        segment: 31,
        offset: 0,
        reason: WalStopReason::TornRecord,
    };
    let cut = |r: &TraceRecord| {
        // Server 1's node (servers are added first).
        r.node.map(NodeId::get) == Some(1)
            && matches!(r.event, TraceEvent::WalRecovered { records: 0, stop, .. } if stop == Some(torn))
    };
    assert!(
        mended.records.iter().any(cut),
        "seed 233: the torn record moved"
    );
    let report = run(NodeVariants::correct());
    checked(&report).expect("the re-seed keeps D-077's promise, and the variant is not caught");
    let refusals: Vec<(usize, u64, &str)> = report
        .records
        .iter()
        .enumerate()
        .filter_map(|(at, r)| match &r.event {
            TraceEvent::RaftRefused { server, reason } => Some((at, *server, reason.as_str())),
            _ => None,
        })
        .collect();
    let [(at, 1, reason)] = refusals[..] else {
        panic!("seed 233: the refused stores moved: {refusals:?}");
    };
    assert!(reason.contains("(torn-record) was skipped"), "{reason}");
    let named: Vec<u64> = report.records[at..]
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::RaftReplicaRefused { server: 1, range } => Some(*range),
            _ => None,
        })
        .collect();
    assert_eq!(named, Cluster::Node.hosted(), "seed 233: what is refused");
    // The right half, which node 1 held before the crash.
    assert_eq!(splits_of(&report, 2), ["k1"], "seed 233: range 2's splits");
    let first = |of: &dyn Fn(&TraceEvent) -> bool| {
        let found = report.records[at..].iter().position(|r| of(&r.event));
        found.expect("node 1 gets range 14 back")
    };
    let marked = first(&|e| {
        matches!(
            e,
            TraceEvent::RaftReseeded {
                server: 1,
                range: 14
            }
        )
    });
    let served = first(&|e| served_by(e) == Some((1, 14)));
    assert!(
        marked < served,
        "seed 233: range 14 serves out of quarantine"
    );
    // The two broken re-seeds, on the same refusal.
    for (variant, words) in [
        (
            NodeVariant::RefuseOneRangeOnly,
            "refused its replicas of ranges {0}, not of every range the node holds, \
             {0, 1, 2, 3, 4, 5}",
        ),
        (
            NodeVariant::ServeBeforeRefusedMark,
            "its replica of range 0 served again before its re-seed was durable",
        ),
    ] {
        let said = whole_node_reseed(&run(NodeVariants::of(&[variant])));
        let violation = said.expect_err("the broken re-seed is named");
        assert!(violation.contains(words), "{variant:?}: {violation}");
    }
}

/// The numbers of a run that has seed 12's shape: a server crashed between the durability of one
/// range's switch and its trace, under `SnapshotWithoutCurrentLast`.
// D-118
#[derive(Clone, Copy, Debug)]
struct SwitchWithoutRepair {
    /// Which run of the seed it is: one "as found", or the one "as it stands".
    how: &'static str,
    /// The server, and the range whose switch it is.
    server: u64,
    range: u64,
    /// The crash, in nanoseconds.
    crashed: u64,
    /// The range's applied index and last index at the start before the crash, and at the one after.
    before: (u64, u64),
    after: (u64, u64),
    /// The index that the restated log does not hold.
    unheld: u64,
    /// Other ranges of the server, with the record that each restates at that start: its index and
    /// whether the replica took it itself.
    others: &'static [(u64, (u64, bool))],
}

/// The mechanism of seed 12's pin, on a run with these numbers.
// PROPOSED(D-118)
fn restarts_onto_a_switch_without_its_repair(report: &raft::Report, pin: SwitchWithoutRepair) {
    let seed = report.seed;
    let SwitchWithoutRepair {
        how,
        server,
        range,
        crashed,
        before,
        after,
        unheld,
        others,
    } = pin;
    let Err(violation) = checked(report) else {
        panic!(
            "seed {seed}, {how}: the variant's switch is restated as the record says, a taken \
             snapshot and an applied index past its log, and no check trips"
        );
    };
    assert_eq!(mechanism(&violation), "state machine safety", "{violation}");
    assert!(
        violation.contains(&format!(
            "server {server} recovered an applied index of {} in group {range} but its log does \
             not hold index {unheld}",
            after.0
        )),
        "seed {seed}: the catch moved, so re-audit the pin: {violation}"
    );
    assert_eq!(
        report.aimed_installs, 1,
        "seed {seed}: the arm no longer reaches the final chunk of the range it aims at, so \
         re-audit the pin"
    );

    // The crash and the two starts around it, in record order.
    let on = |record: &&TraceRecord| record.node.is_some_and(|n| u64::from(n.get()) == server);
    let crash = report
        .records
        .iter()
        .position(|record| {
            matches!(record.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == server)
                && record.at == ananke_env::Instant::from_nanos(crashed)
        })
        .unwrap_or_else(|| panic!("seed {seed}: node {server} did not crash at {crashed} ns"));
    let recovered = |records: &[TraceRecord]| {
        records.iter().rev().find_map(|record| match record.event {
            TraceEvent::RaftRecovered {
                server: s,
                range: g,
                applied,
                last_index,
                ..
            } if (s, g) == (server, range) => Some((applied, last_index)),
            _ => None,
        })
    };
    assert_eq!(
        recovered(&report.records[..crash]),
        Some(before),
        "seed {seed}: the incarnation the arm crashed did not start range {range} at {before:?}"
    );
    assert_eq!(
        recovered(&report.records[crash..]),
        Some(after),
        "seed {seed}: the restart did not come back at the leader's applied index"
    );

    // No record of the switch is traced before the crash, which is the window: the store
    // is the leader's and the trace still says the replica's.
    let started = report.records[..crash]
        .iter()
        .rposition(|record| {
            matches!(record.event, TraceEvent::RaftRecovered { server: s, range: g, .. }
                if (s, g) == (server, range))
        })
        .expect("the incarnation the arm crashed started this range");
    let incarnation = &report.records[started..crash];
    assert!(
        !incarnation.iter().any(|record| matches!(
            record.event,
            TraceEvent::RaftSnapshot { server: s, range: g, .. }
                | TraceEvent::RaftApply { server: s, range: g, .. }
                if (s, g) == (server, range)
        )),
        "seed {seed}: range {range}'s switch was traced before the crash, so the crash did not \
         land between its durability and its trace"
    );
    // The ranges beside it are live: the node went on applying its other ranges in that
    // incarnation.
    let beside: BTreeSet<u64> = incarnation
        .iter()
        .filter(on)
        .filter_map(|record| match record.event {
            TraceEvent::RaftApply { range: g, .. } if g != range => Some(g),
            _ => None,
        })
        .collect();
    assert!(
        beside.len() >= 2,
        "seed {seed}: node {server} applied only {beside:?} beside range {range} before the \
         crash, so the install was not of one range among live ones"
    );

    // The restart restates each range's record as that range's store holds it.
    let restated = |of: u64| {
        report.records[crash..]
            .iter()
            .find_map(|record| match record.event {
                TraceEvent::RaftSnapshot {
                    server: s,
                    range: g,
                    last_index,
                    taken,
                    ..
                } if (s, g) == (server, of) => Some((last_index, taken)),
                _ => None,
            })
    };
    assert_eq!(
        restated(range),
        Some((after.0, true)),
        "seed {seed}: range {range} did not restate the leader's record as the record says"
    );
    for (other, record) in others {
        assert_eq!(
            restated(*other),
            Some(*record),
            "seed {seed}: range {other}'s record was not restated as its own store holds it: one \
             flag for the node reads every range's store through one range's"
        );
    }
}

/// **Seed 358 of the correct node: a term taken from a frame received before an isolation
/// and stepped inside it, on a replica restarted in that isolation, is no raise**
/// (PROPOSED D-118, #167; the shape is D-050's). The mechanism, as this seed had it on D-118's
/// own tree:
///
/// - node 2 crashed at 14.06 s and restarted at 14.267 s; its `net` task receives while its
///   start opens the engine, and it received range 4's frame of term 12 at 14.285760250 s;
/// - its isolation began at 14.746 s, and its round first drained the inbox at 14.8768 s,
///   after the restatement, so the change from 11 to 12 is decided inside the window;
/// - the record carries the `net` task's stamp, and D-050's excuse reads it: every change
///   decided inside the window was received before it.
///
/// Range 4's record was the replica's own take, restated `taken: true`, which is why the
/// isolation was checked at all: until PROPOSED D-118 the restatement traced it as an install
/// and the check's skip (`Report::reseeding_during`) read that as an install finished inside the
/// isolation, so this change was never looked at. With the flag alone, the receipt was the
/// drain's, inside the window, and the correct node failed here (#167).
///
/// **The Stage C integration moved the seed off the shape** (D-118 beside PROPOSED D-127, whose
/// answers to the chunks a node holds moved every node schedule): node 2 no longer restarts in
/// the second before that isolation. A search of the correct node's seeds 0 to 1 999 found no
/// isolation whose term change the check by decision time flags and the receipt excuses, so
/// the pin is the absence on its seed, with its reason, and the day the shape is reached again
/// this says so. The receipt's half stays paired by
/// `a_term_change_carries_the_nets_receipt_and_not_the_rounds_drain`, which no schedule moves,
/// and the flag's by the restarts that restate a take, which the correct sweep asserts at
/// every tier.
// PROPOSED(D-118): the inbox carries the `net` task's receipt stamp, and the restatement
// restates each record's `taken`.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_358_takes_a_term_received_before_its_isolation_and_stepped_inside_it_and_is_not_flagged() {
    const SEED: u64 = 358;
    let report = correct(SEED);
    checked(&report).expect("the correct node passes seed 358");
    for &(server, from, until) in &report.isolations {
        assert!(
            report
                .isolation_keeps_its_term_by(raft::RecordTime::Decided, server, from, until)
                .is_ok()
                || report
                    .isolation_keeps_its_term_by_cause(server, from, until)
                    .is_err(),
            "seed {SEED}: server {server}'s isolation from {from:?} to {until:?} has a term change \
             the check by decision time flags and the receipt excuses again: upgrade the pin back \
             to its mechanism (PROPOSED D-118)"
        );
    }
}

/// The leader that shares one snapshot directory per index and streams one follower at
/// a time (D-043), on the node.
///
/// Phase 2 asserts four things
/// (`a_leader_that_shares_one_snapshot_directory_and_streams_one_follower_at_a_time_is_caught`).
/// All four are asserted, each at the tier **this cluster's** measured rate supports
/// rather than one group's — three at Phase 2's own tiers, one moved down:
///
/// - **the fault fired**, at every tier as Phase 2 has it: a take at an index that
///   server had already taken **of that range**, the re-take the variant rewrites one
///   directory for. **100 of 100** seeds — every one;
/// - **the aimed arm reached its stream**, moved to the **nightly's** tier where Phase 2
///   has it at every tier. **1 of 100** and 21 of 1 000, about 2 %: the variant wedges
///   the run so readily that `RetakeUnderStream`'s own setup often never completes, and
///   a thousand's sample of a hundred would see none about one run in eight;
/// - **a re-take landing under a live stream the follower never installs at** — from
///   the **thousand-seed** tier, where Phase 2 has it from a hundred. **30 of 100**
///   (29 before PROPOSED D-089's aim, 17 of 100 and 172 of 1 000 before the merge with
///   `phase-3-stage-b-wiring`),
///   against 13.5 % of a thousand there. The tier was argued from 17 %, at which the
///   hundred-seed tier's sample of twenty sees none about one run in forty; at 29 % that
///   tier would hold, so the assertion is left where it is and the number goes to the
///   owner rather than a merge moving a tier (PROPOSED D-086). It is *not* "the wedge's
///   stream half": pre-merge it accounted for at most 17 of the 30 catches, and after
///   the merge it fires on more seeds than are caught at all, so it cannot be a subset
///   of them. The dominant observable is the rewrite making a version unfindable —
///   miss, retake, cascade, wedge;
/// - **the liveness catch at ten thousand**, Phase 2's own tier and no stronger. On the
///   node it is **26 of 100** (30 of 100 and 266 of 1 000 before that merge), against
///   one group's **4 of 10 000**. The
///   range stays in the name, so it is not ranges colliding with each other: it is that
///   a node takes four ranges' snapshots through one `apply` task and one `snapshot`
///   task, so repeated applied indices — and therefore takes into a directory a stream
///   already has open — come round far more often than on a server with one range. That
///   rate would carry an assertion at a hundred seeds and it is deliberately not written
///   there — §12 re-asserts a Phase 2 variant to its own standard **and no stronger**.
///
/// **PROPOSED D-089 aimed both stream arms at a range their victim lags, and three of
/// these four did not move.** The aim resolves the range after the isolation and the
/// heal and keeps the drawn range wherever the victim is behind *its* compacted prefix,
/// which for this arm the filling puts and the isolation together already make true:
/// the fault stays **100 of 100**, the arm **1 of 100**, the catch **26 of 100** and its
/// 26 liveness catches, and the scramble moves 29 to **30 of 100** with the same 55
/// duplicate-chunk loops. Nothing asserted changes hands and no tier moves with it. The
/// figures below are the re-measured ones, at the tier each is labelled with.
///
/// Every fold behind these is keyed by `(server, range, index)` since PROPOSED D-086.
/// On one group they were keyed by `(server, index)`, which named a take uniquely
/// there; on a node four ranges cross `snapshot_threshold` within a few indices of one
/// another, so `(server, index)` names two different snapshots of two different ranges
/// over and over.
///
/// **None of these numbers existed until the variant could express its bug.** Until
/// PROPOSED D-086's review the node's take did not empty its version directory before
/// checkpointing, `Engine::checkpoint_spans` refuses a directory that is not empty, and
/// the variant's re-take therefore *failed* rather than rewriting — so all three folds
/// read zero and the first measurement of this variant on the node was a measurement of
/// that defect. `ServerApplier::take` empties it now, as `snapshot::take_numbered`
/// always has for the one-group server.
// PROPOSED(D-086): Phase 2's stream variants re-asserted on the node.
#[test]
fn a_leader_that_shares_one_snapshot_directory_is_caught_on_the_node() {
    // The share, as the high-rate variants use (D-055, D-061), and here it is a cost
    // decision as much as a statistical one. This variant **wedges the node on 26 % of
    // seeds**, against one group's 4 in 10 000, and a wedged run plays out its whole
    // length with a scrambled stream restarting under it — so the full tier costs many
    // times what the correct node's does. At rates of 100 % (the fault), 29 % (the
    // scramble) and 26 % (the catch) a share measures each as well as the tier: over a
    // share of 20 the catch is missed with probability 0.74^20, about one run in 350.
    // The rate is over the share, as D-061 requires (PROPOSED D-086).
    // The four were re-measured on the merge with `phase-3-stage-b-wiring`, whose
    // re-seed, verification pass and snapshot fixes move every schedule: the fault and
    // the arm did not move, the scramble went 17 % to 29 % and the catch 30 % to 26 %.
    // Re-measured again on PROPOSED D-089's aim, which moves what both stream arms
    // watch and so moves every schedule that draws one: the fault stays 100/100, the
    // arm 1/100 and the catch 26/100, and the scramble goes 29 to 30 of 100.
    // **Two numbers, named apart, and every tier gate below reads `tier`.** They were
    // one until PROPOSED D-086's re-review: `seeds` held the *share* and the gates
    // compared it against 100, 1 000 and 10 000, so each assertion sat a tier higher
    // than it claimed and the liveness catch — the whole point of re-asserting this
    // variant — needed `ANANKE_SEEDS` of 100 000 and never ran at all. At the nightly's
    // ten thousand the test printed `/1000`, exited 0 and reached none of it. That is
    // the same defect as the variant that could not express its bug, one level up: a
    // check that cannot fail, reported as a check that passes.
    // PROPOSED(D-086): the tier gates read the tier, the counts read the share.
    let tier = seeds();
    let share = high_rate_share();
    /// One seed under the variant: `checked`'s violation, the re-take at a taken index,
    /// the arm's aimed streams, a scramble, the duplicate-chunk loops, and the wedge.
    struct Shared {
        violation: Option<String>,
        fired: bool,
        aimed: usize,
        scrambled: bool,
        looped: usize,
        /// The liveness check's own catch (uniform schedules, D-016).
        wedged: bool,
        /// The read bound fired downstream of a wedge the fold reports.
        read_bound_on_wedge: bool,
        /// The read bound fired with no wedge, where the correct node passes the seed:
        /// the variant's load on a bound that counts retries (issue #125).
        load: bool,
        /// `liveness`'s per-range answer fails the run and the starting map's reading from
        /// the heal passes it: a half that reading read live fails it alone (#148).
        // PROPOSED(D-121): `liveness`'s per-range answer, where the starting map's passes.
        half: bool,
    }
    let outcomes: Vec<Shared> = sweep(share, |seed| {
        let report = buggy(seed, Variant::SharedSnapshotDir);
        let scrambled: Vec<_> = report
            .retakes_under_streams()
            .into_iter()
            .filter(|retake| !retake.installed_after)
            .collect();
        // D-043's own symptom under a scrambled stream: the follower answering `More`
        // for a file it has already been sent, over and over — of that range's stream.
        let looped = scrambled
            .iter()
            .map(|retake| {
                report.duplicate_chunk_loop(
                    retake.leader,
                    retake.range,
                    retake.follower,
                    retake.retook,
                )
            })
            .sum();
        let violation = variant_violation(checked(&report));
        let read_bound_on_wedge = violation
            .as_ref()
            .is_some_and(|v| read_bound_reports_a_wedge(&report, v));
        let fired = took_an_index_twice_on_the_node(&report);
        let wedged = wedged(&report);
        let half = report.uniform() && a_half_alone_fails_the_per_range_answer(&report);
        // Last, since it can run the correct node, and a panic leaves the last run's trace (D-198).
        let load = violation
            .as_ref()
            .is_some_and(|v| read_bound_is_the_variants_load(&report, v));
        Shared {
            violation,
            fired,
            aimed: report.aimed_streams,
            scrambled: !scrambled.is_empty(),
            looped,
            wedged,
            read_bound_on_wedge,
            load,
            half,
        }
    });
    let caught: Vec<&String> = outcomes
        .iter()
        .filter_map(|o| o.violation.as_ref())
        .collect();
    let fired = outcomes.iter().filter(|o| o.fired).count();
    let aimed = outcomes.iter().filter(|o| o.aimed > 0).count();
    let scrambled = outcomes.iter().filter(|o| o.scrambled).count();
    let looped: usize = outcomes.iter().map(|o| o.looped).sum();
    // Attributed (PROPOSED D-091): the liveness check is this variant's catch (RAFT.md §5)
    // and is what the assertions below read — from the fold itself (`wedged`), because
    // since the merge with `main` a wedged range's clients retry their reads into the
    // read bound and `check()` reports the node's failure first (D-076 point 12, issue
    // #125). The rest are named so a run the node failed on its own is not read as a
    // catch, as `main`'s nightly on c178682 read a read-bound trip.
    let liveness = outcomes.iter().filter(|o| o.wedged).count();
    let read_bound_on_wedge = outcomes.iter().filter(|o| o.read_bound_on_wedge).count();
    let read_bound_on_wedge_unasked = outcomes
        .iter()
        .filter(|o| o.read_bound_on_wedge && !o.wedged)
        .count();
    let load = outcomes.iter().filter(|o| o.load).count();
    let mut by_check: BTreeMap<&str, usize> = BTreeMap::new();
    for violation in &caught {
        *by_check.entry(mechanism(violation.as_str())).or_default() += 1;
    }
    println!(
        "node: SharedSnapshotDir failed a check on {}/{share} seeds (tier {tier}) and wedged \
         {liveness} of them by the liveness check's own reading, which is its catch; the \
         read bound fired downstream of a wedge the fold reports on {read_bound_on_wedge} \
         runs, {read_bound_on_wedge_unasked} of them on schedules the check does not ask \
         liveness of, and with no wedge on {load} runs the correct node passes — the \
         variant's load, not a catch (every violation by {by_check:?}), \
         re-took at an index already taken of one range on {fired} seeds, \
         scrambled a live stream the follower never installed after on {scrambled} seeds \
         ({looped} duplicate-chunk loops after those), the aimed re-take arm reached its \
         stream on {aimed} seeds, first: {}",
        caught.len(),
        caught.first().map_or("", |v| v.as_str())
    );
    // **The fault itself, at every tier**, as Phase 2 asserts it: a take at an index
    // this server had already taken **that range** at, which is the re-take the variant
    // rewrites one directory for. **100 of 100** seeds — every one. The shared name is
    // why it is every one and not a fraction: with the take counter pinned, a second
    // take at a repeated applied index writes the directory the first wrote, so the
    // re-take is a re-take by construction rather than by coincidence.
    assert!(
        fired > 0,
        "SharedSnapshotDir never re-took at an index it had already taken that range at: the \
         fault was not injected on any of the {share} seeds"
    );
    // **A re-take landing under a live stream the follower never installs at, from the
    // hundred-seed tier**, which is Phase 2's own tier for it. **30 of 100** on the
    // aimed tree, 29 on the merged tree and 17 of 100 before it, all above D-061's 5 %.
    //
    // It is *not* "the wedge's stream half", which is what this comment called it
    // until the re-review: pre-merge it accounted for a minority of the catches — at
    // most 17 of the 30 caught, and 4 of 25 on a per-seed probe — and on the merged tree
    // it fires on 29 seeds against 26 caught, so it is not a subset of them at all. The dominant observable is the
    // rewrite making the version unfindable: a lookup miss, then a retake, then the
    // cascade, then the wedge. Under the variant those misses run about 64 000 over a
    // hundred seeds against about 1 100 on the correct node. Same bug, and this fold
    // sees one face of it.
    //
    // **The tier is the thousand, not Phase 2's hundred, and the reason is the share.**
    // The share at tier T is T/10, so CI's hundred runs twenty seeds here: at 17 % a
    // sample of twenty sees none about one run in forty, which is a flake, and a
    // thousand's sample of a hundred sees none about once in 10^8. This is a weakening
    // of Phase 2's tier, it is weaker because the sample says so, and it goes to the
    // owner with the number (PROPOSED D-086).
    // **The merge with `phase-3-stage-b-wiring` took this rate to 29 %**, and PROPOSED
    // D-089's aim to **30 %**, at which a sample of twenty sees none about one run in a
    // thousand and Phase 2's own hundred-seed tier would hold. The assertion is left
    // here deliberately: putting it back is a decision about a tier and belongs to the
    // owner, not to a merge and not to a slice that moved the rate by one seed.
    if tier >= 1000 {
        assert!(
            scrambled > 0,
            "SharedSnapshotDir never re-took into a directory a live stream had open and left \
             unfinished over {share} seeds"
        );
    }
    // **The aimed arm, from the nightly's ten thousand**, where Phase 2 asserts it at
    // every tier. It reaches a stream of the range it drew on **1 of 100** seeds and 21
    // of 1 000 — about 2 %, under D-061's 5 % — because the variant wedges the run so
    // readily that `RetakeUnderStream`'s own setup often never completes. With the
    // directory half disabled the arm returns to 15 of 100, which is what says the fall
    // is the variant's effect and not a broken arm. At a thousand the sample is a
    // hundred and sees none about one run in eight, so the assertion belongs a tier
    // higher still. This is the largest of the two weakenings here and it is the
    // owner's to confirm (PROPOSED D-086).
    if tier >= 10_000 {
        assert!(
            aimed > 0,
            "the aimed re-take arm never reached a stream of the range it drew on the node \
             over {share} seeds"
        );
    }
    // **The liveness catch at the nightly's ten thousand, Phase 2's tier for it and no
    // stronger.** On the node it is **26 of 100** on the merged tree — 30 of 100 and
    // 266 of 1 000 before the merge — against one group's 4 of 10 000: the variant
    // wedges a node far more readily than a server. The range
    // stays in the directory name, so this is not two ranges colliding — it is that one
    // `apply` task takes for four ranges and one `snapshot` task streams for them, so a
    // repeated applied index, and with it a take into a directory a stream has open,
    // comes round far more often than on a server with one range. The rate would carry an assertion at a hundred seeds and is
    // deliberately not written there — §12 re-asserts a Phase 2 variant to its own
    // standard and no stronger.
    if tier >= 10_000 {
        assert!(
            liveness > 0,
            "SharedSnapshotDir's wedge was never caught by the liveness check on the node"
        );
    }
    println!(
        "node: SharedSnapshotDir's liveness catch is {liveness}/{share} over a tier of \
         {tier}, asserted from ten thousand as Phase 2 asserts it and no stronger"
    );
    // **A half alone failing `liveness`'s per-range answer, from the same ten thousand**
    // (#148). The correct node's half of the pair is its own sweep, whose `check()` asks the
    // halves' reading of every uniform seed. **5 of 300** on this tree (seeds 0 to 299, release:
    // 69, 80, 257, 277 and 293), every one uniform, so 1.7 % over the seeds the assertion sees and
    // under D-061's 5 %: the thousand's share of a hundred misses it about one run in five, and the
    // ten thousand's share of a thousand all but never does. Seven more seeds leave a half the
    // starting map reads live on a run its reading from the heal already fails on another range
    // (seed 76), which the per-range answer failed before the halves were asked. Each of the 12 also
    // fails the per-key reading, so this moves no verdict of the sweep. With the halves not asked,
    // as before PROPOSED D-121, it is 0 of 300 (PROPOSED D-121, from its review). On the Stage C
    // integration's tree, where PROPOSED D-127 moved every node schedule, it is 6 of 300 (8, 189,
    // 208, 233, 257 and 293), 2 %, still under D-061's 5 %, and seed 76's shape is seed 137's.
    // PROPOSED(D-121): `liveness`'s per-range answer, where the starting map's passes.
    let halves = outcomes.iter().filter(|o| o.half).count();
    println!(
        "node: SharedSnapshotDir failed `liveness`'s per-range answer through a half alone, \
         the starting map's reading from the heal passing, on {halves}/{share} seeds"
    );
    if tier >= 10_000 {
        assert!(
            halves > 0,
            "SharedSnapshotDir never failed `liveness`'s per-range answer through a half alone \
             over {share} seeds, so no run asked the halves' reading what the starting map's \
             could not answer"
        );
    }
}

/// Whether some server took a snapshot **of one range** at an index it had already
/// taken that range at: the re-take D-043's variant rewrites one directory for.
///
/// Keyed by `(server, range, index)`. `sim/tests/raft.rs`'s own `took_an_index_twice`
/// keys by `(server, index)`, which is the same key on a server of one group and is
/// **not** on a node: four ranges taking at one index would answer true on the correct
/// node (PROPOSED D-086).
fn took_an_index_twice_on_the_node(report: &raft::Report) -> bool {
    let takes = report.snapshot_takes();
    takes.iter().enumerate().any(|(n, take)| {
        takes[..n].iter().any(|earlier| {
            earlier.server == take.server
                && earlier.range == take.range
                && earlier.index == take.index
        })
    })
}

/// Whether some server took a snapshot of one range at an index it had already taken
/// that range at **into the directory it had already written**: `SharedSnapshotDir`'s
/// symptom exactly, and the thing the correct node's take counter exists to prevent.
///
/// The index alone is *not* the property, and finding that out is what the campaign
/// behind PROPOSED D-086 was for. **The correct node** re-takes at an index it has
/// already taken at on **52 of 100 seeds** — its own figure, not one group's, and 44 of
/// 100 before the merge with `phase-3-stage-b-wiring` — and does so legitimately: after
/// a live install the
/// core's `taken` names a snapshot this replica never took (D-078), the record behind
/// it names an older one, the stream asks for a take, and the applied index has not
/// moved — so the take is at the same index, into `snap-r<range>-<index>-<take + 1>`,
/// a directory of its own that no stream can be reading. Asserting the index alone
/// would have been a bound the correct system trips, which is a model error and not a
/// bound to keep (D-030, D-039).
// PROPOSED(D-086): the take counter's property is about the directory, not the index.
fn retook_into_one_directory(report: &raft::Report) -> bool {
    let takes = report.snapshot_takes();
    takes.iter().enumerate().any(|(n, take)| {
        takes[..n].iter().any(|earlier| {
            earlier.server == take.server
                && earlier.range == take.range
                && earlier.index == take.index
                && earlier.dir == take.dir
        })
    })
}

/// The keys of a range the liveness reading asks of whose post-heal writes are **all
/// still pending where the run stopped, every one called inside the bound of that
/// instant**: the keys whose verdict a pending-at-the-end exemption decides, whatever
/// else it asks for (PROPOSED D-086, D-102). Read off the report's public parts, so
/// that a pin says what the trace holds and not what the reading concluded.
fn keys_with_only_a_tail(report: &raft::Report) -> Vec<String> {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let live = report.ranges_with_a_majority_up();
    let mut by_key: BTreeMap<String, bool> = BTreeMap::new();
    for op in &report.history.ops {
        if !op.op.is_write() || op.call < report.last_heal {
            continue;
        }
        if !live.contains(&(report.key_range)(op.op.key())) {
            continue;
        }
        let tail = op.ret.is_none()
            && report
                .ended
                .checked_duration_since(op.call)
                .is_some_and(|elapsed| elapsed <= bound);
        let all = by_key
            .entry(String::from_utf8_lossy(op.op.key()).into_owned())
            .or_insert(true);
        *all &= tail;
    }
    by_key
        .into_iter()
        .filter_map(|(key, all)| all.then_some(key))
        .collect()
}

/// The last `RaftCommit` any replica of `range` traced, if any.
fn last_commit_of(report: &raft::Report, range: u64) -> Option<ananke_env::Instant> {
    report
        .records
        .iter()
        .filter(|r| matches!(&r.event, TraceEvent::RaftCommit { range: g, .. } if *g == range))
        .map(|r| r.at)
        .last()
}

/// Seed 8885 of the correct node's sweep, which `main`'s nightly on 6c54705 failed
/// (run 37918619653) with "no client write to k5 completed after the last heal", and
/// **why the situation it was pinned for is absent on this tree** (D-102).
///
/// The mechanism was two things. **The run stopped well before its schedule's
/// total**: `Schedule::total` counts every budgeted wait at its whole budget, and on
/// 6c54705 the `CrashInstalling` arm's install never landed (its grace and down never
/// spent) and the `RetakeUnderStream` arm's stream opened 75 ms into a 2.5 s budget,
/// so the run stopped at 24.432 s against a total of 27.146 s, 2.714 s early. And
/// **k5's only post-heal write was pending at the end**: client 2's put, called 11 ms
/// before the run stopped and proposed by range 4's leader, which had committed
/// indexes 111 to 121 since the heal. D-086's exemption measured the write against
/// the total, 2.725 s, over the 2 s bound, and kept it as the wedge.
///
/// On this tree the first half is still reached and is asserted: the run stops
/// 2.588 s before its total, more than the bound. The second is absent:
/// D-100 put `Fault::Split` and `Fault::SplitFromRestarted` on every node schedule,
/// which moved this seed's run (last heal 25.867 s, stopped at 28.569 s), and k5 is
/// written eleven times after the heal with every write completed — no key's
/// post-heal writes are all pending at the end, so no exemption decides anything
/// here. That is asserted as the absence, so the day a schedule brings the tail back
/// this pin says so and can assert the verdict again. The mechanism itself, the run
/// stopping before its total with a key's only write pending on a range shown live,
/// is built by hand in `sim/raft.rs`
/// (`a_write_pending_where_the_run_stopped_is_judged_against_that_instant`), where it
/// fails against the total and passes against the end.
// D-102: seed 8885's end-of-run artefact, its absence on this tree asserted.
#[test]
fn seed_8885_stops_before_its_schedules_total_and_no_key_is_left_with_only_a_tail() {
    let report = correct(8885);
    let total = ananke_env::Instant::default() + report.schedule.total();
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let early = total.duration_since(report.ended);
    println!(
        "seed 8885: last heal {:?}, stopped at {:?}, the schedule's total {total:?}, \
         {early:?} early",
        report.last_heal, report.ended
    );
    assert!(
        early > bound,
        "seed 8885 stopped {early:?} before its schedule's total, not more than the bound of \
         {bound:?}: the half of the mechanism this tree still reaches is gone"
    );
    let tails = keys_with_only_a_tail(&report);
    assert!(
        tails.is_empty(),
        "seed 8885 has keys whose post-heal writes are all pending inside the bound of the \
         end ({tails:?}): the situation PROPOSED D-102 handles is back, so assert its verdict \
         here again"
    );
    report
        .check()
        .expect("the correct node passes seed 8885 on this tree");
}

/// Seed 4377 of the correct node's sweep, whose range 4 no client asks for a write until
/// 2.03 s after the last heal, and which the check of the recovery time failed for it.
///
/// The range elects its leader 0.18 s after the heal. The clients ask it for 15 reads, and it
/// answers them all. Its first write comes then and takes 33 ms. Counted from the heal that is
/// 2.06 s, over the bound of 2 s, and until D-235 the run failed with "range 4 took
/// 2.061575238s after the last heal to complete a client write". Those were the clients' two
/// seconds and not the range's, so the range is judged from that write, and from its answers.
///
/// **D-249, D-250 and D-251 moved the seed off that** (D-252), and none of seeds 0 to 999 has it,
/// as none had before. So the pin runs the seed as it was found.
// D-235
// D-252: run as found; the absence asserted as things stand.
#[test]
fn seed_4377_is_asked_for_a_ranges_first_write_two_seconds_after_the_heal() {
    // D-270: on the node of its time.
    let found = found_before_d249(
        4377,
        Variants::default(),
        before_offices(),
        RangeVariants::correct(),
    );
    let reads = is_asked_for_its_first_write_past_the_bound(&found, 4);
    assert_eq!(reads, 15, "seed 4377");
    // D-252: as things stand no range of the seed is asked so late.
    assert_eq!(
        correct(4377).first_writes_asked_late(),
        [],
        "seed 4377 asks a range late again: run the pin there (CONTRIBUTING.md)"
    );
}

/// The mechanism of seed 4377's pin: `range` is asked for no write until past the bound of the last
/// heal, answers all it is asked for until then, and that one write at once. Says how many reads.
// D-235
// D-252: a function, for the seeds that stand beside the first.
fn is_asked_for_its_first_write_past_the_bound(report: &raft::Report, range: u64) -> usize {
    let seed = report.seed;
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    report.check().unwrap_or_else(|violation| {
        panic!("the correct node fails seed {seed}, whose range {range} is asked for no write in time: {violation}")
    });
    let took = report
        .writes_after_heal_by_starting_range()
        .get(&range)
        .copied()
        .flatten()
        .unwrap_or_else(|| {
            panic!("seed {seed}: range {range} completes no write after the last heal")
        });
    assert!(
        took > bound,
        "seed {seed}: {took:?} after the heal, within {bound:?}"
    );
    assert_eq!(
        report.first_writes_asked_late(),
        [(range, took)],
        "seed {seed}"
    );
    // What the clients asked the range for from the heal until then, and when it answered.
    let mut calls: BTreeMap<(u64, u64), (ananke_env::Instant, bool)> = BTreeMap::new();
    let mut answers: BTreeMap<(u64, u64), ananke_env::Instant> = BTreeMap::new();
    for record in &report.records {
        if record.at < report.last_heal || record.at > report.last_heal + took {
            continue;
        }
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op }
                if (report.key_range)(op.key()) == range =>
            {
                calls.insert((*client, *seq), (record.at, op.is_write()));
            }
            TraceEvent::ClientReturn { client, seq, .. } => {
                answers.insert((*client, *seq), record.at);
            }
            _ => {}
        }
    }
    let unanswered: Vec<_> = calls
        .keys()
        .filter(|it| !answers.contains_key(it))
        .collect();
    assert!(
        unanswered.is_empty(),
        "seed {seed}: range {range} answers all it is asked for: {unanswered:?}"
    );
    let writes: Vec<_> = calls.iter().filter(|(_, (_, write))| *write).collect();
    assert_eq!(
        writes.len(),
        1,
        "seed {seed}: one write, of {} calls",
        calls.len()
    );
    let (operation, (call, _)) = writes[0];
    assert!(
        *call > report.last_heal + bound,
        "seed {seed}: the write is asked for {:?} after the heal, within {bound:?}",
        call.duration_since(report.last_heal)
    );
    assert!(answers[operation].duration_since(*call) < Duration::from_millis(50));
    calls.len() - writes.len()
}

/// Seed 2809 of the correct node's sweep on fdc5fc0, which the exemption's range
/// evidence **alone** fails, and why a write its client is still waiting for is no
/// evidence on any range (PROPOSED D-102).
///
/// Range 4 splits at `k5` at 12.608 s, so its left half serves `k4` alone. The last
/// heal is at 20.448 s and the run stops at 23.238 s. `k4` is read eight times after
/// the heal, each served in 14 to 56 ms, and written once, called at 23.217 s, 21 ms
/// before the run stops and inside its client's 60 ms wait. Nothing
/// else of the half was written after the heal, so no completed write can show it
/// live — a split half's evidence is its one key's — and the second condition of the
/// exemption kept the write as the wedge. The first condition excuses it: the run
/// stopped inside its client's own wait.
// PROPOSED(D-102): a split half's one write in flight at the end.
///
/// **PROPOSED D-127 moved the seed off the shape**, its answers to the chunks a node holds
/// moving every node schedule: `k4` is written six times after the heal now, and no key of the
/// run ends with one post-heal write in flight inside its client's wait, nor does any of the
/// correct node's first two thousand seeds on D-127's tree with that key's every other
/// condition here. The pin is the absence with its reason: the run passes and no such key is
/// left, so the day one is, this says so.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_2809_ends_with_a_split_halfs_one_write_in_flight_and_passes() {
    let report = correct(2809);
    report
        .check()
        .unwrap_or_else(|violation| panic!("seed 2809 no longer passes: {violation}"));
    // A key whose post-heal writes are all pending inside the bound of the end, written
    // exactly once after the heal, that one write still inside its client's wait.
    let in_flight: Vec<String> = keys_with_only_a_tail(&report)
        .into_iter()
        .filter(|key| {
            let writes: Vec<&ananke_sim::lin::Op> = report
                .history
                .ops
                .iter()
                .filter(|op| {
                    op.op.is_write()
                        && op.call >= report.last_heal
                        && op.op.key().as_ref() == key.as_bytes()
                })
                .collect();
            matches!(writes.as_slice(), [write] if write.ret.is_none()
                && report.ended.duration_since(write.call) <= raft::WRITE_TIMEOUT)
        })
        .collect();
    assert!(
        in_flight.is_empty(),
        "seed 2809 ends with {in_flight:?} written once after the heal and that write in flight \
         again: upgrade the pin back to its mechanism (PROPOSED D-102)"
    );
}

/// Seeds 204 and 8 under `SharedSnapshotDir` (seeds 12 and 76 until PROPOSED D-127):
/// wedges that the run's true end **alone** would excuse, and that the exemption's evidence
/// keeps (PROPOSED D-102).
///
/// Read against where the run stopped, every post-heal write to the wedged key was
/// called inside the bound of the end, so D-086's exemption at the true end, asking
/// nothing more, excuses them all and reads the run live. It is not: the range serving
/// the key committed nothing for longer than the bound before the end while its leader
/// kept proposing. The verifier of PROPOSED D-102's diagnosis found 33 such seeds of
/// 2 000 on 6c54705, seed 12 among them; this tree's are in the entry. The exemption
/// excuses a pending write only on a range some post-heal write completed on, and the
/// range serving these keys completed none.
///
/// - **Seed 12** is the shape the verifier named: range 2 (`k0`, `k1`) last commits at
///   10.574 s, the heal is at 18.198 s, and the four post-heal writes to its keys are
///   all pending, the earliest called 1.028 s before the run stopped at 20.584 s. The
///   run is uniform and `check()` reports the read bound first (39 registered reads
///   against 38), so this is the wedge `read_bound_reports_a_wedge` attributes.
/// - **Seed 76** is the same wedge on a split range, and is why the evidence is the
///   range **serving** the key and not `Report::key_range`'s. Range 4 split at `k5`;
///   its left half, serving `k4`, last commits 12.418 s before the end, and the
///   post-heal writes to `k4` are pending at the end; the right half,
///   serving `k5`, completes post-heal writes. The run's starting map puts `k5` in
///   range 4, so evidence read through it shows the wedged half live by its sibling's
///   writes and excuses the wedge — as it does seed 54's. Here the liveness clause is
///   the first `check()` reports.
///
/// **Seed 8 carried the second shape until the placeholders** (D-109): range 3
/// split at `k3`, its left half wedged on `k2` and its right half completing every
/// post-heal write to `k3`. The placeholders moved its schedule, and its right half now
/// completes no post-heal write, so the starting map has nothing to excuse the wedge
/// with there; seed 76 is the lowest of the first thousand to carry the shape on this
/// tree (76, 80, 277, 320, …), and the pin moved to it.
///
/// **PROPOSED D-127 moved seeds 12 and 76 off their shapes**, its answers to the chunks a node
/// holds moving every node schedule: neither leaves a wedge the true end alone would excuse
/// under the variant now, which is asserted. Seed 204 carries seed 12's shape on D-127's
/// tree, range 2's `k0` and `k1` wedged and the read bound reported first and attributed to
/// the wedge. And D-127 brought seed 8 back to the second shape, whose absence this pin had
/// asserted since D-109 so that the day the schedule reached it again it would say so: range
/// 3 split at `k3`, its left half wedged on `k2` while the right half completes post-heal
/// writes to `k3`, the liveness clause first. The pin is upgraded back to seed 8.
///
/// **D-209, D-210 and D-215 moved both, and D-217 and D-219 one of them** (D-221). The pin runs both
/// as they were found. On the node as it stands seed 20 has the first shape: range 5's `k6` and `k7`,
/// which no split cut, and the read bound first. Seed 8's shape is asserted absent there, as are 12's
/// and 76's. Seed 204 had the second.
///
/// **D-226 moved seed 204**: a node that restarts empties the staging directory that it
/// finds before the next stream begins in it, so it answers that stream's first chunk later.
/// Its range 2 is wedged on `k0` and `k1` now, which no split cut, and that is asserted. Seed 52 has
/// the second shape: range 3 split at `k3`, its left half wedged on `k2` while the right half completes
/// writes to `k3`. It is the lowest of seeds 0 to 2999 with it, of 58.
///
/// **D-231 moved seeds 20 and 52**: a leader serves a confirmed read after a rejection too, and each
/// run parts at the first such read. The variant leaves no key with only pending writes on either
/// now, nor on 204, 8 and 12, which is asserted. The lowest of seeds 0 to 2999 with each shape is
/// pinned in their place: seed 32 for the first, of 49, range 5's `k6` and `k7`; and seed 4 for the
/// second, of 45, range 3 split at `k3` with its left half wedged on `k2`. Seed 76 has the first
/// shape now, on range 5 too, and the second still not, which is asserted.
///
/// **D-249, D-250 and D-251 moved seeds 32 and 4** (D-252). The variant leaves no key with only
/// pending writes on 32 now, which is asserted. Seed 4 leaves `k2` pending so still, but its run
/// reports the wedge of `k0`, which is asserted too. The lowest of the first thousand with each
/// shape is pinned in their place: seed 17 for the first, of 24, range 4's `k4` and `k5`; and seed
/// 77 for the second, of 11, range 2 split at `k1` with its left half wedged on `k0`.
///
/// **D-262 moved seeds 17 and 77.** They run as they were found, and the variant leaves no key with only
/// pending writes on either as things stand, which is asserted. The lowest of the first thousand with
/// each shape is pinned beside them: seed 232 for the first, of 18, range 2's `k0` and `k1`; and seed 61
/// for the second, of 20, range 3 split at `k3` with its left half wedged on `k2`. Seed 4 has neither
/// shape there: it leaves keys of two ranges so that no split cut, and the liveness clause reports it.
///
/// **D-278 and D-279 moved seeds 232 and 61**, which run as they were found. The lowest of the first
/// thousand with each shape is pinned beside them: seed 80 for the first, of 16, range 5's `k6`; and seed 4
/// for the second, of 15, range 3 split at `k3` with its left half wedged on `k2`, as it was after D-231. Of
/// the other seeds that had a shape before, two leave keys pending so and have none. On seed 17 the read
/// bound reports another range than the one that was split, and on seed 52 the liveness clause reports a
/// range that no split cut. The rest leave no such key.
///
/// **D-282 moved seed 4**, which runs as it was found: the variant leaves no key with only pending writes
/// there as things stand. Seed 80 keeps the first shape, and seed 25 is the lowest with it, of 22: range 2's
/// `k0` and `k1`. The second is back on seed 8, the lowest of 17, on range 3 split at `k3` with its left half
/// wedged on `k2`, and on seed 232, on range 4 split at `k5` with its left half wedged on `k4`. Seeds 12, 17
/// and 76 leave keys so beside a wedge that no true end would excuse.
// PROPOSED(D-102): the exemption keeps the wedges the true end alone would excuse.
// D-109: the split range's shape moved from seed 8 to seed 76.
// PROPOSED(D-127): re-pinned from seeds 12 and 76, whose schedules D-127 moved.
// D-221: seeds 204 and 8 as found, and one seed for each shape on the node as it stands.
// D-226: seeds 20 and 52, where the second was seed 204.
// D-231: seeds 32 and 4 in their place.
// D-252: seeds 17 and 77 in theirs, since D-249, D-250 and D-251.
// D-262: those two as found, and seeds 232 and 61.
// D-278, D-279: those two as found, and seeds 80 and 4.
// D-282: seed 4 as found, and seeds 25, 8 and 232.
#[test]
fn seeds_204_and_8_under_a_shared_snapshot_dir_stay_wedges_the_true_end_alone_would_excuse() {
    let as_found = |seed| {
        let (node, ranges) = (NodeVariants::correct(), RangeVariants::correct());
        found_after_d195(seed, Variant::SharedSnapshotDir, node, ranges)
    };
    // Each shape as it was found, and on the node as it stands.
    // D-262: seeds 17 and 77 as found.
    // D-278, D-279: seeds 61 and 232 as found, and seeds 80 and 4 (52350866408, 1,000 seeds).
    // D-282: seed 4 as found, and seeds 80, 25, 8 and 232 on the node as it stands (52359619565, 1,000
    // seeds).
    let shared = Variant::SharedSnapshotDir;
    let twelve = [
        as_found(204),
        buggy_before_offices(17, shared),
        buggy_before_takes(232, shared),
        buggy(80, shared),
        buggy(25, shared),
    ];
    let seventy_six = [
        as_found(8),
        buggy_before_names(77, shared),
        buggy_before_takes(61, shared),
        buggy_before_walks(4, shared),
        buggy(8, shared),
        buggy(232, shared),
    ];
    for (report, keys, range) in [
        (&twelve[0], &["k0", "k1"][..], 2u64),
        (&twelve[1], &["k4", "k5"][..], 4),
        (&twelve[2], &["k0", "k1"][..], 2),
        (&twelve[3], &["k6"][..], 5),
        (&twelve[4], &["k0", "k1"][..], 2),
        (&seventy_six[0], &["k2"][..], 3),
        (&seventy_six[1], &["k0"][..], 2),
        (&seventy_six[2], &["k2"][..], 3),
        (&seventy_six[3], &["k2"][..], 3),
        (&seventy_six[4], &["k2"][..], 3),
        (&seventy_six[5], &["k4"][..], 4),
    ] {
        is_a_wedge_the_true_end_alone_would_excuse(report, keys, range);
    }
    // The first shape: the read bound reports first, and the attribution reads the wedge. No split
    // cut the range.
    for (report, range) in twelve.iter().zip([2u64, 4, 2, 5, 2]) {
        the_read_bound_reports_the_wedge_of_a_whole_range(report, range);
    }
    // The second: the split, and the sibling that the starting map would have counted.
    let splits = [
        (3u64, "k3"),
        (2, "k1"),
        (3, "k3"),
        (3, "k3"),
        (3, "k3"),
        (4, "k5"),
    ];
    for (report, (range, at)) in seventy_six.iter().zip(splits) {
        a_live_sibling_would_have_excused_the_wedge(report, range, at);
    }
    // D-252: seed 4 carried the second until D-249, D-250 and D-251. It leaves k2 pending so still,
    // on range 3 split at k3, but its run reports the wedge of k0, which no true end would excuse.
    // D-262: as it was found.
    let four = buggy_before_names(4, Variant::SharedSnapshotDir);
    assert_eq!(keys_with_only_a_tail(&four), ["k2", "k5"], "seed 4");
    assert_eq!(splits_of(&four, 3), ["k3"], "seed 4: range 3's splits");
    let reported = four.check().expect_err("the variant wedges seed 4");
    assert!(
        reported.contains("no client write to k0 completed"),
        "seed 4 reports another wedge than k0's, so its shape may be back: re-audit the pin \
         (CONTRIBUTING.md): {reported}"
    );
    // D-262: with the names it leaves keys of ranges 2 and 5 so, which no split cut. The liveness clause
    // reports k0's wedge, and not the read bound, so it is not the first shape either.
    // D-278, D-279: that is before both. They gave it the second shape again, above, and D-282 took it.
    let four = buggy_before_takes(4, shared);
    assert_eq!(keys_with_only_a_tail(&four), ["k0", "k1", "k7"], "seed 4");
    for range in [2, 5] {
        assert_eq!(splits_of(&four, range), Vec::<String>::new(), "seed 4");
    }
    let reported = four.check().expect_err("the variant wedges seed 4");
    assert_eq!(mechanism(&reported), "liveness", "seed 4: {reported}");
    // D-278, D-279: after them two of the others left keys so, and neither had a shape. On seed 17 range 2
    // was split, and the read bound reports range 5 first. On seed 52 no split cut range 5, and the liveness
    // clause reports it, not the read bound.
    // D-282: as they were found.
    for (seed, keys, range, splits, reports, words) in [
        (
            17,
            &["k0", "k4", "k5"][..],
            2,
            &["k1"][..],
            "the node failed",
            "range 5 holds 39 registered reads",
        ),
        (
            52,
            &["k6", "k7"][..],
            5,
            &[][..],
            "liveness",
            "no client write to k6 completed",
        ),
    ] {
        let found = buggy_before_walks(seed, shared);
        assert_eq!(keys_with_only_a_tail(&found), keys, "seed {seed}");
        assert_eq!(splits_of(&found, range), splits, "seed {seed}");
        let reported = found.check().expect_err("the variant wedges the seed");
        assert!(
            mechanism(&reported) == reports && reported.contains(words),
            "seed {seed} is reported by something else, so its shape may be back: re-audit the pin \
             (CONTRIBUTING.md): {reported}"
        );
    }
    // D-282: as things stand three of the seeds that had a shape leave keys so, and neither shape. The
    // liveness clause names a key that has more than a tail, whose wedge no true end would excuse.
    for (seed, tail, words) in [
        (12, &["k6"][..], "no client write to k2 completed"),
        (17, &["k2", "k6"][..], "no client write to k0 completed"),
        (76, &["k5"][..], "no client write to k4 completed"),
    ] {
        let now = buggy(seed, shared);
        assert_eq!(keys_with_only_a_tail(&now), tail, "seed {seed}");
        let reported = now.liveness().expect_err("the variant wedges the seed");
        assert!(
            reported.contains(words),
            "seed {seed} reports another wedge, so its shape may be back: re-audit the pin \
             (CONTRIBUTING.md): {reported}"
        );
    }
    // The other seeds that carried a shape until a decision moved their schedules: the variant leaves
    // no key with only a tail there, and so no wedge that the true end alone would excuse.
    // PROPOSED(D-127), D-221, D-226, D-231, D-262, D-278, D-282
    for seed in [204, 20, 52, 32, 77, 4, 61] {
        let tails = keys_with_only_a_tail(&buggy(seed, Variant::SharedSnapshotDir));
        assert!(
            tails.is_empty(),
            "seed {seed} leaves {tails:?} pending inside the bound of the end again under the \
             variant: its shape may be back, so re-audit the pin (CONTRIBUTING.md)"
        );
    }
}

/// The post-heal writes to `keys` are all pending inside the bound of the run's end, the range that
/// serves them is wedged for longer than that, and the wedge is reported.
// PROPOSED(D-102)
fn is_a_wedge_the_true_end_alone_would_excuse(report: &raft::Report, keys: &[&str], range: u64) {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let seed = report.seed;
    assert!(report.uniform(), "seed {seed} is a uniform schedule");
    // The masking shape: every post-heal write to the wedged keys is pending and
    // was called inside the bound of the end.
    let tails = keys_with_only_a_tail(report);
    assert!(
        keys.iter().all(|key| tails.contains(&(*key).to_owned())),
        "seed {seed}: the post-heal writes to {keys:?} are not all pending inside the \
         bound of the end, so the true end alone would not excuse them: {tails:?}"
    );
    // The range serving them committed nothing for longer than the bound.
    let last = last_commit_of(report, range).expect("the range committed once");
    let stalled = report.ended.duration_since(last);
    println!(
        "seed {seed}: range {range}, serving {keys:?}, last committed {stalled:?} before \
         the end"
    );
    assert!(
        stalled > bound,
        "seed {seed}: range {range} last committed {stalled:?} before the end, inside the \
         bound: not the wedge this pin is for"
    );
    assert_eq!(
        report.liveness(),
        Err(format!(
            "liveness: no client write to {} completed after the last heal at {:?}",
            keys[0], report.last_heal
        )),
        "seed {seed}: the wedge is not reported"
    );
    assert!(wedged(report), "seed {seed}: the wedge is not attributed");
}

/// The read bound reports the run first, it is attributed to the wedge, and no split cut `range`.
// PROPOSED(D-102)
fn the_read_bound_reports_the_wedge_of_a_whole_range(report: &raft::Report, range: u64) {
    let seed = report.seed;
    let violation = report
        .check()
        .expect_err("the seed fails under the variant");
    assert!(
        read_bound_reports_a_wedge(report, &violation),
        "seed {seed}'s read-bound trip is not attributed to the wedge: {violation}"
    );
    assert_eq!(
        splits_of(report, range),
        Vec::<String>::new(),
        "seed {seed}"
    );
}

/// The one split of `range` is at `at`, whose right half completes writes after the heal, and the
/// liveness clause reports the run first.
// PROPOSED(D-102)
fn a_live_sibling_would_have_excused_the_wedge(report: &raft::Report, range: u64, at: &str) {
    let seed = report.seed;
    assert_eq!(
        splits_of(report, range),
        [at],
        "seed {seed}: range {range}'s splits"
    );
    assert!(
        a_sibling_wrote_after_the_heal(report, at),
        "seed {seed}'s right half completed no post-heal write to {at}, so the starting map \
         had nothing to excuse the wedge with"
    );
    let violation = report
        .check()
        .expect_err("the seed fails under the variant");
    assert_eq!(
        mechanism(&violation),
        "liveness",
        "seed {seed} fails first on something else: {violation}"
    );
}

/// The keys at which `range` split on the run.
// D-221
fn splits_of(report: &raft::Report, range: u64) -> Vec<String> {
    let mut keys: Vec<String> = report
        .records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RangeSplit { range: g, key, .. } if *g == range => {
                let key = ananke_raft::apply::user_key_of(key)?;
                Some(String::from_utf8_lossy(key).into_owned())
            }
            _ => None,
        })
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

/// Whether a write to `key` called after the last heal completed.
// PROPOSED(D-102)
fn a_sibling_wrote_after_the_heal(report: &raft::Report, key: &str) -> bool {
    report.history.ops.iter().any(|op| {
        op.op.is_write()
            && op.call >= report.last_heal
            && op.ret.is_some()
            && op.op.key().as_ref() == key.as_bytes()
    })
}

/// The first split that left a half wedged beside a live sibling that the map the run started with
/// hides (#148), as the range and its right half: the half that keeps the range's id completes no post-heal write, the right half
/// completes one within the bound of its first, both have a majority up, and the starting map
/// reads the range live. Seed 137's shape, on whichever range.
// D-195: the situation, where the pin's absence named range 4.
// D-221: and which split it is.
fn a_split_leaves_a_wedged_half_beside_its_live_sibling(
    report: &raft::Report,
) -> Option<(u64, u64)> {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let live = report.ranges_with_a_majority_up();
    let starting = report.writes_after_heal_by_starting_range();
    let halves = report.recoveries_by_final_range();
    report.records.iter().find_map(|record| {
        let TraceEvent::RangeSplit { range, right, .. } = &record.event else {
            return None;
        };
        let before = starting.get(range).copied().flatten();
        let answered = halves.get(right).and_then(|recovery| {
            let from = recovery.first_call.max(report.last_heal);
            Some(recovery.first_completed?.duration_since(from))
        });
        let hidden = live.contains(range)
            && live.contains(right)
            && before.is_some_and(|took| took <= bound)
            && halves.get(range).map(|recovery| recovery.first_completed) == Some(None)
            && answered.is_some_and(|took| took <= bound);
        hidden.then_some((*range, *right))
    })
}

/// Seed 137 under `SharedSnapshotDir` (seed 76 until the Stage C integration): **the wedged
/// half beside a live sibling, which the per-range reading read as live until PROPOSED D-121
/// (#148).** Range 4 split at `k5`.
/// Its left half, serving `k4`, completes no post-heal write, and its right half does.
/// The map the run started with reads the two as one range and takes the right half's
/// completion for the range's, within the bound of the heal. Keyed by the range serving
/// each write, the left half reads no completion, the right half one within the bound of
/// its first write. This pins that keying on a real run: two logs, one of them wedged.
///
/// **It does not pin `liveness`'s verdict, which the halves do not move here** (from
/// D-121's review). The per-key reading reports the run first (`k4`), as
/// `seeds_204_and_8_...` pins on its seeds, and the per-range answer
/// (`raft::Report::liveness_of_the_ranges`) is the reading from the heal's, on range 5, no
/// write of which completed after the heal: it failed the run before this entry too, before
/// the halves are asked. `seed_189_under_a_shared_snapshot_dir_fails_the_per_range_answer_through_a_half_alone`
/// is the run whose per-range answer the halves alone fail. The pair is the correct node on
/// the same seed, which reads no such half and passes.
///
/// **Re-pinned at the Stage C integration** (D-121 beside PROPOSED D-127, whose answers to the
/// chunks a node holds moved every node schedule): on seed 76 the left half now completes a
/// post-heal write, at 21.977 s. Seed 137 carries the same shape, found by a search of seeds 0 to
/// 399 under `SharedSnapshotDir` for a split whose left half completes no post-heal write beside a
/// right half that does, the starting map reading the range live: range 4 split at `k5`, the
/// per-key reading on `k4` and the per-range answer on range 5, as on seed 76.
///
/// D-195's answers moved the seed off the shape, and the pin then ran the seed as it was found.
/// **D-209, D-210 and D-215 together bring it back** (D-221), so the pin runs on the node as it
/// stands again. It is range 3 now, split at `k3`: the left half serves `k2` and completes nothing.
/// The per-key reading is on `k0` and the per-range answer on range 2, which completed nothing
/// either. The test asks for the shape and names no range, so a move to another range asks for no
/// new number.
///
/// **D-278 and D-279 moved it off again.** The seed runs as it was found. As things stand no split leaves a
/// half wedged beside its live sibling there, which is asserted. Seed 48 stands beside it, the lowest of 30
/// in the first thousand: range 2, whose right half is range 30.
///
/// **D-282 moved seed 48 off it**, which runs as it was found too. As things stand seed 8 is the lowest of 26
/// in the first thousand: range 3, whose right half is range 30.
// PROPOSED(D-121): the per-range readings key a write by the range serving its key.
// D-195: run as found, until D-221.
// D-221: on the node as it stands.
// D-278, D-279: run as found, and seed 48 on the node as it stands.
// D-282: seed 48 as found, and seed 8.
#[test]
fn seed_137_under_a_shared_snapshot_dir_reads_the_wedged_half_as_wedged_beside_its_live_sibling() {
    let shared = Variant::SharedSnapshotDir;
    reads_the_wedged_half_as_wedged_beside_its_live_sibling(
        &buggy_before_takes(137, shared),
        &correct_before_takes(137),
    );
    // D-278, D-279: the lowest seed before D-282, on the node of its time.
    reads_the_wedged_half_as_wedged_beside_its_live_sibling(
        &buggy_before_walks(48, shared),
        &correct_before_walks(48),
    );
    // D-282: the lowest seed on the node as it stands (52359619565, 1,000 seeds).
    reads_the_wedged_half_as_wedged_beside_its_live_sibling(&buggy(8, shared), &correct(8));
    for seed in [137, 48] {
        assert_eq!(
            a_split_leaves_a_wedged_half_beside_its_live_sibling(&buggy(seed, shared)),
            None,
            "seed {seed} leaves a half wedged beside its live sibling again: run the pin there \
             (CONTRIBUTING.md)"
        );
    }
}

/// The mechanism of seed 137's pin on `report`, a run under `SharedSnapshotDir`, and its pair: the
/// correct node's run of the same seed.
// PROPOSED(D-121)
// D-278: apart from the seed.
fn reads_the_wedged_half_as_wedged_beside_its_live_sibling(
    report: &raft::Report,
    correct_run: &raft::Report,
) {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let seed = report.seed;
    assert!(report.uniform(), "seed {seed} is a uniform schedule");
    let (left, right) = a_split_leaves_a_wedged_half_beside_its_live_sibling(report)
        .unwrap_or_else(|| {
            panic!(
                "seed {seed} no longer leaves a half wedged beside its live sibling: assert the \
                 absence, with its reason, and run the pin as it was found (CONTRIBUTING.md)"
            )
        });
    let live = report.ranges_with_a_majority_up();
    assert!(
        live.contains(&left) && live.contains(&right),
        "seed {seed}: both halves are asked of: {live:?}"
    );
    let starting = report.writes_after_heal_by_starting_range();
    let halves = report.recoveries_by_final_range();
    println!(
        "seed {seed}: range {left} and its right half {right}: from the starting map {:?}; by the \
         range serving each write {:?} and {:?}",
        starting.get(&left),
        halves.get(&left),
        halves.get(&right)
    );
    assert!(
        starting
            .get(&left)
            .copied()
            .flatten()
            .is_some_and(|took| took <= bound),
        "seed {seed}: the starting map no longer reads range {left} live, so it hides nothing: {:?}",
        starting.get(&left)
    );
    assert_eq!(
        halves.get(&left).map(|recovery| recovery.first_completed),
        Some(None),
        "seed {seed}: the left half is not read wedged"
    );
    let answered = halves.get(&right).and_then(|recovery| {
        recovery
            .first_completed
            .map(|completed| completed.duration_since(recovery.first_call.max(report.last_heal)))
    });
    assert!(
        answered.is_some_and(|took| took <= bound),
        "seed {seed}: the right half is not read live: {answered:?}"
    );
    // The per-range answer is the reading from the heal's, on another range, so the halves
    // move no verdict of this run, and it is not counted as a half alone failing it.
    let answer = report
        .liveness_of_the_ranges()
        .expect_err("the reading from the heal passes every range of the seed");
    assert!(
        answer.starts_with("liveness: no client write to range ")
            && !answer.starts_with(&format!("liveness: no client write to range {left} ")),
        "seed {seed}: the reading from the heal does not fail another range than {left} first: {answer}"
    );
    assert!(!a_half_alone_fails_the_per_range_answer(report));

    // The pair: the correct node on the seed, whose every half answers.
    correct_run
        .liveness_of_the_ranges()
        .unwrap_or_else(|violation| {
            panic!("the correct node's ranges on seed {seed}: {violation}")
        });
    assert!(!a_half_alone_fails_the_per_range_answer(correct_run));
    correct_run
        .check()
        .unwrap_or_else(|violation| panic!("the correct node fails seed {seed}: {violation}"));
}

/// Seed 189 under `SharedSnapshotDir` (seed 69 until the Stage C integration): **a run
/// `liveness`'s per-range answer fails through a half alone, which it passed until PROPOSED
/// D-121** (#148; from the entry's review, which
/// found that neither pin above fails with `liveness`'s change reverted). Range 5 split at
/// `k7`. Its left half, serving `k6`, completes no post-heal write; its right half does, and
/// the map the run started with takes that completion for range 5's, within the bound of the
/// heal, as it reads every range it started with within the bound. So the reading from the
/// heal passes the run, and the per-range answer (`raft::Report::liveness_of_the_ranges`, the
/// code `liveness` asks) fails it on the left half, asked from its first post-heal write. With
/// the halves not asked, as before this entry, that answer passes the run. The per-key reading
/// still reports the run first (`k6`), so `liveness` names the key and the sweep's verdict does
/// not move. The pair is the correct node on the same seed, whose per-range answer passes.
///
/// **Re-pinned at the Stage C integration** (D-121 beside PROPOSED D-127, whose answers to the
/// chunks a node holds moved every node schedule): on seed 69 the left half now completes a
/// post-heal write, at 17.201 s. Seed 189 carries the same shape, the lowest of seeds 0 to 399
/// under `SharedSnapshotDir` whose per-range answer a half alone fails beside a split range's
/// wedged left half (seed 8's split, below it, is `seeds_204_and_8_...`'s): range 5 split at `k7`,
/// the per-key reading on `k6` and the per-range answer on range 5, as on seed 69.
///
/// **D-195 moved the seed off the shape**: with a node answering a request for a range it holds no
/// replica of, the clients' traffic and the schedule changed: under the variant the reading from
/// the heal fails range 2 too now. So the pin runs the seed as it was found ([`as_found`]: such a
/// request dropped, as before D-195), and asserts a half alone failing the per-range answer under
/// the variant absent from the correct node's run on the same schedule, so that the day that run
/// reaches it again this says so and the pin is upgraded back to it (CONTRIBUTING.md).
// PROPOSED(D-121): `liveness`'s per-range answer, where the starting map's passes.
// D-195: run as found; the situation asserted absent from the correct node's run.
#[test]
fn seed_189_under_a_shared_snapshot_dir_fails_the_per_range_answer_through_a_half_alone() {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let report = buggy_as_found(189, Variant::SharedSnapshotDir);
    // D-195: the situation, absent from the node as it stands.
    moved_by_d195(
        189,
        &report,
        &buggy(189, Variant::SharedSnapshotDir),
        "the per-range answer failed through a half alone",
        a_half_alone_fails_the_per_range_answer,
    );
    assert!(report.uniform(), "seed 189 is a uniform schedule");
    let right = report
        .records
        .iter()
        .find_map(|r| match &r.event {
            TraceEvent::RangeSplit {
                range: 5,
                right,
                key,
                ..
            } if ananke_raft::apply::user_key_of(key) == Some(&b"k7"[..]) => Some(*right),
            _ => None,
        })
        .expect("seed 189's range 5 splits at k7");
    let live = report.ranges_with_a_majority_up();
    assert!(
        live.contains(&5) && live.contains(&right),
        "seed 189: both halves are asked of: {live:?}"
    );
    // D-076's reading from the heal passes every live range the run started with.
    let starting = report.writes_after_heal_by_starting_range();
    println!("seed 189: range 5 and its right half {right}: from the starting map {starting:?}");
    for (range, took) in &starting {
        assert!(
            !live.contains(range) || took.is_some_and(|took| took <= bound),
            "seed 189: the reading from the heal fails range {range}, {took:?}, so it is not the \
             halves alone that fail the run"
        );
    }
    let halves = report.recoveries_by_final_range();
    assert_eq!(
        halves.get(&5).map(|recovery| recovery.first_completed),
        Some(None),
        "seed 189: the left half is not read wedged"
    );
    let answered = halves.get(&right).and_then(|recovery| {
        recovery
            .first_completed
            .map(|completed| completed.duration_since(recovery.first_call.max(report.last_heal)))
    });
    assert!(
        answered.is_some_and(|took| took <= bound),
        "seed 189: the right half is not read live: {answered:?}"
    );
    assert_eq!(
        report.liveness_of_the_ranges(),
        Err(format!(
            "liveness: no client write to range 5 completed after the last heal at {:?}",
            report.last_heal
        )),
        "seed 189: `liveness`'s per-range answer does not name the wedged half"
    );
    assert_eq!(
        report.liveness(),
        Err(format!(
            "liveness: no client write to k6 completed after the last heal at {:?}",
            report.last_heal
        )),
        "seed 189: the per-key reading no longer reports the run first"
    );
    assert!(a_half_alone_fails_the_per_range_answer(&report));

    // The pair: the correct node on the seed, whose every range answers.
    let correct_run = correct(189);
    correct_run
        .liveness_of_the_ranges()
        .unwrap_or_else(|violation| panic!("the correct node's ranges on seed 189: {violation}"));
    assert!(!a_half_alone_fails_the_per_range_answer(&correct_run));
    correct_run
        .check()
        .unwrap_or_else(|violation| panic!("the correct node fails seed 189: {violation}"));
}

/// An install that put down an older snapshot's table (#364, D-216), read off a run's trace.
// D-221
#[derive(Debug)]
struct OlderTable {
    /// The node that installed, the range, and the index of the snapshot it was streamed.
    install: (u64, u64, u64),
    /// The record in which the node says what it holds.
    installed: usize,
    /// The directories of the leader's takes at that index before the stream.
    takes: Vec<String>,
    /// The index of the older snapshot, whose keys the node holds.
    older: u64,
}

/// The first install that check 24 names, if it put down an older snapshot's table: a crash of
/// the node cut an earlier stream of the range to it, and the node holds what the snapshot of that
/// stream held, where the snapshot it was streamed holds something else.
// D-216
// D-221
fn older_table(report: &raft::Report) -> Option<OlderTable> {
    let words = invariants::folded(&report.records)
        .verdict_of(Fold::InstalledState)
        .err()?;
    let number = |after: &str| -> Option<u64> {
        let (_, rest) = words.split_once(after)?;
        rest.split(|c: char| !c.is_ascii_digit())
            .next()?
            .parse()
            .ok()
    };
    let (node, range) = (number("node ")?, number("installed range ")?);
    let index = number("snapshot at index ")?;
    // What a record says `server` read back of a snapshot of the range: the index, the user keys
    // and their digest.
    let read_back = |record: &TraceRecord, server: u64| match record.event {
        TraceEvent::RaftSnapshotState {
            server: s,
            range: g,
            last_index,
            user_keys,
            user_digest,
            ..
        } if (s, g) == (server, range) => Some((last_index, user_keys, user_digest)),
        _ => None,
    };
    let last_read_back = |server: u64, before: usize| {
        let mut earlier = report.records[..before].iter().rev();
        earlier.find_map(|record| read_back(record, server))
    };
    // The last stream of the range to the node that opened before a record, and who sent it.
    let stream = |before: usize| {
        let mut earlier = report.records[..before].iter().enumerate().rev();
        earlier.find_map(|(at, record)| match record.event {
            TraceEvent::RaftSnapshotStreams {
                server,
                range: g,
                to,
                ..
            } if (g, to) == (range, node) => Some((at, server)),
            _ => None,
        })
    };
    let holds = |record: &TraceRecord| read_back(record, node).filter(|held| held.0 == index);
    let installed = report.records.iter().position(|r| holds(r).is_some())?;
    let (_, keys, digest) = holds(&report.records[installed])?;
    let (opened, leader) = stream(installed)?;
    let crashed = report.records[..opened].iter().rposition(|record| {
        matches!(record.event, TraceEvent::NodeCrashed { node: n } if u64::from(n.get()) == node)
    })?;
    let (cut, sender) = stream(crashed)?;
    let (older, older_keys, older_digest) = last_read_back(sender, cut)?;
    let (streamed, streamed_keys, streamed_digest) = last_read_back(leader, opened)?;
    let takes = report.snapshot_takes().into_iter();
    let takes: Vec<String> = takes
        .filter(|take| (take.server, take.range, take.index) == (leader, range, index))
        .filter(|take| take.record < opened)
        .map(|take| format!("{:?}", take.dir))
        .collect();
    let holds_the_older = (older_keys, older_digest) == (keys, digest) && older < index;
    let not_the_streamed = streamed == index && (streamed_keys, streamed_digest) != (keys, digest);
    (holds_the_older && not_the_streamed).then_some(OlderTable {
        install: (node, range, index),
        installed,
        takes,
        older,
    })
}

/// The mechanism of seed 1684's pin: an install of the snapshot `(node, range, index)` puts down the
/// table of the one at `older`, after its leader had taken the snapshot at `index` `takes` times into
/// one directory. Check 24 names the run, and without the record in which the node says what it holds
/// nothing but this variant's load does, on a seed that has one (`load`), and nothing at all on one
/// that has none. `(term, keys)` are in check 24's words.
// D-216
// D-221
// D-231: the number of takes is each pin's own.
fn check_24_names_an_older_table(
    report: &mut raft::Report,
    (node, range, index): (u64, u64, u64),
    (older, takes): (u64, usize),
    (term, keys): (u64, u64),
    load: bool,
) {
    let seed = report.seed;
    let shape = older_table(report)
        .unwrap_or_else(|| panic!("seed {seed}: no install holds an older snapshot's table"));
    assert_eq!(
        (shape.install, shape.older),
        ((node, range, index), older),
        "seed {seed}: {shape:?}"
    );
    assert!(
        shape.takes.len() == takes && shape.takes.iter().all(|dir| *dir == shape.takes[0]),
        "seed {seed}: not {takes} takes at {index} into one directory before the stream: {shape:?}"
    );

    // Check 24 names the run.
    let why = report.check().expect_err("the install is wrong");
    assert_eq!(mechanism(&why), "installed state", "seed {seed}: {why}");
    assert!(
        why.contains(&format!(
            "node {node} installed range {range}'s snapshot at index {index} of term {term} and \
             holds {keys} user"
        )),
        "{why}"
    );
    println!("seed {seed}: {why}");

    // Without the record in which the node says what it holds, no check sees the older table. On a
    // seed with a load the read bound speaks, as the variant's load: the clients' writes complete,
    // and the correct node passes the seed (below). Without the records of that too, the run passes
    // every check.
    report.records = report.records.with(|records| {
        records.remove(shape.installed);
    });
    let bound = report.check().err();
    assert_eq!(bound.is_some(), load, "seed {seed}: {bound:?}");
    if let Some(bound) = bound {
        assert!(
            read_bound_is_the_variants_load(report, &bound),
            "another check sees seed {seed}: {bound}"
        );
        report.records = report.records.with(|records| {
            records.retain(|record| !matches!(record.event, TraceEvent::RaftServerFailed { .. }));
        });
    }
    report
        .check()
        .unwrap_or_else(|violation| panic!("another check sees seed {seed}: {violation}"));
}

/// Seed 1684 under `SharedSnapshotDir`: **an install puts down an older snapshot's table, and
/// check 24 names it** (#364, D-216).
///
/// 1. Node 2 leads range 3 and streams its snapshot at 209 to node 3. Node 3 crashes at 22.745 s
///    with the stream's table in its staging directory.
/// 2. Node 2 takes the range's snapshot at 227 twice, both times into the one directory that the
///    variant gives the index. The clean-up after the first take empties that directory at
///    23.456 s, while the second is writing there, and takes its table away.
/// 3. The stream that opens at 23.494 s then has a manifest and no table. Node 3 writes it into
///    the same staging directory, beside the table that the first stream left there. That table
///    has the name which the manifest gives.
/// 4. The install puts that table down. Node 3 holds the two keys the range had at 209, where it
///    has three at 227.
///
/// The files are no part of the trace ([run
/// 51643391573](https://github.com/pchrysostomou/ananke/actions/runs/51643391573) printed them).
/// The test asserts what is: the takes and their one directory, the stream that the crash cut, and
/// an install that holds what the take at 209 held. With the one record out of the trace that says
/// what node 3 holds, the run fails on the read bound alone, which is this variant's load and says
/// nothing of what a replica holds.
///
/// **D-217 does not keep the directory whole here.** Its clean-up leaves what lies between the take
/// that has ended and the one that the record names. Under the variant both count on, 127 and 128
/// here, and the directory's own number stays 0. So the clean-up takes it for an old version.
///
/// **D-226 closed this way.** A node that starts anew empties the staging directory in front of the
/// first chunk that it stages there, so the table of step 1 no longer waits for the stream of
/// step 3. The pin runs its seed as it was found, on the node before D-226 (`StreamOfNoTake`), and
/// on the node as it stands no install of the run holds an older table, which is asserted.
///
/// **D-233 refuses the table of step 4.** The engine compares each table with its entry in the
/// manifest, and the entry of the snapshot at 227 is not the one of the table from 209. So the pin
/// runs over an engine that takes any whole table for the one listed (`OpenIgnoresEntry`), as every
/// engine was. Beside it node 3 alone runs over the engine as it stands. The two runs are the same,
/// record for record, until node 3 reads the store that it is about to install. There it refuses the
/// store. It does not get the range again in this run: five more streams open, and then the run
/// fails on the read bound of node 2, which is this variant's load. That a node has the range whole
/// after such a refusal is shown by the tests of `install/tests/takes.rs` in `ananke-shard`.
///
/// **The pin was seed 3478** until D-221. There no other check failed the run. That run cannot be
/// made any more: a node that holds a silent replica asks the range's leader about it since D-166,
/// which moved the seed, and no variant takes the question out. Without D-231's rules check 24
/// compares installs on that seed and names none. With them it has none to compare. Both are
/// asserted.
///
/// **D-231 moved the run as well**: a leader serves a confirmed read after a rejection too. With
/// `StreamOfNoTake` and `OpenIgnoresEntry` alone no install of seed 1684 holds an older table, which
/// is asserted, so what D-231 changed is off in the pin's run too. Beside it stands the lowest of
/// seeds 0 to 4999 with the mechanism on the cores that D-231 left, seed 1314: node 3 takes range 2's
/// snapshot at 38 seventy times into the one directory, and node 2 installs the table of the one at
/// 27. No node fails on the read bound there, so without the one record the run passes every check,
/// as seed 3478's did. The others are 1368, 1977 and 3622, with ten takes or more each; none has two.
///
/// **D-282 moved seed 3478**: without D-231's rules it has no install to compare as things stand, which is
/// asserted. So that run stands on the store before D-282. With them it has three, and check 24 names none.
// D-216
// D-221: from seed 3478, on the node as it stood.
// D-226: run as found; the situation asserted absent from the node as it stands.
// D-231: and seed 1314, on the cores that it left.
// D-233: as found over the engine without the comparison; the refusal asserted with it.
#[test]
fn seed_1684_under_a_shared_snapshot_dir_installs_an_older_table_and_check_24_names_it() {
    const SEED: u64 = 1684;
    const BESIDE: u64 = 1314;
    let shared: Variants = Variant::SharedSnapshotDir.into();
    // A node that does not empty its staging directory at a restart, as before D-226, and whose
    // streams are of one office each, as before D-270.
    let over = |seed, cores: Variants, ranges: RangeVariants, engines: fn(u64) -> EngineVariant| {
        raft::run_on_engine(
            engines,
            Cluster::Node,
            seed,
            raft::Schedule::draw_on_the_node(seed),
            cores,
            NodeVariants::of(&[NodeVariant::StreamOfNoTake, NodeVariant::StreamOfOneOffice]),
            ranges,
        )
    };
    // D-252: as found, with what D-249, D-250 and D-251 changed off as well.
    // D-278: and its takes are in a row, as before it.
    let (before_takes, found_ranges) = (
        ranges_before_takes(RangeVariants::correct()),
        ranges_before_d249(RangeVariants::correct()),
    );
    let found_cores = before_d250(before_d231(shared));
    let mut report = over(SEED, found_cores, found_ranges, |_| {
        EngineVariant::OpenIgnoresEntry
    });
    let shape = older_table(&report)
        .unwrap_or_else(|| panic!("seed {SEED}: no install holds an older snapshot's table"));

    // Node 3 over the engine as it stands, and the others as found. The two runs are the same,
    // record for record, until node 3 has read the store that it is about to install. As found it
    // installs it. Over the engine as it stands it refuses it, and asks for the stream again.
    let compared = over(SEED, found_cores, found_ranges, |id| match id {
        3 => EngineVariant::Correct,
        _ => EngineVariant::OpenIgnoresEntry,
    });
    let mut both = compared.records.iter().zip(&report.records);
    let parted = both.position(|(now, found)| now != found);
    let parted = parted.expect("the two runs are the same");
    // What node 3 says next of a snapshot of range 3: that it is refused, or what it holds now.
    let next = |report: &raft::Report, from: usize| {
        let mut later = report.records.iter().enumerate().skip(from);
        later.find_map(|(at, record)| match record.event {
            TraceEvent::RaftSnapshotStartOver {
                server: 3,
                range: 3,
                reason,
                ..
            } => Some((at, Err(reason))),
            TraceEvent::RaftSnapshotState {
                server: 3,
                range: 3,
                last_index,
                user_keys,
                ..
            } => Some((at, Ok((last_index, user_keys)))),
            _ => None,
        })
    };
    let found = next(&report, parted);
    assert_eq!(found, Some((shape.installed, Ok((227, 2)))), "as found");
    let (refused, why) = next(&compared, parted).expect("node 3 answers");
    assert_eq!(why, Err(StartOver::Unusable), "seed {SEED}, at {refused}");
    // What node 3 answers from there on to the streams that follow.
    let mut answers = Vec::new();
    let mut from = refused;
    while let Some((at, said)) = next(&compared, from) {
        answers.push(said);
        from = at + 1;
    }
    let streams = compared.records[refused..].iter().filter(|record| {
        matches!(
            record.event,
            TraceEvent::RaftSnapshotStreams {
                range: 3,
                to: 3,
                ..
            }
        )
    });
    println!(
        "seed {SEED}, node 3 compares: parted at {parted}, refused at {refused}, {} streams later, \
         answers {answers:?}, the run: {:?}",
        streams.count(),
        compared.check()
    );
    assert!(
        !answers.contains(&Ok((227, 2))),
        "seed {SEED}: the older table went in after all: {answers:?}"
    );
    // So it is where every node compares: no install puts an older table down. There node 2
    // refuses another one ten seconds earlier, whose user keys were the right ones.
    let all = over(SEED, found_cores, found_ranges, |_| EngineVariant::Correct);
    for (who, now) in [("node 3", &compared), ("every node", &all)] {
        assert!(older_table(now).is_none(), "{who} compares: an older table");
        assert!(!invariants::installs_compared(&now.records).is_empty());
        invariants::folded(&now.records)
            .verdict_of(Fold::InstalledState)
            .unwrap_or_else(|violation| panic!("seed {SEED}, {who} compares: {violation}"));
    }

    check_24_names_an_older_table(&mut report, (3, 3, 227), (209, 2), (13, 2), true);
    // D-231: the mechanism on the cores with D-231's rules, where the first seed has it no more.
    let mut beside = over(BESIDE, before_d250(shared), found_ranges, |_| {
        EngineVariant::OpenIgnoresEntry
    });
    check_24_names_an_older_table(&mut beside, (2, 2, 38), (27, 70), (6, 2), false);
    // D-252, D-278: neither has it on the cores as they stand, with takes in a row as before D-278,
    // nor the first with D-231's rules alone.
    for (seed, cores, ranges) in [
        (SEED, before_d250(shared), found_ranges),
        (SEED, shared, before_takes),
        (BESIDE, shared, before_takes),
    ] {
        let moved = older_table(&over(seed, cores, ranges, |_| {
            EngineVariant::OpenIgnoresEntry
        }));
        assert!(
            moved.is_none(),
            "seed {seed} has the shape again on the cores as they stand: run the pin there \
             (CONTRIBUTING.md): {moved:?}"
        );
    }

    // The correct node installs on both seeds as well, and passes them.
    for seed in [SEED, BESIDE] {
        let stands = correct(seed);
        assert!(!invariants::installs_compared(&stands.records).is_empty());
        stands
            .check()
            .unwrap_or_else(|violation| panic!("the correct node fails seed {seed}: {violation}"));
    }

    // On the node as it stands, these seeds, and the one that was the pin before them: installs to
    // compare, and none that check 24 names. D-231 left seed 3478 none to compare, so it runs
    // without D-231's rules as well. Since D-252 it has some to compare with them too.
    // D-282: and without them it has none on the store as it stands, so it runs as it was there.
    let without = buggy(3478, before_d231(shared));
    assert!(
        invariants::installs_compared(&without.records).is_empty(),
        "seed 3478 has an install to compare again: run it as things stand (CONTRIBUTING.md)"
    );
    for (seed, moved) in [
        (SEED, buggy(SEED, shared)),
        (BESIDE, buggy(BESIDE, shared)),
        (3478, buggy_before_walks(3478, before_d231(shared))),
        (3478, buggy(3478, shared)),
    ] {
        let compared = invariants::installs_compared(&moved.records).len();
        assert!(compared > 0, "seed {seed} has no install to compare");
        assert!(older_table(&moved).is_none(), "seed {seed} has the shape");
        invariants::folded(&moved.records)
            .verdict_of(Fold::InstalledState)
            .unwrap_or_else(|violation| panic!("seed {seed} has such an install: {violation}"));
    }
}

/// Seed 32 of the correct node (seed 105 until the Stage C integration): **a half is read
/// neither from the heal nor from a write no leader proposed** (PROPOSED D-121, #148). It is a
/// range a split cut whose first completed post-heal write returns more than the bound after the
/// heal, on a run `check()` passes, because the half was not slow:
///
/// - **Seed 32, the client's idleness (D-076).** Range 3, serving `k2`, is asked for no write
///   until about 2.5 s after the heal, and answers in 31 ms. Read from the heal it reads
///   2.535 s.
/// - **Seed 300, a lost write and then the idleness, until the Stage C integration.** Range 30
///   was asked for a put 49 ms after the heal that no leader proposed, so it left the history
///   (`lin.rs`). Its leader served its key to reads meanwhile, and the next put was drawn 2.42 s
///   after the heal and answered in 37 ms. Read from the invocation it read 2.405 s, which is why
///   the clock is the history's and not the invocations D-103's "asked" reads.
///
/// Measured on D-121's tree over the correct node's 250 uniform runs of seeds 0 to 499, three
/// were halves past the bound from the heal (105, 225 and 300), and seed 300's the one past it
/// from the first invocation. **Re-pinned at the Stage C integration** (D-121 beside PROPOSED
/// D-127, whose answers to the chunks a node holds moved every node schedule): neither 105 nor 300
/// has a range a split cut past the bound from the heal now. A search of the correct node's seeds
/// 0 to 1 999 found the idleness's shape on 32, 137, 720, 1492 and 1981, and the lowest, 32,
/// carries it here. It found lost writes before a half's first return on 937, 1445, 1633, 1680,
/// 1824 and 1932, but each half read within the bound from its first invocation, so none reaches
/// seed 300's shape, and seed 300 is asserted to reach neither shape now, with its reason: the day
/// it does again this says so.
///
/// **D-209, D-210, D-217 and D-219 moved seed 32 off the shape** (D-221): its range 3 answers a
/// write 0.7 s after the heal. The pin runs the seed as it was found, and asserts on the node as it
/// stands that neither 32 nor 300 has a half past the bound of the heal. Beside it stood seed 468, on
/// the node as it stands.
///
/// **D-226 moved seed 468**: a node that restarts empties the staging directory that it
/// finds before the next stream begins in it, so it answers that stream's first chunk later. Its
/// range 5 answers a write 1.04 s after the heal now, which is asserted. Seed 612 stands there: range
/// 30, asked for no write until late, answers 2.14 s after the heal and 60 ms after its first. It is
/// the lowest of seeds 0 to 2999 with the shape. Without a lost write 1289 is the next.
///
/// **D-231 moved seed 612**: a leader serves a confirmed read after a rejection too, and the run
/// parts at the first such read. No half answers past the bound of the heal there now, which is
/// asserted. Seed 44 stands there, on range 30 as well, with no lost write. It is the lowest of seeds
/// 0 to 4999 with the shape, of 23; 369 and 832 are the next.
///
/// **D-249, D-250 and D-251 together moved seed 44** (D-252). No half answers past the bound of the
/// heal there now, which is asserted. Seed 316 stands there: range 5, asked for no write until
/// late, answers 2.02 s after the heal and 27 ms after its first. It is the lowest of four in the
/// first thousand; the others are 461, 636 and 997. Seed 468 has the shape again, with one write
/// lost first: its range 5 answers 2.32 s after the heal, 0.15 s after the lost write was asked of
/// it and 51 ms after its first write in the history. So it is inside the bound of both, and it
/// needs no read to show that it was live.
///
/// **D-270 moved seeds 216 and 309, and D-278 and D-279 moved seed 229**, which stood for a half without a
/// lost write after D-270. The three run as they were found, and no half answers past the bound of the heal
/// there as things stand, which is asserted. Seed 280 stands for a half without a lost write, range 2, the
/// lowest of four in the first thousand; the others are 409, 776 and 929. Seed 780 stands for one with one
/// write lost first, range 4, the lower of two, with 989. Its half was asked for that write longer than the
/// bound before it answered, as seed 300's was, and the reads that it served meanwhile show it live.
///
/// **D-282 moved seeds 280 and 780**, which run as they were found. Seed 164 stands for a half without a lost
/// write as things stand, range 54, the lowest of six in the first thousand. Seeds 149 and 776 have one with
/// one write lost first, ranges 4 and 5, and no other seed has. The second's half was asked for that write
/// longer than the bound before it answered.
// PROPOSED(D-121): a half's recovery is read from its first post-heal write.
// D-221: seed 32 as found, and one seed on the node as it stands.
// D-226: that one is seed 612, which was seed 468.
// D-231: that one is seed 44, which was seed 612.
// D-252: that one is seed 316, which was seed 44, since D-249, D-250 and D-251.
// D-262: seeds 216 and 309, which were seeds 316 and 468. Those two run as found.
// D-278, D-279: seeds 280 and 780, which were seeds 229 and 309.
// D-282: seeds 164, 149 and 776, which were seeds 280 and 780.
#[test]
fn seed_32_is_a_half_past_the_bound_of_the_heal_and_live_and_seed_300_no_longer_is() {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let (cores, node, ranges) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    // D-252: and seed 468, whose half is asked for a write that no leader proposes, and for the
    // next one inside the bound of it.
    for (range, lost, asked_late, report) in [
        (3, 0usize, false, found_after_d195(32, cores, node, ranges)),
        (5, 0, false, correct_before_offices(316)),
        (5, 1, false, correct_before_offices(468)),
        // D-262, D-270: the lowest seed of each before D-270, on the node of its time.
        (30, 0, false, correct_with_names(216)),
        (3, 1, false, correct_with_names(309)),
        // D-270: the lowest seed before D-278 and D-279, on the node of its time. None of the first
        // thousand had the other shape there, whose first write no leader proposes.
        (22, 0, false, correct_before_takes(229)),
        // D-278, D-279: the lowest seed of each before D-282, on the node of its time (52350866408, 1,000
        // seeds).
        (2, 0, false, correct_before_walks(280)),
        (4, 1, true, correct_before_walks(780)),
        // D-282: the lowest seed of each on the node as it stands (52359619565, 1,000 seeds).
        (54, 0, false, correct(164)),
        (4, 1, false, correct(149)),
        (5, 1, true, correct(776)),
    ] {
        is_a_half_past_the_bound_of_the_heal(&report, range, lost, asked_late);
    }
    // Seed 300's shape, and seed 105's, absent from the seeds that had one before: no range a split
    // cut serves one key written after the heal and returns its first post-heal write past the bound
    // of the heal.
    for report in [32, 300, 612, 44, 316, 468, 216, 309, 229, 280, 780].map(correct) {
        let seed = report.seed;
        report
            .check()
            .unwrap_or_else(|violation| panic!("the correct node fails seed {seed}: {violation}"));
        let cut: BTreeSet<u64> = report
            .records
            .iter()
            .filter_map(|r| match &r.event {
                TraceEvent::RangeSplit { range, right, .. } => Some([*range, *right]),
                _ => None,
            })
            .flatten()
            .collect();
        for range in cut {
            let writes: Vec<&ananke_sim::lin::Op> = report
                .history
                .ops
                .iter()
                .filter(|op| {
                    op.op.is_write()
                        && op.call >= report.last_heal
                        && report.final_range_of(op.op.key()) == range
                })
                .collect();
            let keys: BTreeSet<&[u8]> = writes.iter().map(|op| op.op.key().as_ref()).collect();
            let past = writes
                .iter()
                .filter_map(|op| op.ret)
                .min()
                .is_some_and(|first| first.duration_since(report.last_heal) > bound);
            assert!(
                !(keys.len() == 1 && past),
                "seed {seed}: range {range}, a split's, returns its first post-heal write past the bound \
             of the heal again: upgrade the pin back to its mechanism (PROPOSED D-121)"
            );
        }
    }
}

/// The mechanism of seed 32's pin: `range` is a half of a split that answers its first write after the
/// heal past the bound of the heal, and inside the bound of that write. `lost` writes to it were
/// proposed by no leader before, and `asked_late` says that the first of all was called more than
/// the bound before the answer.
// PROPOSED(D-121)
// D-252: `asked_late` apart from `lost`, for seed 468.
fn is_a_half_past_the_bound_of_the_heal(
    report: &raft::Report,
    range: u64,
    lost: usize,
    asked_late: bool,
) {
    let bound = raft::election_max() * raft::LIVENESS_TIMEOUTS;
    let seed = report.seed;
    assert!(report.uniform(), "seed {seed} is a uniform schedule");
    report
        .check()
        .unwrap_or_else(|violation| panic!("the correct node fails: {violation}"));
    // The range is one a split cut, and it serves one key the clients wrote after the heal.
    assert!(
        report.records.iter().any(|r| matches!(
            &r.event,
            TraceEvent::RangeSplit { range: parent, right, .. }
                if *parent == range || *right == range
        )),
        "seed {seed}: no split cut range {range}"
    );
    let writes: Vec<&ananke_sim::lin::Op> = report
        .history
        .ops
        .iter()
        .filter(|op| {
            op.op.is_write()
                && op.call >= report.last_heal
                && report.final_range_of(op.op.key()) == range
        })
        .collect();
    let keys: BTreeSet<&[u8]> = writes.iter().map(|op| op.op.key().as_ref()).collect();
    assert_eq!(
        keys.len(),
        1,
        "seed {seed}: range {range} does not serve one key written after the heal"
    );
    // Its first completed write is past the bound of the heal: from the heal it fails.
    let first_return = writes
        .iter()
        .filter_map(|op| op.ret)
        .min()
        .expect("the half completes a post-heal write");
    let from_heal = first_return.duration_since(report.last_heal);
    assert!(
        from_heal > bound,
        "seed {seed}: range {range}'s first write returned {from_heal:?} after the heal, \
         inside the bound: not the shape this pin is for"
    );
    // Each write asked of it that no leader proposed is an invocation and not in the
    // history. Read from those, seed 300 fails the bound.
    let asked: Vec<(u64, u64, ananke_env::Instant)> = report
        .records
        .iter()
        .filter(|r| r.at >= report.last_heal && r.at < first_return)
        .filter_map(|r| match &r.event {
            TraceEvent::ClientInvoke { client, seq, op }
                if op.is_write() && report.final_range_of(op.key()) == range =>
            {
                Some((*client, *seq, r.at))
            }
            _ => None,
        })
        .collect();
    let unproposed = asked
        .iter()
        .filter(|(client, seq, _)| {
            !report
                .history
                .ops
                .iter()
                .any(|op| op.process == *client && op.seq == *seq)
        })
        .count();
    assert_eq!(
        unproposed, lost,
        "seed {seed}: the writes no leader proposed before the first return moved: {asked:?}"
    );
    let first_asked = asked.iter().map(|(_, _, at)| *at).min().expect("asked");
    let from_asked = first_return.duration_since(first_asked);
    // What the reading says: the half answered within the bound of its first write in
    // the history.
    let recovery = report.recoveries_by_final_range()[&range];
    let took = recovery
        .first_completed
        .expect("the half completed a write")
        .duration_since(recovery.first_call.max(report.last_heal));
    println!(
        "seed {seed}: range {range}: {from_heal:?} from the heal, {from_asked:?} from the \
         first write asked of it, {took:?} from its first write in the history"
    );
    assert!(took <= bound, "seed {seed}: the half reads {took:?}");
    assert_eq!(
        from_asked > bound,
        asked_late,
        "seed {seed}: read from the invocations, {from_asked:?}"
    );
    // Past the bound of the first write asked of it, the half has to show that it was live. Inside
    // that bound its answer shows it.
    if asked_late {
        let reads = report
            .records
            .iter()
            .filter(|r| r.at >= first_asked && r.at < first_return)
            .filter(|r| match &r.event {
                TraceEvent::RaftRead { range: read, .. } => *read == range,
                _ => false,
            })
            .count();
        assert!(
            reads > 0,
            "seed {seed}: range {range} served no read between the lost write and the first \
             return, so nothing here says it was live"
        );
    }
}

/// Seed 145 (seed 613 until PROPOSED D-127) under `ApplyWaitsForEveryRange`: **a stall the
/// exemption's range evidence excused as it first merged**, because that evidence was
/// older than the writes it excused (PROPOSED D-102, after #157's review).
///
/// The variant's apply task waits for a job of every range before it runs any, so a
/// node's applies stall behind its quietest range while the logs go on committing. On
/// seed 613, where this was pinned, the last heal is at 13.816 s and the run stops at
/// 16.546 s. Range 2 (`k0`, `k1`, never
/// split on this run) last completed a post-heal client write 1.993 s before the end;
/// `k1`'s two post-heal writes were called after it, the first 1.748 s before the end,
/// and both are pending. The clause as first merged asked only that the range had
/// completed some write after the heal, so it excused both and passed the run. Run on
/// for 4 s more, every draw unchanged and the trace the same up to the original end,
/// neither is answered: a stall, not the artefact. The clause now asks for a completion
/// after the write's own call, and there is none, so the per-key reading reports `k1`
/// and `check()` fails on it. The mechanism is built by hand too, in `sim/raft.rs`
/// (`a_completion_before_a_pending_writes_call_shows_nothing_of_it`).
///
/// **The stall moved key with the placeholders** (D-109): as pinned it was range
/// 4's, `k4`'s three writes pending from 1.359 s before the end; the placeholders moved
/// this seed's schedule, and the same shape — every completion of the range before the
/// pending writes' calls, none after in the 4 s more — was range 2's after them.
///
/// **Pinned on seed 613 until PROPOSED D-127**, whose answers to the chunks a node holds
/// moved its schedule off the stall. Seed 145 carries it on D-127's tree, and on the same
/// key: `k1`'s three post-heal writes
/// pending, range 2 never split and every one of its post-heal completions before their
/// calls, none answered in the 4 s more, which is what this asserts.
///
/// **D-209 and D-215 moved seed 145 off that stall** (D-221). The run fails on `k3` now, and no
/// range completed a write after the heal and then left a key's writes pending, which is asserted.
/// The pin runs the seed as it was found. Beside it stands seed 9, on the node as it stands, with
/// the same key: range 2 completes its last write 0.2 s before `k1`'s one write is called.
///
/// **D-249 moved seed 9** (D-252). It leaves `k1` pending so still, but a split cuts range 2 there
/// now, which is asserted. Seed 504 stands there, on the same key and a range that no split cut:
/// range 2 completes its last write 0.52 s before `k1`'s one write is called. It is the lower of
/// two in the first thousand; the other is 636.
///
/// **D-262 moved seed 504 off that key.** It runs as it was found. On D-262's node it leaves `k3` and
/// `k4` so and not `k1`, which is asserted. Seed 121 stands beside it, on `k1` and a range that no split
/// cut: the lowest of four in the first thousand then. The others were 613, 912 and 948.
///
/// **D-270 moved seed 121 off the stall.** It runs as it was found. As things stand it leaves no key so,
/// seed 504 leaves `k3` alone, and seed 9 leaves `k1` and `k5` with range 2 still cut by a split. All
/// three are asserted. Seed 613 stands beside them, on `k1` and a range that no split cut: the lowest of
/// three in the first thousand. The others are 912 and 948.
///
/// **D-278 and D-279 moved the seeds again.** What is said of 504 and 9 holds on the runs before them. As
/// things stand seed 145 leaves `k7` alone so, seed 9 `k5`, and seeds 121 and 504 none, which is asserted.
/// Seed 369 stands beside them, on `k1` and a range that no split cut: the lowest of five in the first
/// thousand. The others are 613, 778, 878 and 948.
// PROPOSED(D-127): re-pinned from seed 613, whose schedule D-127 moved.
// PROPOSED(D-102): the exemption asks for the range shown live after the call.
// D-109: re-pinned on the key the stall moved to.
// D-221: seed 145 as found, and seed 9 on the node as it stands.
// D-252: that one is seed 504, which was seed 9.
// D-262: seed 504 as found, and seed 121.
// D-270: seed 121 as found, and seed 613.
// D-278, D-279: seed 369.
// D-282: seed 369 as found, and seed 793.
#[test]
fn seed_145_under_apply_waits_for_every_range_is_a_stall_older_evidence_would_excuse() {
    let variant = NodeVariants::correct().with(NodeVariant::ApplyWaitsForEveryRange);
    let (cores, ranges) = (Variants::default(), RangeVariants::correct());
    is_a_stall_of_k1_that_older_evidence_would_excuse(
        145,
        raft_as_found(cores),
        node_as_found(variant),
        ranges_as_found(ranges),
    );
    // D-262, D-270, D-279: seed 504 as it was found, on the node of its time.
    let before = ranges_before_names(ranges);
    let of_its_time = variant.with(NodeVariant::StreamOfOneOffice);
    let found_cores = before_due_ticks(cores);
    is_a_stall_of_k1_that_older_evidence_would_excuse(504, found_cores, of_its_time, before);
    is_a_stall_of_k1_that_older_evidence_would_excuse(
        121,
        found_cores,
        of_its_time,
        ranges_before_takes(ranges),
    );
    // D-270: seed 613 was the lowest as things stood, of three in the first thousand.
    // D-278, D-279: seed 369 is now, of five. The others are 613, 778, 878 and 948.
    is_a_stall_of_k1_that_older_evidence_would_excuse(
        369,
        cores,
        variant,
        ranges_before_walks(ranges),
    );
    // D-282: seed 793 is the lowest as things stand, of two. The other is 948.
    is_a_stall_of_k1_that_older_evidence_would_excuse(793, cores, variant, ranges);
    // D-252: seed 9 leaves k1 so still, but D-249 has a split cut its range.
    // D-262, D-270: and k5 beside it with the names. Both on the node of their time.
    // D-282: and k5 alone after D-278. As things stand no split cuts range 2 there, and k1 is not
    // left so, below.
    for (how, cores, node, ranges, keys) in [
        (
            "as found before the names",
            found_cores,
            of_its_time,
            ranges_before_names(ranges),
            &["k1"][..],
        ),
        (
            "as found before D-278",
            found_cores,
            of_its_time,
            ranges_before_takes(ranges),
            &["k1", "k5"],
        ),
        (
            "as found before D-282",
            cores,
            variant,
            ranges_before_walks(ranges),
            &["k5"],
        ),
    ] {
        let nine = raft::run_on_the_node(9, cores, node, ranges);
        assert_eq!(excused_by_older_evidence(&nine), keys, "seed 9, {how}");
        assert!(
            !splits_of(&nine, 2).is_empty(),
            "seed 9, {how}, no longer splits range 2: run the pin there (CONTRIBUTING.md)"
        );
    }
    // D-262: and seed 504 leaves two other keys so.
    // D-270: on the node of its time, and one of the two on the node that D-270 left.
    // D-278, D-279: both before them. They left it none, and seed 145 k7.
    // D-282: as things stand seed 504 leaves k6 so, seed 9 k5 and k7, seed 369 k0, and seed 145 none.
    let before_takes = (found_cores, ranges_before_takes(ranges));
    let now = (cores, ranges);
    for (how, seed, node, (cores, ranges), keys) in [
        ("as it stands", 145, variant, now, &[][..]),
        ("as it stands", 121, variant, now, &[]),
        ("as it stands", 9, variant, now, &["k5", "k7"]),
        ("as it stands", 369, variant, now, &["k0"]),
        (
            "as found before D-270",
            504,
            of_its_time,
            before_takes,
            &["k3", "k4"],
        ),
        ("as found before D-278", 504, variant, before_takes, &["k3"]),
        ("as it stands", 504, variant, now, &["k6"]),
    ] {
        let now = raft::run_on_the_node(seed, cores, node, ranges);
        assert_eq!(
            excused_by_older_evidence(&now),
            keys,
            "seed {seed}, {how}, leaves other keys to a stall that older evidence would excuse: \
             where k1 is among them, run the pin there (CONTRIBUTING.md)"
        );
    }
}

/// The keys whose post-heal writes are all pending at the end, on a range that completed a
/// post-heal write before the first of them was called and none after.
// D-221
fn excused_by_older_evidence(report: &raft::Report) -> Vec<String> {
    let after_heal = || {
        let ops = report.history.ops.iter();
        ops.filter(|op| op.op.is_write() && op.call >= report.last_heal)
    };
    let mut keys = keys_with_only_a_tail(report);
    keys.retain(|key| {
        let own = || after_heal().filter(|op| op.op.key().as_ref() == key.as_bytes());
        let first = own().map(|op| op.call).min().expect("the key is written");
        let range = own()
            .map(|op| (report.key_range)(op.op.key()))
            .next()
            .expect("the key is written");
        let last = after_heal()
            .filter(|op| (report.key_range)(op.op.key()) == range)
            .filter_map(|op| op.ret)
            .max();
        last.is_some_and(|last| last < first)
    });
    keys
}

/// The mechanism of seed 145's pin on `seed`, with `k1` on range 2.
// PROPOSED(D-102)
fn is_a_stall_of_k1_that_older_evidence_would_excuse(
    seed: u64,
    cores: Variants,
    variant: NodeVariants,
    ranges: RangeVariants,
) {
    let run = |schedule: raft::Schedule| {
        raft::run_on(Cluster::Node, seed, schedule, cores, variant, ranges)
    };
    let report = run(raft::Schedule::draw_on_the_node(seed));
    assert!(report.uniform(), "seed {seed} is a uniform schedule");
    let k1 = bytes::Bytes::from_static(b"k1");
    assert_eq!((report.key_range)(&k1), 2, "k1 is range 2's");
    assert!(
        !report
            .records
            .iter()
            .any(|r| matches!(&r.event, TraceEvent::RangeSplit { range: 2, .. })),
        "seed {seed} splits range 2 now, so the range serving k1 at the end is to be re-read"
    );
    // k1's post-heal writes: all pending, every one called inside the bound of the end
    // and before its client's wait, so the range's evidence alone decides them.
    assert!(
        keys_with_only_a_tail(&report).contains(&"k1".to_owned()),
        "seed {seed}'s post-heal writes to k1 are not all pending inside the bound of the end"
    );
    assert!(excused_by_older_evidence(&report).contains(&"k1".to_owned()));
    let writes: Vec<&ananke_sim::lin::Op> = report
        .history
        .ops
        .iter()
        .filter(|op| op.op.is_write() && op.call >= report.last_heal && op.op.key() == &k1)
        .collect();
    assert!(
        writes
            .iter()
            .all(|op| report.ended.duration_since(op.call) > raft::WRITE_TIMEOUT),
        "a write to k1 was still inside its client's wait at the end"
    );
    let first_call = writes
        .iter()
        .map(|op| op.call)
        .min()
        .expect("k1 is written after the heal");
    // The range's completed post-heal writes: some, and every one before that call.
    let completed: Vec<ananke_env::Instant> = report
        .history
        .ops
        .iter()
        .filter(|op| op.op.is_write() && op.call >= report.last_heal)
        .filter(|op| (report.key_range)(op.op.key()) == 2)
        .filter_map(|op| op.ret)
        .collect();
    let last = completed.iter().max().copied();
    println!(
        "seed {seed}: last heal {:?}, stopped at {:?}; range 2's last completed post-heal write \
         at {last:?}; k1's {} writes called from {first_call:?}",
        report.last_heal,
        report.ended,
        writes.len()
    );
    assert!(
        last.is_some_and(|last| last < first_call),
        "range 2 completed no post-heal write, or one after k1's first pending write was \
         called: not the shape this pin is for"
    );
    assert_eq!(
        report.liveness(),
        Err(format!(
            "liveness: no client write to k1 completed after the last heal at {:?}",
            report.last_heal
        )),
        "seed {seed}'s stall is not reported"
    );
    let violation = report
        .check()
        .expect_err("the seed fails under the variant");
    assert_eq!(
        mechanism(&violation),
        "liveness",
        "seed {seed} fails first on something else: {violation}"
    );
    // The counterfactual: 4 s more, every draw unchanged.
    let mut longer = raft::Schedule::draw_on_the_node(seed);
    longer.settle += Duration::from_secs(4);
    let extended = run(longer);
    assert_eq!(
        &extended.records[..report.records.len()],
        &report.records[..],
        "the extended run is not the same run up to the original end"
    );
    let answered = writes
        .iter()
        .filter(|op| {
            extended
                .history
                .ops
                .iter()
                .any(|e| e.process == op.process && e.seq == op.seq && e.ret.is_some())
        })
        .count();
    assert_eq!(
        answered, 0,
        "a pending write to k1 was answered in the 4 s more: seed {seed} is no longer a stall"
    );
}

/// `IgnoreIncarnation` on the node (D-042), and **why it is still not re-asserted**:
/// not the snapshot wiring, which this slice puts under these arms, and no longer
/// Q15's whole-node refusal and re-seed, which are in the tree (D-077) — but their
/// **rate** under these arms.
///
/// Phase 2 asserts two things
/// (`a_leader_that_ignores_incarnations_never_forgets`, sim/tests/raft.rs):
///
/// - **the injection**, at every tier: the leader as built never forgets a follower's
///   progress, so it traces no `RaftProgressReset` on any seed, "while the correct
///   server's own sweep above requires one wherever it saw a refusal";
/// - **the reach**, from a hundred seeds: a refused follower re-seeded and applying
///   again, the state the wedge is built on.
///
/// Neither is assertable here, and the reason is one fact with a citation. A leader
/// resets a follower's progress when the store incarnation that follower answers with
/// **changes** (`Raft::note_incarnation`, core.rs:1834-1862), and a store's incarnation
/// is "1 for a store started fresh, a fresh value on every store a re-seed rebuilt"
/// (store.rs:28). The node's live install deliberately **keeps** the incarnation — "an
/// install into a live store keeps its incarnation: the kept tail is everything
/// acknowledged past the snapshot, so nothing a leader matched is lost"
/// (server.rs, `ServerHost::repair`, D-042) — so on this node an incarnation changes
/// only where a store is refused and re-seeded, and this cluster's disk does not rot
/// (`Cluster::bitrot`), so a refusal is a crash's doing: #123's nightly reached one on
/// **1 of 10 000** seeds (run 35949696476, on 677cad3), and the merged tree's own
/// figure is printed below at every tier. Phase 2's reach is asserted from a hundred
/// seeds, which a rate near one in ten thousand does not support (D-061), and its
/// catch is 0 of 10 000 on one group too; asserting that the variant's leader traces
/// no reset would pass on the seeds where nothing was injected, which is the one
/// failure mode a sweep cannot report on its own.
///
/// What this test asserts instead, over a run that is asserted to reach the install
/// path: **the injection** on every seed — the variant's leader resets nothing — and
/// **the absence with its reason** — the correct leader resets nothing on a seed where
/// no store was refused. A reset on a seed that did refuse a store is the re-seed
/// doing what D-077 says; it is counted and printed, not failed, and the day the rate
/// supports it the reach is asserted here as Phase 2 asserts it.
// PROPOSED(D-086): `IgnoreIncarnation` is blocked on Q15's re-seed, not on the wiring.
// PROPOSED(D-086): on the merge with `main`, the re-seed is in the tree and rare
// here; a reset is asserted absent only where no store was refused.
#[test]
fn a_leader_that_ignores_incarnations_has_an_incarnation_to_ignore_only_where_a_store_is_refused() {
    // The share, as the high-rate variants use (D-055, D-061): this runs the correct
    // node *and* the variant on every seed it takes, so the full tier would cost twice
    // the correct sweep beside it, and what it asserts is an absence of a mechanism
    // that is absent by construction — a store incarnation that never changes — rather
    // than a rate that more seeds would sharpen.
    let seeds = high_rate_share();
    // A reset the placeholders explain: a leader's `RaftProgressReset` of a follower that
    // made a placeholder of the range before it (SHARD.md §5, Q22). The placeholder
    // answered with store incarnation 0, since it has no store, and the replica its node
    // then made — at its apply of the split, or at its placeholder's install — answers
    // with the fresh incarnation its creation drew (Q26), a change the leader forgets the
    // follower's progress at, as D-042 says it must (D-109). That change is one
    // per placeholder and per leader, so the placeholder explains **the first** reset of
    // the follower by each leader of the range after it (#173's review, N1). It explains two
    // more where an answer that it gave arrives behind the replica's first: the leader goes
    // back to 0 and then to the replica's number again (D-254; seed 901, the one of the first
    // thousand). `Resets` reads the answers themselves, and explains nothing else.
    let outcomes: Vec<(u64, Resets, usize, usize, usize)> = sweep(seeds, |seed| {
        let correct = correct(seed);
        let buggy = buggy(seed, Variant::IgnoreIncarnation);
        let resets = |report: &raft::Report| {
            report.count(|e| matches!(e, ananke_env::TraceEvent::RaftProgressReset { .. }))
        };
        (
            seed,
            Resets::of(&correct.records),
            resets(&buggy),
            correct.refused.len(),
            correct.snapshot_actions(),
        )
    });
    let correct_resets: usize = outcomes.iter().map(|(_, c, _, _, _)| c.unexplained).sum();
    let buggy_resets: usize = outcomes.iter().map(|(_, _, b, _, _)| b).sum();
    let refusals: usize = outcomes.iter().map(|(_, _, _, r, _)| r).sum();
    let actions: usize = outcomes.iter().map(|(_, _, _, _, a)| a).sum();
    let by_placeholders: usize = outcomes.iter().map(|(_, c, _, _, _)| c.explained).sum();
    let late_answers: Vec<(u64, usize)> = outcomes
        .iter()
        .filter(|(_, c, _, _, _)| c.late > 0)
        .map(|(seed, c, _, _, _)| (*seed, c.late))
        .collect();
    let refused_seeds: Vec<(u64, usize)> = outcomes
        .iter()
        .filter(|(_, _, _, r, _)| *r > 0)
        .map(|(seed, c, _, _, _)| (*seed, c.unexplained))
        .collect();
    let reset_without_a_refusal: Vec<(u64, usize)> = outcomes
        .iter()
        .filter(|(_, c, _, r, _)| c.unexplained > 0 && *r == 0)
        .map(|(seed, c, _, _, _)| (*seed, c.unexplained))
        .collect();
    println!(
        "node: IgnoreIncarnation over {seeds} seeds — the correct node reset a follower's \
         progress {correct_resets} times past the {by_placeholders} its placeholders explain \
         (seeds and resets where a placeholder's answer arrived behind its replica's: \
         {late_answers:?}), and the variant {buggy_resets}, over {refusals} store refusals \
         (seeds and the correct \
         node's resets on them: {refused_seeds:?}) and {actions} snapshot actions. A leader \
         resets on a *change* of store incarnation: a re-seed rebuilds a store with a fresh \
         one (D-077), a live install keeps it (D-042), and a replica made where its node \
         kept a placeholder answers with a fresh one where the placeholder answered with \
         none (PROPOSED D-109). So the leader has something to forget past a placeholder \
         only where a store was refused"
    );
    // Non-vacuity: the install path is reached on these seeds, so this is an absence of
    // incarnation changes and not an absence of runs.
    assert!(
        actions > 0,
        "no core asked for a snapshot action over {seeds} seeds, so this says nothing"
    );
    // The absence, with its reason: past a placeholder, an incarnation changes only where
    // a store was refused and re-seeded, so a reset on a seed with no refusal that no
    // placeholder explains is a change nothing explains. A reset on a seed that did refuse
    // a store is D-077's re-seed doing what it says, and it is in the print above, not in
    // this assertion. (On the gate's twenty, seeds 5 and 10 each reset a follower whose
    // placeholder had answered first, the first such resets the placeholders brought.)
    assert!(
        reset_without_a_refusal.is_empty(),
        "the correct node reset a follower's progress on seeds where no store was refused, \
         past what its placeholders explain (seed, resets: {reset_without_a_refusal:?}), so \
         a store incarnation changed on this node without a re-seed: re-audit this test"
    );
    // The injection, on every seed: the variant's leader forgets nothing, refusal or no.
    assert_eq!(
        buggy_resets, 0,
        "the leader that ignores incarnations reset a follower's progress, which is the fix \
         the variant turns off"
    );
}

/// The pair `{IgnoreIncarnation, SharedSnapshotDir}` on the node, and what became of
/// **seed 680**, which D-045 pinned it on (RAFT.md:658-661; sim/tests/raft.rs:405).
///
/// SHARD.md's Stage B says the node's schedule move retires the pin, that seed 680's
/// test asserts the wedge where the moved schedule still reaches it or, with the reason,
/// the situation's absence, and that the first thousand seeds are searched again for a
/// seed the pair is caught on.
///
/// **Seed 680's own pin did not move, and the evidence is not an argument.** D-086's
/// slice changed nothing about `Cluster::OneGroup`: seed 42's moirae JSONL was
/// 12 898 025 bytes hashing to
/// `445f970010f9d493d489d7627543b77cccba863cb5675af4602686f5de182217` on its branch,
/// the hash D-082 recorded for `origin/main` and for its own branch. Since D-097's
/// events commit (cd3de12) it is 13 241 905 bytes hashing to
/// `c5b8d814dc0956af28bef72f8f9e0bbc959053a2173d7d1d96e3423a6c6540e8`: the client's
/// `ClientSend` and `ClientMismatch` records added, the one group's draws unchanged
/// (D-097, D-104). No test asserted either until D-105, which pins that trace by its
/// body's FNV-1a hash, `SEED_42_BODY_HASH` in `sim/tests/raft.rs` (#97). So
/// `seed_680_which_pinned_the_combined_variant_before_d056_no_longer_wedges` runs the
/// run it was pinned on and keeps saying exactly what it says, and D-086's slice did
/// not touch it.
///
/// **On the node the pair is the stream half alone wherever no store is refused**,
/// because the incarnation half has nothing to ignore without a re-seed, and a re-seed
/// here is a crash's doing on a disk that does not rot — about one seed in ten thousand
/// (see the test above). So the search SHARD.md asks for cannot be run against the node
/// at any tier that would settle it: a seed the pair is "caught on" here would be a
/// seed `SharedSnapshotDir` alone is caught on, which is not a wedge that needs both
/// bugs and so is not what D-045 pinned. That goes to the owner as the entry records,
/// and this test pins what the node *does* do, so that a seed where the incarnation
/// half does something is seen: the equality below fails on it and says to pin it.
///
/// **Since the placeholders the incarnation half has something else to ignore**
/// (D-111, of D-109's placeholders): a placeholder answers with store incarnation 0, and
/// the replica its node makes next answers with a fresh one, which the correct leader
/// resets the follower's progress at and `IgnoreIncarnation` does not. The equality became
/// two claims: the pair's run is the stream half's record for record up to the stream
/// half's first reset, and the two are caught differently only where a store was refused
/// or a placeholder's reset happened. Seed 57, where the pair is caught and neither half
/// alone is, is pinned: the stream half's own wedge on a schedule the skipped reset moved,
/// not a wedge needing both bugs.
// PROPOSED(D-086): the pair on the node is the stream half alone until Q15's re-seed.
// D-111: and wherever no placeholder's reset happens.
// PROPOSED(D-086): on the merge with `main`, the re-seed is in the tree and rare here.
// PROPOSED(D-091): a catch is attributed to the variant's own violation.
#[derive(Debug)]
struct Outcome {
    /// The seed.
    seed: u64,
    /// What the checks said of the pair, of `SharedSnapshotDir` alone and of
    /// `IgnoreIncarnation` alone.
    verdicts: [VariantOutcome; 3],
    /// The pair was caught by the liveness check on it.
    pair: bool,
    /// `SharedSnapshotDir` alone was.
    stream: bool,
    /// `IgnoreIncarnation` alone was.
    incarnation: bool,
    /// Violations by any other check, under any of the three: the node failing, not a
    /// variant being caught.
    otherwise: Vec<String>,
    /// Runs of the three on which the read bound fired downstream of the wedge and
    /// `check()` reported it first: the wedge's second reporter, not the node's failure.
    read_bound_on_wedge: usize,
    /// Runs on which the read bound fired with no wedge and the correct node passes
    /// the seed: the variant's load on a bound that counts retries (issue #125).
    load: usize,
    /// Resets under `SharedSnapshotDir` alone that a placeholder explains
    /// ([`Resets`]): what the incarnation half ignores on this node
    /// where no store is refused (D-109; D-111).
    placeholder_resets: usize,
    /// Whether the pair's run is the stream half's record for record up to the stream
    /// half's first reset, and wholly where it has none (D-111).
    same_up_to_the_reset: bool,
    /// Store refusals on the two compared runs, the pair's and the stream half's: where
    /// the incarnation half has a re-seed to ignore (#179's review, N2).
    refused_compared: usize,
}

/// Where `stream`'s first `RaftProgressReset` stands, if it has one.
fn first_reset(records: &[TraceRecord]) -> Option<usize> {
    records
        .iter()
        .position(|record| matches!(record.event, TraceEvent::RaftProgressReset { .. }))
}

/// Whether the pair's run is the stream half's record for record up to the stream half's
/// first `RaftProgressReset`, and the whole of it where there is none (D-111).
/// `IgnoreIncarnation` acts only where a follower's store incarnation changes, and the
/// stream half's leader traces its reset exactly there; before that point the two runs
/// draw the same schedule from the same seed.
fn the_pair_is_the_stream_half_up_to_its_first_reset(
    pair: &[TraceRecord],
    stream: &[TraceRecord],
) -> bool {
    match first_reset(stream) {
        Some(at) => pair.len() >= at && pair[..at] == stream[..at],
        None => pair == stream,
    }
}

#[test]
fn the_pair_on_the_node_is_the_stream_half_alone_where_no_store_is_refused_and_no_placeholder_reset()
 {
    // The share (D-055, D-061): this runs three variants on every seed it takes, and
    // what it asserts is the *equality* of two of them — a structural claim about one
    // half being a no-op, which a share settles as well as a tier and at a tenth of
    // the cost.
    //
    // **Caught, not failed** (PROPOSED D-091). Both halves are caught by the liveness
    // check and by nothing else — `IgnoreIncarnation`'s wedge stalls a commit where
    // the bound is asked, and `SharedSnapshotDir`'s stream never completes so neither
    // designated follower counts (RAFT.md §5, which says of the second in so many
    // words that "only the liveness check's catches count"). So a seed is counted for
    // a variant only where the liveness check reported it. A violation by any other
    // check is the node failing under a variant that injects nothing of that check's
    // subject, and it is asserted separately, in its own words: the timer bound
    // PROPOSED D-089's aim reached was reported here as `IgnoreIncarnation` being
    // caught alone on seeds 272 and 516, which it cannot be while a store's
    // incarnation never changes — the test said so and was read as a catch anyway.
    let seeds = high_rate_share();
    let both = Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]);
    // The catch is the wedge, read from the liveness fold itself (`wedged`): under
    // these variants a wedged range's clients retry their reads into the read bound,
    // and `check()` reports that before it reaches liveness. A read-bound trip on a
    // wedged seed is the wedge's second reporter and is counted as such; any other
    // violation, or a read-bound trip on a seed that did not wedge, is the node's own.
    // PROPOSED(D-086): a wedge is read from the fold.
    /// One run's reading: the wedge (the catch), the read bound firing downstream of
    /// it, the variant's load on the bound with no wedge, or something else.
    enum Read {
        Green,
        Wedge { by_the_bound: bool },
        Load,
        Other(String),
    }
    // An undecided run reads green here, and fails the test below.
    let by_liveness = |report: &raft::Report, verdict: &VariantOutcome| -> Read {
        match verdict.violation() {
            None => Read::Green,
            Some(violation) if mechanism(violation) == "liveness" => Read::Wedge {
                by_the_bound: false,
            },
            Some(violation) if read_bound_reports_a_wedge(report, violation) => {
                Read::Wedge { by_the_bound: true }
            }
            Some(violation) if read_bound_is_the_variants_load(report, violation) => Read::Load,
            Some(violation) => Read::Other(format!(
                "{violation} [uniform: {}, the liveness fold: {:?}]",
                report.uniform(),
                report.liveness().err()
            )),
        }
    };
    let split = |read: Read| -> (bool, bool, bool, Option<String>) {
        match read {
            Read::Green => (false, false, false, None),
            Read::Wedge { by_the_bound } => (true, by_the_bound, false, None),
            Read::Load => (false, false, true, None),
            Read::Other(violation) => (false, false, false, Some(violation)),
        }
    };
    let outcomes: Vec<Outcome> = sweep(seeds, |seed| {
        // Each run is checked before the next one starts, since a panic in a check leaves the
        // last run's trace (D-198).
        let under_both = buggy(seed, both);
        let of_both = VariantOutcome::reported(checked(&under_both));
        let (pair, a_bound, a_load, a) = split(by_liveness(&under_both, &of_both));
        let under_stream = buggy(seed, Variant::SharedSnapshotDir);
        let of_stream = VariantOutcome::reported(checked(&under_stream));
        let (stream, b_bound, b_load, b) = split(by_liveness(&under_stream, &of_stream));
        let under_incarnation = buggy(seed, Variant::IgnoreIncarnation);
        let of_incarnation = VariantOutcome::reported(checked(&under_incarnation));
        let (incarnation, c_bound, c_load, c) =
            split(by_liveness(&under_incarnation, &of_incarnation));
        Outcome {
            seed,
            verdicts: [of_both, of_stream, of_incarnation],
            pair,
            stream,
            incarnation,
            otherwise: [a, b, c].into_iter().flatten().collect(),
            read_bound_on_wedge: usize::from(a_bound) + usize::from(b_bound) + usize::from(c_bound),
            load: usize::from(a_load) + usize::from(b_load) + usize::from(c_load),
            placeholder_resets: Resets::of(&under_stream.records).explained,
            same_up_to_the_reset: the_pair_is_the_stream_half_up_to_its_first_reset(
                &under_both.records,
                &under_stream.records,
            ),
            refused_compared: under_both.refused.len() + under_stream.refused.len(),
        }
    });
    let otherwise: Vec<String> = outcomes
        .iter()
        .flat_map(|o| o.otherwise.iter().cloned())
        .collect();
    // **Per seed, not per count.** Counts were what this compared until PROPOSED
    // D-086's review, and a count equality cannot see the pin disappear: a genuine
    // D-045 wedge on one seed and a stream-only catch on another leave `pair` and
    // `stream` equal, and the wedge — the whole reason the pair exists — goes
    // unreported. The sets are compared, and the seeds where the pair is caught and
    // neither half alone is are asserted empty, which is the wedge itself.
    let seeds_where = |f: fn(&Outcome) -> bool| -> BTreeSet<u64> {
        outcomes.iter().filter(|o| f(o)).map(|o| o.seed).collect()
    };
    let pair = seeds_where(|o| o.pair);
    let stream = seeds_where(|o| o.stream);
    let incarnation = seeds_where(|o| o.incarnation);
    let only_the_pair = seeds_where(|o| o.pair && !o.stream && !o.incarnation);
    let refused = seeds_where(|o| o.refused_compared > 0);
    let read_bound_on_wedge: usize = outcomes.iter().map(|o| o.read_bound_on_wedge).sum();
    let load = seeds_where(|o| o.load > 0);
    let past_a_placeholder = seeds_where(|o| o.placeholder_resets > 0);
    println!(
        "node: the pair caught on {}/{seeds} seeds {pair:?}, `SharedSnapshotDir` alone on {} \
         {stream:?}, `IgnoreIncarnation` alone on {} {incarnation:?}, and on {} seeds \
         {only_the_pair:?} the pair is caught where neither half alone is — which is the \
         wedge D-045 pinned; the wedge is read from the liveness fold, and on \
         {read_bound_on_wedge} runs the read bound fired downstream of it first; on {} seeds \
         {load:?} the read bound fired under a variant with no wedge, where the correct node \
         passes — the variant's load on a bound that counts retries, not a catch and not \
         the node's failure; a store was refused on {} seeds {refused:?}, the only ones the \
         incarnation half had a re-seed to ignore on; and on {} seeds {past_a_placeholder:?} \
         the stream half's leader reset a follower's progress past its placeholder, which the \
         incarnation half ignores (PROPOSED D-111)",
        pair.len(),
        stream.len(),
        incarnation.len(),
        only_the_pair.len(),
        load.len(),
        refused.len(),
        past_a_placeholder.len()
    );
    assert_decided(outcomes.iter().flat_map(|o| &o.verdicts));
    // What the incarnation half has to ignore on this node (D-111). Before the
    // placeholders a store's incarnation changed only at a re-seed, so the pair was the
    // stream half seed for seed. A placeholder answers with store incarnation 0, and the
    // replica its node then makes answers with the fresh one its creation drew (Q26): a
    // change the correct leader forgets the follower's progress at (D-042), and
    // `IgnoreIncarnation` does not. Two claims stand where the equality did, each seed
    // for seed:
    //
    // - **The records.** `IgnoreIncarnation` acts only at an incarnation change, which
    //   is where the stream half's leader traces its reset, so the pair's run is the
    //   stream half's record for record up to the stream half's first reset, and the
    //   whole of it where there is none. From there the schedules part, so nothing is
    //   claimed past that record (#179's review, N1).
    // - **The catches.** The two runs are caught differently only on a seed where the
    //   stream half's leader reset a follower's progress past its placeholder, or a store
    //   was refused on one of the two (#179's review, N2).
    //
    // Measured on this tree, release, over the premerge's share of a hundred: the pair is
    // caught on 32 seeds and the stream half on 33, and they differ on three, each past a
    // placeholder's reset, with no store refused: 57, the pair alone, and 40 and 76, the
    // stream half alone. Over the nightly's thousand, 19 and 19. The split is even, which
    // is a schedule moved by the reset the pair skips and not a wedge needing both bugs:
    // seed 57's pin traces it
    // (`seed_57_the_pair_is_the_stream_halfs_wedge_on_a_schedule_its_skipped_reset_moved`).
    let not_the_same = seeds_where(|o| !o.same_up_to_the_reset);
    assert!(
        not_the_same.is_empty(),
        "on seeds {not_the_same:?} the pair's run is not `SharedSnapshotDir` alone's record \
         for record up to the stream half's first progress reset: `IgnoreIncarnation` acted \
         somewhere other than an incarnation change"
    );
    let unexplained: BTreeSet<u64> = pair
        .symmetric_difference(&stream)
        .copied()
        .filter(|seed| {
            outcomes
                .iter()
                .find(|o| o.seed == *seed)
                .is_some_and(|o| o.refused_compared == 0 && o.placeholder_resets == 0)
        })
        .collect();
    assert!(
        unexplained.is_empty(),
        "the pair and `SharedSnapshotDir` alone are caught differently on seeds \
         {unexplained:?}, where no store was refused on either run and no leader reset a \
         follower's progress past its placeholder: `IgnoreIncarnation` had nothing to ignore \
         there, so something else is moving the pair. Search them for a wedge that needs \
         both bugs and pin it, as D-045 pinned 680"
    );
    // `IgnoreIncarnation` alone is caught on 0 of 10 000 on one group too
    // (RAFT.md:697, SHARD.md:1579), so this is **not** the guard that sees Q15's
    // re-seed land — the two assertions above are. It is kept because a catch here
    // would mean something new either way.
    assert!(
        incarnation.is_empty(),
        "`IgnoreIncarnation` alone is caught on the node by the liveness check on seeds \
         {incarnation:?}, which it cannot be while a store's incarnation never changes: \
         re-audit this test"
    );
    // And what none of the three is about: a run that failed some other check. That
    // is the node failing, not a variant being caught, and it is reported as itself.
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    assert!(
        otherwise.is_empty(),
        "a run under one of these variants failed a check none of them breaks, so the node \
         itself failed and no variant was caught: read these as the correct node's and fix \
         them there. {otherwise:?}"
    );
}

/// What the pre-vote check reads of a placeholder's install that straddles an
/// isolation's start (D-112), asserted on `report`'s trace: the replica of
/// `range` on `server` was created by an install traced before the isolation from `from`
/// to `until` (with the install's own `RaftSnapshot`, the skip's event, before it too),
/// its core first stated its term inside the window (`RaftRecovered`, then `RaftTerm`
/// as a follower with no receipt), that term is `stream`, the term of the stream the
/// install completed, every term record of the replica inside the window keeps it, and
/// the check holds the isolation green.
///
/// No pin calls it since PROPOSED D-127 moved seeds 1817 and 248 off the straddle; it is
/// kept, unchanged, for the pins' upgrade the day a schedule reaches the straddle again, as
/// their absences ask.
// PROPOSED(D-127): kept for the straddle pins' upgrade.
#[allow(dead_code)]
fn assert_an_installs_restatement_straddles(
    report: &raft::Report,
    server: u64,
    range: u64,
    from: ananke_env::Instant,
    until: ananke_env::Instant,
    stream: u64,
) {
    let seed = report.seed;
    assert!(
        report.isolations.contains(&(server, from, until)),
        "seed {seed}: server {server} is no longer isolated from {from:?} to {until:?}: the \
         schedule moved, so re-audit the pin"
    );
    let on = |record: &TraceRecord| record.node.is_some_and(|n| u64::from(n.get()) == server);
    let created = report
        .records
        .iter()
        .find(|record| {
            on(record)
                && matches!(&record.event, TraceEvent::RangeCreated { range: r, cause: ananke_env::RangeCause::Snapshot, .. } if *r == range)
        })
        .unwrap_or_else(|| panic!("seed {seed}: server {server} was not created range {range} by an install"));
    let installed = report.records.iter().any(|record| {
        record.at < from
            && matches!(record.event, TraceEvent::RaftSnapshot { server: s, range: r, taken: false, .. } if (s, r) == (server, range))
    });
    assert!(
        created.at < from && installed,
        "seed {seed}: server {server}'s install of range {range} was not traced before the \
         isolation began at {from:?} (created at {:?})",
        created.at
    );
    let terms: Vec<(&TraceRecord, u64)> = report
        .records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RaftTerm {
                server: s,
                range: r,
                term,
                ..
            } if (*s, *r) == (server, range) => Some((record, *term)),
            _ => None,
        })
        .collect();
    let (first, restated) = terms
        .first()
        .copied()
        .unwrap_or_else(|| panic!("seed {seed}: server {server} traced no term of range {range}"));
    assert!(
        from < first.at
            && first.at < until
            && matches!(
                &first.event,
                TraceEvent::RaftTerm {
                    role: "follower",
                    received: None,
                    ..
                }
            ),
        "seed {seed}: server {server}'s first term record of range {range} is not a restatement \
         inside the isolation: {first:?}"
    );
    assert!(
        report.records.iter().any(|record| record.at <= first.at
            && matches!(record.event, TraceEvent::RaftRecovered { server: s, range: r, term, .. } if (s, r, term) == (server, range, restated))),
        "seed {seed}: server {server}'s restatement of range {range} has no `RaftRecovered` \
         of its term {restated}"
    );
    assert_eq!(
        report
            .install_stream_terms()
            .get(&(server, range, created.at)),
        Some(&stream),
        "seed {seed}: the term of the stream server {server}'s install of range {range} completed"
    );
    assert_eq!(
        restated, stream,
        "seed {seed}: the restatement's term is not the stream's"
    );
    for (record, term) in &terms {
        if from <= record.at && record.at <= until {
            assert_eq!(
                *term, stream,
                "seed {seed}: server {server} moved range {range}'s term inside the isolation: \
                 {record:?}"
            );
        }
    }
    assert_eq!(
        report.isolation_keeps_its_term_by_cause(server, from, until),
        Ok(()),
        "seed {seed}: the pre-vote check flags server {server}'s isolation from {from:?} to \
         {until:?}"
    );
}

/// Every (server, range) whose install, created and traced before an isolation of `server`
/// began, is first restated inside it: the straddle D-112 reads by the
/// restatement's term, as (server, range, the stream's term, the snapshot's floor term).
// PROPOSED(D-127): the straddle's absence on seeds 1817 and 248.
fn installs_straddling_an_isolation(report: &raft::Report) -> Vec<(u64, u64, u64, u64)> {
    let mut found = Vec::new();
    for &(server, from, until) in &report.isolations {
        let on = |record: &TraceRecord| record.node.is_some_and(|n| u64::from(n.get()) == server);
        for record in &report.records {
            let TraceEvent::RangeCreated {
                range,
                cause: ananke_env::RangeCause::Snapshot,
                floor_term,
                ..
            } = &record.event
            else {
                continue;
            };
            if record.at >= from || !on(record) {
                continue;
            }
            let installed = report.records.iter().any(|r| {
                r.at < from
                    && matches!(r.event, TraceEvent::RaftSnapshot { server: s, range: g, taken: false, .. }
                        if (s, g) == (server, *range))
            });
            let first = report.records.iter().find_map(|r| match &r.event {
                TraceEvent::RaftTerm {
                    server: s,
                    range: g,
                    term,
                    role,
                    received,
                } if (*s, *g) == (server, *range) => Some((r.at, *term, *role, received.is_none())),
                _ => None,
            });
            if let Some((at, term, "follower", true)) = first
                && installed
                && from < at
                && at < until
            {
                found.push((server, *range, term, *floor_term));
            }
        }
    }
    found.sort_unstable();
    found.dedup();
    found
}

/// **Seed 1817 of the correct node: a placeholder's install straddles an isolation's
/// start, and pre-vote's property holds** (D-112). The nightly on 0e07274 (run
/// 40220930109) failed the correct node's sweep and `RefusedReadLeft`'s test on it with
/// "pre-vote: server 3 raised its term from 0 to 2 while isolated from Instant(15.76s) to
/// Instant(16.628s)". Range 2 splits into 70 while node 3 is down; node 3 restarts and
/// makes a placeholder of 70 (15.277 s), node 1 streams it 70's snapshot, and the install
/// is created and switched at 15.730 s (`RangeCreated { cause: snapshot }`, the
/// replica's term 2 durable) and traces its `RaftSnapshot` at 15.745 s. Node 3 is cut off
/// at 15.760 s; its replica's core first states term 2 at 15.768 s, pre-votes at term 2
/// and is a follower at term 2 after the heal at 16.628 s. The fold read the term the
/// window began with as 0: an install's creation was no term source and the
/// restatement came after the window's start. It now reads the restatement's term,
/// which is the term 2 of the stream the install completed.
// D-112
///
/// **PROPOSED D-127 moved the seed off the shape**, its answers to the chunks a node holds
/// moving every node schedule: node 3 is created no replica of range 70 by an install now, and
/// no install's restatement on the run straddles an isolation's start, nor on any of the
/// correct node's first two thousand seeds on D-127's tree. The pin is the absence with its
/// reason, and the day the straddle is back this says so.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_1817_a_placeholders_install_straddles_an_isolation_and_keeps_its_term() {
    let report = correct(1817);
    checked(&report).expect("the correct node passes seed 1817");
    let straddles = installs_straddling_an_isolation(&report);
    assert!(
        straddles.is_empty(),
        "seed 1817: an install's restatement straddles an isolation's start again, {straddles:?} \
         as (server, range, stream term, floor term): upgrade the pin back to its mechanism \
         (PROPOSED D-112)"
    );
}

/// **Seed 248 under `ApplyIgnoresSpan`: the same straddle, at a stream term above the
/// snapshot's** (D-112). The nightly failed `ApplyIgnoresSpan`'s test on it with
/// "pre-vote: server 3 raised its term from 0 to 5 while isolated from Instant(15.674s)
/// to Instant(16.602s)", counted as a catch by something other than check 9. Node 3's
/// install of range 38 is created at 15.608 s and its `RaftSnapshot` traced at 15.652 s,
/// it is cut off at 15.674 s, and its core first states term 5 at 15.687 s: the term of
/// the stream, where the snapshot's own last term, the creation's `floor_term`, is 2. So
/// the creation's floor term cannot stand for the replica's term; the stream's does.
/// The variant has nothing to do with it, and no check but check 9 may catch it here.
// D-112
///
/// **PROPOSED D-127 moved the seed off the shape**, its answers to the chunks a node holds
/// moving every node schedule: under the variant no install's restatement at a stream term
/// above its floor straddles an isolation's start on this seed, nor on any of seeds 0 to 1499.
/// The pin is the absence with its reason; the pre-vote check still flags nothing here.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_248_an_installs_stream_term_above_its_floor_straddles_an_isolation() {
    let report = raft::run_on_the_node(
        248,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::of(&[RangeVariant::ApplyIgnoresSpan]),
    );
    let outcome = VariantOutcome::reported(report.check());
    assert_decided([&outcome]);
    if let Some(violation) = outcome.violation() {
        assert!(
            !violation.contains("pre-vote"),
            "seed 248: the pre-vote check flags the run under ApplyIgnoresSpan: {violation}"
        );
    }
    let above: Vec<(u64, u64, u64, u64)> = installs_straddling_an_isolation(&report)
        .into_iter()
        .filter(|&(_, _, term, floor)| term > floor)
        .collect();
    assert!(
        above.is_empty(),
        "seed 248: an install's restatement at a stream term above its floor straddles an \
         isolation's start again, {above:?}: upgrade the pin back to its mechanism (PROPOSED \
         D-112)"
    );
}

/// **Seed 57: the pair is the stream half's wedge, on a schedule its skipped reset moved**
/// (D-111; #179's review, B1). Not D-045's wedge: the ignoring leader's stale
/// progress is not what stalls. Step by step, as asserted:
///
/// 1. Range 5's split at index 37 makes right half 14 (`[k7, k8)`), led by node 3. Node 2
///    makes a placeholder of 14 before its apply of the split creates 14 (8.826 s, then
///    8.932 s), and the placeholder answers 14's leader with store incarnation 0.
/// 2. Under `SharedSnapshotDir` alone node 3 resets node 2's progress of 14 at the change
///    to the fresh incarnation (8.952 s), as D-042 says it must: that run's one reset.
///    Under the pair `IgnoreIncarnation` skips it, tracing nothing (it returns before the
///    trace), and the two runs are the same record for record up to that reset.
/// 3. Without the reset node 3 keeps node 2's next index at 1, below 14's floor at 37,
///    so it designates node 2 for a snapshot it does not need and, under
///    `SharedSnapshotDir`, takes 14 again and again (eleven times to 9.585 s) where the
///    stream half takes it no more. The schedule moves from there.
/// 4. On the moved schedule range 5, the split's left half (`[k6, k7)`), completes no write
///    to `k6` after the last heal (13.453 s). Its leader takes a checkpoint again and again
///    (48 takes after the heal) and opens no stream: `SharedSnapshotDir`'s own retake loop,
///    which the stream half also runs on this seed (12 takes after the heal) and gets out
///    of. `IgnoreIncarnation` acts on no range but 14.
///
/// The correct node makes **no** `RaftProgressReset` on this seed. Its schedule is not the
/// variants' (`SharedSnapshotDir` changes what every take writes), and on it node 2's
/// placeholder of 14 is sent no `AppendEntries` before the split's apply creates 14, so
/// it answers none with store incarnation 0 and its leader sees no change to reset at.
/// D-042's situation is reached here under `SharedSnapshotDir`'s schedule alone, and the
/// pin asserts that too.
/// `IgnoreIncarnation` alone passes, and no store is refused on any run. The day a
/// schedule moves the seed off any step, this says which, and the pin is re-audited.
///
/// **PROPOSED D-127 moved the seed off the shape**: with the node answering the chunks it
/// holds, every node schedule moved, and on seed 57 the stream half reaches no reset past a
/// placeholder's answer that the pair then wedges on. The pin is the absence with its reason
/// now: the stream half passes with no store refused, and it is not the case both that it
/// resets a progress past a placeholder's answer and that the pair fails. Among seeds 0 to 399,
/// and the seeds a search beyond them reached, eleven pass under `SharedSnapshotDir` alone,
/// reset a progress and fail under the pair (6, 71, 173, 341, 366, 504, 508, 541, 640, 645 and
/// 761). The seven whose pair fails on one key's liveness were run through the shape step by
/// step and each fails a step, the stream half taking the right half again after its reset on
/// most; the other four fail the pair on something else first. The day a seed's schedule
/// reaches the shape again, this or the pair's sweep says so, and the pin is upgraded back.
// D-111: the pair on the node, past a placeholder's skipped reset.
// PROPOSED(D-127): the schedule moved off the shape; the absence, with its reason.
#[test]
fn seed_57_the_pair_is_the_stream_halfs_wedge_on_a_schedule_its_skipped_reset_moved() {
    let seed = 57u64;
    let pair = buggy(
        seed,
        Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]),
    );
    let stream = buggy(seed, Variant::SharedSnapshotDir);
    checked(&stream).unwrap_or_else(|violation| {
        panic!("seed {seed}: SharedSnapshotDir alone no longer passes: {violation}")
    });
    for report in [&pair, &stream] {
        assert!(
            report.refused.is_empty(),
            "seed {seed}: a store was refused, which is the incarnation half's other path"
        );
    }
    let past_placeholders = Resets::of(&stream.records).explained;
    let pair_outcome = VariantOutcome::reported(checked(&pair));
    assert_decided([&pair_outcome]);
    println!(
        "seed {seed}: the stream half resets {past_placeholders} progresses past a \
         placeholder's answer, and the pair {}",
        pair_outcome
            .violation()
            .map_or("passes".to_owned(), |why| format!("fails: {why}"))
    );
    assert!(
        past_placeholders == 0 || pair_outcome == VariantOutcome::Passed,
        "seed {seed}: the stream half resets a progress past a placeholder's answer and the \
         pair fails, the shape this pin was for: upgrade it back to asserting its mechanism \
         step by step (PROPOSED D-111)"
    );
}

/// A Phase 2 variant this node has no path for, run on the node anyway.
///
/// m1 of the review of PROPOSED D-082: until then the blocked variants were named in
/// prose and by nothing executable, so `cargo test --list` and the nightly's shard
/// table carried none of the debt. Each of these runs its variant over the share and
/// asserts that the correct-system checks still pass — the variant injects nothing,
/// because the path it breaks is not reached here. It is an absence with a reason, and
/// its upgrade trigger is the day the path is reached at a rate a tier supports: the
/// variant starts being caught, this test fails, and it asks to be turned into the
/// assertion §10 wants.
///
/// **Four of the six that used to be here have made that crossing and are gone.**
/// PROPOSED D-086 reaches the stream path and re-asserts `SnapshotWithoutCurrentLast`,
/// `SharedSnapshotDir`, `IgnoreIncarnation` and D-045's pair as tests of their own,
/// above — each with the rate it was measured at. What is left waits on a **rate**,
/// not on a slice: Q15's whole-node refusal and re-seed are in the tree (D-077), and
/// on this cluster a refusal is a crash's doing on a disk that does not rot
/// (`Cluster::bitrot`), about one seed in ten thousand. `AdoptionAsBuilt` waits on the
/// refused directory being reached at a rate that supports its catch, and on a
/// translation of its rules onto the node's install and re-seed — the node reads that
/// variant nowhere today; `RefusalNotDurable` is read by the node (`quiesce_on_loss`)
/// and waits on the refusal's rate alone, or on the rot, which is the owner's.
///
/// The second half of what this asserted is gone with them, and deliberately. It used
/// to check that the snapshot path was still *unreached*, through `checked`; `checked`
/// now asserts the opposite, because the path is reached on every seed (PROPOSED
/// D-086). So these two run over a node that takes snapshots and streams them, and
/// still catch nothing — which is a stronger statement of the same absence than the
/// one it replaces, not a weaker one.
// PROPOSED(D-082): each blocked variant is named by a test, not by prose.
// PROPOSED(D-086): the four the stream path reaches are re-asserted above, not blocked.
/// **The absence is of the variant's own catch, and of nothing else** (PROPOSED
/// D-091). `checks` names the checks RAFT.md §5 says catch this variant; a violation
/// by one of them is the path arriving and this test asking to be turned into §10's
/// assertion. A violation by any *other* check is the correct node failing under a
/// variant that injects nothing on it — a real failure, and this test's job is to say
/// so in those words rather than to report it as the variant being caught.
///
/// That distinction is not hypothetical. The timer bound PROPOSED D-089's per-range
/// aim reached made this function claim `AdoptionAsBuilt` was caught on seed 440 and
/// `RefusalNotDurable` on seeds 272 and 516, quoting the timer strings as the
/// variants' catches — three false catches of one gap in a run neither variant
/// touched.
// PROPOSED(D-091): a catch is attributed to the variant's own violation.
fn blocked_on_the_node(
    name: &str,
    variants: impl Into<Variants> + Copy + Send + Sync,
    checks: &[&str],
    waits_on: &str,
) {
    let seeds = high_rate_share();
    let outcomes = sweep(seeds, |seed| {
        VariantOutcome::reported(checked(&buggy(seed, variants)))
    });
    let caught = Caught::split(violations(&outcomes), checks);
    println!(
        "node: {name} is not re-asserted here; over {seeds} seeds it was caught {} times by \
         {checks:?}, its own checks, and {} runs failed some other check; it waits on \
         {waits_on}",
        caught.own.len(),
        caught.other.len()
    );
    assert_decided(&outcomes);
    assert!(
        caught.own.is_empty(),
        "{name} is caught on the node by {checks:?}, the checks RAFT.md §5 names for it, so \
         the path it breaks is reachable after all: turn this absence into the assertion §10 \
         asks for. {:?}",
        caught.own
    );
    assert!(
        caught.other.is_empty(),
        "the node failed under {name} by a check {name} does not break, and {name} injects \
         nothing on this node — so this is the **correct node's** failure and not a catch of \
         {name}. Read it as the correct node's and fix it there. {:?}",
        caught.other
    );
}

#[test]
fn a_server_whose_adoption_is_as_built_is_not_re_asserted_on_the_node_yet() {
    // The owner ruled on 2026-09-20 that this is re-asserted on the two rules that
    // remain rather than §10 amended. The two are the live install's single switch and
    // Q15's refused directory; both paths are in the tree now (PROPOSED D-083, D-077),
    // the node reads this variant on neither — the translation is owed with the
    // re-assertion — and the refused directory is reached on about one seed in ten
    // thousand here. The third rule, a damaged staging `CURRENT` refused, has no
    // subject on a node that adopts no staged store.
    // Its catch is `committed entries stay`: a voter restarts on a fresh store and
    // restates a truncation from index 1 below its commit index (RAFT.md §5).
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    blocked_on_the_node(
        "AdoptionAsBuilt",
        Variant::AdoptionAsBuilt,
        &["committed entries stay"],
        "a translation of its rules onto the node's live install (PROPOSED D-083) and \
         re-seed (D-077), and a refusal rate a tier supports",
    );
}

#[test]
fn a_server_whose_refusal_is_not_durable_is_not_re_asserted_on_the_node_yet() {
    // The node *does* read this one (`quiesce_on_loss` in `server::run`), and it has
    // almost nothing to do: the disk does not rot on this cluster (`Cluster::bitrot`,
    // the owner's to turn on), so a store is refused only where a crash leaves an
    // engine a restart cannot open — about one seed in ten thousand — and the
    // whole-node re-seed that follows (D-077) is what a refusal not made durable
    // would launder after the next crash.
    // Its catch is the `match starts` oracle — a leader tracing a second first rise
    // of a follower's match under one incarnation — with `state machine safety` the
    // route D-078 measured out of reach and `a store refused` D-077's fan-out broken,
    // a replica serving again before its re-seed is durable (RAFT.md §5;
    // `whole_node_reseed`). All three are named, so any of them turns this absence
    // into §10's assertion.
    // PROPOSED(D-091): a catch is attributed to the variant's own violation.
    blocked_on_the_node(
        "RefusalNotDurable",
        Variant::RefusalNotDurable,
        &["match starts", "state machine safety", "a store refused"],
        "a refusal rate a tier supports, or the rot (`Cluster::bitrot`), which is the owner's",
    );
}

/// Seeds 272 and 516, which PROPOSED D-089's aim reached and nothing before it did,
/// and which PROPOSED D-091's fourth arm answered for: a replica being fed a snapshot
/// of one range went past the timer bound without campaigning, while the node held
/// its core for the **live** install of that range.
///
/// **Since D-096 the situation is absent on both seeds, and that is what
/// this pins — asserted, with its reason, not a bare green** (CONTRIBUTING.md). The
/// bootstrap put two more replicas on every node — the root and the meta range, six
/// Raft groups where there were four — and with them every node's schedule moved:
/// every incarnation and timeout is a later draw of the node's generator, every
/// frame carries two more ranges' traffic, every install competes with two more
/// groups for the node's tasks. The hold this pinned was rare before the move, two
/// seeds in a thousand, and the probe that re-read the tree after it — the check
/// exactly as it stood on 1d17dcc, `TimerResets::WITHOUT_LIVE_INSTALL`, over a
/// thousand seeds in release — found **no seed at all** on which that check flags a
/// stretch held by a live install, so the fourth arm exempts nothing this tree
/// reaches. The arm stays, keyed to the hold as D-066 said it would have to be, and
/// its mechanism is unchanged: the `raft` task hands the repair over and holds the
/// range (D-066; PROPOSED D-083's `CoreWork::Hold`), and from there to the manifest
/// switch the replica's core takes no input and no tick, so it has no election timer
/// to fire. What has moved is the schedule that reached a hold long enough to cross
/// the bound.
///
/// So the assertion here is the absence, both ways: `check()` is green, the replay
/// under every arm finds nothing, **and the replay without the fourth arm finds
/// nothing either** — the arm is exempting nothing on these seeds. The day the last
/// of those fails, the schedule has reached the hold again and this pin is upgraded
/// back to the shape below, not deleted.
///
/// **The shape it pinned, for that day** (identical on both seeds on 1d17dcc's
/// schedule). The flagged replica's clock was last reset by an `AppendEntries` of its
/// term. Its leader then stopped appending to it and started streaming it a snapshot
/// of that range, re-opening the stream at offset 0 five times across the window
/// (`RaftSnapshotResumed`), and no `InstallSnapshot` chunk of that range was delivered
/// to it inside the window, so D-030's reset arm had nothing to fire on. The install
/// of that range was then decided on it and from there to the switch its core was
/// held. Seed 272: server 2's replica of range 4 under leader 3, the window
/// 21.356963658 s to 21.757937867 s, the install decided at 21.647374004 s and switched,
/// with the restatement on it, at 21.789195738 s — the flag 110.6 ms into the hold and
/// 31.3 ms before the restatement. Seed 516: server 2's replica of range 5 under leader
/// 1, the window 16.920911437 s to 17.321568677 s, the install decided at
/// 17.188140918 s and switched at 17.328088046 s — 133.4 ms into the hold, 6.5 ms
/// before the restatement. The upgraded pin asserts, on the seed the probe finds:
/// `timer_gaps_held_by_a_live_install()` is exactly one stretch, on the (server,
/// range) recorded with `live_installs == 1`; it equals
/// `timer_gaps(TimerResets::WITHOUT_LIVE_INSTALL)`, so the arm exempts the hold and
/// not more; the install's decision and switch bracket the flag; the `RaftSnapshot {
/// taken: false }` and the `RaftRecovered` of that replica land at the switch; and a
/// `RaftSnapshotResumed` toward the replica was decided inside the window.
///
/// **Why none of the check's other three arms covered it.** `TimerResets` has an arm
/// for an install chunk delivered (D-030, seed 164), one for an install's
/// restatement (D-039, seed 385) and one for the adoption of a completed install
/// (PROPOSED D-063, seed 2605). The third was written for a server whose run-loop
/// incarnation ends at the completion and begins again at its restatement. A node
/// does not do that: "an install into a live store keeps its incarnation" (D-042,
/// D-066), the range's replica is replaced in place, and the completion's own
/// restatement lands at the same instant — which is what D-063's `restates` predicate
/// reads as a start's re-trace, so that arm does not fire and would be the wrong one
/// if it did. PROPOSED D-091 is the fourth arm the owner ruled on.
// PROPOSED(D-089): the stream arms aim their victim at a range it lags.
// PROPOSED(D-091): the node's live install holds one range, and the replay does not
// measure a replica whose core is held.
// D-096: the bootstrap's two system ranges moved every node schedule; the
// hold is absent on both seeds and on a thousand, and the pin asserts the absence.
// D-097: the generation on every client request moved every node schedule
// again (SHARD.md §12); the absence holds on both seeds, at 35 and 29 live installs.
// D-098: D-097's descriptor read-back had put an engine read between the
// switch's two records, so `reads_back` matched no node install and the fourth arm
// counted nothing — the absence D-097 read here was the arm's silence. With the arm
// reading again the absence holds on both seeds, at 41 and 23 live installs, and the
// hold the pin waited for was reached on seed 368, pinned below.
#[test]
fn seeds_272_and_516_are_a_live_installs_hold_and_the_fourth_arm_answers_for_them() {
    for seed in [272u64, 516] {
        let report = correct(seed);
        report
            .check()
            .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
        let gaps = report.timer_gaps(raft::TimerResets::ALL);
        assert!(
            gaps.is_empty(),
            "seed {seed}: the timer replay reports {gaps:?} under every arm"
        );
        // The absence, asserted: the check without the fourth arm finds no stretch
        // held by a live install, so the arm exempts nothing on this seed. The day
        // this fails, the schedule has reached the hold again: upgrade the pin to the
        // shape in the comment above, with that seed's figures.
        let rescued = report.timer_gaps_held_by_a_live_install();
        assert!(
            rescued.is_empty(),
            "seed {seed}: the check without the fourth arm finds {} stretches held by a \
             live install: {rescued:?}. The schedule has reached PROPOSED D-091's hold \
             again on this seed, and this pin is upgraded to assert it, not left as an \
             absence",
            rescued.len()
        );
        assert!(
            report
                .timer_gaps(raft::TimerResets::WITHOUT_LIVE_INSTALL)
                .is_empty(),
            "seed {seed}: the check without the fourth arm flags a stretch the arm does \
             not answer for, and the replay under every arm did not: the arm is \
             exempting more than a live install's hold"
        );
        // What the seed still does have, printed: live installs on the node, so the
        // hold this arm is written for is exercised even where no stretch crosses the
        // bound inside one.
        let live_installs = report
            .records
            .iter()
            .filter(|record| {
                matches!(
                    &record.event,
                    ananke_env::TraceEvent::RaftSnapshot { taken: false, .. }
                )
            })
            .count();
        println!(
            "seed {seed}: no stretch held by a live install (PROPOSED D-096 moved the \
             schedule off D-091's hold); {live_installs} live installs on the run"
        );
    }
}

/// **Seed 368 was the hold D-091's pin waited for**, found by D-098's premerge
/// on the correct node under the raft sweep's arms and pinned in the shape the pin
/// above keeps; **D-099 moved every node schedule** — the run nonce drawn at
/// every start and the refill sent from it (SHARD.md §5, §12) — and the schedule moved
/// off the hold: no stretch on seed 368 is held past a bound any more. The pin asserts
/// the absence with that reason, as seeds 272 and 516 do, and keeps the shape for the
/// day the schedule reaches a hold again, which the correct node's sweep now looks for
/// on every seed (`live_install_holds` in its coverage): the pin moves to the first
/// seed it names.
///
/// **The shape it pinned on D-098's schedule.** Server 1 came back behind on every
/// range and was streamed five snapshots at once, the meta range's among them for the
/// first time. Its `snapshot` task installed them one after another, and range 2's
/// core was held from its stream's completion — the `raft` task handing the repair
/// over — through four other ranges' installs to its own switch: a core with no timer
/// to fire, for longer than its bound. Its clock was last reset by an `AppendEntries`
/// of its term at 7.684 s; leader 2 then streamed it, re-opening the stream at offset 0
/// six times, lost its quorum at 7.863 s and stepped down; the install was decided at
/// 7.768 s and switched, with the restatement on it, at 8.168 s; the replay flagged it
/// at 8.079 s, inside the hold. The upgraded pin asserts, on the seed the sweep names:
/// `timer_gaps_held_by_a_live_install()` is exactly one stretch, equal to
/// `timer_gaps(TimerResets::WITHOUT_LIVE_INSTALL)`; the install's decision and switch
/// bracket the flag; and a `RaftSnapshotResumed` toward the replica was decided inside
/// the window.
///
/// **What stays asserted on every schedule**, because it is what had hidden the hold:
/// the arm reads `RaftSnapshotState` and `RaftSnapshot { taken: false }` as one switch
/// only at one instant (`Report::reads_back`), and D-097's descriptor read-back sat
/// between them, so the arm had matched no node install and this seed failed D-098's
/// second premerge. The read-back precedes the state now, and every live install on
/// this seed's run is asserted to trace the two at one instant, so a read added to the
/// switch again fails this pin rather than silencing an exemption over a thousand.
// D-098: the hold reached; the fourth arm's records at one instant.
// D-099: the nonce and the refill moved the schedule off the hold; the
// absence, with its reason, and the one-instant guard over every install.
#[test]
fn seed_368_is_a_live_installs_hold_and_the_fourth_arm_answers_for_it() {
    let seed = 368u64;
    let report = correct(seed);
    report
        .check()
        .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
    let gaps = report.timer_gaps(raft::TimerResets::ALL);
    assert!(
        gaps.is_empty(),
        "seed {seed}: the timer replay reports {gaps:?} under every arm"
    );
    // The absence, asserted: no stretch the arm answers for, and nothing flagged
    // without the arm either. The day the first fails, the schedule has reached a
    // hold again on this seed: upgrade the pin to the shape in the comment above.
    let held = report.timer_gaps_held_by_a_live_install();
    assert!(
        held.is_empty(),
        "seed {seed}: the check without the fourth arm finds {} stretches held by a \
         live install: {held:?}. The schedule has reached the hold again on this seed, \
         and this pin is upgraded to assert it, not left as an absence",
        held.len()
    );
    assert!(
        report
            .timer_gaps(raft::TimerResets::WITHOUT_LIVE_INSTALL)
            .is_empty(),
        "seed {seed}: the check without the fourth arm flags a stretch the arm does \
         not answer for, and the replay under every arm did not"
    );
    let (switches, _, late) = live_installs_are_restated_next(seed, &report);
    assert_eq!(
        late, 0,
        "seed {seed}: every install is restated at the instant of its switch"
    );
    println!(
        "seed {seed}: no stretch held by a live install (PROPOSED D-099 moved the schedule \
         off D-098's hold); {switches} live installs on the run, every one traced at one \
         instant"
    );
}

/// Whether the switch after `before` fills a placeholder: the last that `before` says of `server`'s
/// replica of `range` is that an install made it. A restart or a split's apply says something else.
/// So does the switch of an earlier install, for only the first after the replica's making fills it. The
/// replica recovers right after that switch and says so, but the guard does not rest on this.
// D-109, D-262
fn fills_a_placeholder(before: &[TraceRecord], server: u64, range: u64) -> bool {
    before.iter().rev().find_map(|r| match &r.event {
        TraceEvent::RangeCreated {
            range: g, cause, ..
        } if *g == range && r.node.is_some_and(|n| u64::from(n.get()) == server) => {
            Some(*cause == ananke_env::RangeCause::Snapshot)
        }
        TraceEvent::RaftRecovered {
            server: s,
            range: g,
            ..
        }
        | TraceEvent::RaftSnapshot {
            server: s,
            range: g,
            taken: false,
            ..
        } if (*s, *g) == (server, range) => Some(false),
        _ => None,
    }) == Some(true)
}

/// The guard that the absence pins keep (D-099, D-100): every live install on the run traces the state
/// read back and the snapshot at one instant, which is what D-091's fourth arm reads a switch by, and
/// nothing of the replica stands between them and its restatement but the configuration that comes with
/// it. The end of a stream that the server sends of that range is no word of the replica: the `snapshot`
/// task goes on with its streams at the instant of the switch, and gave one up there on seed 604. The
/// `raft` task restates the replica once it has ended what it is in. If it is idle, that is the
/// same instant. If it is not, the restatement stands at the instant at which that work ended: on seed 394,
/// 1.77 ms after the switch, for a read of another range (D-279). Returned are how many installs there
/// were, the server and the range of each that filled a placeholder, which this does not ask, and how many
/// were restated later than they switched.
fn live_installs_are_restated_next(
    seed: u64,
    report: &raft::Report,
) -> (usize, Vec<(u64, u64)>, usize) {
    let (mut switches, mut late) = (0usize, 0usize);
    let mut filled = Vec::new();
    for (index, record) in report.records.iter().enumerate() {
        let TraceEvent::RaftSnapshot {
            server,
            range,
            taken: false,
            ..
        } = &record.event
        else {
            continue;
        };
        // A restart's restatement re-traces the snapshot too, after a `RaftTruncate`
        // at the same instant; a switch follows its `RaftSnapshotState`.
        let before = &report.records[index - 1];
        if before.at == record.at && matches!(&before.event, TraceEvent::RaftTruncate { .. }) {
            continue;
        }
        // D-109: an install onto a placeholder opens the range's store in between, and says what it
        // read back after that. The node had no replica of the range, so it holds no timer of one.
        if fills_a_placeholder(&report.records[..index], *server, *range) {
            assert!(
                report.records[index + 1..].iter().any(|after| matches!(
                    &after.event,
                    TraceEvent::RaftSnapshotState { server: s, range: g, .. }
                        if (s, g) == (server, range)
                )),
                "seed {seed}: the placeholder of range {range} that server {server} filled at {:?} \
                 never says what it read back",
                record.at
            );
            filled.push((*server, *range));
            continue;
        }
        switches += 1;
        assert!(
            before.at == record.at
                && matches!(
                    &before.event,
                    TraceEvent::RaftSnapshotState { server: s, range: g, .. }
                        if (s, g) == (server, range)
                ),
            "seed {seed}: the switch of range {range} on server {server} at {:?} does not \
             follow its state read back at the same instant ({:?} at {:?}): the fourth \
             arm reads no such switch (D-097's silence)",
            record.at,
            before.event,
            before.at
        );
        // D-279: the first record of the replica after the switch, and before it the last of another range
        // that is neither of the apply task nor of the `snapshot` task: what the `raft` task was in.
        let on = |after: &&TraceRecord| after.node.map(|at| u64::from(at.get())) == Some(*server);
        let mut busy = None;
        let next = report.records[index + 1..].iter().filter(on).find(|after| {
            match (raft::range_of(&after.event), &after.event) {
                (Some(of), TraceEvent::RaftConfig { .. }) if of == *range => false,
                (_, TraceEvent::RaftSnapshotGaveUp { .. }) => false,
                (Some(of), _) if of == *range => true,
                (_, TraceEvent::RaftApply { .. }) | (None, _) => false,
                (Some(_), _) => {
                    busy = Some(after.at);
                    false
                }
            }
        });
        let restated = next.filter(|after| matches!(after.event, TraceEvent::RaftRecovered { .. }));
        let restated = restated.unwrap_or_else(|| {
            panic!(
                "seed {seed}: the switch of range {range} on server {server} at {:?} is not followed by \
                 its restatement before anything else of the replica: {next:?}",
                record.at
            )
        });
        if restated.at != record.at {
            late += 1;
            assert_eq!(
                busy,
                Some(restated.at),
                "seed {seed}: the switch of range {range} on server {server} at {:?} is restated at {:?}, \
                 and no work on another range ended there",
                record.at,
                restated.at
            );
        }
    }
    assert!(
        switches > 0,
        "seed {seed}: no live install switched on the run, so the guard asserts nothing"
    );
    println!(
        "seed {seed}: {switches} live installs, {late} restated later than they switched, and {} that filled \
         a placeholder: {filled:?}",
        filled.len()
    );
    (switches, filled, late)
}

/// **Seed 493 was the hold D-091's pin waited for**, named by the correct node's sweep
/// on D-099's premerge and pinned in the shape D-091's pin keeps: server 2's replica of
/// range 5 held for a live install past its timer bound, the check with the fourth arm
/// passing and the check without it flagging exactly that stretch. **D-100
/// moved the schedule off it**: the split arm and the restarted proposer's second
/// split are drawn among every node schedule's arms, so the seed's installs fall
/// elsewhere. The pin is the absence with its reason now, as seeds 272, 516 and 368
/// are: no stretch the arm answers for, nothing flagged without the arm either, and
/// the guard, every live install on the run traced at one instant. The correct node's
/// sweep counts the holds the arm answers for on every seed and names the first
/// (`live_install_holds_first`), where the pin moves.
// D-100: the schedule moved off D-099's hold; the absence, with its reason.
#[test]
fn seed_493_is_a_live_installs_hold_and_the_fourth_arm_answers_for_it() {
    let seed = 493u64;
    let report = correct(seed);
    report
        .check()
        .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
    let gaps = report.timer_gaps(raft::TimerResets::ALL);
    assert!(
        gaps.is_empty(),
        "seed {seed}: the timer replay reports {gaps:?} under every arm"
    );
    let held = report.timer_gaps_held_by_a_live_install();
    assert!(
        held.is_empty(),
        "seed {seed}: the check without the fourth arm finds {} stretches held by a \
         live install: {held:?}. The schedule has reached the hold again on this seed, \
         and this pin is upgraded to assert it in D-099's shape, not left as an absence",
        held.len()
    );
    assert!(
        report
            .timer_gaps(raft::TimerResets::WITHOUT_LIVE_INSTALL)
            .is_empty(),
        "seed {seed}: the check without the fourth arm flags a stretch the arm does \
         not answer for, and the replay under every arm did not"
    );
    let (switches, _, late) = live_installs_are_restated_next(seed, &report);
    assert_eq!(
        late, 0,
        "seed {seed}: every install is restated at the instant of its switch"
    );
    println!(
        "seed {seed}: no stretch held by a live install (PROPOSED D-100 moved the schedule \
         off D-099's hold); {switches} live installs on the run, every one traced at one \
         instant"
    );
}

/// **Seed 633 was the hold D-091's pin waits on until PROPOSED D-127**: the split moved
/// every node schedule (D-100) and off seed 493's hold, and the correct node's
/// sweep at the thousand named 633. D-127's answers to the chunks a node holds moved every
/// node schedule again and off 633's hold, so the pin is the absence with its reason now, as
/// seeds 272, 516, 368 and 493 are: no stretch the arm answers for, nothing flagged without
/// the arm either, and the guard, every live install on the run traced at one instant.
/// Seeds 89, 323 and 370 hold for a live install on D-127's tree, the lowest of the first
/// thousand (`live_install_holds_first`) is 89, and the mechanism's pin is
/// [`seed_89_is_a_live_installs_hold_and_the_fourth_arm_answers_for_it`].
// PROPOSED(D-127): the schedule moved off 633's hold; the absence, with its reason.
#[test]
fn seed_633_is_a_live_installs_hold_and_the_fourth_arm_answers_for_it() {
    let seed = 633u64;
    let report = correct(seed);
    report
        .check()
        .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
    let gaps = report.timer_gaps(raft::TimerResets::ALL);
    assert!(
        gaps.is_empty(),
        "seed {seed}: the timer replay reports {gaps:?} under every arm"
    );
    let held = report.timer_gaps_held_by_a_live_install();
    assert!(
        held.is_empty(),
        "seed {seed}: the check without the fourth arm finds {} stretches held by a \
         live install: {held:?}. The schedule has reached the hold again on this seed, \
         and this pin is upgraded to assert it in D-099's shape, not left as an absence",
        held.len()
    );
    assert!(
        report
            .timer_gaps(raft::TimerResets::WITHOUT_LIVE_INSTALL)
            .is_empty(),
        "seed {seed}: the check without the fourth arm flags a stretch the arm does \
         not answer for, and the replay under every arm did not"
    );
    let (switches, _, late) = live_installs_are_restated_next(seed, &report);
    assert_eq!(
        late, 0,
        "seed {seed}: every install is restated at the instant of its switch"
    );
    println!(
        "seed {seed}: no stretch held by a live install (PROPOSED D-127 moved the schedule \
         off its hold); {switches} live installs on the run, every one traced at one instant"
    );
}

/// **Seed 89 is the hold D-091's pin waits on, on PROPOSED D-127's tree**: D-127 moved every
/// node schedule and off seed 633's hold, and the correct node's sweep at the thousand counts
/// three holds the arm answers for, on seeds 89, 323 and 370, and names the lowest
/// (`live_install_holds_first`), 89. Pinned in the shape D-091's pin keeps: a replica held
/// for a live install past its timer bound, which the check with the fourth arm passes
/// and the check without it flags, exactly that stretch and nothing else. Server 1's
/// replica of range 3, its clock last reset at 16.007 s, was fed a snapshot of that range:
/// the install was decided at 16.120 s and switched, with the restatement on it, at
/// 16.432 s, and the replay flags it at 16.407 s, 25 ms before the restatement. On seed
/// 633, where it was pinned before D-127, it was server 2's replica of range 0, the root,
/// held from 12.508 s and switched at 13.018 s, flagged at 12.905 s.
///
/// What is asserted is the mechanism, not the pass: the one stretch the arm answers
/// for equals what the check without the arm flags; the install's decision and its
/// switch bracket the flag; the switch's state read back, its snapshot and its
/// restatement land at one instant, which is what the arm reads a switch by; and a
/// stream toward the replica was re-opened inside the window, the shape's leader
/// streaming a follower it stopped appending to. The day the schedule moves off the
/// hold, this pin becomes the absence with its reason, as seeds 272, 516, 368, 493 and 633
/// are, and the sweep's counter names the next.
///
/// **D-209 and D-215 moved seed 89 off the hold** (D-221): no stretch there is held by a live
/// install now, which is asserted, and the pin runs the seed as it was found. Beside it stood seed
/// 394, on the node as it stands.
///
/// **D-226 moved seed 394 off the hold**: a node that restarts empties the staging directory that it
/// finds before the next stream begins in it, so it answers that stream's first chunk later.
/// That no stretch is held there is asserted. Seed 604 stands there, server 2's replica of range 1. It
/// is the only one of seeds 0 to 1999 with one hold; 2050 and 2562 are the next.
///
/// **D-231 moved seed 604 off the hold**: a leader serves a confirmed read after a rejection too, and
/// the run parts at the first such read. That no stretch is held there is asserted. Seed 1320 stands
/// there, server 1's replica of range 30: the lowest of seeds 0 to 4999 with one hold, of three; the
/// others are 2892 and 4124.
///
/// **D-249, D-250 and D-251 together moved seed 1320 off the hold** (D-252). That no stretch is
/// held there is asserted. Seed 755 stands there, server 2's replica of range 2: the only one of
/// the first thousand with one hold, where there was none before.
///
/// **D-262 moved seed 755 off the hold.** That no stretch is held there is asserted, and the seed runs
/// as it was found. Seed 246 stands there, server 2's replica of range 38: the only one of the first
/// thousand with one hold. On seed 604 an install fills server 2's placeholder of range 46 now, and
/// the guard on the switches reads it by its own order. It is the only install of the moved seeds
/// that the guard does not ask for one instant, which is asserted.
///
/// **D-270 moved seed 246 off the hold.** It runs as it was found, and no stretch is held there as
/// things stand. Seed 16 stands there, server 1's replica of range 1. One more of the first thousand
/// has one hold, seed 357. On seed 604 no install fills that placeholder any more, so the guard asks
/// every install of the moved seeds, and the one is asserted on the node of its time.
///
/// **D-278 and D-279 moved seed 16 off the hold.** It runs as it was found, and no stretch is held there as
/// things stand. No seed of the first thousand has a hold now, nor has any of the seeds named here. The day
/// one has, the sweep's counter names it.
// D-100: the hold reached, on the seed the sweep's counter named.
// PROPOSED(D-127): moved from seed 633, whose schedule D-127 moved off the hold.
// D-221: seed 89 as found, and one seed on the node as it stands.
// D-226: that one is seed 604, which was seed 394.
// D-231: that one is seed 1320, which was seed 604.
// D-252: that one is seed 755, which was seed 1320: D-249, D-250 and D-251 moved it.
// D-262: seed 755 runs as found, and seed 246 stands beside it.
// D-270: seeds 755 and 246 run as found, and seed 16 stands beside them.
// D-282: seed 95 runs as found. Seed 1320 has it, and none of the first thousand.
#[test]
fn seed_89_is_a_live_installs_hold_and_the_fourth_arm_answers_for_it() {
    let (cores, node, ranges) = (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    is_a_live_installs_hold(&found_after_d195(89, cores, node, ranges));
    is_a_live_installs_hold(&correct_before_offices(755));
    is_a_live_installs_hold(&correct_with_names(246));
    is_a_live_installs_hold(&correct_before_takes(16));
    // D-278, D-279: none of the first thousand has it as things stand (52350866408).
    for seed in [89, 394, 604, 1320, 755, 246, 357, 16] {
        let now = correct(seed);
        now.check()
            .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
        assert_eq!(now.timer_gaps_held_by_a_live_install(), [], "seed {seed}");
        assert_eq!(
            now.timer_gaps(raft::TimerResets::WITHOUT_LIVE_INSTALL),
            [],
            "seed {seed}"
        );
        // D-270: the guard asks every install of these seeds.
        let (_, filled, late) = live_installs_are_restated_next(seed, &now);
        assert!(filled.is_empty(), "seed {seed}: {filled:?}");
        assert_eq!(late, 0, "seed {seed}");
    }
    // D-279: on seed 394 the `raft` task is in a read of another range at one switch.
    // D-282: as it was found. As things stand seed 42 has such a switch, the lowest of 16.
    for report in [correct_before_walks(394), correct(42)] {
        let seed = report.seed;
        let (_, filled, late) = live_installs_are_restated_next(seed, &report);
        assert!(filled.is_empty(), "seed {seed}: {filled:?}");
        assert_eq!(late, 1, "seed {seed}");
    }
    // D-262: the one install that it does not ask fills server 2's placeholder of range 46.
    let (_, filled, late) = live_installs_are_restated_next(604, &correct_with_names(604));
    assert_eq!((&filled[..], late), (&[(2, 46)][..], 0), "seed 604");
}

/// The mechanism of seed 89's pin: one stretch held by a live install, which the fourth arm answers
/// for.
// D-100
fn is_a_live_installs_hold(report: &raft::Report) {
    let seed = report.seed;
    report
        .check()
        .unwrap_or_else(|violation| panic!("seed {seed} no longer passes: {violation}"));
    let gaps = report.timer_gaps(raft::TimerResets::ALL);
    assert!(
        gaps.is_empty(),
        "seed {seed}: the timer replay reports {gaps:?} under every arm"
    );
    let held = report.timer_gaps_held_by_a_live_install();
    let without = report.timer_gaps(raft::TimerResets::WITHOUT_LIVE_INSTALL);
    assert_eq!(
        held.len(),
        1,
        "seed {seed}: the schedule has moved off the hold this pin asserts ({held:?}); \
         assert the absence with its reason, as seeds 272, 516, 368, 493 and 633 do, and move \
         the pin to the seed the correct node's sweep names"
    );
    assert_eq!(
        held, without,
        "seed {seed}: the arm exempts more than the live install's hold"
    );
    let gap = held[0];
    assert_eq!(gap.live_installs, 1);
    let (server, range) = (gap.server, gap.range);
    // The install's decision and its switch bracket the flag, and the switch's records
    // land at one instant.
    let (index, record) = report
        .records
        .iter()
        .enumerate()
        .find(|(_, record)| {
            matches!(
                &record.event,
                TraceEvent::RaftSnapshot { server: s, range: g, taken: false, .. }
                    if (*s, *g) == (server, range)
            ) && record.at > gap.since
        })
        .expect("the live install switches after the window opens");
    assert!(
        record.decided > gap.since && record.decided < gap.at && record.at > gap.at,
        "seed {seed}: the install's decision ({:?}) and switch ({:?}) do not bracket the \
         flag ({:?}, since {:?})",
        record.decided,
        record.at,
        gap.at,
        gap.since
    );
    let before = &report.records[index - 1];
    assert!(
        before.at == record.at
            && matches!(
                &before.event,
                TraceEvent::RaftSnapshotState { server: s, range: g, .. }
                    if (*s, *g) == (server, range)
            ),
        "seed {seed}: the state read back is not traced at the switch's instant: {:?} at \
         {:?}, the switch at {:?}",
        before.event,
        before.at,
        record.at
    );
    assert!(
        report.records[index + 1..]
            .iter()
            .take_while(|after| after.at == record.at)
            .any(|after| matches!(
                &after.event,
                TraceEvent::RaftRecovered { server: s, range: g, .. }
                    if (*s, *g) == (server, range)
            )),
        "seed {seed}: the restatement does not follow the switch at its instant"
    );
    assert!(
        report.records.iter().any(|record| {
            matches!(
                &record.event,
                TraceEvent::RaftSnapshotResumed { range: g, to, .. }
                    if (*g, *to) == (range, server)
            ) && record.decided > gap.since
                && record.decided <= gap.at
        }),
        "seed {seed}: no stream toward server {server}'s replica of range {range} was \
         re-opened inside the window"
    );
    println!(
        "seed {seed}: server {server}'s replica of range {range} held by its live install, \
         the window {:?} to {:?}, the install decided at {:?} and switched at {:?}; the \
         fourth arm answers for it",
        gap.since, gap.at, record.decided, record.at
    );
}

// --- The membership scenario on the node (SHARD.md §12's Stage B, issue #46) ---

use ananke_sim::membership;

/// The correct node's membership run for `seed`: five nodes, four ranges on each,
/// 3 → 5 → 3 on **every** range under the partitions the seed draws.
fn membership_node(seed: u64, variants: impl Into<Variants>) -> membership::Report {
    membership::run_on(Cluster::Node, seed, variants)
}

/// The run's verdict on the node: the scenario's own checks — which are now each
/// range's, not the cluster's — and then the shape four ranges are *for*, asserted on
/// every seed rather than printed.
///
/// The two clauses here are the ones a single-range world could not have made, and
/// each is stated per seed because a floor over a tier cannot see a seed that reached
/// nothing (CONTRIBUTING.md): a run where the four changes never overlapped, or where the
/// joiners were admitted to one range and not four, has not run the scenario this
/// binary claims to run, and must say so rather than pass.
///
/// It answers with the replicas that stated a live install and with what check 13 judged,
/// which is every joiner's log on every range where the grow completed.
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
// D-216: what check 13 judged.
fn membership_checked(report: &membership::Report) -> Result<(usize, IncomingJudged), String> {
    let seed = report.seed;
    let incoming = report.checked()?;
    // Issue #46's extension the node makes possible: a change of a range while
    // another range **on the same node** is changing. One group has one range and no
    // overlap to have, which is why this could not be asserted before.
    //
    // Asked as `witnessed_joint_overlap` and not as `joint_overlap`, because the
    // forward fold that produces the answer can be widened into always answering —
    // drop the line that clears a range when its joint configuration ends — and no
    // floor, count or bound could see it, since a fold that always answers passes
    // everything. The witness reads the same trace backwards at the record the fold
    // stopped on and asks whether both ranges really were joint there. It cannot be
    // satisfied by construction and it is not a bound, so the correct node cannot trip
    // it: 100 of 100 witnessed, against 87 of 100 for the never-clearing fold.
    // PROPOSED(D-084): the answer is witnessed, which is what guards the fold.
    if let Err(why) = report.witnessed_joint_overlap() {
        return Err(format!("seed {seed}: {why}"));
    }
    // The grow admits servers 4 and 5 to **every** range. A run that admitted them to
    // one range and left three unchanged completes "a change" and is not this
    // scenario; the whole-cluster reading cannot tell the two apart. Asked only where
    // the grow completed, which `Report::check` asserts of every uniformly scheduled
    // seed and liveness cannot be asked of the others (D-016).
    let installed = report.stated_installs()?;
    if report.grow_completed {
        let held: BTreeSet<u64> = report.ranges().into_iter().collect();
        for joiner in membership::INITIAL_VOTERS + 1..=membership::SERVERS {
            let admitted = report.ranges_admitting(joiner);
            if admitted != held {
                return Err(format!(
                    "seed {seed}: the grow completed, but server {joiner} became a voter of \
                     {admitted:?} and not of every range this node holds, {held:?}"
                ));
            }
            for range in &held {
                if !installed.contains(&(joiner, *range)) {
                    return Err(format!(
                        "seed {seed}: the grow completed, but joiner {joiner} did not state its live install of range {range}"
                    ));
                }
            }
        }
        if incoming.voters < 2 * held.len() {
            return Err(format!(
                "seed {seed}: the grow completed on {} ranges, and {incoming}",
                held.len()
            ));
        }
    }
    Ok((installed.len(), incoming))
}

/// What the correct node's membership runs saw, over a tier.
#[derive(Debug, Default)]
struct NodeMembershipCoverage {
    seeds: u64,
    uniform_seeds: u64,
    grows_completed: u64,
    shrinks_completed: u64,
    /// Seeds on which a node held two ranges' joint configurations at once, **and the
    /// trace read backwards witnessed it** ([`membership::Report::witnessed_joint_overlap`]).
    overlapped: u64,
    /// Seeds on which both joiners became voters of every range.
    joiners_on_every_range: u64,
    /// Partitions that cut off the leader of the range they drew, and partitions made.
    partitions_hit: usize,
    partitions_made: usize,
    /// Snapshot actions traced, and the highest index any replica reached: the takes
    /// and installs that feed the joiners through their placeholders, and the
    /// compaction this scenario's threshold keeps out (`Report::check`; D-109).
    snapshot_actions: usize,
    highest_index: u64,
    /// Seeds on which both joiners' replicas of every range were created by an install
    /// into their placeholders (D-109).
    joiners_installed_on_every_range: u64,
    /// Sum across seeds of the distinct (server, range) pairs stating a live install.
    replicas_stating_a_live_install: usize,
    /// Ranges that elected a leader and ranges that applied something, over the tier.
    leaders: BTreeMap<u64, usize>,
    applies: BTreeMap<u64, usize>,
    /// The worst gap any one range went without a completed operation, and the worst
    /// first write after a heal, against their bounds.
    worst_range_gap: Duration,
    worst_write_after_heal: Duration,
    /// The same two folded over the **cluster** instead, which is what the one-group
    /// scenario has always asked. They are here to be compared with the two above:
    /// a per-range fold that saw no more than the cluster's fold is not a per-range
    /// fold, and the comparison is the only thing that says so (see
    /// `assert_complete`).
    worst_cluster_gap: Duration,
    worst_cluster_write_after_heal: Duration,
    /// The (seed, range) pairs of uniformly scheduled runs on which no client asked the
    /// range for a write after the last heal ([`membership::Report::write_asked_after_heal_of`]):
    /// the per-range liveness clause has no write to read there and asks only that the
    /// range answered something it was asked, so how often that is the case is printed
    /// at every tier rather than passed over.
    // D-103: a range not asked for a write after the heal is no evidence.
    ranges_not_asked_after_heal: Vec<(u64, u64)>,
    /// The same for ranges that were asked for a write after the last heal and completed none,
    /// where no server heard one or its client still waited when the run ended
    /// ([`membership::Report::write_heard_after_heal_of`]).
    // D-222: a write that no server heard is no evidence.
    ranges_not_heard_after_heal: Vec<(u64, u64)>,
    /// The ranges the run's partitions aimed at, over the tier.
    aimed_ranges: BTreeSet<u64>,
    /// The ranges a leadership transfer was asked for, over the tier, and how many of
    /// those transfers were followed by the asked-for server leading that range.
    // PROPOSED(D-084): the transfer hands over every range the node holds.
    transfer_ranges: BTreeSet<u64>,
    transfers_landed: usize,
    transfers_made: usize,
    /// The states the one-group scenario's own coverage asserts, folded here over the
    /// node's trace so that this positive control demands what that one does. Each is
    /// reachable on the node and none needs a snapshot path; the ones the node cannot
    /// reach are named in `assert_complete` with the reason, not left out.
    // PROPOSED(D-084): the node's positive control asks what the one-group one asks.
    joint_configs_taken: usize,
    new_configs_taken: usize,
    learners_promoted: usize,
    learner_rounds_caught_up: usize,
    config_reverts: usize,
    elections_while_joint: usize,
    step_downs_outside_new: usize,
    changes_accepted: usize,
    match_starts: usize,
    learner_rounds: usize,
    seeds_with_a_match_start: u64,
    seeds_with_a_learner_round: u64,
    seeds_with_a_change_accepted: u64,
    partitions: usize,
    completed: u64,
    /// Trace records, and the longest run in virtual seconds, for the density figure.
    records: usize,
    longest_run: f64,
    /// The ranges that nodes left and came back to (D-211).
    returns: collection::Returns,
    /// What the timer check and the majority rule had to judge.
    // D-166
    judged: raft::Judged,
    /// The jobs and the installs of a range that waited for each other (D-220).
    waits: SwitchWaits,
}

impl NodeMembershipCoverage {
    fn add(&mut self, report: &membership::Report) {
        self.seeds += 1;
        self.uniform_seeds += u64::from(report.uniform());
        self.grows_completed += u64::from(report.grow_completed);
        self.shrinks_completed += u64::from(report.shrink_completed);
        self.overlapped += u64::from(report.witnessed_joint_overlap().is_ok());
        let held: BTreeSet<u64> = report.ranges().into_iter().collect();
        let every = (membership::INITIAL_VOTERS + 1..=membership::SERVERS)
            .all(|joiner| report.ranges_admitting(joiner) == held);
        self.joiners_on_every_range += u64::from(every);
        let (hit, made) = report.partitions_hit_their_ranges();
        self.partitions_hit += hit;
        self.partitions_made += made;
        self.snapshot_actions += report.snapshot_actions();
        self.highest_index = self.highest_index.max(report.highest_index());
        // D-109: the joiners fed through their placeholders.
        self.joiners_installed_on_every_range += u64::from(
            (membership::INITIAL_VOTERS + 1..=membership::SERVERS).all(|joiner| {
                report
                    .ranges()
                    .into_iter()
                    .all(|range| report.installed_into_a_placeholder(joiner, range))
            }),
        );
        for range in report.ranges() {
            if let Some(gap) = report.longest_completion_gap_of(range) {
                self.worst_range_gap = self.worst_range_gap.max(gap);
            }
            if let Some(took) = report.time_to_write_after_heal_of(range) {
                self.worst_write_after_heal = self.worst_write_after_heal.max(took);
            }
            if report.uniform() && !report.write_asked_after_heal_of(range) {
                self.ranges_not_asked_after_heal.push((report.seed, range));
            } else if report.uniform()
                && report.time_to_write_after_heal_of(range).is_none()
                && !report.write_heard_after_heal_of(range)
            {
                // D-222
                self.ranges_not_heard_after_heal.push((report.seed, range));
            }
        }
        if let Some(gap) = report.longest_completion_gap() {
            self.worst_cluster_gap = self.worst_cluster_gap.max(gap);
        }
        if let Some(took) = report.time_to_write_after_heal() {
            self.worst_cluster_write_after_heal = self.worst_cluster_write_after_heal.max(took);
        }
        self.aimed_ranges
            .extend(report.aimed.iter().map(|aimed| aimed.range));
        self.transfer_ranges.extend(report.transfer_ranges());
        let (landed, made) = report.transfers_landed();
        self.transfers_landed += landed;
        self.transfers_made += made;
        self.partitions += report.partitions.len();
        self.completed += report.clients.completed;
        self.fold_the_one_group_states(report);
        for record in &report.records {
            match &record.event {
                ananke_env::TraceEvent::RaftLeader { range, .. } => {
                    *self.leaders.entry(*range).or_default() += 1;
                }
                ananke_env::TraceEvent::RaftApply { range, .. } => {
                    *self.applies.entry(*range).or_default() += 1;
                }
                _ => {}
            }
        }
        self.records += report.records.len();
        let end = report.records.last().map_or(0, |r| r.at.as_nanos());
        self.longest_run = self.longest_run.max(end as f64 / 1e9);
        self.returns.add(collection::Returns::of(&report.records));
        self.waits.add(SwitchWaits::of(&report.records));
    }

    fn merge(&mut self, other: Self) {
        self.returns.add(other.returns);
        self.judged.add(other.judged);
        self.waits.add(other.waits);
        self.seeds += other.seeds;
        self.uniform_seeds += other.uniform_seeds;
        self.grows_completed += other.grows_completed;
        self.shrinks_completed += other.shrinks_completed;
        self.overlapped += other.overlapped;
        self.joiners_on_every_range += other.joiners_on_every_range;
        self.partitions_hit += other.partitions_hit;
        self.partitions_made += other.partitions_made;
        self.snapshot_actions += other.snapshot_actions;
        self.highest_index = self.highest_index.max(other.highest_index);
        self.joiners_installed_on_every_range += other.joiners_installed_on_every_range;
        self.replicas_stating_a_live_install += other.replicas_stating_a_live_install;
        self.worst_range_gap = self.worst_range_gap.max(other.worst_range_gap);
        self.worst_write_after_heal = self
            .worst_write_after_heal
            .max(other.worst_write_after_heal);
        self.worst_cluster_gap = self.worst_cluster_gap.max(other.worst_cluster_gap);
        self.worst_cluster_write_after_heal = self
            .worst_cluster_write_after_heal
            .max(other.worst_cluster_write_after_heal);
        self.ranges_not_asked_after_heal
            .extend(other.ranges_not_asked_after_heal);
        self.ranges_not_asked_after_heal.sort_unstable();
        self.ranges_not_heard_after_heal
            .extend(other.ranges_not_heard_after_heal);
        self.ranges_not_heard_after_heal.sort_unstable();
        for (range, count) in other.leaders {
            *self.leaders.entry(range).or_default() += count;
        }
        for (range, count) in other.applies {
            *self.applies.entry(range).or_default() += count;
        }
        self.records += other.records;
        self.longest_run = self.longest_run.max(other.longest_run);
        self.aimed_ranges.extend(other.aimed_ranges);
        self.transfer_ranges.extend(other.transfer_ranges);
        self.transfers_landed += other.transfers_landed;
        self.transfers_made += other.transfers_made;
        self.joint_configs_taken += other.joint_configs_taken;
        self.new_configs_taken += other.new_configs_taken;
        self.learners_promoted += other.learners_promoted;
        self.learner_rounds_caught_up += other.learner_rounds_caught_up;
        self.config_reverts += other.config_reverts;
        self.elections_while_joint += other.elections_while_joint;
        self.step_downs_outside_new += other.step_downs_outside_new;
        self.changes_accepted += other.changes_accepted;
        self.match_starts += other.match_starts;
        self.learner_rounds += other.learner_rounds;
        self.seeds_with_a_match_start += other.seeds_with_a_match_start;
        self.seeds_with_a_learner_round += other.seeds_with_a_learner_round;
        self.seeds_with_a_change_accepted += other.seeds_with_a_change_accepted;
        self.partitions += other.partitions;
        self.completed += other.completed;
    }

    /// The states `MembershipCoverage` counts on the one-group server, folded over the
    /// node's trace with the same rules — a configuration's own `RaftConfig` per
    /// (server, range), a promotion per (index, joiner), a step-down of a leader the
    /// new configuration leaves out, a revert to a lower index, an election while
    /// joint — so that what this control demands and what that one demands can be
    /// compared line for line (PROPOSED D-084).
    // PROPOSED(D-084): the node's positive control asks what the one-group one asks.
    fn fold_the_one_group_states(&mut self, report: &membership::Report) {
        let match_starts =
            report.count(|e| matches!(e, ananke_env::TraceEvent::RaftMatchStarted { .. }));
        let learner_rounds =
            report.count(|e| matches!(e, ananke_env::TraceEvent::RaftLearnerRound { .. }));
        let changes =
            report.count(|e| matches!(e, ananke_env::TraceEvent::RaftChangeAccepted { .. }));
        self.match_starts += match_starts;
        self.learner_rounds += learner_rounds;
        self.changes_accepted += changes;
        self.seeds_with_a_match_start += u64::from(match_starts > 0);
        self.seeds_with_a_learner_round += u64::from(learner_rounds > 0);
        self.seeds_with_a_change_accepted += u64::from(changes > 0);
        self.learner_rounds_caught_up += report.count(|e| {
            matches!(
                e,
                ananke_env::TraceEvent::RaftLearnerRound {
                    caught_up: true,
                    ..
                }
            )
        });
        // Keyed by (server, range) and not by server: a node holds four replicas and
        // one entry would read one range's configuration as another's, which is the
        // mistake this whole slice exists to make visible.
        let mut in_force: BTreeMap<(u64, u64), (u64, bool)> = BTreeMap::new();
        let mut leading: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut promoted: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
        for record in &report.records {
            match &record.event {
                ananke_env::TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old,
                    new,
                    joint,
                    ..
                } => {
                    if *joint {
                        self.joint_configs_taken += 1;
                        for id in new {
                            if !old.contains(id) {
                                promoted.insert((*range, *index, *id));
                            }
                        }
                    } else if *index > 0 {
                        self.new_configs_taken += 1;
                        if leading.contains(&(*range, *server)) && !old.contains(server) {
                            self.step_downs_outside_new += 1;
                        }
                    }
                    if let Some(&(previous, _)) = in_force.get(&(*range, *server))
                        && *index < previous
                    {
                        self.config_reverts += 1;
                    }
                    in_force.insert((*range, *server), (*index, *joint));
                }
                ananke_env::TraceEvent::RaftTerm {
                    server,
                    range,
                    role,
                    ..
                } => {
                    if &**role == "leader" {
                        leading.insert((*range, *server));
                    } else {
                        leading.remove(&(*range, *server));
                    }
                }
                ananke_env::TraceEvent::RaftLeader { server, range, .. } => {
                    leading.insert((*range, *server));
                    if in_force
                        .get(&(*range, *server))
                        .is_some_and(|&(_, joint)| joint)
                    {
                        self.elections_while_joint += 1;
                    }
                }
                _ => {}
            }
        }
        self.learners_promoted += promoted.len();
    }

    /// The floors, each measured on the correct node before it was written (D-061).
    ///
    /// The per-range counts are the ones that mean anything here: a scenario that
    /// elected and applied on one range while three sat idle would satisfy every
    /// whole-cluster count there is, which is the mistake `applies.contains_key` made
    /// in D-082's own campaign.
    fn assert_complete(&self) {
        assert_eq!(self.seeds, seeds(), "every seed of the tier is counted");
        assert_eq!(
            self.overlapped, self.seeds,
            "some seed's four changes never overlapped on one node: {self:?}"
        );
        assert_eq!(
            self.joiners_on_every_range, self.seeds,
            "some seed admitted the joiners to fewer than every range: {self:?}"
        );
        assert_eq!(
            self.grows_completed, self.seeds,
            "some seed's grow did not complete on every range: {self:?}"
        );
        assert_eq!(
            self.shrinks_completed, self.seeds,
            "some seed's shrink did not complete on every range: {self:?}"
        );
        // A node that joins holds nothing (SHARD.md §2), so every seed's grow feeds both
        // joiners every range's snapshot through their placeholders (§5, Q22): at least
        // the eight installs that makes, beside the takes that feed them, on every seed,
        // and on every seed both joiners' replicas of every range created that way. The
        // absence this scenario's own threshold produces is the leaders' compaction, over
        // the tier as well as per seed (`membership::NODE_SNAPSHOT_THRESHOLD`; PROPOSED
        // D-086 says why it stays at `1 << 30` where the raft-arms sweep runs its node at
        // 12).
        // D-109
        let joiners = (membership::SERVERS - membership::INITIAL_VOTERS) as usize;
        let installs_a_seed = joiners * Cluster::Node.ranges().len();
        assert!(
            self.snapshot_actions >= installs_a_seed * self.seeds as usize,
            "the node traced {} snapshot actions over {} seeds, fewer than the {installs_a_seed} \
             installs a seed's joiners need: {self:?}",
            self.snapshot_actions,
            self.seeds
        );
        assert_eq!(
            self.joiners_installed_on_every_range, self.seeds,
            "some seed's joiners got a range other than through an install into their \
             placeholder: {self:?}"
        );
        assert!(
            self.highest_index < ananke_sim::membership::NODE_SNAPSHOT_THRESHOLD,
            "a replica reached this scenario's snapshot threshold: {self:?}"
        );
        for range in Cluster::Node.ranges() {
            assert!(
                self.leaders.get(&range).copied().unwrap_or(0) > 0,
                "range {range} never elected a leader over the tier: {self:?}"
            );
            assert!(
                self.applies.get(&range).copied().unwrap_or(0) > 0,
                "range {range} applied nothing over the tier: {self:?}"
            );
        }
        // Every partition aimed at a range cut off *that range's* leader. Measured at
        // 200/200 over a hundred seeds on the correct node; the floor is 90 %, as
        // D-082 set the raft sweep's, because a leadership change between the
        // driver's read and the partition is ordinary and is not a fault.
        assert!(
            self.partitions_made > 0,
            "no partition was made at all: {self:?}"
        );
        let hit = self.partitions_hit as f64 / self.partitions_made as f64;
        assert!(
            hit >= 0.9,
            "only {hit:.3} of the partitions cut off the leader of the range they drew, under \
             the floor of 0.900: {self:?}"
        );
        // The applies are spread over the ranges rather than piled on one. The floor
        // is the least range's share of the busiest, measured **on this scenario** at
        // **0.976** at a hundred seeds ({2: 11 396, 3: 11 438, 4: 11 161, 5: 11 229})
        // and 0.920 at the gate's twenty; D-082 set the same floor at 0.5 against its
        // own sweep's 0.87, for the same reason, that `contains_key` passes a range
        // which applied only its leader's no-ops.
        // Every range was aimed at by some partition over the tier. Without this a
        // schedule whose draw answered the first range every time would leave three
        // ranges' leaders never cut off, and every other floor here would be met:
        // `partitions_hit` counts hits against what was *aimed at*, so a draw that
        // always aims at one range hits it every time.
        assert_eq!(
            self.aimed_ranges,
            Cluster::Node.ranges().into_iter().collect::<BTreeSet<_>>(),
            "the partitions aimed at {:?} and not at every range this node holds: {self:?}",
            self.aimed_ranges
        );
        // A per-range fold that saw no more than the cluster's fold is not a per-range
        // fold. Both quantities below are per-range maxima over folds whose inputs are
        // *subsets* of the cluster fold's, so each is at least the cluster's by
        // construction and the only question is whether it is ever strictly more. Over
        // a tier it is, comfortably — at a hundred seeds the worst range went 996 ms
        // without a completed operation against the cluster's 329 ms, and a range's
        // first write after a heal took 1.130 s against the cluster's first — and this
        // is what fails if either fold is quietly widened back to the whole history,
        // which no bound below could see, since a widened fold only ever passes.
        assert!(
            self.worst_range_gap > self.worst_cluster_gap,
            "the worst gap of any one range, {:?}, is no worse than the cluster's {:?}: the \
             per-range availability fold is reading the whole history: {self:?}",
            self.worst_range_gap,
            self.worst_cluster_gap
        );
        assert!(
            self.worst_write_after_heal > self.worst_cluster_write_after_heal,
            "the worst first write after a heal of any one range, {:?}, is no worse than the \
             cluster's {:?}: the per-range liveness fold is reading the whole history: \
             {self:?}",
            self.worst_write_after_heal,
            self.worst_cluster_write_after_heal
        );
        // Every range a leadership transfer was asked for. D-084's item 6 says the
        // transfer hands over **every** range the node holds, so that the shrink's
        // leader is outside `C_new` on each of them; nothing else records that claim.
        // A transfer that reached one range of four leaves every other floor here met
        // — the elections it costs the other three are lost among the ones the
        // partitions cause anyway — so this is what says the claim was kept.
        // PROPOSED(D-084): the transfer hands over every range the node holds.
        assert!(
            self.transfers_made > 0,
            "no leadership transfer was asked for at all: {self:?}"
        );
        assert_eq!(
            self.transfer_ranges,
            Cluster::Node.ranges().into_iter().collect::<BTreeSet<_>>(),
            "leadership was handed over for {:?} and not for every range this node holds: \
             {self:?}",
            self.transfer_ranges
        );
        // And the transfers were followed by the server they named leading that range,
        // which is what sets the step-down up. Not at one — a transfer is one shot and
        // best effort, as the sweep's lease trial is — but at a floor measured on the
        // correct node: 140 of 192 (72.9 %) at a hundred seeds and 23 of 32 (71.9 %) at
        // the gate's twenty.
        let landed = self.transfers_landed as f64 / self.transfers_made as f64;
        assert!(
            landed >= 0.5,
            "only {landed:.3} of the leadership transfers were followed by the server they \
             named leading that range, under the floor of 0.500: {self:?}"
        );
        // What the one-group scenario's own coverage asserts of this scenario
        // (`MembershipCoverage::assert_complete`), asked here with the same tiering, so
        // that the node's positive control demands what the one-group one demands.
        // Every one of these is reachable on the node and none needs a snapshot path;
        // the ones the node cannot reach are named below with their reason rather than
        // left out.
        // PROPOSED(D-084): the node's positive control asks what the one-group one asks.
        for (what, seen) in [
            (
                "joint configurations taken",
                self.joint_configs_taken as u64,
            ),
            ("new configurations taken", self.new_configs_taken as u64),
            ("learners promoted", self.learners_promoted as u64),
            (
                "learner rounds that caught up",
                self.learner_rounds_caught_up as u64,
            ),
            ("partitions", self.partitions as u64),
            ("completed operations", self.completed),
            ("uniformly scheduled seeds", self.uniform_seeds),
        ] {
            assert!(
                seen > 0,
                "the node's membership runs never saw {what}: {self:?}"
            );
        }
        // SHARD.md §8's three events, each on *every* seed, as the one-group control
        // asserts them: the driver grows the configuration of every range on every
        // seed, so a change is accepted, a learner is tracked and caught up, and every
        // leader's first answer from a follower raises `matched` under the incarnation
        // it carried. 100 of 100 and 20 of 20 for all three here. A total above zero is
        // what an emission rule gone wrong passes; these say the rule fires where it
        // must.
        for (what, seen) in [
            (
                "a leader's match rise under a follower's incarnation",
                self.seeds_with_a_match_start,
            ),
            (
                "a learner's catch-up round",
                self.seeds_with_a_learner_round,
            ),
            ("an accepted change", self.seeds_with_a_change_accepted),
        ] {
            assert_eq!(
                seen, self.seeds,
                "a node membership run saw no {what}: {self:?}"
            );
        }
        // The one-group control's tiering for the two states that need the partition to
        // land inside a narrow phase of a change. On the node they are commoner —
        // 212 step-downs and 47 reverts at a hundred seeds, 41 and 0 at the gate's
        // twenty — because four ranges give four changes a seed; the tier is kept the
        // one-group one rather than tightened, since nothing here measured the rate a
        // tighter tier would rest on.
        if self.seeds >= 100 {
            for (what, seen) in [
                (
                    "step-downs of a leader outside C_new",
                    self.step_downs_outside_new as u64,
                ),
                ("configuration reverts", self.config_reverts as u64),
            ] {
                assert!(
                    seen > 0,
                    "the node's membership runs never saw {what}: {self:?}"
                );
            }
        }
        // The shrink drops nodes 4 and 5 from every range, and their collectors delete what
        // they held. A node may never have heard that it was dropped, so its replica was a
        // voter to the end, and a timer check that does not know of the removal calls it silent.
        // D-166
        assert_eq!(
            (self.judged.runs as u64, self.judged.uniform as u64),
            (self.seeds, self.uniform_seeds),
            "the timer check and the majority rule were not asked of every run: {self:?}"
        );
        assert!(
            self.judged.silent > 0,
            "no node removed a voter that was then silent past the timer's bound, so the timer \
             check had no removal to judge: {self:?}"
        );
        // An election while joint needs the partition to cut a leader off inside the
        // joint phase itself, and the one-group control asserts it from the
        // thousand-seed tier under D-061 (3.4 % of its seeds). On the node it is 13
        // elections over a hundred seeds and 2 over the gate's twenty, so the same
        // tier is kept.
        if self.seeds >= 1000 {
            assert!(
                self.elections_while_joint > 0,
                "the node's membership runs never saw elections while joint: {self:?}"
            );
        }
        // The spread is the user ranges' (D-096): the two system ranges apply
        // their terms' no-ops and nothing else, and are printed with the rest.
        let user_applies: Vec<usize> = self
            .applies
            .iter()
            .filter(|(range, _)| ranges().contains(range))
            .map(|(_, applies)| *applies)
            .collect();
        let least = user_applies.iter().copied().min().unwrap_or(0) as f64;
        let busiest = user_applies.iter().copied().max().unwrap_or(1).max(1) as f64;
        assert!(
            least / busiest >= 0.5,
            "the least busy range applied {:.2} of the busiest range's entries, under the floor \
             of 0.50: {self:?}",
            least / busiest
        );
    }
}

/// The positive control: the correct node passes 3 → 5 → 3 on every one of its four
/// ranges, on every seed, with the changes overlapping on a node and both joiners
/// admitted to every range.
///
/// Every figure SHARD.md §12 asks of a sweep on the node is printed beside the
/// verdict: the trace records a run holds per range per virtual second against
/// `TRACE_CAP`, the worst gap and first write after a heal any range showed against
/// their bounds, the snapshot actions that feed the joiners through their placeholders,
/// and the compaction this scenario's threshold keeps out (D-109).
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
#[test]
fn every_seed_passes_the_membership_scenario_on_the_correct_node() {
    let coverage = std::sync::Mutex::new(NodeMembershipCoverage::default());
    // D-216: how often the checks that can have nothing to judge had something.
    let incoming = std::sync::Mutex::new(IncomingJudged::default());
    let judged = std::sync::Mutex::new(Judged::default());
    // D-237: how long the nodes hold a core for an install.
    let install_holds = std::sync::Mutex::new(Vec::new());
    // D-247: and for a deletion.
    let deletion_holds = std::sync::Mutex::new(Vec::new());
    let verdicts = sweep(seeds(), |seed| {
        let report = membership_node(seed, Variants::default());
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        let of_the_run = raft::install_holds(&report.records);
        tally(&install_holds).extend(of_the_run.into_iter().map(|hold| (hold, seed)));
        let of_the_run = raft::deletion_holds(&report.records, &report.run);
        tally(&deletion_holds).extend(of_the_run.into_iter().map(|hold| (hold, seed)));
        let mut mine = NodeMembershipCoverage::default();
        mine.add(&report);
        // The timer check and the majority rule, which this scenario's report does not have.
        // D-166
        let checked = membership_checked(&report)
            .and_then(|(count, voters)| Ok((count, voters, report.judged()?)));
        if let Ok((count, voters, judged)) = &checked {
            mine.replicas_stating_a_live_install = *count;
            *tally(&incoming) += *voters;
            mine.judged = *judged;
        }
        tally(&coverage).merge(mine);
        checked
            // D-215
            .and_then(|_| lease::promises_kept(seed, &report.records, &report.schedule.drifts))
            .inspect_err(|_| write_trace(&format!("node-membership-{seed}"), &report.jsonl()))
    });
    let coverage = coverage.into_inner().unwrap();
    let per_range_per_second =
        coverage.records as f64 / 4.0 / coverage.longest_run.max(1e-9) / coverage.seeds as f64;
    eprintln!(
        "node membership: {coverage:?}; about {per_range_per_second:.0} records per range per \
         virtual second against a TRACE_CAP of {}",
        membership::TRACE_CAP
    );
    let incoming = incoming.into_inner().unwrap();
    eprintln!("node membership: {incoming}");
    eprintln!("node membership: {}", judged.into_inner().unwrap());
    eprintln!("node membership: {}", coverage.judged);
    let install_holds = install_holds.into_inner().unwrap();
    eprintln!(
        "{}",
        raft::holds_of_a_sweep("node membership", &install_holds)
    );
    let deletion_holds = deletion_holds.into_inner().unwrap();
    eprintln!(
        "{}",
        raft::deletions_of_a_sweep("node membership", &deletion_holds)
    );
    if let Err(violation) = verdict(&verdicts) {
        panic!("{violation}");
    }
    coverage.assert_complete();
    // D-237: check 13 had the answers that the run delivered, and not the leaders' word alone.
    assert!(incoming.answers > 0, "{incoming}");
}

/// The negative control on the node: a server that counts one merged majority while
/// joint (thesis §4.3) is caught by the scenario's checks on some seed.
///
/// Its Phase 2 test asserts exactly this and no more — caught on some seed, at every
/// tier — and that is what is asserted here (§10, Q39). Its **measured** rate on the
/// node is 232 of 1 000 seeds on D-195's tree, 16 of them in the first hundred, where D-084's
/// had 14, against the one-group server's 19 of 100. That is above D-061's five per cent, so the
/// tier it keeps is the tier it has. At the gate's twenty seeds the catch is deterministic and not
/// a coin: seeds 7 and 16 of the first twenty catch it on D-195's tree, so a green gate here is a
/// gate that injected the fault. The seeds are printed.
// PROPOSED(D-084): Phase 2's variant re-asserted on the node, at the tier it uses today.
#[test]
fn a_server_that_counts_one_majority_in_joint_consensus_is_caught_on_the_node() {
    let outcomes: Vec<(Option<String>, bool)> = sweep(seeds(), |seed| {
        let report = membership_node(seed, Variant::SingleMajorityInJointConsensus);
        (
            variant_violation(report.check()),
            report.joint_overlap().is_some(),
        )
    });
    let overlapped = outcomes.iter().filter(|(_, o)| *o).count();
    let on: Vec<usize> = (0..outcomes.len())
        .filter(|seed| outcomes[*seed].0.is_some())
        .take(20)
        .collect();
    let caught: Vec<String> = outcomes.into_iter().filter_map(|(v, _)| v).collect();
    eprintln!(
        "SingleMajorityInJointConsensus on the node: caught on {} of {} seeds, the lowest \
         {on:?}, the changes overlapped on {overlapped}, first: {}",
        caught.len(),
        seeds(),
        caught.first().map_or("", String::as_str)
    );
    assert!(
        !caught.is_empty(),
        "SingleMajorityInJointConsensus was never caught on the node"
    );
}

/// The node's membership scenario replays: two runs of one seed give byte-identical
/// traces, so the driver's decisions — which range it asks first, which range's leader
/// the partition cuts off — are functions of the trace and the seed alone.
// PROPOSED(D-084): the membership scenario on the node, four ranges on every node.
#[test]
fn a_membership_seed_replays_to_the_same_trace_on_the_node() {
    let first = membership_node(7, Variants::default());
    let second = membership_node(7, Variants::default());
    assert_eq!(first.jsonl().as_bytes(), second.jsonl().as_bytes());
}

/// One seed's run, read record by record: the two ranges a node changed at once, and
/// the node that held them.
///
/// The sweep asserts the overlap on every seed and this names it, so a reader can see
/// what issue #46's extension looks like on the node without running a tier.
// PROPOSED(D-084): #46's extension the node makes possible — one node, two ranges
// changing at once.
#[test]
fn a_node_changes_two_of_its_ranges_at_once() {
    let report = membership_node(1, Variants::default());
    membership_checked(&report).expect("the correct node passes membership seed 1");
    let (node, first, second, at) = report
        .joint_overlap()
        .expect("a node held two ranges' joint configurations at once");
    println!(
        "node membership: node {node} was jointly configured on ranges {first} and {second} at \
         {at:?}"
    );
    assert_ne!(first, second, "two ranges, not one");
    assert!(
        report.ranges().contains(&first) && report.ranges().contains(&second),
        "both are ranges this node holds"
    );
}

use ananke_sim::r#move::collecting::{self, Leaves, Window};
use ananke_sim::r#move::retried::{self, Said, Stage};
use ananke_sim::r#move::superseded::{self, Gone, Replaced};
use ananke_sim::r#move::{self, Departed, HeldMove, departures, percentiles};
use ananke_sim::ranges::FIRST_RANGE;

/// The voter sets of X that its leader accepted a change to, in the order it did.
fn accepted_changes(records: &[TraceRecord]) -> Vec<Vec<u64>> {
    records
        .iter()
        .filter_map(|record| match &record.event {
            TraceEvent::RaftChangeAccepted {
                range: FIRST_RANGE,
                voters,
                ..
            } => Some(voters.clone()),
            _ => None,
        })
        .collect()
}

/// Compares the range layer's folds over one arm of a move, check 15 among them, as
/// [`range_folds_for_moves`] does over a sweep's. `tripped` are the violations that the arm has to
/// hold, with their words, and none on the correct arm.
fn compare_moves_folds<'a>(
    system: &str,
    (seed, records): (u64, &[TraceRecord]),
    tripped: impl IntoIterator<Item = (Fold, &'a str)>,
) -> Result<(), String> {
    let found = compare_range_folds_with(seed, system, records, invariants::folded_for_moves)?;
    let expected: BTreeMap<Fold, String> = tripped
        .into_iter()
        .map(|(fold, words)| (fold, words.to_owned()))
        .collect();
    if found.tripped == expected {
        return Ok(());
    }
    Err(format!(
        "seed {seed}: under {system} the folds in violation are {:?}, not {expected:?}",
        found.tripped
    ))
}

/// Compares the Raft checks over one arm of a move, check 13 among them, as
/// [`compare_range_folds_with`] does the range layer's (D-106): a checker fed the records in
/// pieces against one folded over the whole prefix, their whole verdict and check 13's own.
/// Over the whole run each of the two must be the one in `expected`.
// D-169
fn compare_moves_raft_checks(
    system: &str,
    (seed, records): (u64, &[TraceRecord]),
    expected: [Result<(), String>; 2],
) -> Result<(), String> {
    let said =
        |checker: &ananke_raft::invariants::Checker| [checker.verdict(), checker.incoming_voters()];
    let mut incremental = Judge::new(r#move::raft_checker());
    let mut fed = 0;
    for step in 1..=FOLD_PREFIXES {
        let stop = records.len() * step / FOLD_PREFIXES;
        while fed < stop {
            let next = (fed + FOLD_CHUNK).min(stop);
            incremental.extend(&records[fed..next]);
            fed = next;
        }
        let mut whole = Judge::new(r#move::raft_checker());
        whole.extend(&records[..stop]);
        let (in_chunks, over_the_prefix) = (said(incremental.checker()), said(whole.checker()));
        if in_chunks != over_the_prefix {
            return Err(format!(
                "seed {seed}: under {system}, over the first {stop} of {} records, the Raft \
                 checks fed in chunks said {in_chunks:?} and folded over the whole prefix said \
                 {over_the_prefix:?}",
                records.len()
            ));
        }
    }
    let found = said(incremental.checker());
    if found == expected {
        return Ok(());
    }
    Err(format!(
        "seed {seed}: under {system} the Raft checks and check 13 said {found:?}, not {expected:?}"
    ))
}

/// Check 13 says the same `words` of a variant's arm with its strict question left out, so what
/// is left of the check names the arm's joint entry too.
// D-216
fn named_without_the_strict_question(
    system: &str,
    run: &HeldMove,
    words: &str,
) -> Result<(), String> {
    let mut checker = r#move::raft_checker().with_deliveries();
    checker.extend(ananke_sim::traced(&run.records));
    match checker.incoming_voters() {
        Err(same) if same == words => Ok(()),
        other => Err(format!(
            "seed {}: under {system} check 13 without its strict question said {other:?}, not \
             {words}",
            run.seed
        )),
    }
}

/// That the operator's driver asked X's leader for these voter sets, in this order.
fn asked_for(system: &str, run: &HeldMove, expected: &[&[u64]]) -> Result<(), String> {
    let changes = accepted_changes(&run.records);
    if changes == expected {
        return Ok(());
    }
    Err(format!("seed {}: {system} asked for {changes:?}", run.seed))
}

/// What the run's one verdict said of a variant's arm, which must be `check`'s words and
/// begin with `caught`.
fn caught_first(system: &str, run: &HeldMove, check: u8, caught: &str) -> Result<String, String> {
    let seed = run.seed;
    let Err(why) = run.check() else {
        return Err(format!("seed {seed}: {system} passed every check"));
    };
    match why.strip_prefix(&format!("seed {seed}: ")) {
        Some(words) if words.starts_with(caught) => Ok(words.to_owned()),
        _ => Err(format!("{why} (check {check} did not come first)")),
    }
}

/// What `fold` says of the run, where it names one.
// D-251
fn said_by(records: &[TraceRecord], fold: Fold) -> Option<String> {
    invariants::folded_for_moves(records).verdict_of(fold).err()
}

/// The node that a move put X on restarts, and its start states X (`sim/move.rs`). The correct
/// node passes every check. Under `RestartDropsRightHalves` the start leaves X out, and check
/// 23's fourth clause says so on every seed. The right half's clause asks nothing of node 4,
/// which is a voter of no split's parent. What follows is a replica put there again. Before it comes
/// a placeholder, which says what it has promised for X beside the replica that the node still
/// holds, so check 20 names the node too. The range layer's folds are compared one by one, on
/// [`range_folds_compared`]'s seeds.
// D-216
// D-251: check 20's fifth clause.
#[test]
fn a_node_that_a_move_put_a_replica_on_states_it_at_its_next_start() {
    let seeds = seeds();
    let compared = range_folds_compared();
    let left_out = format!(
        "return after removal: node 4 had a replica of range {FIRST_RANGE} at generation 2, and \
         its start neither holds it nor says that the node left the range then or since"
    );
    let beside_it = format!(
        "placeholder votes once: node 4 says that its placeholder has promised no vote up to term \
         0 for range {FIRST_RANGE}, and it holds a replica of the range (SHARD.md §5, §8, check \
         20; Q22)"
    );
    // D-237: how long the nodes hold a core for an install.
    let holds = std::sync::Mutex::new(Vec::new());
    let outcomes: Vec<Result<(Judged, IncomingJudged), String>> = sweep(seeds, |seed| {
        let folds = |run: &r#move::ReceiverRestart, system: &str, expected: &[(Fold, &str)]| {
            if seed >= compared {
                return Ok(());
            }
            let whole = invariants::folded_for_moves;
            let found = compare_range_folds_with(seed, system, &run.records, whole)?;
            let tripped: Vec<(Fold, &str)> = found
                .tripped
                .iter()
                .map(|(fold, words)| (*fold, words.as_str()))
                .collect();
            if tripped == expected {
                return Ok(());
            }
            Err(format!("seed {seed}: {system}: in violation: {tripped:?}"))
        };
        let run = r#move::restart_receiver(seed, RangeVariants::correct());
        let of_the_run = raft::install_holds(&run.records);
        tally(&holds).extend(of_the_run.into_iter().map(|hold| (hold, seed)));
        let incoming = run.checked()?;
        folds(&run, "the correct node", &[])?;
        let judged = invariants::judged(&run.records);
        let stated = run.stated()?;
        if *stated != [FIRST_RANGE] || (judged.starts, judged.replicas) != (1, 1) {
            return Err(format!(
                "seed {seed}: node 4's start stated {stated:?}, and {judged}"
            ));
        }
        if incoming.voters != 1 {
            return Err(format!(
                "seed {seed}: the move took node 4 on, and {incoming}"
            ));
        }
        let drops = RangeVariants::of(&[RangeVariant::RestartDropsRightHalves]);
        let run = r#move::restart_receiver(seed, drops);
        let system = "RestartDropsRightHalves";
        let named = [
            (Fold::PlaceholderGrants, beside_it.as_str()),
            (Fold::ReturnAfterRemoval, left_out.as_str()),
        ];
        folds(&run, system, &named)?;
        // A run's one verdict asks check 20 before check 23, and `folds` looks at the first seeds
        // alone, so check 23 is asked for itself.
        let of_23 = said_by(&run.records, Fold::ReturnAfterRemoval);
        if of_23.as_deref() != Some(left_out.as_str()) {
            return Err(format!("seed {seed}: {system}: check 23 said {of_23:?}"));
        }
        let (stated, said) = (run.stated()?, run.check());
        if !stated.is_empty() || said != Err(format!("seed {seed}: {beside_it}")) {
            return Err(format!(
                "seed {seed}: {system}: node 4's start stated {stated:?}, and the run's checks \
                 said {said:?}"
            ));
        }
        Ok((judged, incoming))
    });
    let failed: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    if let Err(violation) = verdict(&failed) {
        panic!("{violation}");
    }
    let (mut judged, mut incoming) = (Judged::default(), IncomingJudged::default());
    for outcome in outcomes.into_iter().flatten() {
        judged += outcome.0;
        incoming += outcome.1;
    }
    println!(
        "move, the receiver's restart: {seeds} seeds, RestartDropsRightHalves caught by check \
         23's fourth clause and by check 20's fifth on every one; the correct node: {judged}"
    );
    let holds = holds.into_inner().unwrap();
    println!(
        "{}",
        raft::holds_of_a_sweep("move, the receiver's restart", &holds)
    );
    println!("move, the receiver's restart: the correct node: {incoming}");
}

/// What [`the_correct_move_holds`] gives back.
type Holds = (
    Duration,
    Duration,
    Vec<Departed>,
    collection::Returns,
    (Judged, IncomingJudged),
);

/// The correct move of shape (a) on one seed: one change, every check to the run's end, check
/// 13 with node 4's log to judge, the hold's write answered while the stayer was down, and node
/// 3's replica of X collected after it. How long the write took, how long after node 3 left X it
/// collected it, what the nodes left and came back to, and what the checks had to judge, check
/// 13 last. With `compare` the folds are compared too, and none is in violation. `holds` gets the
/// holds that the nodes took for an install.
fn the_correct_move_holds(
    seed: u64,
    compare: bool,
    holds: &std::sync::Mutex<Vec<(raft::InstallHold, u64)>>,
) -> Result<Holds, String> {
    let system = "the correct move";
    let run = r#move::crash_stayer(seed, RangeVariants::correct());
    let of_the_run = raft::install_holds(&run.records);
    tally(holds).extend(of_the_run.into_iter().map(|hold| (hold, seed)));
    asked_for(system, &run, &[&[1, 2, 4]])?;
    // D-216: the move took one voter on, whose log check 13 compared.
    let incoming = run.checked()?;
    if incoming.voters != 1 {
        return Err(format!(
            "seed {seed}: {system} took node 4 on, and {incoming}"
        ));
    }
    if compare {
        compare_moves_folds(system, (seed, &run.records), None)?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    let latency = run
        .hold_write()?
        .ok_or_else(|| format!("seed {seed}: {system} left the hold's write unanswered"))?;
    let returns = collection::Returns::of(&run.records);
    let judged = invariants::judged(&run.records);
    Ok((
        latency,
        run.outgoing_collected()?,
        r#move::departed(&run.records),
        returns,
        (judged, incoming),
    ))
}

/// The removal-first move of shape (a) on one seed: two changes, check 15 at the first one's
/// configuration, and the hold's write unanswered, since both voters left must hold it and
/// one is down. X's traffic toward node 4 in the hold ([`HeldMove::incoming_traffic`]).
fn the_removal_first_move_is_caught(seed: u64, compare: bool) -> Result<(usize, usize), String> {
    let system = "RemoveBeforeCaughtUp";
    let run = r#move::crash_stayer(
        seed,
        RangeVariants::of(&[RangeVariant::RemoveBeforeCaughtUp]),
    );
    asked_for(system, &run, &[&[1, 2], &[1, 2, 4]])?;
    if let Some(after) = run.hold_write()? {
        return Err(format!(
            "seed {seed}: two voters with one down committed the hold's write after {after:?}"
        ));
    }
    let caught = format!(
        "replication factor: leader {} of range {FIRST_RANGE} holds 3 voters, new Some(2), at ",
        run.leader
    );
    let words = caught_first(system, &run, 15, &caught)?;
    if compare {
        compare_moves_folds(
            system,
            (seed, &run.records),
            Some((Fold::ReplicationFactor, &words[..])),
        )?;
    }
    run.incoming_traffic()
}

/// Check 13's words, up to the term, for the joint entry by which X's leader took node 4 on.
// D-169
fn took_node_4_on(run: &HeldMove) -> String {
    format!(
        "incoming voters: leader {} added 4 to group {FIRST_RANGE} in term ",
        run.leader
    )
}

/// The early-joint move of shape (a) on one seed: one change, and check 13 at its joint
/// entry, which takes node 4 on with no round behind it. X's leader feeds node 4 as it does
/// any voter that lags. In the hold its appends arrive and the snapshot node 4 needs is
/// dropped as too large, so node 4 holds nothing and the hold's write is unanswered.
// D-169
fn the_early_joint_move_is_caught(seed: u64, compare: bool) -> Result<(), String> {
    let system = "JointBeforeCaughtUp";
    let run = r#move::crash_stayer(
        seed,
        RangeVariants::of(&[RangeVariant::JointBeforeCaughtUp]),
    );
    asked_for(system, &run, &[&[1, 2, 4]])?;
    // D-223: this joint entry comes before the leader has asked range 0 where node 4 is, so it
    // carries no address, and the leader's first request to node 4 has no route. Check 25 names
    // that. The range layer's checks are read first, so check 13 is asked for its own verdict,
    // which is also the first of the Raft checks'. A correct leader makes the entry at an
    // answer of node 4's, for which it needed the address.
    let unrouted = format!(
        "server {} has no address of server 4, a voter of range {FIRST_RANGE}: ",
        run.leader
    );
    caught_first(system, &run, 25, &unrouted)?;
    let raft = run.raft_checks();
    let words = match (raft.verdict(), raft.incoming_voters()) {
        (Err(first), Err(words)) if first == words && words.starts_with(&took_node_4_on(&run)) => {
            words
        }
        other => {
            return Err(format!(
                "seed {seed}: under {system} the Raft checks and check 13 said {other:?}"
            ));
        }
    };
    if !words.ends_with(" without a completed catch-up round") {
        return Err(format!("seed {seed}: node 4 had a round: {words}"));
    }
    named_without_the_strict_question(system, &run, &words)?;
    if compare {
        compare_moves_folds(system, (seed, &run.records), None)?;
        compare_moves_raft_checks(
            system,
            (seed, &run.records),
            [Err(words.clone()), Err(words)],
        )?;
    }
    let (dropped, delivered) = run.incoming_traffic()?;
    if dropped == 0 || delivered == 0 {
        return Err(format!(
            "seed {seed}: under {system} the hold dropped {dropped} frames of X's snapshot to \
             node 4 and delivered {delivered} appends"
        ));
    }
    match run.hold_write()? {
        None => Ok(()),
        Some(after) => Err(format!(
            "seed {seed}: under {system} the hold's write was answered after {after:?}"
        )),
    }
}

/// The move of shape (a) under `PlaceholderAcknowledges` on one seed: node 4 acknowledges
/// every append of X and holds none, so the hold's write commits on the leader's log alone.
/// Check 3 sees the first commit that counted node 4, and check 13 sees the joint entry that
/// took node 4 on before its log reached the target of the round its answer ended. The words
/// of the two checks.
// D-170
fn the_acknowledging_placeholder_is_caught(
    seed: u64,
    compare: bool,
) -> Result<(String, String), String> {
    let system = "PlaceholderAcknowledges";
    let run = r#move::crash_stayer(
        seed,
        RangeVariants::of(&[RangeVariant::PlaceholderAcknowledges]),
    );
    asked_for(system, &run, &[&[1, 2, 4]])?;
    if run.hold_write()?.is_none() {
        return Err(format!(
            "seed {seed}: {system} left the hold's write unanswered"
        ));
    }
    let caught = format!("commit majority: leader {} committed index ", run.leader);
    let commit = caught_first(system, &run, 3, &caught)?;
    let index = commit[caught.len()..].split(' ').next();
    let index = index.and_then(|index| index.parse().ok());
    let index = index.ok_or_else(|| format!("seed {seed}: check 3 names no index: {commit}"))?;
    run.commits_on_node_4s_word(index)?;
    let joint = match run.raft_checks().incoming_voters() {
        Err(words)
            if words.starts_with(&took_node_4_on(&run))
                && words.contains(" before the learner's log reached its round target ") =>
        {
            words
        }
        other => {
            return Err(format!(
                "seed {seed}: under {system} check 13 said {other:?}"
            ));
        }
    };
    named_without_the_strict_question(system, &run, &joint)?;
    if compare {
        compare_moves_folds(system, (seed, &run.records), None)?;
        compare_moves_raft_checks(
            system,
            (seed, &run.records),
            [Err(commit.clone()), Err(joint.clone())],
        )?;
    }
    Ok((commit, joint))
}

/// What one seed of the move's test leaves to print.
struct HeldArms {
    latency: Duration,
    collected: Duration,
    // D-234
    departed: Vec<Departed>,
    returns: collection::Returns,
    judged: (Judged, IncomingJudged),
    removal_first: (usize, usize),
    placeholder: (String, String),
}

/// Shape (a) of `sim/move.rs` (SHARD.md §10), on every seed. The correct driver moves the
/// replica in one change. With a stayer down from the moment node 3 is out, X commits a
/// write through its leader and node 4 before the hold ends. Node 3 stays connected, and
/// collects its replica on the leader's answer (D-166). `RemoveBeforeCaughtUp` removes
/// node 3 first: check 15 sees the two voters it leaves, and the same write waits for the
/// stayer. `JointBeforeCaughtUp` takes node 4 on with no learner's round: check 13 sees that
/// at the joint entry, check 25 sees that the entry has no address of node 4, and the write
/// waits for the stayer again, since the hold keeps X's snapshot from node 4.
/// `PlaceholderAcknowledges` has node 4 acknowledge what it does not hold: the write is
/// answered, and checks 3 and 13 see why it should not have been. On the seeds the tier
/// compares, every arm compares every fold of the range layer at eight prefixes, and every
/// arm but the removal-first one the Raft checks too.
// D-168
// D-169: the arm of `JointBeforeCaughtUp`.
// D-170: the arm of `PlaceholderAcknowledges`.
#[test]
fn replacing_a_voter_preserves_the_factor_and_serves_a_write_during_the_stayer_crash() {
    let seeds = seeds();
    let compared = range_folds_compared();
    // D-237: how long the nodes hold a core for an install.
    let holds = std::sync::Mutex::new(Vec::new());
    let outcomes: Vec<Result<HeldArms, String>> = sweep(seeds, |seed| {
        let compare = seed < compared;
        let (latency, collected, departed, returns, judged) =
            the_correct_move_holds(seed, compare, &holds)?;
        let removal_first = the_removal_first_move_is_caught(seed, compare)?;
        the_early_joint_move_is_caught(seed, compare)?;
        Ok(HeldArms {
            latency,
            collected,
            departed,
            returns,
            judged,
            removal_first,
            placeholder: the_acknowledging_placeholder_is_caught(seed, compare)?,
        })
    });
    let failed: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    if let Err(violation) = verdict(&failed) {
        panic!("{violation}");
    }
    let arms: Vec<HeldArms> = outcomes.into_iter().flatten().collect();
    let mut latencies: Vec<Duration> = arms.iter().map(|arm| arm.latency).collect();
    latencies.sort_unstable();
    println!(
        "move (a): {seeds} seeds, a hold of {:?}: the correct move's write was answered {:?} \
         after the stayer's crash at the median and {:?} at most",
        r#move::HOLD,
        latencies[latencies.len() / 2],
        latencies[latencies.len() - 1]
    );
    println!(
        "move (a): how long the hold has to last for that write (Q39): {}",
        percentiles(&latencies)
    );
    let departed = arms.iter().flat_map(|arm| &arm.departed);
    println!("{}", departures("move (a)", departed));
    let mut collected: Vec<Duration> = arms.iter().map(|arm| arm.collected).collect();
    collected.sort_unstable();
    println!(
        "move (a): node 3 collected its replica of X once on {seeds} seeds, {:?} to {:?} after it \
         left the configuration in force",
        collected[0],
        collected[collected.len() - 1]
    );
    let mut returns = collection::Returns::default();
    arms.iter().for_each(|arm| returns.add(arm.returns));
    println!("move (a): the correct move: {returns} (D-211)");
    let (mut judged, mut incoming) = (Judged::default(), IncomingJudged::default());
    for arm in &arms {
        judged += arm.judged.0;
        incoming += arm.judged.1;
    }
    println!("move (a): the correct move: {judged}");
    println!(
        "{}",
        raft::holds_of_a_sweep("move (a)", &holds.into_inner().unwrap())
    );
    println!("move (a): the correct move: {incoming}");
    println!(
        "move (a): RemoveBeforeCaughtUp: check 15 and an unanswered write on {seeds} seeds; both \
         a snapshot frame of X dropped and an append of X delivered toward node 4 in the hold \
         on {}",
        both_ways(arms.iter().map(|arm| arm.removal_first))
    );
    println!(
        "move (a): JointBeforeCaughtUp: checks 13 and 25, an unanswered write, and both a \
         snapshot frame of X dropped and an append of X delivered toward node 4 in the hold on \
         {seeds} seeds"
    );
    println!(
        "move (a): PlaceholderAcknowledges: checks 3 and 13 and an answered write on {seeds} \
         seeds; on seed 0: {}; {}",
        arms[0].placeholder.0, arms[0].placeholder.1
    );
}

/// What one seed of shape (b) leaves to print: what became of node 3's last configuration, and how
/// long after the heal node 3 deleted its replica. What the checks had to judge is with it, check
/// 13 last.
type OutlivedCut = (Replaced, Duration, (Judged, IncomingJudged), Vec<Departed>);

/// Shape (b) of `sim/move.rs` on one seed, on the correct node. Node 3 asked in the cut whether it
/// is out, and heard nothing. It kept its replica, whatever its log says. After the heal it
/// deleted the replica once, after a majority had committed the change. Every check passed to the
/// run's end. With `compare` the folds are compared too, and none is in violation.
// D-229
fn a_replaced_configuration_takes_no_replica(
    seed: u64,
    compare: bool,
) -> Result<OutlivedCut, String> {
    let system = "the correct node";
    let run = superseded::cut_off_leader(seed, RangeVariants::correct());
    let replaced = run.replaced()?;
    let Gone::AfterTheHeal(late) = run.removed()? else {
        return Err(format!(
            "seed {seed}: node 3 deleted its replica in the cut"
        ));
    };
    if replaced.asked.is_none() {
        return Err(format!(
            "seed {seed}: node 3 asked nobody in the cut whether it is out, so that it kept its \
             replica says nothing"
        ));
    }
    let incoming = run.checked()?;
    if compare {
        compare_moves_folds(system, (seed, &run.records), None)?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    let judged = invariants::judged(&run.records);
    let departed = r#move::departed(&run.records);
    Ok((replaced, late, (judged, incoming), departed))
}

/// The same under `GcBeforeRemovalCommitted`: node 3 deletes its replica in the cut, and never
/// again. Check 14 is the verdict.
/// Check 23 says a word too, since what the node keeps is no answer's. No other fold of the range
/// layer does, and no Raft check. Check 14 asks for a descriptor that leaves the node out first,
/// and then for a leader's answer. The others can have applied such a descriptor by then. So its
/// words are the ones that the order of the two calls for, and the answer is missing on every
/// seed. How long before the first such descriptor the deletion came, if it did.
// D-229
fn a_collection_on_an_append_is_caught(
    seed: u64,
    compare: bool,
) -> Result<Option<Duration>, String> {
    let system = "GcBeforeRemovalCommitted";
    let variants = RangeVariants::of(&[RangeVariant::GcBeforeRemovalCommitted]);
    let run = superseded::cut_off_leader(seed, variants);
    run.replaced()?;
    let Gone::InTheCut(early) = run.removed()? else {
        return Err(format!(
            "seed {seed}: under {system} node 3 kept its replica through the cut"
        ));
    };
    let missing = match early {
        Some(_) => "its preceding evidence",
        None => "its leader's answer",
    };
    let evidence = format!(
        "removal proof: node 3 removed range {FIRST_RANGE} at generation 1 as collected without \
         {missing}"
    );
    let kept = format!(
        "return after removal: node 3 left range {FIRST_RANGE} at generation 1, which no leader \
         answered its read 0"
    );
    let words = [
        (Fold::RemovalProof, &evidence[..]),
        (Fold::ReturnAfterRemoval, &kept[..]),
    ];
    let said: Vec<(Fold, String)> = invariants::folded_for_moves(&run.records)
        .ends()
        .into_iter()
        .filter_map(|(fold, verdict)| verdict.err().map(|words| (fold, words)))
        .collect();
    let expected = words.map(|(fold, words)| (fold, words.to_owned()));
    let raft = run.raft_checks().verdict();
    let verdict = run.check();
    if said != expected || raft.is_err() || verdict != Err(format!("seed {seed}: {evidence}")) {
        return Err(format!(
            "seed {seed}: under {system} the folds in violation are {said:?}, the Raft checks \
             said {raft:?} and the run's verdict is {verdict:?}"
        ));
    }
    if compare {
        compare_moves_folds(system, (seed, &run.records), words)?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    Ok(early)
}

/// Shape (b) of `sim/move.rs` (SHARD.md §10) on every seed. X moves from node 3, its leader, to
/// node 4. Node 3 is cut off while it alone has the configuration that leaves it out, and another
/// leader's entry commits in that place. The correct node keeps its replica through the cut, though
/// it asks, and deletes it once after the heal, on an answer. `GcBeforeRemovalCommitted` deletes it
/// at once: check 14, on every seed. So the variant runs [`high_rate_share`] of the seeds and the
/// correct node all of them. On the seeds the tier compares, each arm compares every fold of the
/// range layer at eight prefixes, and the Raft checks too.
// D-229
#[test]
fn a_leader_cut_off_with_its_own_removal_uncommitted_keeps_its_replica_until_it_is_told() {
    let (seeds, share) = (seeds(), high_rate_share());
    let compared = range_folds_compared();
    type Early = Option<Option<Duration>>;
    let outcomes: Vec<Result<(OutlivedCut, Early), String>> = sweep(seeds, |seed| {
        let compare = seed < compared;
        let kept = a_replaced_configuration_takes_no_replica(seed, compare)?;
        let early = (seed < share).then(|| a_collection_on_an_append_is_caught(seed, compare));
        Ok((kept, early.transpose()?))
    });
    let failed: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    if let Err(violation) = verdict(&failed) {
        panic!("{violation}");
    }
    let runs: Vec<(OutlivedCut, Early)> = outcomes.into_iter().flatten().collect();
    let shapes = || runs.iter().map(|((replaced, ..), _)| replaced);
    println!(
        "move (b): {seeds} seeds, a cut of {:?}: node 3 led on for {}. The entry in the place of \
         its own committed {} after the cut, on {} seeds by the first leader after it. Node 3 \
         asked whether it is out {} after the cut, and deleted its replica {} after the heal",
        superseded::stretch(),
        spread(shapes().filter_map(|replaced| replaced.led_on)),
        spread(shapes().map(|replaced| replaced.after)),
        shapes().filter(|replaced| replaced.by_the_first).count(),
        spread(shapes().filter_map(|replaced| replaced.asked)),
        spread(runs.iter().map(|((_, late, ..), _)| *late)),
    );
    let (mut judged, mut incoming) = (Judged::default(), IncomingJudged::default());
    let departed = runs.iter().flat_map(|((.., departed), _)| departed);
    println!("{}", departures("move (b)", departed));
    for ((_, _, judged_here, _), _) in &runs {
        judged += judged_here.0;
        incoming += judged_here.1;
    }
    println!("move (b): the correct node: {judged}");
    println!("move (b): the correct node: {incoming}");
    let early: Vec<Duration> = runs.iter().filter_map(|(_, early)| (*early)?).collect();
    println!(
        "move (b): GcBeforeRemovalCommitted: check 14 on all of {share} seeds, and check 23. On {} \
         node 3 deleted its replica before any replica applied a descriptor that leaves it out, by \
         {}. On the other {} only the answer was missing",
        early.len(),
        spread(early.iter().copied()),
        share.min(seeds) - early.len() as u64,
    );
}

/// What one seed of a move that is begun again leaves to print.
// D-234
struct Again {
    stage: Stage,
    built: retried::Built,
    /// How often node 4 was occupied, and for how long the operator waited for it.
    occupied: Option<(usize, Duration)>,
    /// Whether the first move left node 4 with a replica of X, in the end.
    made: bool,
    /// How often the operator reached nobody before it began again.
    unavailable: usize,
    /// The longest that it took of the bound.
    took: Duration,
    departed: Vec<Departed>,
    judged: (Judged, IncomingJudged),
}

/// A move whose leader crashes while it feeds the incoming node, on one seed and the correct
/// operator. It says that the move came to nothing, begins it again, and the second one is done.
/// Every check passed to the run's end, and with `compare` the folds are compared too.
// D-234
fn a_lost_move_is_begun_again(seed: u64, compare: bool) -> Result<Again, String> {
    use ananke_env::RebalancePhase::{Abandoned, Began, Done};
    let system = "the correct operator";
    let run = retried::crash_feeding(seed, RangeVariants::correct());
    let built = run.built()?;
    let phases = run.phases();
    if phases != [Began, Abandoned, Began, Done] {
        return Err(format!("seed {seed}: the operator said {phases:?}"));
    }
    let (occupied, made) = (run.occupied(), run.made_by_the_first());
    if occupied.is_some() != made {
        return Err(format!(
            "seed {seed}: that the first move left node 4 a replica of X is {made}, and that it was \
             occupied is {occupied:?}"
        ));
    }
    let incoming = run.checked()?;
    if compare {
        compare_moves_folds(system, (seed, &run.records), None)?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    let (took, ended) = invariants::folded_for_moves(&run.records).moves_ended();
    if ended != 2 {
        return Err(format!(
            "seed {seed}: the bound judged {ended} moves, not two"
        ));
    }
    let nobody = |said: &&(ananke_env::Instant, Said)| said.1 == Said::Unavailable;
    Ok(Again {
        stage: run.stage,
        built,
        occupied,
        made,
        unavailable: run.said.iter().filter(nobody).count(),
        took,
        departed: r#move::departed(&run.records),
        judged: (invariants::judged(&run.records), incoming),
    })
}

/// The same under `MoveNeverRetried`: the operator begins once and says no more, and the bound on a
/// move is the verdict. No other fold says a word, and no Raft check.
// D-234
fn a_move_that_nobody_ends_is_caught(seed: u64, compare: bool) -> Result<(), String> {
    let system = "MoveNeverRetried";
    let variants = RangeVariants::of(&[RangeVariant::MoveNeverRetried]);
    let run = retried::crash_feeding(seed, variants);
    run.built()?;
    let phases = run.phases();
    let said: Vec<(Fold, String)> = invariants::folded_for_moves(&run.records)
        .ends()
        .into_iter()
        .filter_map(|(fold, verdict)| verdict.err().map(|words| (fold, words)))
        .collect();
    let (raft, verdict) = (run.raft_checks().verdict(), run.check());
    let [(Fold::MoveBound, words)] = &said[..] else {
        return Err(format!(
            "seed {seed}: under {system} the folds in violation are {said:?}, and the operator \
             said {phases:?}"
        ));
    };
    let begun = "to move range 2 from node 3 to node 4 at ";
    if phases != [ananke_env::RebalancePhase::Began]
        || !words.contains(begun)
        || raft.is_err()
        || verdict != Err(format!("seed {seed}: {words}"))
    {
        return Err(format!(
            "seed {seed}: under {system} the operator said {phases:?}, the bound {words:?}, the \
             Raft checks {raft:?} and the verdict is {verdict:?}"
        ));
    }
    if compare {
        compare_moves_folds(
            system,
            (seed, &run.records),
            [(Fold::MoveBound, &words[..])],
        )?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    Ok(())
}

/// A move that comes to nothing (SHARD.md §7, step 6), on every seed. X's leader crashes at a drawn
/// instant of the feeding of node 4. The operator traces the move `abandoned`, begins it again as
/// soon as node 4 is free, and the second one is done. `MoveNeverRetried` says nothing: the bound of
/// §8 on a move, on every seed. So the variant runs [`high_rate_share`] of the seeds.
// D-234
#[test]
fn a_move_whose_leader_crashed_is_given_up_and_begun_again() {
    let (seeds, share) = (seeds(), high_rate_share());
    let compared = range_folds_compared();
    let outcomes: Vec<Result<Again, String>> = sweep(seeds, |seed| {
        let compare = seed < compared;
        let again = a_lost_move_is_begun_again(seed, compare)?;
        if seed < share {
            a_move_that_nobody_ends_is_caught(seed, compare)?;
        }
        Ok(again)
    });
    let failed: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    if let Err(violation) = verdict(&failed) {
        panic!("{violation}");
    }
    let runs: Vec<Again> = outcomes.into_iter().flatten().collect();
    for stage in [
        Stage::BeforeTheFirstChunk,
        Stage::InTheMiddle,
        Stage::Installed,
    ] {
        let of: Vec<&Again> = runs.iter().filter(|run| run.stage == stage).collect();
        let mut waits: Vec<Duration> = of.iter().filter_map(|run| Some(run.occupied?.1)).collect();
        waits.sort_unstable();
        println!(
            "move (retried): {stage:?} on {} seeds, the crash {} after the change was accepted, \
             with {:?} to {:?} chunks at node 4. The first move left it a replica on {}, and it \
             was occupied on {}, for at most {:?} refusals: {}",
            of.len(),
            spread(of.iter().map(|run| run.built.after)),
            of.iter().map(|run| run.built.chunks).min(),
            of.iter().map(|run| run.built.chunks).max(),
            of.iter().filter(|run| run.made).count(),
            waits.len(),
            of.iter().filter_map(|run| Some(run.occupied?.0)).max(),
            percentiles(&waits)
        );
    }
    let mut took: Vec<Duration> = runs.iter().map(|run| run.took).collect();
    took.sort_unstable();
    println!(
        "move (retried): the operator took {} of the bound's {:?}, and reached nobody {} times \
         before a second beginning",
        percentiles(&took),
        invariants::MOVE_BOUND,
        runs.iter().map(|run| run.unavailable).sum::<usize>()
    );
    let departed = runs.iter().flat_map(|run| &run.departed);
    println!("{}", departures("move (retried)", departed));
    let (mut judged, mut incoming) = (Judged::default(), IncomingJudged::default());
    for run in &runs {
        judged += run.judged.0;
        incoming += run.judged.1;
    }
    println!("move (retried): the correct operator: {judged}");
    println!("move (retried): the correct operator: {incoming}");
    println!("move (retried): MoveNeverRetried: the bound on a move on all of {share} seeds");
}

/// What [`a_durable_removal_stays`] gives back.
type Stays = (Window, (Judged, IncomingJudged), Vec<Departed>);

/// Shape (c) of `sim/move.rs` on one seed, on the correct node: what the crash's window held,
/// once every check passed to the run's end, the removal was traced at its switch and the start
/// after the crash stated no replica of X. What the checks had to judge is with it, check 13
/// last. With `compare` the folds are compared too, and none is in violation.
// D-167
// D-216: what the checks had to judge.
// D-234: and how long after the removal had committed node 3 deleted its replica.
fn a_durable_removal_stays(seed: u64, leaves: Leaves, compare: bool) -> Result<Stays, String> {
    let system = "the correct collection";
    let run = collecting::crash_collecting(seed, leaves, RangeVariants::correct());
    let window = run.window()?;
    let incoming = run.checked()?;
    run.removed_at_its_switch()?;
    if window.back {
        return Err(format!(
            "seed {seed}: node 3 is back with X, and no check said so"
        ));
    }
    if compare {
        compare_moves_folds(system, (seed, &run.records), None)?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    let judged = invariants::judged(&run.records);
    Ok((window, (judged, incoming), r#move::departed(&run.records)))
}

/// The same under `RemovalNotDurable`. Where the start after the crash states X again check 21
/// says so, and where it does not every check passes. No other fold of the range layer says a
/// word either way, and no Raft check: the replica is what the node had, and the mark beside it
/// is asked by nobody while it is there.
// D-167
fn an_unsynced_removal_is_undone_or_not(
    seed: u64,
    leaves: Leaves,
    compare: bool,
) -> Result<Window, String> {
    let system = "RemovalNotDurable";
    let variants = RangeVariants::of(&[RangeVariant::RemovalNotDurable]);
    let run = collecting::crash_collecting(seed, leaves, variants);
    let window = run.window()?;
    // Check 21 goes by the incarnation (D-216), and node 3's replica of X is the bootstrap's.
    let words = format!(
        "removal durability: node 3 recovered range {FIRST_RANGE} at incarnation 1, which it had \
         removed"
    );
    let caught = window.back.then_some((Fold::RemovalDurability, &words[..]));
    // D-224: with what waited until the run's end.
    let said: Vec<(Fold, String)> = invariants::folded_for_moves(&run.records)
        .ends()
        .into_iter()
        .filter_map(|(fold, verdict)| verdict.err().map(|words| (fold, words)))
        .collect();
    let said: Vec<(Fold, &str)> = said
        .iter()
        .map(|(fold, words)| (*fold, &words[..]))
        .collect();
    let raft = run.raft_checks().verdict();
    let verdict = match caught {
        Some((_, words)) => Err(format!("seed {seed}: {words}")),
        None => Ok(()),
    };
    if said != Vec::from_iter(caught) || raft.is_err() || run.check() != verdict {
        return Err(format!(
            "seed {seed}: {leaves:?}: under {system} node 3 is back with X: {}. The folds in \
             violation are {said:?}, the Raft checks said {raft:?} and the run's verdict is {:?}",
            window.back,
            run.check()
        ));
    }
    if compare {
        compare_moves_folds(system, (seed, &run.records), caught)?;
        compare_moves_raft_checks(system, (seed, &run.records), [Ok(()), Ok(())])?;
    }
    Ok(window)
}

/// Shape (c) of `sim/move.rs` (SHARD.md §10) on every seed, by one way to the proof. X moves from
/// node 3 to node 4, and node 3 crashes within five milliseconds of the removal of its replica.
/// On the correct node the removal is durable where it is traced: node 3 starts without X, with
/// the mark that it left it, and every check passes. `RemovalNotDurable` leaves the deletion
/// unsynced. The crash can undo it, and node 3 then starts with the replica that it said it had
/// removed: check 21. It does on about half of the runs, so the variant runs [`high_rate_share`]
/// of the seeds and the correct node all of them. Another sync of node 3's log would save the
/// deletion, so how often there was one is printed beside the catch. On the seeds the tier
/// compares, each arm compares every fold of the range layer at eight prefixes, and the Raft
/// checks too.
// D-167
fn a_crash_at_a_collection_undoes_only_an_unsynced_removal(leaves: Leaves) {
    let (seeds, share) = (seeds(), high_rate_share());
    let compared = range_folds_compared();
    // D-216: how often the checks that can have nothing to judge had something.
    let asked = std::sync::Mutex::new((Judged::default(), IncomingJudged::default()));
    let all_departed = std::sync::Mutex::new(Vec::new());
    let outcomes: Vec<Result<[Option<Window>; 2], String>> = sweep(seeds, |seed| {
        let compare = seed < compared;
        let (durable, (judged, incoming), departed) =
            a_durable_removal_stays(seed, leaves, compare)?;
        {
            let mut sums = tally(&asked);
            sums.0 += judged;
            sums.1 += incoming;
        }
        tally(&all_departed).extend(departed);
        let unsynced =
            (seed < share).then(|| an_unsynced_removal_is_undone_or_not(seed, leaves, compare));
        Ok([Some(durable), unsynced.transpose()?])
    });
    let failed: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    if let Err(violation) = verdict(&failed) {
        panic!("{violation}");
    }
    let (judged, incoming) = asked.into_inner().unwrap();
    println!("move (c): {leaves:?}, the correct node: {judged}");
    println!("move (c): {leaves:?}, the correct node: {incoming}");
    let departed = all_departed.into_inner().unwrap();
    println!(
        "{}",
        departures(&format!("move (c), {leaves:?}"), departed.iter())
    );
    let windows: Vec<[Option<Window>; 2]> = outcomes.into_iter().flatten().collect();
    let starts_with_x = |arm: usize, system: &str| {
        let of: Vec<Window> = windows.iter().filter_map(|seed| seed[arm]).collect();
        let back: Vec<usize> = (0..of.len()).filter(|seed| of[*seed].back).collect();
        println!(
            "move (c): {leaves:?}, {system}, {} seeds: node 3 collected X {} after it was free to, \
             and crashed {} later. A server had refused its question {} times. Its log was synced \
             in between on {} seeds. It started with X again on {}, the lowest {:?}",
            of.len(),
            spread(of.iter().map(|window| window.waited)),
            spread(of.iter().map(|window| window.lived)),
            of.iter().map(|window| window.refused).sum::<usize>(),
            of.iter().filter(|window| window.syncs > 0).count(),
            back.len(),
            &back[..back.len().min(10)]
        );
        back.len()
    };
    starts_with_x(0, "the correct node");
    let caught = starts_with_x(1, "RemovalNotDurable");
    assert!(
        caught > 0,
        "{leaves:?}: check 21 never caught RemovalNotDurable"
    );
}

/// Node 3 is cut off through the move, so its own descriptor names it still and only the answer
/// of a later generation proves that it is out.
// D-167
#[test]
fn a_node_cut_off_through_its_removal_crashes_at_its_collection_and_stays_without_the_replica() {
    a_crash_at_a_collection_undoes_only_an_unsynced_removal(Leaves::CutOff);
}

/// Node 3 stays connected and applies the change that drops it, so an answer of the generation
/// that it holds is enough.
// D-167
#[test]
fn a_node_that_applied_its_removal_crashes_at_its_collection_and_stays_without_the_replica() {
    a_crash_at_a_collection_undoes_only_an_unsynced_removal(Leaves::Connected);
}

/// The least and the most of `times`, and their median, as text.
fn spread(times: impl Iterator<Item = Duration>) -> String {
    let mut times: Vec<Duration> = times.collect();
    times.sort_unstable();
    let last = times.len() - 1;
    format!(
        "{:?} to {:?} ({:?} at the median)",
        times[0],
        times[last],
        times[last / 2]
    )
}

/// On how many seeds a frame of X's snapshot was dropped and an append of X delivered.
fn both_ways(traffic: impl Iterator<Item = (usize, usize)>) -> usize {
    traffic
        .filter(|(dropped, delivered)| *dropped > 0 && *delivered > 0)
        .count()
}

use ananke_sim::r#move::replaying::{Did, ReplayedSplit, replay_a_split};

/// What check 8 says of node 4's right half in `run`, up to the reference: node 4 was no voter of
/// X at the split.
// D-228
fn made_by_no_voter(run: &ReplayedSplit) -> Result<String, String> {
    let learner = run.learner()?;
    Ok(format!(
        "one owner per key: node 4 made right half {} at range {FIRST_RANGE}'s split at index {}, \
         where the voters of range {FIRST_RANGE} were [1, 2, 3] (",
        learner.right, learner.split
    ))
}

/// A move of X just after X has split (`sim/move.rs`): node 4 is fed a checkpoint from before the
/// split and applies the split, at whose index it is no voter yet. The correct node deletes the
/// right half's keys there and makes no replica, and passes every check. The range layer's folds
/// are compared one by one too, on [`range_folds_compared`]'s seeds, and none is in violation.
// D-228
#[test]
fn a_learner_that_replays_a_split_deletes_the_right_half_and_makes_none() {
    let (seeds, compared) = (seeds(), range_folds_compared());
    let outcomes = sweep(seeds, |seed| -> Result<IncomingJudged, String> {
        let run = replay_a_split(seed, RangeVariants::correct());
        let incoming = run.check()?;
        let learner = run.learner()?;
        let right = Did {
            deleted: true,
            made: false,
        };
        if learner.did != right || incoming.voters != 1 {
            return Err(format!("seed {seed}: node 4: {learner:?}, and {incoming}"));
        }
        if seed < compared {
            let system = "the correct node on a replayed split";
            compare_moves_folds(system, (seed, &run.records), None)?;
        }
        Ok(incoming)
    });
    let mut incoming = IncomingJudged::default();
    for outcome in outcomes {
        incoming += outcome.unwrap_or_else(|why| panic!("{why}"));
    }
    println!("move, the replayed split: {seeds} seeds, node 4 made no right half; {incoming}");
}

/// Check 8's clause on a node that is no voter, against `SplitCreatesRightOnNonVoter` (SHARD.md
/// §10, §12) on the same run: node 4 makes the right half and deletes nothing. The clause is the
/// first violation of the run on every seed, and on [`range_folds_compared`]'s seeds the only fold
/// of the range layer in violation.
// D-228
#[test]
fn a_learner_that_makes_the_right_half_of_a_split_is_caught_by_check_8() {
    let (seeds, compared) = (high_rate_share(), range_folds_compared());
    let variant = RangeVariants::of(&[RangeVariant::SplitCreatesRightOnNonVoter]);
    let outcomes = sweep(seeds, |seed| -> Result<(), String> {
        let system = "SplitCreatesRightOnNonVoter";
        let run = replay_a_split(seed, variant);
        let learner = run.learner()?;
        let wrong = Did {
            deleted: false,
            made: true,
        };
        let caught = format!("seed {seed}: {}", made_by_no_voter(&run)?);
        let said = run.check().map(|_| ());
        let words = match &said {
            Err(why) if learner.did == wrong && why.starts_with(&caught) => {
                why.trim_start_matches(&format!("seed {seed}: ")).to_owned()
            }
            _ => return Err(format!("seed {seed}: {system}: {learner:?}, and {said:?}")),
        };
        if seed < compared {
            let tripped = Some((Fold::NonVoterSplit, words.as_str()));
            compare_moves_folds(system, (seed, &run.records), tripped)?;
        }
        Ok(())
    });
    if let Err(violation) = verdict(&outcomes) {
        panic!("{violation}");
    }
    println!("move, the replayed split: {seeds} seeds, the variant caught by check 8 on every one");
}
