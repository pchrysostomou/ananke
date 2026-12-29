//! `sim/split.rs` under the sweep (SHARD.md §10, §12): directed shapes about a split, on
//! four nodes, nodes 1 to 3 the bootstrap nodes and node 4 a node that joins and holds
//! nothing: (i), *overlap*, (ii), *vote*, and (iii), *crash*.
//!
//! Shape (i), at every tier (D-110): the correct system passes every seed, and on
//! every seed the shape is built, its premise holds, and while the limit held a chunk of
//! R's stream reached `x` while a chunk of P's was dropped as oversized; `x` refused R's
//! install for overlap, R's leader waited a minimum election timeout each time before it
//! streamed again, from the same checkpoint, and `x` made R once its P had moved off R's
//! span. Under `SnapshotOverlapsReplica` the shape is built too, and check 8's overlap
//! clause trips on every seed at `x`'s `RangeCreated { cause: snapshot }` of R. And (i)
//! with R split again under the limit (#180's review, B1): on every seed a refused stream
//! of R's pre-split checkpoint ends its wait in a fresh take, none does before R's split,
//! and `x` makes R over its post-split span.
//!
//! What it asserts, at every tier (SHARD.md §12, Stage C's exit): the correct system
//! passes every seed — checks 1 to 4, the range layer's folds and no node stopped — and
//! on every seed the shape is built, its premise holds — `x`'s P got past the split by
//! P's snapshot alone, and `x` made no right half but by a snapshot — and a pre-vote or
//! vote request of the right half reached the cut-off follower `x` before `x`'s creation
//! of it. Under
//! `UninitialisedReplicaVotes` the shape is built too, and `x`'s placeholder grants the
//! right half's remaining replica its vote on every seed, and check 20 catches it on every
//! seed.
//!
//! Q10's late copy as far as a split reaches it, at every tier (PROPOSED D-147): a write
//! refused at apply in P, resent under a fresh `seq` and applied in R, and copies of its
//! bytes delivered to P's leader inside and past its record's window, to P's next leader
//! and to a node without P. On the correct node each copy that reaches a replica of P is
//! refused at receipt, none is proposed, and the write takes effect once. Under
//! `TrustStaleDescriptor`, which skips the receipt check, the leader's record holds the copy
//! inside the window and the apply check refuses the copies past it; with `ApplyIgnoresSpan`
//! beside it the write takes effect on every seed at its own entry and again at each copy
//! past the window. The copy after R merges back into P, which only the record stops, is
//! Stage E's.
//!
//! Shape (iii), at every tier (D-179): node 4 crashes at the sync that makes its apply of a split
//! durable, on every seed, comes back with both halves, and a client with the route from before
//! the split and one with the new routes are served by both. Under
//! `SplitNotAtomicWithDescriptor` (D-181) it comes back with P as it was before the split, and a
//! write that the old route takes is lost.
//!
//! `sim/split/restated.rs`, at every tier (D-232): P's leader crashes with the split on its disk
//! and before it has traced it, with both followers down. On every seed it comes back, votes in
//! the right half and tells the meta range of the left one, and checks 20 and 16 take that for
//! what it is.
// D-109: `sim/split.rs` (ii).
// D-110: `sim/split.rs` (i).
// PROPOSED(D-147): Q10's late copy as far as a split reaches it.
// D-179: shape (iii).
// D-181: shape (iii) under `SplitNotAtomicWithDescriptor`.
// D-232: a leader that comes back with a split no node has traced.

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{ApplyEffect, Environment, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::Command;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::client::RangedRequest;
use ananke_shard::invariants::{self, FirstCopies, Fold, Judged, What, found_plainly};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::shard::moves::placements;
use ananke_sim::split::crash::{Recovered, SplitCrash, crash_splitting};
use ananke_sim::split::first_copy::{self, FirstCopyLost, run_by_a_deletion, run_by_a_snapshot};
use ananke_sim::split::placeholder::{
    AFTER_THE_LOSS, ANSWERED_WITHIN, Between, LEADER_WITHIN, LONG_STREAM, MOST_OFFICES,
    MOST_OFFICES_LONG, SLOW_DISKS, SLOWEST_DISK, Stood, run_long, run_lost_and_behind,
    run_slow_disk, run_slow_disk_whole, run_two_candidates,
};
use ananke_sim::split::restated::{self, Order, Restated, crash_before_the_trace};
use ananke_sim::{
    lin, r#move, raft, seeds, split, sweep, tally, variant_violation, verdict, write_trace,
};

/// The right half's votes and pre-votes `x` granted before `x` created the right half:
/// none on the correct system, which keeps a placeholder there and grants nothing.
fn grants_by_x_before_its_creation(report: &split::Report) -> usize {
    let Some((_, right)) = report.split else {
        return 0;
    };
    let created = report.x_created_right_at();
    report
        .records
        .iter()
        .enumerate()
        .filter(|(at, record)| {
            created.is_none_or(|created| *at < created)
                && record.node.map(|node| u64::from(node.get())) == Some(report.x)
                && matches!(
                    &record.event,
                    TraceEvent::RaftVote { range, granted: true, .. } if *range == right
                )
        })
        .count()
}

/// How long after the heal `x` created the right half, in milliseconds, if it did.
fn created_after_heal(report: &split::Report) -> Option<u64> {
    let created = report.x_created_right_at()?;
    let healed = report.healed?;
    Some(
        report.records[created]
            .at
            .duration_since(healed)
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX),
    )
}

/// The right half has its first leader before a minimum election timeout has passed since its
/// second replica was made. One replica asks for pre-votes from the start (Q21), and the
/// others grant them: they begin in a term above 0, but they have never run, so they have no
/// promise to keep as a server that starts has (D-215).
///
/// # Errors
///
/// How long it took, or that a replica or the leader is missing.
// D-215
fn the_right_half_elects_at_once(report: &split::Report) -> Result<(), String> {
    let (_, right) = report.split.ok_or("no split")?;
    let mut made = report.records.iter().filter(
        |record| matches!(&record.event, TraceEvent::RangeCreated { range, .. } if *range == right),
    );
    let elected = report.records.iter().find(
        |record| matches!(&record.event, TraceEvent::RaftLeader { range, .. } if *range == right),
    );
    let took = made
        .nth(1)
        .zip(elected)
        .map(|(second, elected)| elected.at.duration_since(second.at));
    if took.is_some_and(|took| took < raft::ELECTION_MIN) {
        return Ok(());
    }
    Err(format!(
        "seed {}: the right half has its first leader {took:?} after its second replica was made, \
         where a replica that keeps no promise votes at once (SHARD.md §5, Q21)",
        report.seed
    ))
}

/// Shape (ii) on the correct system, every seed of the tier: `x`'s placeholder votes, since
/// its engine has never held the right half. So the right half has a leader while the node that
/// led it is down, and that leader brings `x` its replica.
// D-251
#[test]
fn every_seed_of_the_vote_shape_passes_on_the_correct_node() {
    vote_shape(RangeVariants::correct(), |report| {
        let (Some(crash), Some((_, right))) = (report.healed, report.split) else {
            return Err(format!("seed {}: no split or no heal", report.seed));
        };
        let back = report.records.iter().position(|record| {
            record.at > crash && matches!(record.event, TraceEvent::RangesRestated { .. })
        });
        let led = report.records.iter().position(|record| {
            record.at > crash
                && matches!(&record.event, TraceEvent::RaftLeader { range, .. } if *range == right)
        });
        let granted = grants_by_x_before_its_creation(report);
        let created = report.x_created_right_at();
        let while_down = |at: Option<usize>| at.is_some_and(|at| back.is_none_or(|back| at < back));
        if granted > 0 && while_down(led) && while_down(created) {
            return Ok(());
        }
        Err(format!(
            "seed {}: with one node of three down the right half has its leader at record {led:?} \
             and node {} its replica at {created:?}, after {granted} grants of its placeholder; \
             the crashed node was back at {back:?} (SHARD.md §5, Q22)",
            report.seed, report.x
        ))
    });
}

/// Shape (ii) as it was before a placeholder voted, every seed of the tier: the run passes its
/// checks, the shape is built and a vote request of the right half reached `x` before `x`
/// created it, and `x` granted none of them. `x`'s right half comes once the crashed
/// node is back and the right half elects without `x`, from that leader's stream to `x`'s
/// placeholder: measured before it was asserted, on the first seeds, 2.1 to 2.6 s after
/// the heal, past the ten maximum election timeouts the crashed node is down for.
// D-251
#[test]
fn every_seed_of_the_vote_shape_waits_for_the_crashed_node_where_no_placeholder_votes() {
    let silent = RangeVariants::of(&[RangeVariant::PlaceholderNeverVotes]);
    vote_shape(silent, |report| {
        match grants_by_x_before_its_creation(report) {
            0 => Ok(()),
            granted => Err(format!(
                "seed {}: node {} granted the right half {granted} votes or pre-votes before it \
                 created the right half, where its placeholder votes for nobody (SHARD.md §5, Q22)",
                report.seed, report.x
            )),
        }
    });
}

/// Shape (ii) under `variants`, every seed of the tier: the run passes its checks, the shape is
/// built and `also` holds of it. Before the cut's end the other two elect the right half's first
/// leader at once: over a thousand seeds this took 22 ms at the median and 35 ms at most, from
/// when the second of them was made (D-215).
fn vote_shape(variants: RangeVariants, also: impl Fn(&split::Report) -> Result<(), String> + Sync) {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| {
        let report = split::run(seed, variants);
        let had = invariants::judged(&report.records);
        // D-251: a leader counts no answer that says more than its own log holds.
        assert_eq!(
            had.beyond, 0,
            "seed {seed}: an answer said more than its leader's log holds"
        );
        *tally(&judged) += had;
        let shaped = report.check().and_then(|()| report.shape());
        let outcome = shaped.and_then(|()| also(&report));
        let outcome = outcome.and_then(|()| the_right_half_elects_at_once(&report));
        if outcome.is_err() {
            write_trace(&format!("split-vote-{seed}"), &report.jsonl());
        }
        (outcome, created_after_heal(&report))
    });
    let created: Vec<u64> = outcomes.iter().filter_map(|(_, at)| *at).collect();
    println!("split (ii): {}", judged.into_inner().unwrap());
    println!(
        "split (ii): {seeds} seeds, x created the right half on {} of them, {} to {} ms after \
         the heal",
        created.len(),
        created.iter().min().copied().unwrap_or(0),
        created.iter().max().copied().unwrap_or(0)
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("every seed of shape (ii) passes");
}

/// Shape (ii) under `UninitialisedReplicaVotes`, every seed of the tier: the shape is
/// built, and `x`'s placeholder grants the right half's remaining replica a pre-vote or a
/// vote before `x` holds the right half — the injection, on every seed, which a sweep that
/// passed could otherwise not show it had made. With the placeholder's vote the right
/// half elects without the crashed node, so `x` gets its right half well inside the ten
/// maximum election timeouts the correct system waits. Check 20 trips on every seed, a
/// placeholder's grant (D-109 §3), and the correct system's test beside it holds
/// check 20 green on every seed through the run's verdict.
#[test]
fn a_placeholder_that_grants_votes_grants_one_on_every_seed_of_the_vote_shape() {
    let seeds = seeds();
    let outcomes = sweep(seeds, |seed| {
        let report = split::run(
            seed,
            RangeVariants::of(&[RangeVariant::UninitialisedReplicaVotes]),
        );
        let granted = grants_by_x_before_its_creation(&report);
        let outcome = report.shape().and_then(|()| {
            if granted > 0 {
                Ok(())
            } else {
                Err(format!(
                    "seed {seed}: under UninitialisedReplicaVotes node {}'s placeholder granted \
                     the right half nothing before it created it, so the variant was not \
                     injected on this seed",
                    report.x
                ))
            }
        });
        // And check 20 catches it, on every seed: the fold's own verdict, a placeholder's
        // grant (D-109 §3).
        let outcome = outcome.and_then(|()| {
            match invariants::folded(&report.records).verdict_of(Fold::PlaceholderGrants) {
                Err(words) if words.contains("from its placeholder") => Ok(()),
                Err(words) => Err(format!(
                    "seed {seed}: check 20 tripped on a grant that was not a placeholder's: \
                     {words}"
                )),
                Ok(()) => Err(format!(
                    "seed {seed}: under UninitialisedReplicaVotes node {}'s placeholder granted \
                     {granted} votes or pre-votes and check 20 did not trip",
                    report.x
                )),
            }
        });
        (outcome, granted)
    });
    let granted: usize = outcomes.iter().map(|(_, granted)| granted).sum();
    println!(
        "split (ii) under UninitialisedReplicaVotes: {seeds} seeds, {granted} grants by x's \
         placeholder in all"
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("the variant is injected on every seed of shape (ii)");
}

/// Exactly three bootstrap nodes (SHARD.md §2; Q7, Q32): a node configured with any
/// other number stops at the top of its start, before it opens its store or binds its
/// socket, and says why. Five, as `sim/install.rs` configured before the placeholders,
/// and two, and three with one named twice. A bind leaves no trace of its own, so what
/// is asserted is what one would lead to: the node sends nothing, opens no WAL and
/// spawns no task of its own, and creates or restates no replica. The same harness with
/// `[1, 2, 3]` is the control: that node starts, creates its replicas and sends, so the
/// harness tells a node that stopped from one that did not.
// D-109: exactly three bootstrap nodes, enforced.
#[test]
fn a_node_configured_with_other_than_three_bootstrap_nodes_stops_and_says_why() {
    // What the harness saw of a node configured with `bootstrap`: its failures, and
    // whether it sent a message, opened a WAL, spawned a task beside the harness's own
    // and created or restated a replica.
    let started = |bootstrap: &[u64]| {
        let mut sim = Sim::new(SimConfig::new(1));
        let node = sim.add_node();
        let mut config = split::server_config(1, RangeVariants::correct());
        config.bootstrap = bootstrap.iter().copied().map(ServerId).collect();
        let env = sim.env(node);
        let inner = env.clone();
        env.spawn("node", async move {
            let _ = ananke_shard::server::run(inner, config).await;
        });
        sim.run_for(std::time::Duration::from_millis(500));
        let trace = sim.trace();
        let failed: Vec<String> = trace
            .iter()
            .filter_map(|record| match &record.event {
                TraceEvent::RaftServerFailed { reason, .. } => Some(reason.clone()),
                _ => None,
            })
            .collect();
        let any = |what: &dyn Fn(&TraceEvent) -> bool| trace.iter().any(|r| what(&r.event));
        let sent = any(&|event| matches!(event, TraceEvent::MessageSent { .. }));
        let opened = any(&|event| matches!(event, TraceEvent::WalSegmentOpened { .. }));
        let spawned =
            any(&|event| matches!(event, TraceEvent::TaskSpawned { name, .. } if *name != "node"));
        let replicas = any(&|event| {
            matches!(
                event,
                TraceEvent::RangeCreated { .. } | TraceEvent::RangesRestated { .. }
            )
        });
        (failed, sent, opened, spawned, replicas)
    };
    for bootstrap in [vec![1, 2, 3, 4, 5], vec![1, 2], vec![1, 2, 2]] {
        let (failed, sent, opened, spawned, replicas) = started(&bootstrap);
        assert_eq!(
            failed.len(),
            1,
            "a node configured with the bootstrap nodes {bootstrap:?} did not stop once: \
             {failed:?}"
        );
        assert!(
            failed[0].contains("exactly 3"),
            "the node's failure does not say why: {}",
            failed[0]
        );
        assert!(
            !sent && !opened && !spawned && !replicas,
            "a node configured with the bootstrap nodes {bootstrap:?} got past the top of its \
             start before it stopped: sent {sent}, opened a WAL {opened}, spawned a task \
             {spawned}, created or restated a replica {replicas}"
        );
    }
    // The control: three bootstrap nodes, and the same harness sees the node start.
    let (failed, sent, opened, spawned, replicas) = started(&[1, 2, 3]);
    assert!(
        failed.is_empty() && sent && opened && spawned && replicas,
        "a node configured with the bootstrap nodes [1, 2, 3] did not start as the harness \
         expects: failures {failed:?}, sent {sent}, opened a WAL {opened}, spawned a task \
         {spawned}, created or restated a replica {replicas}"
    );
}

/// The span of `values`, as "min to max".
fn span_of(values: &[usize]) -> String {
    format!(
        "{} to {}",
        values.iter().min().copied().unwrap_or(0),
        values.iter().max().copied().unwrap_or(0)
    )
}

/// What one correct run of shape (i) measured: R's and P's largest chunk frames toward
/// `x`, R's and P's chunks across the limit, `x`'s refusals for overlap, R's leader's
/// waits, and how long after the lift `x` made R.
#[derive(Default)]
struct OverlapMeasured {
    right_frame: usize,
    parent_frame: usize,
    delivered: usize,
    dropped: usize,
    refusals: usize,
    waits: usize,
    made_after_lift: u64,
}

/// Shape (i) on the correct system, every seed of the tier (SHARD.md §12, Stage C's exit;
/// D-110): the run passes its checks and the shape is built, its premise held and
/// across the limit a chunk of R's stream reached `x` while a chunk of P's was dropped as
/// oversized. And the overlap rule's mechanism, on every seed: `x` refused R's install for
/// overlap while its P still covered R's span; each refusal ended R's leader's stream, and
/// the leader streamed again only after a minimum election timeout, from the same
/// checkpoint, R having split nothing since it took it (`RaftSnapshotRestream { retake:
/// false }`); and once `x`'s P was installed past the split, `x` made R by a snapshot.
///
/// The frame-length limit is measured here, every tier printing R's largest chunk frame
/// toward `x` and P's, and asserted between them on every seed: a limit at or below R's
/// largest frame would drop R's stream too, and one at or above P's would let P's through.
#[test]
fn every_seed_of_the_overlap_shape_passes_on_the_correct_node() {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_overlap(seed, RangeVariants::correct());
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        let mut measured = OverlapMeasured::default();
        let outcome = report
            .check()
            .and_then(|()| report.shape())
            .and_then(|()| overlap_mechanism(&report, &mut measured));
        if outcome.is_err() {
            write_trace(&format!("split-overlap-{seed}"), &report.jsonl());
        }
        (outcome, measured)
    });
    let pick = |what: fn(&OverlapMeasured) -> usize| -> Vec<usize> {
        outcomes
            .iter()
            .map(|(_, measured)| what(measured))
            .collect()
    };
    println!("split (i): {}", judged.into_inner().unwrap());
    println!(
        "split (i): {seeds} seeds under a limit of {} bytes toward x: R's largest chunk frame \
         {} bytes, P's {} bytes; across the limit R's chunks delivered {} and P's dropped as \
         oversized {}; x's refusals for overlap {}; R's leader's waits {}; x made R {} ms \
         after the lift",
        split::FRAME_LIMIT,
        span_of(&pick(|m| m.right_frame)),
        span_of(&pick(|m| m.parent_frame)),
        span_of(&pick(|m| m.delivered)),
        span_of(&pick(|m| m.dropped)),
        span_of(&pick(|m| m.refusals)),
        span_of(&pick(|m| m.waits)),
        span_of(&pick(
            |m| usize::try_from(m.made_after_lift).unwrap_or(usize::MAX)
        )),
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("the correct node passes every seed of shape (i)");
}

/// The overlap rule's mechanism on one correct run of shape (i), measured into `measured`.
fn overlap_mechanism(report: &split::Report, measured: &mut OverlapMeasured) -> Result<(), String> {
    let (seed, x) = (report.seed, report.x);
    let (_, right) = report.split.ok_or("no split")?;
    measured.right_frame = report.largest_chunk_frame_to_x(right).unwrap_or(0);
    measured.parent_frame = report.largest_chunk_frame_to_x(split::PARENT).unwrap_or(0);
    if !(measured.right_frame < split::FRAME_LIMIT && split::FRAME_LIMIT < measured.parent_frame) {
        return Err(format!(
            "seed {seed}: the limit of {} bytes does not lie between R's largest chunk frame \
             toward node {x}, {} bytes, and P's, {} bytes",
            split::FRAME_LIMIT,
            measured.right_frame,
            measured.parent_frame
        ));
    }
    (measured.delivered, measured.dropped) = report.limited_chunks();
    let refusals = report.overlap_refusals();
    measured.refusals = refusals.len();
    let installed = report
        .x_parent_installed_at()
        .ok_or_else(|| format!("seed {seed}: node {x}'s P was never installed past the split"))?;
    let Some(&first) = refusals.first() else {
        return Err(format!(
            "seed {seed}: node {x} never refused R's install for overlap, so its P never \
             covered R's span when R's stream completed"
        ));
    };
    if first > installed {
        return Err(format!(
            "seed {seed}: node {x}'s first refusal of R for overlap came after its P was \
             installed past the split, when its P no longer covered R's span"
        ));
    }
    let waits = report.waits()?;
    measured.waits = waits.len();
    if waits.is_empty() {
        return Err(format!(
            "seed {seed}: R's leader never ended a wait after an overlap refusal by node {x}"
        ));
    }
    if waits.iter().any(|(_, _, retake)| *retake) {
        return Err(format!(
            "seed {seed}: R's leader retook its checkpoint after an overlap refusal, though R \
             split nothing after it took it"
        ));
    }
    let made = report.x_created_right_at().ok_or_else(|| {
        format!("seed {seed}: node {x} never made R, though its P moved off R's span")
    })?;
    if made < installed {
        return Err(format!(
            "seed {seed}: node {x} made R before its P was installed past the split"
        ));
    }
    let lifted = report.lifted.ok_or("never lifted")?;
    measured.made_after_lift = report.records[made]
        .at
        .duration_since(lifted)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    Ok(())
}

/// Shape (i) under `SnapshotOverlapsReplica`, every seed of the tier (SHARD.md §10, §12;
/// D-110): the shape is built, `x` installs R's snapshot while its P still covers
/// R's span, and check 8's overlap clause trips on every seed at that install's
/// `RangeCreated { cause: snapshot }` — the record at which the fold, fed one record at a
/// time, first reads a violation is that creation, on `x`, of R. The correct system's test
/// beside it holds check 8 green on every seed through the run's verdict.
#[test]
fn a_node_that_installs_every_snapshot_is_caught_by_check_8_on_every_seed_of_the_overlap_shape() {
    let seeds = seeds();
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_overlap(
            seed,
            RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]),
        );
        let outcome = report.shape().and_then(|()| {
            let (_, right) = report.split.ok_or("no split")?;
            let at = report.overlap_tripped_at().ok_or_else(|| {
                format!(
                    "seed {seed}: under SnapshotOverlapsReplica check 8's overlap clause did \
                     not trip"
                )
            })?;
            let record = &report.records[at];
            let on_x = record.node.map(|node| u64::from(node.get())) == Some(report.x);
            if !(on_x
                && matches!(&record.event, TraceEvent::RangeCreated {
                    range, cause: ananke_env::RangeCause::Snapshot, ..
                } if *range == right))
            {
                return Err(format!(
                    "seed {seed}: check 8's overlap clause tripped at {:?}, not at node {}'s \
                     install of R",
                    record.event, report.x
                ));
            }
            match invariants::folded(&report.records).verdict_of(Fold::Overlap) {
                Err(words) if words.starts_with(Fold::Overlap.words()) => Ok(()),
                other => Err(format!(
                    "seed {seed}: check 8's overlap clause over the run said {other:?}"
                )),
            }
        });
        if outcome.is_err() {
            write_trace(&format!("split-overlap-variant-{seed}"), &report.jsonl());
        }
        outcome
    });
    println!(
        "split (i) under SnapshotOverlapsReplica: {seeds} seeds, check 8 caught {} of them at \
         the install's RangeCreated",
        outcomes.iter().filter(|outcome| outcome.is_ok()).count()
    );
    verdict(&outcomes).expect("check 8 catches the variant on every seed of shape (i)");
}

/// What the resplit run's mechanism came to on one seed: R's leader's waits after a
/// refusal of R by `x` that ended before its apply of R's split, those after it that
/// ended in a fresh take, those after the first fresh take that ended in none, and how
/// long after the lift `x` made R over its post-split span.
#[derive(Default)]
struct ResplitMeasured {
    before_split: usize,
    retaken: usize,
    restreamed_after: usize,
    made_after_lift: u64,
}

/// The waits of one resplit run, read off its trace: [`ResplitMeasured`]'s counts, with
/// the record and the leader of the first fresh take.
///
/// # Errors
///
/// A wait that ended in a fresh take before its leader applied R's split: nothing then
/// says the checkpoint predates R's last split.
fn waits_of(
    report: &split::Report,
    measured: &mut ResplitMeasured,
) -> Result<Option<(usize, u64)>, String> {
    let (seed, x) = (report.seed, report.x);
    let (_, right) = report.split.ok_or("no split")?;
    let (index, _) = report.resplit.ok_or("R never split again")?;
    // Each server's apply of R's split, by record index.
    let split_at = |server: u64| {
        report.records.iter().position(|record| {
            record.node.map(|n| u64::from(n.get())) == Some(server)
                && matches!(&record.event, TraceEvent::RangeSplit { range, index: at, .. }
                    if *range == right && *at == index)
        })
    };
    let mut retook = None;
    for (at, record) in report.records.iter().enumerate() {
        let TraceEvent::RaftSnapshotRestream {
            server,
            range,
            to,
            retake,
        } = &record.event
        else {
            continue;
        };
        if *range != right || *to != x {
            continue;
        }
        let after_split = split_at(*server).is_some_and(|split| split < at);
        match (retake, after_split) {
            (true, false) => {
                return Err(format!(
                    "seed {seed}: server {server} retook R's checkpoint after an overlap \
                     refusal before it applied R's split at {index}"
                ));
            }
            (true, true) => {
                measured.retaken += 1;
                retook.get_or_insert((at, *server));
            }
            (false, false) => measured.before_split += 1,
            (false, true) if retook.is_some() => measured.restreamed_after += 1,
            (false, true) => {}
        }
    }
    Ok(retook)
}

/// The record at which `x` made R over its post-split span `[k1, k15)`, by a snapshot.
fn x_made_split_right(report: &split::Report) -> Option<usize> {
    let (_, right) = report.split?;
    let resplit_end = ananke_raft::apply::user_key(split::RESPLIT_KEY.as_bytes());
    report.records.iter().position(|record| {
        record.node.map(|n| u64::from(n.get())) == Some(report.x)
            && matches!(&record.event, TraceEvent::RangeCreated {
                range, cause: ananke_env::RangeCause::Snapshot, end, ..
            } if *range == right && *end == resplit_end)
    })
}

/// The overlap rule's fresh take on one correct run of the resplit shape (D-110,
/// #180's review, B1; #185's review, NB1), measured into `measured`: one wait ended before
/// R's split, in no fresh take; exactly one after it ended in a fresh take, and its
/// leader took R at or past the split; at least one after that ended in none; and `x`
/// made R over `[k1, k15)` after its P moved off R's span.
fn fresh_take(report: &split::Report, measured: &mut ResplitMeasured) -> Result<(), String> {
    let (seed, x) = (report.seed, report.x);
    let (_, right) = report.split.ok_or("no split")?;
    let (index, _) = report.resplit.ok_or("R never split again")?;
    let retook = waits_of(report, measured)?;
    let Some((retook, leader)) = retook else {
        return Err(format!(
            "seed {seed}: no wait after an overlap refusal of R by node {x} ended in a fresh \
             take, though R split at {index} under the limit"
        ));
    };
    if measured.before_split == 0 || measured.retaken != 1 || measured.restreamed_after == 0 {
        return Err(format!(
            "seed {seed}: R's leader's waits after refusals by node {x} were {} before R's \
             split, {} retaken after it and {} after the take not retaken, where the overlap \
             rule asks at least one, exactly one and at least one: a checkpoint retaken at \
             every wait is a loop",
            measured.before_split, measured.retaken, measured.restreamed_after
        ));
    }
    // The fresh take: a take of R by that leader at or past R's split, after the wait.
    // PROPOSED(D-118): a restart restating the record of a take is not a take.
    if !raft::snapshot_takes_of(&report.records).iter().any(|take| {
        take.record >= retook && take.server == leader && take.range == right && take.index >= index
    }) {
        return Err(format!(
            "seed {seed}: server {leader} told its core to retake R's checkpoint and took \
             none at or past R's split at {index}"
        ));
    }
    // And `x` made R over its post-split span, after its P moved off it.
    let installed = report
        .x_parent_installed_at()
        .ok_or_else(|| format!("seed {seed}: node {x}'s P was never installed past the split"))?;
    let made = x_made_split_right(report).ok_or_else(|| {
        format!("seed {seed}: node {x} never made R over its span after R's split at {index}")
    })?;
    if made < installed {
        return Err(format!(
            "seed {seed}: node {x} made R before its P was installed past P's split"
        ));
    }
    let lifted = report.lifted.ok_or("never lifted")?;
    measured.made_after_lift = report.records[made]
        .at
        .duration_since(lifted)
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX);
    Ok(())
}

/// The overlap rule's fresh take, every seed of the tier (SHARD.md §5, Q27;
/// D-110, #180's review, B1; #185's review, NB1): shape (i) with R split again at `k15`
/// while the limit holds, R idle from the heal and the split asked once a wait after a
/// refusal of R has ended. On every seed the run passes its checks and (i)'s shape is
/// built; a wait ends before R's split in no fresh take; exactly one after it ends in a
/// fresh take, and the leader then takes R at or past the split; one after that ends in
/// none; and `x` makes R over `[k1, k15)`, by a snapshot, after its P moved off R's span.
/// Before #180's review no run of the tree ended a wait in a fresh take, so the decision
/// could be planted always "no" with every test green; before #185's it could be planted
/// always "yes", a retake at every wait, with this run green.
#[test]
fn a_checkpoint_refused_for_overlap_from_before_its_ranges_split_is_retaken_on_every_seed() {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_overlap_resplit(seed, NodeVariants::correct());
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        let mut measured = ResplitMeasured::default();
        let outcome = report
            .check()
            .and_then(|()| report.shape())
            .and_then(|()| fresh_take(&report, &mut measured));
        if outcome.is_err() {
            write_trace(&format!("split-resplit-{seed}"), &report.jsonl());
        }
        (outcome, measured)
    });
    let pick = |what: fn(&ResplitMeasured) -> usize| -> Vec<usize> {
        outcomes
            .iter()
            .map(|(_, measured)| what(measured))
            .collect()
    };
    println!(
        "split (i) with R split again: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split (i) with R split again: {seeds} seeds; waits before the split {}; waits ending \
         in a fresh take {}; waits ending in none after it {}; x made R over [k1, k15) {} ms \
         after the lift",
        span_of(&pick(|m| m.before_split)),
        span_of(&pick(|m| m.retaken)),
        span_of(&pick(|m| m.restreamed_after)),
        span_of(&pick(
            |m| usize::try_from(m.made_after_lift).unwrap_or(usize::MAX)
        )),
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("the overlap rule's fresh take holds on every seed");
}

/// The fresh take's pair (D-110, #185's review, NB2): the resplit run under
/// `RetakeNeverAfterOverlap`, a leader that streams a checkpoint refused for overlap
/// again whatever it predates. On every seed the shape is built and the variant injected —
/// a wait ends after R's split, and none in a fresh take. Its harm is liveness: where R′
/// reaches `x` before R's stale snapshot of `[k1, k2)` does, that snapshot overlaps R′
/// there and is refused for as long as R stays idle, and `x` never makes R. Where the
/// stale snapshot gets in first, `x` makes R over `[k1, k2)` and splits it by its log, which
/// is correct, so those seeds are not caught. Measured in release: `x` never made R on 13
/// of the first 20 seeds, 66 of 100 and 607 of 1 000, so the catch is asserted at every
/// tier, where twenty seeds at 60 % all miss about once in 10^8 (D-061). The correct
/// system's run beside it makes R on every seed.
#[test]
fn a_leader_that_never_retakes_after_an_overlap_refusal_leaves_x_without_its_right_half() {
    let seeds = seeds();
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_overlap_resplit(
            seed,
            NodeVariants::of(&[NodeVariant::RetakeNeverAfterOverlap]),
        );
        let mut measured = ResplitMeasured::default();
        let outcome = report.shape().and_then(|()| {
            let retook = waits_of(&report, &mut measured)?;
            let after = report
                .records
                .iter()
                .filter(|record| {
                    matches!(&record.event, TraceEvent::RaftSnapshotRestream { range, to, .. }
                        if Some(*range) == report.split.map(|(_, right)| right)
                            && *to == report.x)
                })
                .count()
                - measured.before_split;
            if retook.is_some() || after == 0 {
                return Err(format!(
                    "seed {seed}: under RetakeNeverAfterOverlap R's leader retook {} times and \
                     ended {after} waits after R's split, so the variant was not injected",
                    measured.retaken
                ));
            }
            Ok(())
        });
        let made_any = report.split.is_some_and(|(_, right)| {
            report.records.iter().any(|record| {
                record.node.map(|n| u64::from(n.get())) == Some(report.x)
                    && matches!(&record.event, TraceEvent::RangeCreated { range, .. }
                        if *range == right)
            })
        });
        (outcome, !made_any)
    });
    let caught: Vec<u64> = outcomes
        .iter()
        .enumerate()
        .filter(|(_, (_, caught))| *caught)
        .map(|(seed, _)| seed as u64)
        .collect();
    println!(
        "split (i) with R split again under RetakeNeverAfterOverlap: {seeds} seeds; x never \
         made R on {} of them: {:?}",
        caught.len(),
        &caught[..caught.len().min(40)]
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("the variant is injected on every seed of the resplit run");
    assert!(
        !caught.is_empty(),
        "under RetakeNeverAfterOverlap x made R on every one of {seeds} seeds: the stale \
         checkpoint reached x before R′ on every seed, or the run no longer reaches the harm"
    );
}

/// **A replica cut off from its first start is installed, not created a second time**
/// (D-116 §4). A follower of P holds the descriptor its bootstrap wrote and has
/// applied nothing when P's snapshot reaches it. The node read a creation off the core
/// alone, so it traced `RangeCreated { cause: snapshot }` of a replica it had created at
/// its bootstrap and restated, which check 8's created-twice clause fails. The same reading
/// made a re-seed's system replica, restated with the descriptor its re-seed wrote, created
/// by its install, which `sim/shard.rs` reaches and no scenario on this tree does. Per seed,
/// at every tier (every seed reaches it): the run's checks pass; `x` restated P at applied
/// 0 and applied no entry of P before its install; `x` installed P; and `x`'s only creation
/// of P is its bootstrap's.
// D-116
#[test]
fn a_replica_cut_off_from_its_first_start_is_installed_and_not_created_twice() {
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds(), |seed| -> Result<u64, String> {
        let report = split::run_cut_from_the_start(seed);
        if let Some(why) = &report.unbuilt {
            return Err(format!("seed {seed}: not built: {why}"));
        }
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        report.check()?;
        let x = report.x;
        let on_x = |record: &&TraceRecord| record.node.is_some_and(|n| u64::from(n.get()) == x);
        let installed = report
            .records
            .iter()
            .position(|record| {
                matches!(&record.event, TraceEvent::RaftSnapshot {
                    server, range, taken: false, ..
                } if *server == x && *range == split::PARENT)
            })
            .ok_or_else(|| format!("seed {seed}: node {x}'s P was never installed"))?;
        let before = &report.records[..installed];
        if !before.iter().filter(on_x).any(|record| {
            matches!(&record.event, TraceEvent::RangeDescriptor { range, applied: 0, .. }
                if *range == split::PARENT)
        }) {
            return Err(format!(
                "seed {seed}: node {x} did not restate P at applied 0 before its install"
            ));
        }
        if before.iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftApply { server, range, .. }
                if *server == x && *range == split::PARENT)
        }) {
            return Err(format!(
                "seed {seed}: node {x} applied an entry of P before its install, so the install \
                 did not land on an empty replica"
            ));
        }
        let causes: Vec<ananke_env::RangeCause> = report
            .records
            .iter()
            .filter(on_x)
            .filter_map(|record| match &record.event {
                TraceEvent::RangeCreated { range, cause, .. } if *range == split::PARENT => {
                    Some(*cause)
                }
                _ => None,
            })
            .collect();
        if causes != [ananke_env::RangeCause::Bootstrap] {
            return Err(format!(
                "seed {seed}: node {x} created P by {causes:?}, where its bootstrap alone does"
            ));
        }
        Ok(x)
    });
    let verdicts: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|outcome| outcome.as_ref().map(|_| ()).map_err(Clone::clone))
        .collect();
    verdict(&verdicts).expect("every seed of the run cut off from the first start");
    println!(
        "split: a follower cut off from its first start: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split: a follower cut off from its first start: installed and not created again on \
         {} seeds",
        outcomes.len()
    );
}

/// What one late-copy run measured: the hold on `L`'s links to P's followers, the client's
/// writes to P's left half before `L` compacted past W's entry, the proposals of W's
/// `(client, seq)`, the entries W's operation took effect at, and the messages node 4 sent
/// copy (iv)'s copier.
#[derive(Default)]
struct LateMeasured {
    hold_ms: usize,
    left_writes: usize,
    proposals: usize,
    took_effect: usize,
    no_replica_answered: usize,
}

fn late_measured(report: &split::LateCopy) -> LateMeasured {
    LateMeasured {
        hold_ms: report.held.map_or(0, |(held, healed)| {
            usize::try_from(healed.duration_since(held).as_millis()).unwrap_or(usize::MAX)
        }),
        left_writes: usize::try_from(report.left_writes).unwrap_or(usize::MAX),
        proposals: report.proposals_of_the_original().len(),
        took_effect: report.took_effect().len(),
        no_replica_answered: report
            .copy(split::CopyTo::NoReplica)
            .map_or(0, |copy| report.answered(copy).replies.len()),
    }
}

/// The late copy's measures over a sweep, as one line.
fn late_line(measured: &[&LateMeasured]) -> String {
    let seeds = measured.len();
    let pick = |what: fn(&LateMeasured) -> usize| -> Vec<usize> {
        measured.iter().map(|m| what(m)).collect()
    };
    format!(
        "the hold {} ms; writes to the left half before L compacted past W {}; proposals of \
         W's (client, seq) {}; entries W's operation took effect at {}; node 4 answered copy \
         (iv) on {} of {seeds} seeds",
        span_of(&pick(|m| m.hold_ms)),
        span_of(&pick(|m| m.left_writes)),
        span_of(&pick(|m| m.proposals)),
        span_of(&pick(|m| m.took_effect)),
        measured
            .iter()
            .filter(|m| m.no_replica_answered > 0)
            .count(),
    )
}

/// What `L`, which proposed W, does with a late copy of it (SHARD.md §3; #327).
// D-249
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AtTheProposer {
    /// Nothing, for as long as it holds P: it reads its record of W before its span, and the
    /// record stands when W's entry has left its log (`once::may_stand`).
    Silence,
    /// The server before that, under `SpanBeforeRecord`. It refuses the copy at receipt. With the
    /// receipt check off it is silent while W's entry is in its log, and proposes the copy after.
    Refusal,
}

impl AtTheProposer {
    /// `with`, on the server that does so.
    fn set(self, with: &[RangeVariant]) -> RangeVariants {
        let set = RangeVariants::of(with);
        match self {
            AtTheProposer::Silence => set,
            AtTheProposer::Refusal => set.with(RangeVariant::SpanBeforeRecord),
        }
    }

    /// The end of the name of a run's file.
    fn name(self) -> &'static str {
        match self {
            AtTheProposer::Silence => "",
            AtTheProposer::Refusal => "-span-first",
        }
    }
}

/// `L` neither proposed nor refused `copy`, and its copier gets no message of any kind to the end
/// of the run.
fn met_with_silence(report: &split::LateCopy, copy: &split::CopySent) -> Result<(), String> {
    let answered = report.answered(copy);
    if answered != split::CopyAnswered::default() {
        return Err(format!(
            "seed {}: copy {} was answered {answered:?}, where L, which proposed W, keeps its \
             record of it, neither proposes nor refuses a copy, and sends its copier nothing \
             (SHARD.md §3, Q10)",
            report.seed,
            copy.to.name()
        ));
    }
    Ok(())
}

/// Copies (i) and (ii), to `L`, met with silence, or were refused as copy (iii) was, as `at_l`
/// says. A refusal is at receipt, by the copy's target, and each copier got that refusal and
/// nothing else: one message, from its target, a `RangeMismatch` for P and W's `(client, seq)`
/// carrying P's descriptor, as a replica's refusal does, delivered. Copy (iv) was answered by
/// node 4, which holds no replica of P, as a node with no replica answers (SHARD.md §3; D-195):
/// traced `RangeUnheldAnswered` once and never refused as a replica, and its copier got that
/// answer and nothing else, one message from node 4, a `RangeMismatch` for P and W's `(client,
/// seq)` carrying no descriptor of P, delivered. No copy was proposed, and nothing proposed W's
/// `(client, seq)` but `L`, once, for W itself.
///
/// Until D-195 copy (iv) was exempt: the node dropped a client's request for a range it
/// holds no core of before the receipt check, counting it and answering nothing, which
/// PROPOSED D-147 recorded against SHARD.md §3 (#276).
fn no_copy_is_proposed(report: &split::LateCopy, at_l: AtTheProposer) -> Result<(), String> {
    let seed = report.seed;
    for copy in &report.copies {
        if at_l == AtTheProposer::Silence && copy.to.is_to_the_proposer() {
            met_with_silence(report, copy)?;
            continue;
        }
        let answered = report.answered(copy);
        let unheld = copy.to == split::CopyTo::NoReplica;
        let refused = if unheld {
            (answered.unheld, answered.at_receipt) == (1, 0)
        } else {
            answered.at_receipt > 0 && answered.unheld == 0
        };
        if !refused || !answered.proposed.is_empty() {
            return Err(format!(
                "seed {seed}: copy {} to server {} was refused at receipt {} times as a replica \
                 and answered {} times as a node with no replica, and proposed at {:?}, where \
                 the correct node refuses it at receipt{} and proposes nothing (SHARD.md §3; \
                 D-195)",
                copy.to.name(),
                copy.target,
                answered.at_receipt,
                answered.unheld,
                answered.proposed,
                if unheld {
                    " once, as a node with no replica of P"
                } else {
                    ", as a replica"
                },
            ));
        }
        match answered.replies.as_slice() {
            [refusal]
                if refusal.is_mismatch_of_the_original_from(copy.target)
                    && refusal.carries_the_parent() != unheld => {}
            replies => {
                return Err(format!(
                    "seed {seed}: copy {}'s copier got {replies:?}, where its one answer is its \
                     target's refusal at receipt: from server {}, RangeMismatch for range {} and \
                     W's (client, seq) ({}, {}), carrying {}, delivered (SHARD.md §3; D-195)",
                    copy.to.name(),
                    copy.target,
                    split::PARENT,
                    split::LATE_COPY_CLIENT,
                    split::ORIGINAL_SEQ,
                    if unheld {
                        "no descriptor of P, as a node with no replica of it"
                    } else {
                        "P's descriptor, as a replica"
                    },
                ));
            }
        }
    }
    let proposals = report.proposals_of_the_original();
    if proposals.len() != 1 {
        return Err(format!(
            "seed {seed}: W's (client, seq) was proposed at {proposals:?}, where only W's own \
             send is"
        ));
    }
    Ok(())
}

/// **Q10's late copy, as far as a split reaches it** (SHARD.md §3, "Why a resend takes a fresh
/// `seq`"; Q10; PROPOSED D-147), on the server that `at_l` names, every seed, at every tier.
/// `split::run_late_copy` builds a write W proposed by P's leader `L` above P's split, so refused
/// at apply, resent under a fresh `seq` and applied in R, then overwritten through R; and
/// delivers W's bytes again to `L` with W's entry still in its log, to `L` past its compaction,
/// to P's next leader after a transfer, and to node 4, which holds no P. On every seed: the shape
/// is built; W applied `out_of_span` on `L` and was answered `RangeMismatch` at apply, once in
/// the run; copies (i) and (ii) met at `L` what `at_l` says, and copy (iii) was refused at
/// receipt, and each copier got its target's refusal and no other message, or none, matched by
/// the copier's address and decoded for P and W's `(client, seq)`; copy (iv) was not proposed,
/// and nothing proposed W's `(client, seq)` again; W's operation took effect at exactly one
/// entry, its resend's in R, counted from every `RaftProposed` and every `RaftApply`, since the
/// history closes an operation at its first apply and would not see a second (D-131); the read
/// after the copies found the overwrite; and the run's checks and the history pass.
///
/// What this does **not** show. The hole Q10 names, a copy after R merges back into P, where P's
/// span covers the key again and only the record stops the copy, needs Stage E's merge: it is
/// Stage E's to build.
// PROPOSED(D-147)
// D-249: what `L` does with a copy.
fn the_late_copy_of_a_write_refused_at_apply(at_l: AtTheProposer) {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_late_copy(seed, at_l.set(&[]));
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        let outcome = report
            .built()
            .and_then(|()| report.refused_at_apply())
            .and_then(|()| no_copy_is_proposed(&report, at_l))
            .and_then(|()| match report.mismatches_at_apply() {
                1 => Ok(()),
                n => Err(format!(
                    "seed {seed}: W's (client, seq) was answered RangeMismatch at apply {n} times, \
                     where W's own apply alone answers it"
                )),
            })
            .and_then(|()| report.took_effect_once())
            .and_then(|()| report.read_the_overwrite())
            .and_then(|()| report.check())
            .and_then(|()| report.linearizable());
        if outcome.is_err() {
            write_trace(
                &format!("split-late-copy{}-{seed}", at_l.name()),
                &report.jsonl(),
            );
        }
        (outcome, late_measured(&report))
    });
    let measured: Vec<&LateMeasured> = outcomes.iter().map(|(_, m)| m).collect();
    println!(
        "split's late copy, {at_l:?}: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split's late copy, {at_l:?}: {seeds} seeds; {}",
        late_line(&measured)
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("no late copy is proposed and W takes effect once");
}

/// **A late copy of a write that was refused at apply meets silence at the server that proposed
/// it, and the write takes effect once**: [`the_late_copy_of_a_write_refused_at_apply`] on the
/// correct node, whose record of W is read before its span (#327). A leader that forgot W would
/// refuse copies (i) and (ii) and fail here, and so would one whose record ended with its log.
// D-249
#[test]
fn a_late_copy_of_a_write_refused_at_apply_meets_silence_where_it_was_proposed_and_takes_effect_once()
 {
    the_late_copy_of_a_write_refused_at_apply(AtTheProposer::Silence);
}

/// The same on the server before that, `SpanBeforeRecord`. Its receipt check runs before the
/// leader's record of W is read (`ServerHost::local_input`), and refuses every copy that reaches
/// a replica of P: the leader's own copy of P is narrowed by the split's apply, which comes
/// before W's. So the leader's record, which Q10 says it keeps, is never consulted here, and a
/// leader that forgot it would pass this test. On this server the record shows only with the
/// receipt check off, in `TrustStaleDescriptor`'s test below.
// PROPOSED(D-147)
#[test]
fn a_late_copy_of_a_write_refused_at_apply_is_refused_at_receipt_and_takes_effect_once() {
    the_late_copy_of_a_write_refused_at_apply(AtTheProposer::Refusal);
}

/// The entry `proposal`, (server, index, term) in P, applied on at least one replica and
/// on every one `out_of_span`.
fn applied_out_of_span(
    report: &split::LateCopy,
    copy: &split::CopySent,
    proposal: (u64, u64, u64),
) -> Result<(), String> {
    let (server, index, term) = proposal;
    let effects: Vec<ApplyEffect> = report
        .effects()
        .into_iter()
        .find(|entry| (entry.range, entry.index, entry.term) == (split::PARENT, index, term))
        .map(|entry| entry.effects)
        .unwrap_or_default();
    if effects.is_empty() || effects.iter().any(|e| *e != ApplyEffect::OutOfSpan) {
        return Err(format!(
            "seed {}: copy {}'s proposal by server {server} at ({index}, {term}) applied as \
             {effects:?}, where the apply check refuses it on every replica (SHARD.md §3)",
            report.seed,
            copy.to.name()
        ));
    }
    Ok(())
}

/// The copy delivered to `to`, or why the run has none.
fn copy_to(report: &split::LateCopy, to: split::CopyTo) -> Result<split::CopySent, String> {
    report
        .copy(to)
        .copied()
        .ok_or_else(|| format!("seed {}: no copy {}", report.seed, to.name()))
}

/// A copy of W and its one proposal inside the copy's records, as (server, index, term).
type ProposedCopy = (split::CopySent, (u64, u64, u64));

/// The copies past the record's window, each with its one proposal of W's `(client, seq)` inside
/// the copy's records, by its target: (iii) to P's next leader, which has no record of W, and
/// (ii) to `L` past its compaction where `at_l`'s record ends there.
fn copies_past_the_window(
    report: &split::LateCopy,
    at_l: AtTheProposer,
) -> Result<Vec<ProposedCopy>, String> {
    let mut past = Vec::new();
    for to in [
        split::CopyTo::LeaderPastCompaction,
        split::CopyTo::NextLeader,
    ] {
        let copy = copy_to(report, to)?;
        if at_l == AtTheProposer::Silence && to.is_to_the_proposer() {
            met_with_silence(report, &copy)?;
            continue;
        }
        let answered = report.answered(&copy);
        match answered.proposed.as_slice() {
            [proposal] if proposal.0 == copy.target => past.push((copy, *proposal)),
            _ => {
                return Err(format!(
                    "seed {}: copy {} to server {} was proposed at {:?}, where past the \
                     record's window its target proposes it once (D-104's note on D-097)",
                    report.seed,
                    to.name(),
                    copy.target,
                    answered.proposed
                ));
            }
        }
    }
    Ok(past)
}

/// The entries of W's `(client, seq)` the run should hold past the record's window, as
/// (server, range, index, term) in trace order: W's own, by `L` in P at `i_w`, then the proposal
/// of each of [`copies_past_the_window`], inside its copy's records.
fn w_and_the_copies_past_the_window(
    report: &split::LateCopy,
    at_l: AtTheProposer,
) -> Result<Vec<(u64, u64, u64, u64)>, String> {
    let (Some((leader, _)), Some((index, term))) = (report.leader, report.original) else {
        return Err(format!(
            "seed {}: the run kept no record of W's proposal",
            report.seed
        ));
    };
    let mut entries = vec![(leader, split::PARENT, index, term)];
    for (_, (server, index, term)) in copies_past_the_window(report, at_l)? {
        entries.push((server, split::PARENT, index, term));
    }
    Ok(entries)
}

/// The leader's record under `TrustStaleDescriptor`: copy (i) is neither proposed nor refused,
/// and its copier gets no message of any kind to the end of the run, and so copy (ii) where
/// `at_l`'s record outlives W's entry; each of [`copies_past_the_window`] is proposed once, by
/// its target, applies `out_of_span` on every replica, and its copier gets one message, from the
/// target, a `RangeMismatch` for P and W's `(client, seq)`, delivered; copy (iv) is not proposed
/// by a node with no P, and that node answers it once as a node with no replica (D-195).
fn the_record_holds_inside_its_window(
    report: &split::LateCopy,
    at_l: AtTheProposer,
) -> Result<(), String> {
    let seed = report.seed;
    met_with_silence(report, &copy_to(report, split::CopyTo::LeaderInWindow)?)?;
    for (past, proposal) in copies_past_the_window(report, at_l)? {
        applied_out_of_span(report, &past, proposal)?;
        let replies = report.answered(&past).replies;
        match replies.as_slice() {
            [refusal] if refusal.is_mismatch_of_the_original_from(past.target) => {}
            _ => {
                return Err(format!(
                    "seed {seed}: copy {}'s copier got {replies:?}, where its one answer is its \
                     target's refusal at apply: from server {}, RangeMismatch for range {} and \
                     W's (client, seq) ({}, {}), delivered (SHARD.md §3)",
                    past.to.name(),
                    past.target,
                    split::PARENT,
                    split::LATE_COPY_CLIENT,
                    split::ORIGINAL_SEQ
                ));
            }
        }
    }
    let none = copy_to(report, split::CopyTo::NoReplica)?;
    let answered = report.answered(&none);
    if !answered.proposed.is_empty() || answered.unheld != 1 {
        return Err(format!(
            "seed {seed}: copy (iv) to node {} was proposed at {:?} and answered {} times as a \
             node with no replica, where a node with no replica of P proposes nothing and \
             answers it once (D-195)",
            none.target, answered.proposed, answered.unheld
        ));
    }
    Ok(())
}

/// Over the whole run, not only inside the copies' records, W's `(client, seq)` was
/// proposed at W's own entry and once by the target of each of [`copies_past_the_window`], and
/// nowhere else, and answered `RangeMismatch` at apply once for each of these entries.
fn proposed_only_at_w_and_past_the_window(
    report: &split::LateCopy,
    at_l: AtTheProposer,
) -> Result<(), String> {
    let seed = report.seed;
    let expected = w_and_the_copies_past_the_window(report, at_l)?;
    let proposals = report.proposals_of_the_original();
    if proposals != expected {
        return Err(format!(
            "seed {seed}: W's (client, seq) was proposed at {proposals:?} in the run, where \
             it is proposed at W's own entry and once by the target of each copy past the \
             record's window, {expected:?}, and nowhere else (D-104's note on D-097)"
        ));
    }
    match report.mismatches_at_apply() {
        n if n == expected.len() => Ok(()),
        n => Err(format!(
            "seed {seed}: W's (client, seq) was answered RangeMismatch at apply {n} times, \
             where the applies of {expected:?} each answer it once (SHARD.md §3)"
        )),
    }
}

/// **Under `TrustStaleDescriptor` the leader keeps its record past an out-of-span apply**
/// (SHARD.md §3, Q10; PROPOSED D-147), on the server that `at_l` names, every seed, at every
/// tier. The variant skips the receipt check (SHARD.md §10, Q38), so the record is what stands.
/// The same run as [`the_late_copy_of_a_write_refused_at_apply`]. On every seed: the shape is
/// built and W was refused at apply on `L`. Copy (i), delivered to `L` while `L` led P, after W
/// applied `out_of_span` there with W's entry still in `L`'s log, is neither proposed nor
/// refused, and no message of any kind is sent to its copier to the end of the run, read from the
/// network's trace to the copier's address: `L` kept its record of W, Q10's "keeps (does not
/// forget) its record of the original". Copy (iii), at P's next leader, which holds no record of
/// W, and for [`AtTheProposer::Refusal`] copy (ii), past `L`'s compaction, are each proposed
/// again and apply `out_of_span` on every replica, never `applied`, and each copier gets its
/// target's `RangeMismatch` for P and W's `(client, seq)` and nothing else: the window D-104's
/// note on D-097 names, made concrete, with the apply check behind receipt. Over the whole run
/// W's `(client, seq)` was proposed at W's own entry and those and no other, each answered
/// `RangeMismatch` at apply once. W's operation still took effect at exactly one entry, its
/// resend's in R, the read found the overwrite, and the run's checks and the history pass.
///
/// What this does not show: a copy past the window that the apply check does not refuse.
/// Before a merge none exists, since P's span no longer covers the key; after a merge it
/// would apply, and that is #21's residual, which D-104's note carries.
// PROPOSED(D-147)
// D-249: what `L` does with a copy.
fn the_leader_keeps_its_record(at_l: AtTheProposer) {
    let seeds = seeds();
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_late_copy(seed, at_l.set(&[RangeVariant::TrustStaleDescriptor]));
        let outcome = report
            .built()
            .and_then(|()| report.refused_at_apply())
            .and_then(|()| the_record_holds_inside_its_window(&report, at_l))
            .and_then(|()| proposed_only_at_w_and_past_the_window(&report, at_l))
            .and_then(|()| report.took_effect_once())
            .and_then(|()| report.read_the_overwrite())
            .and_then(|()| report.check())
            .and_then(|()| report.linearizable());
        if outcome.is_err() {
            write_trace(
                &format!("split-late-copy-trust-stale{}-{seed}", at_l.name()),
                &report.jsonl(),
            );
        }
        (outcome, late_measured(&report))
    });
    let measured: Vec<&LateMeasured> = outcomes.iter().map(|(_, m)| m).collect();
    println!(
        "split's late copy under TrustStaleDescriptor, {at_l:?}: {seeds} seeds; {}",
        late_line(&measured)
    );
    let verdicts: Vec<Result<(), String>> =
        outcomes.into_iter().map(|(outcome, _)| outcome).collect();
    verdict(&verdicts).expect("L keeps its record of W");
}

/// **The leader's record outlives W's entry**: [`the_leader_keeps_its_record`] on the correct
/// node, where copy (ii), past `L`'s compaction, meets the same silence as copy (i) (#327).
// D-249
#[test]
fn under_trust_stale_descriptor_the_leader_keeps_its_record_past_its_compaction() {
    the_leader_keeps_its_record(AtTheProposer::Silence);
}

/// The server before that, `SpanBeforeRecord`: its record of W stands while W's entry is in its
/// log, and copy (ii) is proposed again.
// PROPOSED(D-147)
#[test]
fn under_trust_stale_descriptor_the_leader_keeps_its_record_past_an_out_of_span_apply_while_its_entry_is_in_its_log()
 {
    the_leader_keeps_its_record(AtTheProposer::Refusal);
}

/// W's operation took effect at exactly W's own entry and that of each of
/// [`copies_past_the_window`], each applied `applied` on some replica, and at no other entry.
fn took_effect_at_w_and_past_the_window(
    report: &split::LateCopy,
    at_l: AtTheProposer,
) -> Result<(), String> {
    let expected = w_and_the_copies_past_the_window(report, at_l)?;
    let took: Vec<(u64, u64, u64, u64)> = report
        .took_effect()
        .iter()
        .map(|entry| (entry.server, entry.range, entry.index, entry.term))
        .collect();
    if took != expected {
        return Err(format!(
            "seed {}: under TrustStaleDescriptor and ApplyIgnoresSpan W's operation took \
             effect at {took:?}, where it takes effect at W's own entry and at those of the \
             copies past the record's window, each proposed once by its target, {expected:?}, \
             and nowhere else",
            report.seed
        ));
    }
    Ok(())
}

/// **The pair of the effect count: with the apply check off as well, a late copy takes effect
/// again** (SHARD.md §3, §10; PROPOSED D-147), on the server that `at_l` names, every seed, at
/// every tier. Under `TrustStaleDescriptor` and `ApplyIgnoresSpan` together, W applies `applied`
/// in P past the split, so the client is answered `Done` and does not resend it, and the
/// [`copies_past_the_window`], proposed again, apply `applied` too. On every seed the shape is
/// built, the correct node's effect count fails, and W's operation took effect at exactly these
/// entries, in trace order: W's own, by `L` in P at `i_w`, then the one proposal of each such
/// copy, by its target inside its copy's records. So a record that outlived its window, or a copy
/// proposed where none should be, fails here too. The count sees each effect directly. The
/// history fails this run as well, but only through the later read, which finds W's value after
/// the overwrite returned: it closes W at its first apply and does not see the second effect as
/// such. The run's checks' verdict and the history's are printed, not asserted.
// PROPOSED(D-147)
// D-249: what `L` does with a copy.
fn a_late_copy_takes_effect_again(at_l: AtTheProposer) {
    let seeds = seeds();
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_late_copy(
            seed,
            at_l.set(&[
                RangeVariant::TrustStaleDescriptor,
                RangeVariant::ApplyIgnoresSpan,
            ]),
        );
        let outcome = report
            .built()
            .and_then(|()| match report.took_effect_once() {
                Ok(()) => Err(format!(
                    "seed {seed}: under TrustStaleDescriptor and ApplyIgnoresSpan W took effect \
                     once, so the count saw no second effect"
                )),
                Err(_) => took_effect_at_w_and_past_the_window(&report, at_l),
            });
        if outcome.is_err() {
            write_trace(
                &format!("split-late-copy-pair{}-{seed}", at_l.name()),
                &report.jsonl(),
            );
        }
        let checks = report.check().err();
        let history = variant_violation(report.linearizable());
        (outcome, late_measured(&report), checks, history)
    });
    let measured: Vec<&LateMeasured> = outcomes.iter().map(|(_, m, _, _)| m).collect();
    let checks: Vec<&String> = outcomes
        .iter()
        .filter_map(|(_, _, c, _)| c.as_ref())
        .collect();
    let history: Vec<&String> = outcomes
        .iter()
        .filter_map(|(_, _, _, h)| h.as_ref())
        .collect();
    println!(
        "split's late copy under TrustStaleDescriptor+ApplyIgnoresSpan, {at_l:?}: {seeds} seeds; \
         {}; the run's checks tripped on {} seeds, first {:?}; the history on {}, first {:?}",
        late_line(&measured),
        checks.len(),
        checks.first(),
        history.len(),
        history.first(),
    );
    let verdicts: Vec<Result<(), String>> = outcomes
        .into_iter()
        .map(|(outcome, _, _, _)| outcome)
        .collect();
    verdict(&verdicts).expect("with the apply check off a late copy takes effect again");
}

/// Two effects on the correct node: W's own, and copy (iii)'s, which P's next leader proposes,
/// since it has no record of W ([`a_late_copy_takes_effect_again`]).
// D-249
#[test]
fn a_late_copy_at_the_next_leader_takes_effect_again_where_the_apply_ignores_span() {
    a_late_copy_takes_effect_again(AtTheProposer::Silence);
}

/// Three on the server before it, `SpanBeforeRecord`: copy (ii)'s too, which `L` proposes again
/// once W's entry has left its log.
// PROPOSED(D-147)
#[test]
fn a_late_copy_where_the_apply_ignores_span_takes_effect_again() {
    a_late_copy_takes_effect_again(AtTheProposer::Refusal);
}

/// One directed client's operation (SHARD.md §3; D-195, K1 to K5), on the correct client:
/// it tried node 4 for the range; on a network that drops nothing node 4 answered it, as a
/// node with no replica of the range, and the client counted the refusal; once that
/// refusal reached the client no later send went to node 4; a write took effect at most
/// once, and exactly once where it returned; and on the lossless network it returned,
/// before its deadline. `Ok` says whether it returned.
fn past_the_refuser(report: &split::UnheldClient, n: u64) -> Result<bool, String> {
    let seed = report.seed;
    let net = report.net.name();
    let operation = report.operation(n);
    let (what, stats) = if n == split::UNHELD_WRITER {
        ("write", &report.stats[0])
    } else {
        ("get", &report.stats[1])
    };
    // Where nothing is dropped, the first send to node 4 under the range is answered before
    // the client's try runs out (at most 20 ms both ways, under the get's 40 ms try and the
    // write's 60 ms), so it is where the refusal is met, read from the sends alone. On the
    // lossy network a lost request or answer can leave the operation short of node 4, or
    // send it back there before any refusal arrived, so K4 is read there from the client's
    // own count of sends to a server that had refused the range.
    let drops_nothing = report.net != split::ClientNet::Lossy;
    let tried = operation
        .sends
        .iter()
        .any(|(to, range, _, _)| *to == split::NODES && *range == report.range);
    if drops_nothing && !tried {
        return Err(format!(
            "seed {seed} on {net}: the {what} never tried node 4 for range {}: sends {:?}",
            report.range, operation.sends
        ));
    }
    if drops_nothing && (operation.refused_by_node_4 == 0 || stats.unheld_refused == 0) {
        return Err(format!(
            "seed {seed} on {net}: node 4 answered the {what} {} times and the client counted \
             {} refusals from a node with no replica, where node 4, holding no replica of range \
             {}, answers at receipt (SHARD.md §3; D-195): sends {:?}",
            operation.refused_by_node_4, stats.unheld_refused, report.range, operation.sends
        ));
    }
    if drops_nothing
        && stats.unheld_refused > 0
        && operation
            .after_node_4(report.range)
            .contains(&(split::NODES, report.range))
    {
        return Err(format!(
            "seed {seed} on {net}: the {what} went back to node 4 under range {} after its \
             refusal: sends {:?} (D-195, K4)",
            report.range, operation.sends
        ));
    }
    if stats.resent_to_refuser > 0 {
        return Err(format!(
            "seed {seed} on {net}: the {what}'s client counted {} sends to a server that had \
             refused the range with no replica, where no replica here names node 4 in a hint \
             (D-195, K4): sends {:?}",
            stats.resent_to_refuser, operation.sends
        ));
    }
    let returned = operation.returned_after.is_some();
    if n == split::UNHELD_WRITER
        && (operation.took_effect > 1 || (returned && operation.took_effect != 1))
    {
        return Err(format!(
            "seed {seed} on {net}: the write took effect at {} entries and {}, where it takes \
             effect once where it returns and at most once where it does not (D-195, K3)",
            operation.took_effect,
            if returned {
                "returned"
            } else {
                "did not return"
            }
        ));
    }
    if report.net == split::ClientNet::Lossless && !returned {
        return Err(format!(
            "seed {seed} on {net}: the {what} did not return: sends {:?}",
            operation.sends
        ));
    }
    Ok(returned)
}

/// The leader is not barred (the ruling's T3): after node 4's refusal the write, which
/// keeps its sequence number, is sent to no server twice, though every message comes
/// twice, node 4's refusal among them, the second copy often while the client waits on
/// its next target. A client that counted that copy as the next target's answer would
/// bar the target, and reach it again only through a hint.
fn no_server_twice_after_the_refusal(report: &split::UnheldClient) -> Result<(), String> {
    let after = report
        .operation(split::UNHELD_WRITER)
        .after_node_4(report.range);
    let mut seen = after.clone();
    seen.sort_unstable();
    seen.dedup();
    if seen.len() != after.len() {
        return Err(format!(
            "seed {}: the write went to {after:?} after node 4's refusal, one server twice, \
             where with each reply counted only from the send's target no server is tried \
             twice (D-195, K1)",
            report.seed
        ));
    }
    Ok(())
}

/// One directed run's verdict on one network, its count of replies the clients did not count,
/// and what the checks of D-216 had to judge in it.
type Directed = (Result<Option<[bool; 2]>, String>, u64, Judged);

/// A directed run's verdict: `Ok(None)` for a run on the lossy network that did not get
/// as far as its clients, which the sweep counts and does not fail; `Ok(Some(returned))`
/// for one whose operations pass, with which returned. Every run is held to K3 and K4 read
/// off its trace: from the refusal from a node with no replica the writer counted, its later
/// sends keep the number and the range, and there is none once such a refusal finds a send
/// that no such node refused (`raft::writes_keep_their_seq`); and no operation goes twice
/// back to a server that had refused it (`raft::sends_back_to_a_refuser`).
fn directed(report: &split::UnheldClient, name: &str) -> Directed {
    if report.unbuilt.is_some() && report.net == split::ClientNet::Lossy {
        return (Ok(None), 0, Judged::default());
    }
    let outcome = report.built().and_then(|()| {
        let write = past_the_refuser(report, split::UNHELD_WRITER)?;
        let get = past_the_refuser(report, split::UNHELD_READER)?;
        if report.net == split::ClientNet::Lossless {
            never_back_to_node_4_and_returned(report, split::UNHELD_WRITER)?;
            never_back_to_node_4_and_returned(report, split::UNHELD_READER)?;
        }
        if report.net == split::ClientNet::Duplicating {
            no_server_twice_after_the_refusal(report)?;
        }
        report.check()?;
        report.writes_keep_their_seq()?;
        report.sends_back_to_a_refuser()?;
        report.linearizable()?;
        Ok(Some([write, get]))
    });
    if outcome.is_err() {
        write_trace(
            &format!(
                "split-unheld-client-{name}-{:?}-{}",
                report.net, report.seed
            ),
            &report.jsonl(),
        );
    }
    let ignored = report.stats[0].unattributed + report.stats[1].unattributed;
    (outcome, ignored, invariants::judged(&report.records))
}

/// The share of the runs built, in percent, that a network's writes and gets must return
/// on at the premerge tier and above, where a thousand seeds support a rate (CONTRIBUTING.md):
/// well under what D-195's tree measured at a thousand seeds, T1's lossless and duplicated
/// runs returning on all, T1's lossy writes on 76 % and gets on 99 %, and T2's lossy writes
/// on 55 % and gets on 98 %, a write having 60 ms for every hop.
// D-195
fn return_floor(case: &str, net: split::ClientNet) -> (usize, usize) {
    match (case, net) {
        (_, split::ClientNet::Lossless) => (100, 100),
        (_, split::ClientNet::Duplicating) => (90, 90),
        ("T1", split::ClientNet::Lossy) => (60, 90),
        (_, split::ClientNet::Lossy) => (40, 90),
    }
}

/// The directed runs' verdicts over a sweep, network by network: each network's rates
/// printed, every network but the lossless one held to some write and some get returning
/// over the tier, with the duplicating one held to some reply left uncounted, and at the
/// premerge tier and above each held to its floor ([`return_floor`]). Every run's own
/// verdict is read before the rates, so a run that breaks a rule, K3 read off its trace
/// among them, fails the test by that rule's message and not by a rate it left short
/// (D-195).
fn directed_verdict(case: &str, nets: &[split::ClientNet], outcomes: &[Vec<Directed>]) {
    let seeds = outcomes.len();
    // D-216: how often the checks that can have nothing to judge had something.
    let mut judged = Judged::default();
    for (.., run) in outcomes.iter().flatten() {
        judged += *run;
    }
    println!("split's directed client, {case}: {judged}");
    let mut rates = Vec::new();
    for (at, net) in nets.iter().enumerate() {
        let returned: Vec<[bool; 2]> = outcomes
            .iter()
            .filter_map(|runs| runs[at].0.as_ref().ok().copied().flatten())
            .collect();
        let unbuilt = outcomes
            .iter()
            .filter(|runs| matches!(runs[at].0, Ok(None)))
            .count();
        let writes = returned.iter().filter(|r| r[0]).count();
        let gets = returned.iter().filter(|r| r[1]).count();
        let ignored: u64 = outcomes.iter().map(|runs| runs[at].1).sum();
        println!(
            "split's directed client, {case}, {}: {seeds} seeds, {unbuilt} not built; writes \
             returned on {writes}, gets on {gets}; replies not counted, from another server \
             than the send's target, {ignored}",
            net.name()
        );
        rates.push((*net, returned.len(), writes, gets, ignored));
    }
    // One verdict a seed, by the first network it fails on, so the seeds it names are seeds.
    let verdicts: Vec<Result<(), String>> = outcomes
        .iter()
        .map(|runs| {
            runs.iter()
                .try_for_each(|(run, ..)| run.as_ref().map(|_| ()).map_err(Clone::clone))
        })
        .collect();
    verdict(&verdicts).unwrap_or_else(|why| panic!("{case}: {why}"));
    for (net, built, writes, gets, ignored) in rates {
        if net != split::ClientNet::Lossless {
            assert!(
                writes > 0 && gets > 0,
                "{case}: no write or no get returned over the tier on {}",
                net.name()
            );
        }
        if seeds >= 1000 {
            let (write_floor, get_floor) = return_floor(case, net);
            assert!(
                writes * 100 >= built * write_floor && gets * 100 >= built * get_floor,
                "{case} on {}: writes returned on {writes} and gets on {gets} of {built} runs \
                 built, under the floors of {write_floor} % and {get_floor} % at this tier",
                net.name()
            );
        }
        if net == split::ClientNet::Duplicating {
            assert!(
                ignored > 0,
                "{case}: no duplicated reply was ever left uncounted over the tier, so the run \
                 never reached K1"
            );
        }
    }
}

/// **T1 and T3: a client whose first try reaches a node with no replica completes
/// elsewhere, once, and never goes back to it** (SHARD.md §3; D-195, K1 to K5), every
/// seed, at every tier. `split::run_unheld_client` gives the sweeps' client a hint for P
/// that names node 4, which holds no replica of anything, and runs one put and one get of
/// P's key on three networks. On every seed and network no client sent to a server that
/// had refused it the range, by its own count, and a write took effect at most once,
/// exactly once where it returned; the run's checks and its history pass. Where nothing is
/// dropped each operation tried node 4 and was answered, and since the refusal of its first
/// send there arrives inside the try, no later send to node 4 is asserted from the sends
/// alone; on the lossy network a lost refusal leaves the client nothing to bar node 4 by.
/// - Lossless: node 4 answered each, as a node with no replica; neither went to node 4
///   again after its first send there, read from the sends alone
///   (`never_back_to_node_4_and_returned`, which `ClientRetriesRefuser` fails); and each
///   returned before its deadline.
/// - 1 to 10 ms with every message duplicated (T3): node 4 answered each, and the write,
///   which keeps its number, went to no server twice after the refusal; replies the
///   clients did not count, from another server than the send's target, are printed and
///   held above zero over the tier.
/// - 1 to 10 ms with 5 % dropped and 5 % duplicated, the node sweeps' network: a lost
///   request or answer abandons a write as pending, and a lost refusal can let a get's
///   rotation reach node 4 again before any refusal arrived, which K4 allows. A run that
///   did not get as far as its clients is counted, not failed.
///
/// On the two networks with a delay of up to 10 ms the write's 60 ms can run out on the
/// way, so their return rates are printed and held above zero over the tier, and at a
/// thousand seeds and above to the floors of [`return_floor`].
///
/// Every run is held to K3 read off its trace: from node 4's refusal on, the write's sends
/// keep its number and range. §3's double apply is T5's and T6's, below, and what is left of
/// it T7's. A duplicated request with a split between its copies (T4) needs a variant that
/// carries the number and a refusal that reaches the client, which a copy never does, and is
/// deferred to #341 (D-195).
// D-195
#[test]
fn a_client_sent_to_a_node_with_no_replica_completes_elsewhere_once_and_never_goes_back() {
    let nets = [
        split::ClientNet::Lossless,
        split::ClientNet::Duplicating,
        split::ClientNet::Lossy,
    ];
    let outcomes = sweep(seeds(), |seed| {
        nets.iter()
            .map(|net| {
                let report = split::run_unheld_client(
                    seed,
                    (RangeVariants::correct(), NodeVariants::correct()),
                    split::ClientCase::HintOnNoReplica,
                    *net,
                );
                directed(&report, "t1")
            })
            .collect::<Vec<_>>()
    });
    directed_verdict("T1", &nets, &outcomes);
}

/// **T2: after a split, a client follows the replica's refusal to R and then passes node 4,
/// which holds no replica of R, without going below the generation the refusal named**
/// (SHARD.md §3; D-195), every seed, at every tier. P is split first; the clients' cache
/// holds P's descriptor from before the split with its hint on P's leader, and their hint
/// for R names node 4, and each puts or gets R's key once. On every seed and network no
/// client sent to a server that had refused it the range, by its own count, and a write took
/// effect at most once, exactly once where it returned; on the lossless network node 4
/// answered each, neither went to node 4 under R again after its first send there, read
/// from the sends alone, and each returned; the run's checks pass, check 17 among them,
/// which fails a send below the generation a refusal named, and so does the history. A get
/// whose first try is lost may reach node 4 under P first, by the rotation, and be refused
/// P there: K4 bars node 4 for the range it refused, so its later send there under R is
/// no return. On the sweeps' network an operation can be lost before it reaches node 4 at
/// all; the return rates are printed and held above zero over the tier, and at a thousand
/// seeds and above to the floors of [`return_floor`], and a run that did not get as far as
/// its clients is counted, not failed.
// D-195
#[test]
fn after_a_split_a_client_passes_a_node_with_no_replica_of_the_right_half_without_going_below_its_generation()
 {
    let nets = [split::ClientNet::Lossless, split::ClientNet::Lossy];
    let outcomes = sweep(seeds(), |seed| {
        nets.iter()
            .map(|net| {
                let report = split::run_unheld_client(
                    seed,
                    (RangeVariants::correct(), NodeVariants::correct()),
                    split::ClientCase::AfterSplit,
                    *net,
                );
                directed(&report, "t2")
            })
            .collect::<Vec<_>>()
    });
    directed_verdict("T2", &nets, &outcomes);
}

/// **The pair of T1 on the client: `ClientRetriesRefuser`, the client as built, goes back
/// to the refuser** (SHARD.md §3; D-195), every seed, at every tier. T1 on the lossless
/// network with the client keeping its as-built handling of a refusal from a node with no
/// replica: a fresh sequence number, the entry evicted, and the hint, which names node 4,
/// kept. So once its lookup has put P back in its cache it sends to node 4 again. On every
/// seed both operations do, and `never_back_to_node_4_and_returned`, which the correct
/// client passes for both on every seed of T1 and T2, fails for each by that reason; how
/// many of them returned is printed. K3 read off the trace (`raft::writes_keep_their_seq`),
/// which the correct client passes on every seed of T1, T2, T5, T6, T7 and K4's and K6's
/// cases, fails for the write, resent under a fresh number after node 4's refusal.
// D-195
#[test]
fn the_client_as_built_goes_back_to_a_node_with_no_replica_and_is_caught_on_every_seed() {
    let seeds = seeds();
    let outcomes = sweep(seeds, |seed| -> Result<usize, String> {
        let report = split::run_unheld_client(
            seed,
            (
                RangeVariants::of(&[RangeVariant::ClientRetriesRefuser]),
                NodeVariants::correct(),
            ),
            split::ClientCase::HintOnNoReplica,
            split::ClientNet::Lossless,
        );
        report.built()?;
        under_a_fresh_number(&report)?;
        let mut returned = 0;
        for n in [split::UNHELD_WRITER, split::UNHELD_READER] {
            match never_back_to_node_4_and_returned(&report, n) {
                Err(why) if why.contains("went back to node 4") => {}
                other => {
                    return Err(format!(
                        "seed {seed}: under ClientRetriesRefuser client {n}'s operation did not \
                         go back to node 4, which its hint still names: {other:?}, sends {:?}",
                        report.operation(n).sends
                    ));
                }
            }
            returned += usize::from(report.operation(n).returned_after.is_some());
        }
        Ok(returned)
    });
    let caught = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
    let returned: usize = outcomes.iter().filter_map(|o| o.as_ref().ok()).sum();
    println!(
        "split's directed client under ClientRetriesRefuser: {seeds} seeds; both operations went \
         back to node 4 on {caught}, and {returned} of those operations returned"
    );
    let verdicts: Vec<Result<(), String>> = outcomes
        .into_iter()
        .map(|outcome| outcome.map(|_| ()))
        .collect();
    verdict(&verdicts).expect("the client as built is caught on every seed");
}

/// The K3 check fails `report`, a run under `ClientRetriesRefuser`, by its first clause: the
/// writer resent under a fresh number after a refusal from a node with no replica (D-195).
fn under_a_fresh_number(report: &split::UnheldClient) -> Result<(), String> {
    match report.writes_keep_their_seq() {
        Err(why) if why.contains("keeps its number") => Ok(()),
        other => Err(format!(
            "seed {}: under ClientRetriesRefuser the K3 check said {other:?}, where the writer \
             resends under a fresh number after node 4's refusal: sends {:?}",
            report.seed,
            report.operation(split::UNHELD_WRITER).sends
        )),
    }
}

/// On the lossless network, read from the sends alone: the operation went to node 4 no
/// more after its first send there, and it returned (D-195, K4). The correct client passes
/// it for both operations on every seed of T1 and T2; `ClientRetriesRefuser`'s pair fails
/// it for both, going back.
fn never_back_to_node_4_and_returned(report: &split::UnheldClient, n: u64) -> Result<(), String> {
    let operation = report.operation(n);
    if operation
        .after_node_4(report.range)
        .contains(&(split::NODES, report.range))
    {
        return Err(format!(
            "seed {}: client {n} went back to node 4 under range {} after its first send there: \
             sends {:?}",
            report.seed, report.range, operation.sends
        ));
    }
    if operation.returned_after.is_none() {
        return Err(format!(
            "seed {}: client {n} did not return on the lossless network: sends {:?}",
            report.seed, operation.sends
        ));
    }
    Ok(())
}

/// **The pair of the node's answer: `UnheldLocalDropped`, the node as built, drops a request for
/// a range it holds no core of** (SHARD.md §3; D-195), every seed, at every tier, on both of this
/// file's runs that reach it. In the late copy node 4 answers copy (iv) 0 times and its copier
/// gets nothing, and `no_copy_is_proposed`, the correct node's assertion, fails on copy (iv) and
/// nowhere else. In T1 on the lossless network node 4 answers neither operation, and the correct
/// node's assertion fails for both.
// D-195
#[test]
fn a_node_that_drops_a_request_for_a_range_with_no_core_is_caught_on_every_seed() {
    let seeds = seeds();
    let dropped = || NodeVariants::correct().with(NodeVariant::UnheldLocalDropped);
    let outcomes = sweep(seeds, |seed| {
        let late = split::run_late_copy_with(seed, RangeVariants::correct(), dropped());
        let late_caught = late.built().and_then(|()| {
            let copy = late
                .copy(split::CopyTo::NoReplica)
                .copied()
                .ok_or_else(|| format!("seed {seed}: no copy (iv)"))?;
            let answered = late.answered(&copy);
            if answered.unheld != 0 || !answered.replies.is_empty() {
                return Err(format!(
                    "seed {seed}: under UnheldLocalDropped node 4 answered copy (iv) {} times and \
                     its copier got {:?}, where the node as built drops it",
                    answered.unheld, answered.replies
                ));
            }
            match no_copy_is_proposed(&late, AtTheProposer::Silence) {
                Ok(()) => Err(format!(
                    "seed {seed}: under UnheldLocalDropped the late copy's assertion passed"
                )),
                Err(why) if why.contains("copy (iv)") => Ok(()),
                Err(why) => Err(format!(
                    "seed {seed}: under UnheldLocalDropped the late copy's assertion failed \
                     elsewhere than copy (iv): {why}"
                )),
            }
        });
        if late_caught.is_err() {
            write_trace(
                &format!("split-late-copy-unheld-dropped-{seed}"),
                &late.jsonl(),
            );
        }
        let client = split::run_unheld_client(
            seed,
            (RangeVariants::correct(), dropped()),
            split::ClientCase::HintOnNoReplica,
            split::ClientNet::Lossless,
        );
        let client_caught = client.built().and_then(|()| {
            for n in [split::UNHELD_WRITER, split::UNHELD_READER] {
                if past_the_refuser(&client, n).is_ok() {
                    return Err(format!(
                        "seed {seed}: under UnheldLocalDropped client {n}'s operation passed the \
                         correct node's assertion"
                    ));
                }
                if client.operation(n).refused_by_node_4 != 0 {
                    return Err(format!(
                        "seed {seed}: under UnheldLocalDropped node 4 answered client {n}"
                    ));
                }
            }
            Ok(())
        });
        late_caught.and(client_caught)
    });
    println!(
        "split under UnheldLocalDropped: {seeds} seeds; caught on {} by the late copy's copy (iv) \
         and the directed client's T1",
        outcomes.iter().filter(|o| o.is_ok()).count()
    );
    verdict(&outcomes).expect("the node that drops a request for a range with no core is caught");
}

/// The share of the seeds, in percent, on which node 1 must lead P in T5 at the premerge
/// tier and above, where a thousand seeds support a rate (CONTRIBUTING.md): the seeds where
/// `ClientRetriesRefuser` is caught, held well under the rate D-195's tree measured, 334
/// of a thousand seeds (33.4 %).
// D-195
const T5_FLOOR: usize = 20;

/// One T5 seed: whether the correct client's write returned, whether node 1 led P, and at
/// how many entries `ClientRetriesRefuser`'s write took effect.
type CopySeed = (bool, bool, usize);

/// T5's assertion on the correct client's run: the run was built; the writer's first send
/// went to node 4, which refused it; after that the writer sent to P's leader `L`; the write
/// took effect at exactly one entry, proposed by `L`; the run's checks pass, the writer's
/// later sends keep its number and range from node 4's refusal on, and the history has a
/// linearization. `Ok` says whether the write returned, which it need not: `L` answers
/// whichever sender's copy it proposed, and the copier's may have come first.
fn once_past_the_copy(report: &split::UnheldClient) -> Result<bool, String> {
    report.built()?;
    let seed = report.seed;
    let operation = report.operation(split::UNHELD_WRITER);
    if operation.sends.first().map(|send| send.0) != Some(split::NODES)
        || operation.refused_by_node_4 == 0
    {
        return Err(format!(
            "seed {seed}: the write did not go first to node 4 and meet its refusal: node 4 \
             answered it {} times, sends {:?}",
            operation.refused_by_node_4, operation.sends
        ));
    }
    let leader = report
        .leader
        .ok_or_else(|| format!("seed {seed}: no leader read"))?;
    if !operation
        .after_node_4(report.range)
        .contains(&(leader, report.range))
    {
        return Err(format!(
            "seed {seed}: after node 4's refusal the write was never sent to P's leader \
             {leader}, so the copy's entry is all its one effect shows: sends {:?}",
            operation.sends
        ));
    }
    if operation.proposers != [leader] {
        return Err(format!(
            "seed {seed}: the write took effect at entries proposed by {:?}, where its number \
             kept past node 4's refusal reaches P's leader {leader} as a copy of the entry the \
             copy made, or makes the entry the copy then repeats (D-195, K3): sends {:?}",
            operation.proposers, operation.sends
        ));
    }
    report.check()?;
    report.writes_keep_their_seq()?;
    report.linearizable()?;
    Ok(operation.returned_after.is_some())
}

/// **T5: a copy of the write's first send reaches P's leader while node 4 refuses the send
/// itself, and the write takes effect once** (SHARD.md §3; D-195, K3; the amended ruling's
/// T5), every seed, at every tier, on the lossless network. `split::run_unheld_copy` starts
/// the sweeps' client on one put of P's key, with no hint for P and its first send aimed at
/// node 4, and as it sends, a copier delivers the same bytes to P's leader `L`, which
/// proposes them. The writer never sent to `L`, so the network could not deliver this copy
/// (D-195, "What the network can do"). The run checks that the kept number is dropped as a
/// copy at one leader. T6 and T7 are the schedules the network can produce.
/// - The correct client keeps the write's number past node 4's refusal, every send of it so
///   far refused with no replica, and sends it on to node 1, and from there to `L` where
///   node 1 does not lead: on every seed the write is sent to `L` and takes effect exactly
///   once, by `L`'s proposal, whichever of the two copies `L` proposed first, the run's
///   checks and history pass, and its sends keep their number and range from the refusal on
///   (`once_past_the_copy`). It is not held to returning: `L` answers the sender of the copy
///   it proposed.
/// - `ClientRetriesRefuser`, the client as built, resends under a fresh number to node 1,
///   the server after node 4: on every seed where node 1 leads P its write takes effect
///   twice. Those seeds are printed with their rate and held above zero at every tier, and
///   at a thousand seeds and above to [`T5_FLOOR`] percent of the seeds. Where another node
///   leads P the resend reaches it through node 1's `NotLeader` only if the lookup the
///   eviction asks for leaves time, and the seeds where it did are printed.
// D-195
#[test]
fn a_copy_of_the_write_at_the_leader_while_node_4_refuses_the_write_takes_effect_once() {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| -> Result<CopySeed, String> {
        let correct =
            split::run_unheld_copy(seed, (RangeVariants::correct(), NodeVariants::correct()));
        let had = invariants::judged(&correct.records);
        *tally(&judged) += had;
        let returned = once_past_the_copy(&correct);
        if returned.is_err() {
            write_trace(&format!("split-unheld-copy-{seed}"), &correct.jsonl());
        }
        let returned = returned?;
        let as_built = split::run_unheld_copy(
            seed,
            (
                RangeVariants::of(&[RangeVariant::ClientRetriesRefuser]),
                NodeVariants::correct(),
            ),
        );
        as_built.built()?;
        let node_1 = as_built.leader == Some(1);
        let operation = as_built.operation(split::UNHELD_WRITER);
        if node_1 && operation.took_effect != 2 {
            return Err(format!(
                "seed {seed}: under ClientRetriesRefuser, with node 1 leading P, the write took \
                 effect at {} entries, where its resend under a fresh number to node 1 is a \
                 second proposal: sends {:?}",
                operation.took_effect, operation.sends
            ));
        }
        Ok((returned, node_1, operation.took_effect))
    });
    let ran: Vec<CopySeed> = outcomes
        .iter()
        .filter_map(|outcome| outcome.as_ref().ok().copied())
        .collect();
    let returned = ran.iter().filter(|(returned, _, _)| *returned).count();
    let caught = ran.iter().filter(|(_, node_1, _)| *node_1).count();
    let twice_elsewhere = ran
        .iter()
        .filter(|(_, node_1, effects)| !*node_1 && *effects > 1)
        .count();
    println!(
        "split's T5, the correct client: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split's T5: {seeds} seeds; the correct client's write took effect once on each passed \
         and returned on {returned}; node 1 led P, and ClientRetriesRefuser's write took effect \
         twice, on {caught} ({:.1} %); the as-built write took effect twice on {twice_elsewhere} \
         seeds where another node led P",
        caught as f64 * 100.0 / seeds as f64
    );
    let verdicts: Vec<Result<(), String>> = outcomes
        .into_iter()
        .map(|outcome| outcome.map(|_| ()))
        .collect();
    verdict(&verdicts).unwrap_or_else(|why| panic!("T5: {why}"));
    assert!(
        caught > 0,
        "T5: node 1 led P on no seed of the tier, so ClientRetriesRefuser was caught on none"
    );
    if seeds >= 1000 {
        assert!(
            caught * 100 >= usize::try_from(seeds).expect("small") * T5_FLOOR,
            "T5: node 1 led P, and ClientRetriesRefuser was caught, on {caught} of {seeds} seeds, \
             under the floor of {T5_FLOOR} % at this tier"
        );
    }
}

/// The share of the seeds, in percent, on which `ClientKeepsSeqPastPending` must take
/// effect twice in T6 at the premerge tier and above, where a thousand seeds support a
/// rate (CONTRIBUTING.md): held under the rate D-195's tree measured, every one of a thousand
/// seeds.
// D-195
const T6_FLOOR: usize = 90;

/// The same for `ClientRetriesRefuser` in T6, where it takes effect twice on every seed
/// whose `L` is node 1, and that is where node 1 or [`split::LAGGING`] led P at first: held
/// well under those two thirds. D-195's tree measured 709 of a thousand seeds, 70.9 % (run
/// 51310844951; D-195, "Measured").
// D-195
const T6_AS_BUILT_FLOOR: usize = 50;

/// What T6 reads of one run's writer, on any client and node: the run was built, its first
/// two sends going to [`split::LAGGING`] and to node 4 (the run's own condition), and node 4
/// refused the write, or, under `UnheldLocalDropped`, did not.
fn past_the_lagging_replica(
    report: &split::UnheldClient,
    node_4_answers: bool,
) -> Result<split::UnheldOperation, String> {
    report.built()?;
    let operation = report.operation(split::UNHELD_WRITER);
    if (operation.refused_by_node_4 > 0) != node_4_answers {
        return Err(format!(
            "seed {}: node 4 answered the write {} times",
            report.seed, operation.refused_by_node_4
        ));
    }
    Ok(operation)
}

/// T6 where the write sends nothing after node 4: it went to [`split::LAGGING`] and node 4
/// alone, K3 read off the trace passes, and it took effect once, at the entry
/// [`split::LAGGING`] proposed for the late copy.
fn once_by_the_late_copy(report: &split::UnheldClient, node_4_answers: bool) -> Result<(), String> {
    let seed = report.seed;
    let operation = past_the_lagging_replica(report, node_4_answers)?;
    let sent: Vec<u64> = operation.sends.iter().map(|send| send.0).collect();
    if sent != [split::LAGGING, split::NODES] {
        return Err(format!(
            "seed {seed}: the write was sent to {sent:?}, where after node {} answered \
             `NotLeader`, and node 4 refused it or was silent, it sends nothing more (D-195, \
             K3): sends {:?}",
            split::LAGGING,
            operation.sends
        ));
    }
    if operation.proposers != [split::LAGGING] {
        return Err(format!(
            "seed {seed}: the write took effect at entries proposed by {:?}, where only node \
             {}'s proposal of the late copy takes effect (D-195, K3)",
            operation.proposers,
            split::LAGGING
        ));
    }
    report.check()?;
    report.writes_keep_their_seq()?;
    report.linearizable()
}

/// T6 where the write goes on to P's leader `L` after node 4's refusal: whether it took
/// effect twice, at the entry `L` proposed and at the one [`split::LAGGING`] proposed for
/// the late copy. Two effects by any other pair of servers are an error, as more are.
fn twice_with_the_late_copy(report: &split::UnheldClient) -> Result<bool, String> {
    let seed = report.seed;
    let operation = past_the_lagging_replica(report, true)?;
    let leader = report
        .leader
        .ok_or_else(|| format!("seed {seed}: no leader read"))?;
    if operation.proposers.len() > 1 && operation.proposers != [leader, split::LAGGING] {
        return Err(format!(
            "seed {seed}: the write took effect at entries proposed by {:?}, where P's leader \
             {leader} proposes the resend and node {} the late copy: sends {:?}",
            operation.proposers,
            split::LAGGING,
            operation.sends
        ));
    }
    Ok(operation.proposers.len() == 2)
}

/// **T6: a replica that answered the write's own send `NotLeader` leads P and proposes the
/// network's late copy of that send, and the write takes effect once** (SHARD.md §3;
/// D-195, K3; the amended ruling's T6), every seed, at every tier, on the lossless network.
/// `split::run_unheld_late_duplicate` cuts [`split::LAGGING`] off from P's leader `L` until
/// it stands as a pre-candidate, sends the writer's one put of P's key first to it, which
/// answers `NotLeader` with no leader, and then by rotation to node 4, which refuses it with
/// no replica. Once the writer has stopped, the link heals, P's lead moves to
/// [`split::LAGGING`], and the bytes the writer's socket sent it arrive again from the
/// writer's own address, which the writer no longer holds: the network's late copy of the
/// client's own datagram. [`split::LAGGING`] never proposed the write, so it proposes the
/// copy.
/// - The correct client: one send of the number was answered by a replica, so after node
///   4's refusal it sends nothing more and waits out its deadline. On every seed its one
///   wait lasted to the deadline, by the client's own count, it sent to [`split::LAGGING`]
///   and node 4 alone, and the write took effect exactly once, by the copy; the run's checks
///   and history pass, and so does K3 read off the trace.
/// - `ClientKeepsSeqPastPending`, K3 as first ruled, keeps the number past node 4's refusal
///   and sends it to node 1 and on to `L`, which proposes it: the copy is a second proposal
///   by another leader, and the write takes effect twice. The seeds where it does are
///   printed with their rate, held above zero at every tier, and at a thousand seeds and
///   above to [`T6_FLOOR`] percent of the seeds. On every seed the trace check fails it by
///   its second clause, a send where the write sends nothing more.
/// - `ClientRetriesRefuser`, the client as built, resends under a fresh number after a
///   lookup: the double apply D-195's client rules exist for, on a schedule the network can
///   produce. Where `L` is node 1, the server after node 4, the resend reaches it however
///   long the lookup took, and the write takes effect twice on every such seed; where `L` is
///   node 2 it does if the lookup left time for node 1's `NotLeader`. The seeds are printed
///   with their rate, held above zero at every tier, and at a thousand seeds and above to
///   [`T6_AS_BUILT_FLOOR`] percent of the seeds. On every seed the trace check fails it by its
///   first clause.
/// - `UnheldLocalDropped`, the node as built: node 4 is silent, the writer waits out its
///   deadline, and on every seed the write takes effect exactly once, as it did before
///   D-195.
///
/// **This goes red the same day as T7**, when sessions (#21) land: the copy is under the write's
/// own number, so a record of the client's writes that travels with the range drops it, and
/// `ClientKeepsSeqPastPending`'s write takes effect once on every seed. Then assert that, in the
/// change that sets T7 right; the K3 check still fails the variant on every seed here. The two
/// effects under `ClientRetriesRefuser` stay, since a fresh number is another write to such a
/// record.
// D-195
#[test]
fn a_replica_that_answered_the_write_not_leader_proposes_its_late_copy_and_the_write_takes_effect_once()
 {
    let seeds = seeds();
    let run = |seed: u64, client: &[RangeVariant], node: NodeVariants| {
        split::run_unheld_late_duplicate(seed, (RangeVariants::of(client), node))
    };
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    // Whether the write took effect twice under each of the two client variants.
    let outcomes = sweep(seeds, |seed| -> Result<[bool; 2], String> {
        let correct = run(seed, &[], NodeVariants::correct());
        let had = invariants::judged(&correct.records);
        *tally(&judged) += had;
        let once = once_by_the_late_copy(&correct, true).and_then(|()| {
            let writer = &correct.stats[0];
            if (writer.waited_out, writer.returned_waiting) != (1, 0) {
                return Err(format!(
                    "seed {seed}: {} of the writer's waits lasted to the deadline and an outcome \
                     ended {}, where it waits once, and no outcome can arrive before the \
                     deadline (D-195, K3)",
                    writer.waited_out, writer.returned_waiting
                ));
            }
            Ok(())
        });
        if once.is_err() {
            write_trace(&format!("split-unheld-late-copy-{seed}"), &correct.jsonl());
        }
        once?;
        let keeps = run(
            seed,
            &[RangeVariant::ClientKeepsSeqPastPending],
            NodeVariants::correct(),
        );
        let kept = twice_with_the_late_copy(&keeps)
            .map_err(|why| format!("under ClientKeepsSeqPastPending, {why}"))?;
        match keeps.writes_keep_their_seq() {
            Err(why) if why.contains("sends nothing more") => {}
            other => {
                return Err(format!(
                    "seed {seed}: under ClientKeepsSeqPastPending the K3 check said {other:?}, \
                     where the write goes on after node 4's refusal though node {} had answered \
                     it",
                    split::LAGGING
                ));
            }
        }
        let built = run(
            seed,
            &[RangeVariant::ClientRetriesRefuser],
            NodeVariants::correct(),
        );
        let fresh = twice_with_the_late_copy(&built)
            .map_err(|why| format!("under ClientRetriesRefuser, {why}"))?;
        under_a_fresh_number(&built)?;
        if built.leader == Some(1) && !fresh {
            return Err(format!(
                "seed {seed}: under ClientRetriesRefuser, with node 1 leading P, the write took \
                 effect at entries proposed by {:?}, where its resend under a fresh number to \
                 node 1 is one proposal and the late copy another",
                built.operation(split::UNHELD_WRITER).proposers
            ));
        }
        let dropped = run(
            seed,
            &[],
            NodeVariants::correct().with(NodeVariant::UnheldLocalDropped),
        );
        once_by_the_late_copy(&dropped, false)
            .map_err(|why| format!("under UnheldLocalDropped, {why}"))?;
        Ok([kept, fresh])
    });
    let caught = |at: usize| {
        outcomes
            .iter()
            .filter(|outcome| outcome.as_ref().is_ok_and(|twice| twice[at]))
            .count()
    };
    let (kept, fresh) = (caught(0), caught(1));
    let percent = |count: usize| count as f64 * 100.0 / seeds as f64;
    println!(
        "split's T6, the correct client: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split's T6: {seeds} seeds, {} passed; the correct client's write and \
         UnheldLocalDropped's took effect once on each of those; ClientKeepsSeqPastPending's took \
         effect twice on {kept} ({:.1} %) and ClientRetriesRefuser's on {fresh} ({:.1} %)",
        outcomes.iter().filter(|outcome| outcome.is_ok()).count(),
        percent(kept),
        percent(fresh)
    );
    let verdicts: Vec<Result<(), String>> = outcomes
        .into_iter()
        .map(|outcome| outcome.map(|_| ()))
        .collect();
    verdict(&verdicts).unwrap_or_else(|why| panic!("T6: {why}"));
    for (variant, caught, floor) in [
        ("ClientKeepsSeqPastPending", kept, T6_FLOOR),
        ("ClientRetriesRefuser", fresh, T6_AS_BUILT_FLOOR),
    ] {
        assert!(
            caught > 0,
            "T6: {variant}'s write took effect twice on no seed of the tier; if sessions (#21) \
             have landed, this test's doc says what changes here"
        );
        if seeds >= 1000 {
            assert!(
                caught * 100 >= usize::try_from(seeds).expect("small") * floor,
                "T6: {variant}'s write took effect twice on {caught} of {seeds} seeds, under the \
                 floor of {floor} % at this tier"
            );
        }
    }
}

/// T7's residual on one run of `whose` client, sent first to the server `sends` starts with:
/// the run was built; the write was sent to `sends` and then to P's leader `L` and nowhere
/// else, and returned; it took effect at an entry `L` proposed and again at the one
/// [`split::FOLLOWER`] proposed for the network's late copy; and the run's checks pass, none
/// of which reads a write's second proposal by another leader.
fn twice_after_it_returned(
    report: &split::UnheldClient,
    whose: &str,
    sends: &[u64],
) -> Result<(), String> {
    report.built()?;
    let seed = report.seed;
    let leader = report
        .leader
        .ok_or_else(|| format!("seed {seed}: no leader read"))?;
    let operation = report.operation(split::UNHELD_WRITER);
    let sent: Vec<u64> = operation.sends.iter().map(|send| send.0).collect();
    let mut expected = sends.to_vec();
    expected.push(leader);
    if sent != expected || operation.returned_after.is_none() || !report.copied {
        return Err(format!(
            "seed {seed}: with {whose} the write was sent to {sent:?}, returned: {}, and its late \
             copy was delivered: {}, where T7's schedule sends it to {expected:?}, P's leader \
             {leader} answers it, and the network then delivers node {}'s copy (D-195, K3)",
            operation.returned_after.is_some(),
            report.copied,
            split::FOLLOWER
        ));
    }
    if operation.proposers == [leader] {
        return Err(format!(
            "seed {seed}: with {whose} node {} did not propose the late copy of a write P's \
             leader {leader} had applied, so the residual this test holds did not show (D-195; \
             #21). If a record of the client's writes now travels with the range, that is the \
             day it closed: make this test assert one effect, record it in a DECISIONS.md entry \
             that supersedes D-195's residual, and correct SHARD.md §3, §9 and Q10. Otherwise \
             the schedule moved, and the run must be built again",
            split::FOLLOWER
        ));
    }
    if operation.proposers != [leader, split::FOLLOWER] {
        return Err(format!(
            "seed {seed}: with {whose} the write took effect at entries proposed by {:?}, where \
             P's leader {leader} proposes it and node {} its late copy",
            operation.proposers,
            split::FOLLOWER
        ));
    }
    report.check()
}

/// **T7: a known residual, not a property. A follower that answered the write's own send
/// `NotLeader` leads P after P's leader has applied the write, and proposes the network's
/// late copy of that send, so a write that returned takes effect a second time** (SHARD.md
/// §3, §9; D-195, the ruling on K3's scope; #21), every seed, at every tier, on the lossless
/// network. It is T6 with the two answers in the other order
/// (`split::run_unheld_copy_at_follower`), and the network can produce it: the copy is of a
/// datagram the client sent, from the address it sent it from, to the server it sent it to.
/// - D-195's client, sent first to node 4. Node 4 refuses the write, and since every send of
///   its number so far was refused by a node with no replica it goes on, to
///   [`split::FOLLOWER`], whose `NotLeader` it follows to P's leader `L` as it would have
///   before D-195: K3 is asked at a refusal from a node with no replica and nowhere else.
///   `L` applies it and it returns. Then [`split::FOLLOWER`] leads P, gets the late copy, has
///   no record of `L`'s proposal, and proposes it again: two effects, `L`'s and its own.
/// - The client and the node before D-195, `ClientRetriesRefuser` with `UnheldLocalDropped`,
///   sent first to [`split::FOLLOWER`]: the same two effects. So this schedule is main's too.
///   On others the client before D-195 applies the write once and D-195's twice (D-195,
///   "Safety against main").
/// - The same pair sent first to node 4, which is what D-195's client pays: node 4 is silent,
///   the write is abandoned there as pending and takes no effect, where D-195's client
///   returns it and can apply it twice.
///
/// Nothing else writes the key, so the history cannot see the second put, and the entries
/// are counted. On how many seeds each run got there is printed; it is every seed, and
/// asserted of every seed.
///
/// **When this goes red** because the second effect is gone, sessions (#21) have closed the
/// residual: a record of the client's writes that travels with the range dropped the copy.
/// Then make both halves assert one effect, record it in an entry of `docs/DECISIONS.md` that
/// supersedes D-195's residual, and correct SHARD.md §3, §9 and Q10. Do not rebuild the
/// schedule to bring the second effect back.
// D-195
#[test]
fn a_follower_proposes_the_late_copy_of_a_write_its_leader_applied_until_sessions_close_it() {
    let seeds = seeds();
    let before = || {
        (
            RangeVariants::of(&[RangeVariant::ClientRetriesRefuser]),
            NodeVariants::correct().with(NodeVariant::UnheldLocalDropped),
        )
    };
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| -> [Result<(), String>; 3] {
        let ours = split::run_unheld_copy_at_follower(
            seed,
            (RangeVariants::correct(), NodeVariants::correct()),
            split::NODES,
        );
        let had = invariants::judged(&ours.records);
        *tally(&judged) += had;
        let ours_twice =
            twice_after_it_returned(&ours, "D-195's client", &[split::NODES, split::FOLLOWER])
                .and_then(|()| ours.writes_keep_their_seq());
        if ours_twice.is_err() {
            write_trace(&format!("split-unheld-follower-{seed}"), &ours.jsonl());
        }
        let theirs = split::run_unheld_copy_at_follower(seed, before(), split::FOLLOWER);
        let theirs_twice =
            twice_after_it_returned(&theirs, "the client before D-195", &[split::FOLLOWER]);
        if theirs_twice.is_err() {
            write_trace(
                &format!("split-unheld-follower-before-{seed}"),
                &theirs.jsonl(),
            );
        }
        let gave_up = split::run_unheld_copy_at_follower(seed, before(), split::NODES);
        let no_effect = gave_up.built().and_then(|()| {
            let operation = gave_up.operation(split::UNHELD_WRITER);
            let sent: Vec<u64> = operation.sends.iter().map(|send| send.0).collect();
            if sent != [split::NODES]
                || operation.returned_after.is_some()
                || operation.took_effect != 0
                || gave_up.copied
            {
                return Err(format!(
                    "seed {seed}: with the client before D-195 sent first to node 4, which is \
                     silent, the write was sent to {sent:?}, returned: {}, and took effect at \
                     {} entries, where it gives up at node 4 without effect",
                    operation.returned_after.is_some(),
                    operation.took_effect
                ));
            }
            gave_up.check()
        });
        [ours_twice, theirs_twice, no_effect]
    });
    let reached = |at: usize| outcomes.iter().filter(|runs| runs[at].is_ok()).count();
    println!(
        "split's T7, the correct client: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split's T7, the residual of #21: {seeds} seeds; a follower that had answered the write \
         NotLeader proposed its late copy after P's leader applied it, two effects of a write \
         that returned, on {} with D-195's client sent first to node 4 and on {} with the client \
         and node before D-195 sent first to the follower; sent first to node 4, the client \
         before D-195 gave up there without effect on {}",
        reached(0),
        reached(1),
        reached(2)
    );
    // One verdict a seed, by the first of its runs that fails, so the seeds it names are seeds.
    let verdicts: Vec<Result<(), String>> = outcomes
        .into_iter()
        .map(|runs| runs.into_iter().collect())
        .collect();
    verdict(&verdicts).unwrap_or_else(|why| panic!("T7: {why}"));
}

/// Runs `split::twice::run` about `refuser` on every seed, with the rules of `once` and with
/// `without`, the behaviour before them.
///
/// With the rules the copy reaches the refuser after the split, the write has one effect and one
/// number, and its client hears nothing, since the one answer was lost: it ends as unknown. Without
/// them the client writes again in the right half, over the second client's value, and no order of
/// one write explains what that client reads.
// D-249
fn the_late_copy_after_a_split(
    refuser: split::twice::Refuser,
    without: RangeVariant,
    heard: impl Fn(&split::UnheldClient) -> bool + Sync,
) {
    let run = |seed, set| {
        let report = split::twice::run(seed, (set, NodeVariants::correct()), refuser);
        report.built().and_then(|()| {
            if !report.copied {
                return Err(format!("seed {seed}: no copy came after the split"));
            }
            Ok(report)
        })
    };
    let with = |seed| {
        let report: split::UnheldClient = run(seed, RangeVariants::correct())?;
        let write = report.operation(split::UNHELD_WRITER);
        let numbers: BTreeSet<u64> = write.sends.iter().map(|send| send.3).collect();
        let judged = report.check().and_then(|()| report.linearizable());
        if judged.is_err()
            || write.took_effect != 1
            || write.returned_after.is_some()
            || numbers != BTreeSet::from([0])
            || !heard(&report)
        {
            write_trace(&format!("split-twice-{refuser:?}-{seed}"), &report.jsonl());
            return Err(format!(
                "seed {seed}, {refuser:?}: {judged:?}; {write:?}; {:?}",
                report.stats[0]
            ));
        }
        Ok(())
    };
    let before = |seed| {
        let report: split::UnheldClient = run(seed, RangeVariants::of(&[without]))?;
        let write = report.operation(split::UNHELD_WRITER);
        if report.linearizable().is_ok() || write.took_effect != 2 {
            write_trace(
                &format!("split-twice-{refuser:?}-before-{seed}"),
                &report.jsonl(),
            );
            return Err(format!(
                "seed {seed}, {refuser:?}: {without:?} is not found out; {write:?}; {:?}",
                report.stats[0]
            ));
        }
        Ok(())
    };
    let verdicts: Vec<Result<(), String>> =
        sweep(seeds(), |seed| with(seed).and_then(|()| before(seed)));
    verdict(&verdicts).unwrap_or_else(|why| panic!("{refuser:?}: {why}"));
}

/// **The server that proposed a write refuses no copy of it after a split** (`once::may_stand`;
/// #327): the copy meets silence. `SpanBeforeRecord`, the server before that, refuses it.
// D-249
#[test]
fn a_late_copy_at_the_proposer_after_a_split_writes_once() {
    the_late_copy_after_a_split(
        split::twice::Refuser::Proposer,
        RangeVariant::SpanBeforeRecord,
        |report| report.stats[0].mismatched == 0,
    );
}

/// **A refusal from a server that the last send did not go to is no answer** (`once::counts`;
/// #327): the client drops the follower's. `ClientTakesAnyRefusal`, the client before that, does
/// not.
// D-249
#[test]
fn a_late_copy_at_a_follower_after_a_split_writes_once() {
    the_late_copy_after_a_split(
        split::twice::Refuser::Follower,
        RangeVariant::ClientTakesAnyRefusal,
        |report| report.stats[0].mismatched == 0 && report.stats[0].unattributed > 0,
    );
}

/// **A write is not sent under a new number while an earlier send is open**
/// (`once::Sends::all_went_to`; #327): its last target refuses it, the follower that it went to
/// first has done it, and the client ends it as unknown. `ClientTakesAnyRefusal` writes again.
// D-249
#[test]
fn a_late_send_after_a_split_with_an_earlier_one_open_writes_once() {
    the_late_copy_after_a_split(
        split::twice::Refuser::LastTarget,
        RangeVariant::ClientTakesAnyRefusal,
        |report| report.stats[0].refused_with_a_send_open == 1,
    );
}

/// The `RangeUnheldAnswered` node `node` traced for `client`'s process under `range`.
fn unheld_answers(report: &split::UnheldClient, node: u64, client: u64, range: u64) -> usize {
    report
        .records
        .iter()
        .filter(|record| {
            record.node.map(|at| u64::from(at.get())) == Some(node)
                && matches!(&record.event, TraceEvent::RangeUnheldAnswered { client: by, range: of, .. }
                    if *by == client << 32 && *of == range)
        })
        .count()
}

/// **K6: a lookup that a node with no replica of a system range refuses goes on to the next
/// server** (SHARD.md §1, §3; D-195, K6), every seed, at every tier, on the lossless
/// network. P is split first; the clients' cache holds nothing, with its hints for the root
/// and the meta range naming node 4, which holds neither, and each puts or gets R's key once.
/// On every seed node 4 refused each client's first ask of the root and of the meta range,
/// carrying nothing, each client's lookup went on past it and found R, so each operation's
/// first send named R, and each returned; the run's checks and history pass, and the
/// writer's sends keep their number and range. A lookup that gave up at node 4's refusal
/// would leave the cache empty, and the operation would go first to P at the first
/// generation by the scenario's map.
// D-195
#[test]
fn a_lookup_a_node_with_no_replica_of_the_system_range_refuses_goes_on_to_the_next_server() {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_unheld_client(
            seed,
            (RangeVariants::correct(), NodeVariants::correct()),
            split::ClientCase::LookupPastNoReplica,
            split::ClientNet::Lossless,
        );
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        let outcome = report.built().and_then(|()| {
            for n in [split::UNHELD_WRITER, split::UNHELD_READER] {
                let operation = report.operation(n);
                let root = unheld_answers(&report, split::NODES, n, root_range());
                let meta = unheld_answers(&report, split::NODES, n, meta_range());
                if root == 0 || meta == 0 {
                    return Err(format!(
                        "seed {seed}: node 4 answered client {n}'s lookups {root} times for the \
                         root and {meta} for the meta range, where both hints name it"
                    ));
                }
                if operation.sends.first().map(|send| send.1) != Some(report.range) {
                    return Err(format!(
                        "seed {seed}: client {n}'s first send named {:?}, not R, range {}, \
                         which its lookup past node 4 finds (D-195, K6)",
                        operation.sends.first(),
                        report.range
                    ));
                }
                if operation.returned_after.is_none() {
                    return Err(format!(
                        "seed {seed}: client {n} did not return: sends {:?}",
                        operation.sends
                    ));
                }
            }
            report.check()?;
            report.writes_keep_their_seq()?;
            report.linearizable()
        });
        if outcome.is_err() {
            write_trace(&format!("split-unheld-lookup-{seed}"), &report.jsonl());
        }
        outcome
    });
    println!(
        "split's lookup past a node with no replica of the system ranges: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split's lookup past a node with no replica of the system ranges: {seeds} seeds, {} \
         passed",
        outcomes.iter().filter(|outcome| outcome.is_ok()).count()
    );
    verdict(&outcomes).unwrap_or_else(|why| panic!("K6: {why}"));
}

/// The lookups client `n` sent between the last refusal its first operation counted and the
/// invocation of its second: a client's route, lookups included, runs before the operation's
/// `ClientInvoke`, so they are what the first operation's end asked for (D-195, K4).
fn lookups_at_the_next_route(report: &split::UnheldClient, n: u64) -> usize {
    let of = |client: u64| client >> 32 == n;
    let second = report
        .records
        .iter()
        .enumerate()
        .filter(|(_, record)| {
            matches!(&record.event, TraceEvent::ClientInvoke { client, .. } if of(*client))
        })
        .nth(1)
        .map_or(report.records.len(), |(at, _)| at);
    let refused = report.records[..second]
        .iter()
        .rposition(|record| {
            matches!(&record.event, TraceEvent::ClientMismatch { client, .. } if of(*client))
        })
        .unwrap_or(second);
    report.records[refused..second]
        .iter()
        .filter(|record| match &record.event {
            TraceEvent::MessageSent { from, payload, .. } if *from == raft::client_addr(n) => {
                RangedRequest::decode(payload.bytes().clone())
                    .is_ok_and(|asked| matches!(asked.request.command, Command::Lookup { .. }))
            }
            _ => false,
        })
        .count()
}

/// The root's range id.
fn root_range() -> u64 {
    ananke_shard::system::ROOT_RANGE.get()
}

/// The meta range's id.
fn meta_range() -> u64 {
    ananke_shard::system::META_RANGE.get()
}

/// **K4's exhaustion: a write that every server refuses with no replica is abandoned at
/// once, and its range is looked up at the client's next route** (SHARD.md §3; D-195, K4),
/// every seed, at every tier, on the lossless network. The clients' cache holds
/// [`split::GONE_RANGE`] over P's key, a range no server holds, at a generation above P's,
/// which no refusal's descriptor replaces (K5). On every seed the writer's put was sent to
/// each of the four servers once, each refused it with no replica, and it was abandoned
/// without waiting, every send of its number refused that way, and took no effect. The
/// lookups are counted exactly: the writer looked the range up twice, once at its next
/// operation's route, which the put's exhaustion asked for, and once at that get's own
/// exhaustion, and the reader once, at its get's; and the trace holds the writer's first
/// lookup between the put's last refusal and the get's invocation. The run's checks and
/// history pass, and the writer's sends keep their number and range. A client that marked
/// the range for a get alone would route the writer's next operation by the entry, and look
/// the range up once, after it.
// D-195
#[test]
fn a_write_every_server_refuses_with_no_replica_is_abandoned_and_its_range_looked_up_next() {
    let seeds = seeds();
    // D-216: how often the checks that can have nothing to judge had something.
    let judged = std::sync::Mutex::new(Judged::default());
    let outcomes = sweep(seeds, |seed| {
        let report = split::run_unheld_client(
            seed,
            (RangeVariants::correct(), NodeVariants::correct()),
            split::ClientCase::EveryServerRefuses,
            split::ClientNet::Lossless,
        );
        let had = invariants::judged(&report.records);
        *tally(&judged) += had;
        let outcome = report.built().and_then(|()| {
            let write = report.operation(split::UNHELD_WRITER);
            let mut sent: Vec<u64> = write.sends.iter().map(|send| send.0).collect();
            sent.sort_unstable();
            let numbers: Vec<u64> = write.sends.iter().map(|send| send.3).collect();
            if sent != [1, 2, 3, 4]
                || write.sends.iter().any(|send| send.1 != split::GONE_RANGE)
                || numbers.iter().any(|number| *number != numbers[0])
            {
                return Err(format!(
                    "seed {seed}: the put was sent {:?}, where it goes to each server once under \
                     its one number (D-195, K3 and K4)",
                    write.sends
                ));
            }
            for server in 1..=split::NODES {
                if unheld_answers(&report, server, split::UNHELD_WRITER, split::GONE_RANGE) == 0 {
                    return Err(format!(
                        "seed {seed}: server {server} did not refuse the put with no replica"
                    ));
                }
            }
            let [writer, reader] = &report.stats;
            let waits = writer.waited_out + writer.returned_waiting;
            if write.returned_after.is_some() || write.took_effect != 0 || waits != 0 {
                return Err(format!(
                    "seed {seed}: the put returned: {}, took effect at {} entries and waited \
                     {waits} times, where every send of its number was refused with no replica",
                    write.returned_after.is_some(),
                    write.took_effect,
                ));
            }
            let at_the_next_route = lookups_at_the_next_route(&report, split::UNHELD_WRITER);
            if (writer.lookups, reader.lookups) != (2, 1) || at_the_next_route == 0 {
                return Err(format!(
                    "seed {seed}: the writer looked up {} times and the reader {}, and the writer \
                     sent {at_the_next_route} lookups between its put's last refusal and its get, \
                     where a write every server refused marks the range for the next route, and a \
                     get looks it up at once: twice and once, the first before the get (D-195, \
                     K4)",
                    writer.lookups, reader.lookups
                ));
            }
            report.check()?;
            report.writes_keep_their_seq()?;
            report.linearizable()
        });
        if outcome.is_err() {
            write_trace(&format!("split-unheld-exhausted-{seed}"), &report.jsonl());
        }
        outcome
    });
    println!(
        "split's write every server refused with no replica: {}",
        judged.into_inner().unwrap()
    );
    println!(
        "split's write every server refused with no replica: {seeds} seeds, {} passed",
        outcomes.iter().filter(|outcome| outcome.is_ok()).count()
    );
    verdict(&outcomes).unwrap_or_else(|why| panic!("K4's exhaustion: {why}"));
}

/// What is asked of a run of shape (iii) whose node 4 came back with both halves: every check, the
/// write by the old route proposed by the right half alone and read by the new one, both halves'
/// values from before the crash and after it, and that node 4 itself serves the two.
fn split_in_one(run: &SplitCrash, right: u64) -> Result<(), String> {
    run.check()?;
    run.both_halves_serve()?;
    run.node_4_serves()?;
    let took = run.took_the_stale_write();
    if run.lost()? || took.is_empty() || took.iter().any(|(range, _)| *range != right) {
        return Err(format!(
            "seed {}: the write by the old route was proposed at {took:?} and the right half is \
             range {right}",
            run.seed
        ));
    }
    Ok(())
}

/// Shape (iii) on the correct node, at every tier (SHARD.md §10, §12): on every seed node 4
/// crashes within [`split::crash::LOOK`] of the sync of its apply of the split, and comes back
/// with both halves, each with its own span. A client with the route from before the split, sent
/// to node 4, is told of both and writes through the right half. Node 4 is given the lead of both
/// halves, and a client with the new routes reads that write and what was written before the
/// split, and writes to both.
// D-179
#[test]
fn a_node_that_crashes_at_its_apply_of_a_split_comes_back_with_both_halves() {
    let count = seeds();
    let outcomes = sweep(count, |seed| -> Result<_, String> {
        let run = crash_splitting(seed, RangeVariants::correct());
        let window = run.window()?;
        let back = run.recovered()?;
        if back != Recovered::BothHalves {
            return Err(format!("seed {seed}: node 4 came back with {back:?}"));
        }
        split_in_one(&run, window.right)?;
        Ok((window.waited, window.lived, window.again))
    });
    let windows = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let windows = windows.unwrap_or_else(|why| panic!("{why}"));
    println!(
        "split (iii): {count} crashes at the apply of a split, at most {:?} after the sync, which \
         came at most {:?} after the commit; {} with a second sync before the crash",
        windows.iter().map(|window| window.1).max(),
        windows.iter().map(|window| window.0).max(),
        windows.iter().filter(|window| window.2).count()
    );
}

/// Whether check 20 holds node 3's vote in the right half by its restatement and by nothing else:
/// with every `RangesRestated` out of the trace the vote is one of a node that holds no replica.
fn votes_by_its_restatement(run: &Restated, order: &Order) -> Result<(), String> {
    let mut unstated = invariants::PlaceholderVotesOnce::default();
    for record in &run.records {
        if !matches!(record.event, TraceEvent::RangesRestated { .. }) {
            unstated.push(record);
        }
    }
    let said = unstated.verdict().err().unwrap_or_default();
    let vote = format!("node {} granted range {}'s", restated::LEADER, order.right);
    if said.contains(&vote) && said.contains("from a node that holds no replica of it") {
        return Ok(());
    }
    let seed = run.seed;
    Err(format!(
        "seed {seed}: check 20 without a restatement says {said:?}"
    ))
}

/// Whether what the meta range named of either half before node 4 applied the split waited in
/// check 16 until node 4 said how it came by that half, and agreed with it then. Node 3 leads the
/// right half before that where node 4's placeholder votes for it, and tells the meta range so.
/// How many descriptors of the right half waited.
// D-251
fn both_halves_wait(run: &Restated, order: &Order, of_p: usize) -> Result<usize, String> {
    let (seed, records) = (run.seed, &run.records[..]);
    let created = records.iter().position(|record| {
        matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == order.right)
    });
    let created = created.ok_or_else(|| format!("seed {seed}: node 4 made no right half"))?;
    let named = records[..order.traced]
        .iter()
        .flat_map(|record| match &record.event {
            TraceEvent::MetaApplied { descriptors, .. } => &descriptors[..],
            _ => &[],
        });
    let of_right = named.filter(|of| of.range == order.right).count();
    let mut checker = invariants::folded(&records[..order.traced]);
    let before = (checker.meta().waiting(), checker.meta().agreed());
    checker.extend(&records[order.traced..=created]);
    let after = (checker.meta().waiting(), checker.meta().agreed());
    let all = of_p + of_right;
    if created < order.traced || before != (all, 0) || after != (0, all) {
        return Err(format!(
            "seed {seed}: the meta range named P {of_p} times and the right half {of_right} times \
             before node 4's apply, and check 16 stood at {before:?} then and at {after:?} after it"
        ));
    }
    Ok(of_right)
}

/// Whether check 16 lets what the meta range names of P wait for the first apply of the split
/// that a node traces, and no longer, and lets it wait for node 3's statement alone: with that
/// out of the trace it fails at the record where the meta range names P. How many it let wait.
///
/// What the meta range names of the right half is no part of this, so it is taken out of the
/// records first. [`both_halves_wait`] asks for it.
// D-192
// D-251: the right half can have a leader before the split is traced.
fn waits_for_the_first_apply(run: &Restated, order: &Order) -> Result<usize, String> {
    let mut of_p = run.records.clone();
    for record in &mut of_p {
        if let TraceEvent::MetaApplied { descriptors, .. } = &mut record.event {
            descriptors.retain(|of| of.range != order.right);
        }
    }
    let (seed, records) = (run.seed, &of_p[..]);
    let split = |record: &TraceRecord| {
        matches!(record.event, TraceEvent::RangeDescriptor { range: split::PARENT, generation, .. }
            if generation == order.generation)
    };
    let landed = records[order.traced..].iter().position(split);
    let landed = order.traced + landed.ok_or_else(|| format!("seed {seed}: P was not split"))?;
    let mut checker = invariants::folded(&records[..=order.named]);
    let mut counts = vec![(checker.meta().waiting(), checker.meta().agreed())];
    checker.extend(&records[order.named + 1..landed]);
    counts.push((checker.meta().waiting(), checker.meta().agreed()));
    checker.extend(&records[landed..=landed]);
    counts.push((checker.meta().waiting(), checker.meta().agreed()));
    let waited = checker.meta().waited();
    if waited == 0 || counts != [(1, 0), (waited, 0), (0, waited)] {
        return Err(format!(
            "seed {seed}: check 16 let {waited} descriptors wait, and stood at {counts:?} where the \
             meta range named P, before the first apply of the split, and after it"
        ));
    }
    let mut unstated = invariants::folded(&records[..order.crashed]);
    for record in &records[order.crashed..=order.named] {
        if !split(record) {
            unstated.push(record);
        }
    }
    let said = unstated.verdict_of(Fold::MetaNeverGoesBack);
    let said = said.err().unwrap_or_default();
    let names = format!(
        "names range {} at generation {}",
        split::PARENT,
        order.generation
    );
    if said.contains(&names) && said.contains("which check 7 had not traced before it") {
        return Ok(waited);
    }
    Err(format!(
        "seed {seed}: check 16 without node 3's statement says {said:?}"
    ))
}

/// Whether node 4, onto which P has moved, makes R's placeholder before any record says that R was
/// created. Node 3 asks for its vote in R, and has only restated what it holds. The sharded
/// sweep's rule on what a node that joins may hold has to read R's place off that statement. A
/// creation comes later in the run, and the rule would take the place from it too. So it is asked
/// of the records before the first one as well.
///
/// # Errors
///
/// What that rule says of the run.
// D-239
fn a_joiners_placeholder_comes_first(run: &Restated, order: &Order) -> Result<bool, String> {
    let right = order.right;
    let asked = |records: &[TraceRecord]| {
        placements(records).map_err(|why| format!("seed {}: {why}", run.seed))
    };
    asked(&run.records)?;
    let created = |record: &TraceRecord| matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == right);
    let first = run.records.iter().position(created);
    let before = &run.records[..first.unwrap_or(run.records.len())];
    asked(before)?;
    Ok(before.iter().any(|record| {
        record.node.map(|node| u64::from(node.get())) == Some(restated::FOLLOWER)
            && matches!(record.event, TraceEvent::RangeReplicaCreated { range } if range == right)
    }))
}

/// P's leader crashes once the split is on its disk and before it has traced it, with both
/// followers down (`sim/split/restated.rs`). On every seed it says at its next start that it
/// holds both halves, before any node has traced the split; the meta range applies what it says of
/// P before that too; and it votes in the right half, though it never traced how it came by it.
/// Every check passes to the run's end. Check 20 holds the vote, and check 16 lets the meta
/// range's descriptor wait, by the statement alone: without it each fails there. Before this,
/// check 20 had one seed of the sharded sweep for it (9699), and check 16 had none.
///
/// Node 4 holds nothing but what a move brought. Where it makes the right half's placeholder first,
/// the sharded sweep's rule on that takes it for one in its place. That placeholder votes, so the
/// right half can be led, and named by the meta range, before the split is traced too
/// ([`both_halves_wait`]).
// D-232
// D-239: the rule on what a node that joins may hold.
// D-251: the right half's descriptors.
#[test]
fn a_leader_back_with_a_split_no_node_has_traced_votes_in_it_and_tells_the_meta_range() {
    let count = seeds();
    let outcomes = sweep(count, |seed| -> Result<(usize, bool, usize), String> {
        let run = crash_before_the_trace(seed);
        run.check()?;
        let order = run.order()?;
        votes_by_its_restatement(&run, &order)?;
        let first = a_joiners_placeholder_comes_first(&run, &order)?;
        let of_p = waits_for_the_first_apply(&run, &order)?;
        Ok((of_p, first, both_halves_wait(&run, &order, of_p)?))
    });
    let outcomes = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let outcomes = outcomes.unwrap_or_else(|why| panic!("{why}"));
    let waited = || outcomes.iter().map(|(waited, _, _)| *waited);
    let first = outcomes.iter().filter(|(_, first, _)| *first).count();
    let led = outcomes.iter().filter(|(_, _, of_right)| *of_right > 0);
    let led = led.count();
    println!(
        "a restated split: the meta range named the right half before its first trace on {led} of \
         {count} seeds"
    );
    // On 561 of seeds 0 to 999. It is a draw, so a small sweep prints it. On none of a thousand,
    // `both_halves_wait` would ask nothing of the right half.
    // D-251
    if count >= 1000 {
        assert!(
            led > 0,
            "the meta range named the right half before its first trace on none of {count} seeds"
        );
    }
    println!(
        "a restated split: {count} seeds; the meta range named the left half before its first \
         trace {} times, {} of the seeds more than once; on {first} the node that joined made the \
         right half's placeholder before any record said that it was created",
        waited().sum::<usize>(),
        waited().filter(|times| *times > 1).count()
    );
    // It was so on 1,000 of 1,000 seeds (D-239).
    assert!(
        first * 100 >= outcomes.len() * 99,
        "node 4 made the right half's placeholder first on {first} of {count} seeds"
    );
}

/// Shape (iii) where a split's apply is two batches. The crash falls after the first, the applied
/// index. If the second is not on the disk by then, node 4 comes back with P past the split and
/// with its old span, and with no right half. At that start check 7 says that P's descriptor is
/// not the one of the other replicas, and check 8 that the right half is missing. Node 4 leads P
/// then, and takes the write by the old route, which the right half's reader does not find: the
/// clients' history has no order on that key. Raft's state machine safety, check 4, trips on the
/// same write, which node 4 applies and the other replicas of P refuse. If the second batch is
/// there, the run is the correct one's.
///
/// Whether it is there is the disk's draw. Over seeds 0 to 999 it was missing on 990, all of the
/// first twenty and 98 of the first hundred among them. So nine seeds in ten are asked for, at
/// every tier (D-061).
// D-181
#[test]
fn a_split_applied_in_two_batches_brings_the_old_span_back_and_loses_a_write() {
    let two = RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor]);
    let count = seeds();
    let outcomes = sweep(count, |seed| -> Result<bool, String> {
        let run = crash_splitting(seed, two);
        let window = run.window()?;
        if run.recovered()? == Recovered::BothHalves {
            return split_in_one(&run, window.right).map(|()| false);
        }
        let start = invariants::folded_for_moves(&run.records[..=run.back_at(&window)?]);
        let (split, right) = (window.split, window.right);
        for (fold, words) in [
            (
                Fold::DescriptorAgreement,
                format!("replica of range 2 was restated at index {split}"),
            ),
            (
                Fold::RightHalf,
                format!("no replica of the right half {right}"),
            ),
        ] {
            let said = start.verdict_of(fold).err().unwrap_or_default();
            if !said.contains(&words) || !said.contains("ode Some(4)") && !said.contains("node 4") {
                return Err(format!(
                    "seed {seed}: at node 4's start {fold:?} says {said:?}"
                ));
            }
        }
        let mut raft = r#move::raft_checker();
        raft.extend(ananke_sim::traced(&run.records));
        let said = raft.verdict().err().unwrap_or_default();
        // In the order in which the two replicas applied it.
        let differ = [
            "was applied to effect applied on one server and out_of_span on server",
            "was applied to effect out_of_span on one server and applied on server 4",
        ];
        let told = differ.iter().any(|words| said.contains(words));
        if !said.starts_with("state machine safety: ") || !told {
            return Err(format!(
                "seed {seed}: of the stale write Raft's checks say {said:?}"
            ));
        }
        let took = run.took_the_stale_write();
        let order = lin::check(&run.history());
        let on_the_key = order.as_ref().is_err_and(|why| {
            !why.exhausted && why.key.as_ref() == split::crash::STALE_KEY.as_bytes()
        });
        if took != [(split::PARENT, split::crash::VICTIM)] || !run.lost()? || !on_the_key {
            return Err(format!(
                "seed {seed}: the write by the old route was proposed at {took:?}, and the \
                 history says {order:?}"
            ));
        }
        Ok(true)
    });
    let caught = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let caught = caught.unwrap_or_else(|why| panic!("{why}"));
    let caught = caught.into_iter().filter(|caught| *caught).count();
    println!(
        "split (iii): under SplitNotAtomicWithDescriptor node 4 came back with P as it was before \
         the split, and a write was lost, on {caught}/{count} seeds"
    );
    let at_least = count * 9 / 10;
    assert!(
        caught as u64 >= at_least,
        "{caught} of {count} crashes fell between the two batches, and {at_least} should (D-181)"
    );
}

/// ananke#220 on the correct node, at every tier: R's leader loses its store, another voter is
/// behind the split, and the voter that is left leads R with the vote of the one that is behind.
/// On every seed that vote is a placeholder's, R's first leader since the loss is the node that
/// has R, and a client's write to R is answered, each within its bound.
// D-251
#[test]
fn a_range_with_one_store_lost_and_another_node_behind_has_a_leader_again() {
    let count = seeds();
    let outcomes = sweep(count, |seed| -> Result<_, String> {
        let run = run_lost_and_behind(seed, RangeVariants::correct());
        run.check()?;
        run.is_behind()?;
        let (leaders, votes) = (run.leaders(), run.votes_of_x());
        let led = leaders.first().filter(|led| led.0 == run.stays);
        let voted = led.is_some_and(|led| votes.first() == Some(&(led.0, led.1, false)));
        let (Some(led), true, Some(served)) = (led, voted, run.served()) else {
            return Err(format!(
                "seed {seed}: node {} lost its store, node {} was behind, and range {} had the \
                 leaders {leaders:?} by the votes {votes:?}; its first write was answered after {:?}",
                run.crashed,
                run.x,
                run.right,
                run.served()
            ));
        };
        Ok((led.2, served, run.offices()))
    });
    let took = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let took = took.unwrap_or_else(|why| panic!("{why}"));
    let spread = |of: fn(&(Duration, Duration, usize)) -> Duration| {
        let mut all: Vec<_> = took.iter().map(of).collect();
        all.sort_unstable();
        (all[all.len() / 2], all[all.len() - 1])
    };
    let offices = took.iter().map(|took| took.2).max().unwrap_or(0);
    println!(
        "one store lost and another node behind: {count} seeds; from the loss to a leader (median, \
         most) {:?}, to the first answered write {:?}, with {offices} offices at most",
        spread(|took| took.0),
        spread(|took| took.1)
    );
    let most = (spread(|took| took.0).1, spread(|took| took.1).1);
    assert!(
        most.0 <= LEADER_WITHIN && most.1 <= ANSWERED_WITHIN && offices <= MOST_OFFICES,
        "the longest from the loss to a leader and to an answered write are {most:?}, in {offices} \
         offices, and they should be within {LEADER_WITHIN:?} and {ANSWERED_WITHIN:?}, in \
         {MOST_OFFICES}"
    );
}

/// The same with an R so long that its snapshot streams for [`LONG_STREAM`] at least. Until it is
/// there no follower of R's leader has a replica, and what keeps the leader in office is that a
/// chunk is acknowledged in each window (D-049). On every seed the stream that gave R its second
/// replica went on for as long in the one office in which it ended. What comes before can still
/// cost offices, and R answered a write after [`MOST_OFFICES_LONG`] at most.
// D-251
// D-270: a stream that an office opened and did not keep goes on in the next one now, where one of
// its own began, so it is measured from the last office on and not from its opening.
#[test]
fn a_long_right_half_with_one_store_lost_loses_no_office_to_the_length_of_its_stream() {
    let outcomes = sweep(seeds(), |seed| -> Result<_, String> {
        let run = run_long(seed, Variants::default(), NodeVariants::correct());
        run.check()?;
        run.is_behind()?;
        let (copy, offices, served) = (run.second_copy(), run.offices(), run.served());
        match (copy, served) {
            (Some(took), Some(served)) if took >= LONG_STREAM && offices <= MOST_OFFICES_LONG => {
                Ok((took, served, offices))
            }
            _ => Err(format!(
                "seed {seed}: range {}'s second replica took a stream of {copy:?} in the office \
                 in which it ended, and its first write was answered after {served:?}, in {offices} \
                 offices: {:?}",
                run.right,
                run.leaders()
            )),
        }
    });
    let took = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let took = took.unwrap_or_else(|why| panic!("{why}"));
    println!(
        "a long right half: {} seeds; the stream took {:?} at least and {:?} at most, the first \
         write was answered after {:?} at most, in {:?} offices at most",
        took.len(),
        took.iter().map(|took| took.0).min(),
        took.iter().map(|took| took.0).max(),
        took.iter().map(|took| took.1).max(),
        took.iter().map(|took| took.2).max()
    );
}

/// The same where an acknowledged chunk counts for nothing (`RefusedNeverCounts`) and a stream ends
/// with its office (`StreamOfOneOffice`): R's leader loses its office in every window, the next one
/// begins the stream anew, and in all of [`AFTER_THE_LOSS`] R has no second replica and answers no
/// write.
// D-251
// D-270: with the node before it, since a stream outlives its office now.
#[test]
fn a_long_right_half_never_comes_back_where_an_acknowledged_chunk_keeps_no_office() {
    let one_office = NodeVariants::of(&[NodeVariant::StreamOfOneOffice]);
    let outcomes = sweep(seeds(), |seed| -> Result<_, String> {
        let never_counts = Variants::from(Variant::RefusedNeverCounts);
        let run = run_long(seed, never_counts, one_office);
        run.check()?;
        run.is_behind()?;
        let (copy, offices, served) = (run.second_copy(), run.offices(), run.served());
        if copy.is_some() || served.is_some() || offices <= MOST_OFFICES_LONG {
            return Err(format!(
                "seed {seed}: range {} came back, {copy:?} and {served:?}, or has no more offices \
                 than where an acknowledged chunk counts: {offices}",
                run.right
            ));
        }
        Ok(offices)
    });
    let offices = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let offices = offices.unwrap_or_else(|why| panic!("{why}"));
    println!(
        "a long right half where an acknowledged chunk counts for nothing: {} seeds, {:?} offices \
         at least and {:?} at most",
        offices.len(),
        offices.iter().min(),
        offices.iter().max()
    );
}

/// The same with a stream that outlives its office. Every office goes on where the one before it
/// stopped, so R can come back. But an acknowledged chunk that counts for nothing keeps no leader:
/// on every seed R has more offices than [`MOST_OFFICES_LONG`] until it answers, or until the run's
/// end.
// D-270: what is left of D-049's rule once a stream outlives its office.
#[test]
fn a_long_right_half_costs_offices_where_an_acknowledged_chunk_keeps_none() {
    let outcomes = sweep(seeds(), |seed| -> Result<_, String> {
        let never_counts = Variants::from(Variant::RefusedNeverCounts);
        let run = run_long(seed, never_counts, NodeVariants::correct());
        run.check()?;
        run.is_behind()?;
        let (offices, served) = (run.offices(), run.served());
        if offices <= MOST_OFFICES_LONG {
            return Err(format!(
                "seed {seed}: range {} answered a write after {served:?} in {offices} offices",
                run.right
            ));
        }
        Ok((offices, served))
    });
    let took = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let took = took.unwrap_or_else(|why| panic!("{why}"));
    println!(
        "a long right half whose stream outlives its offices, where an acknowledged chunk counts \
         for nothing: {} seeds, {} came back, the last after {:?}; {:?} offices at least and {:?} \
         at most",
        took.len(),
        took.iter().filter(|took| took.1.is_some()).count(),
        took.iter().filter_map(|took| took.1).max(),
        took.iter().map(|took| took.0).min(),
        took.iter().map(|took| took.0).max()
    );
}

/// ananke#410: the same with a disk so slow on the node that is left that no office is sure to see
/// a chunk acknowledged ([`SLOW_DISKS`]). On every seed R answers a write all the same, since the
/// stream that gives it its second copy goes on from one office to the next. At 5 ms the node before
/// answers on every seed too, within 4.7 s, so that speed is a measure and no proof. At 10 ms it
/// answers within 12 s on 155 of 1,000 seeds.
// D-270
#[test]
fn a_range_with_one_copy_on_a_slow_disk_comes_back_over_however_many_offices() {
    let outcomes = sweep(seeds(), |seed| -> Result<_, String> {
        let (disk, within) = SLOW_DISKS[usize::try_from(seed).expect("small") % SLOW_DISKS.len()];
        let (ranges, nodes) = (RangeVariants::correct(), NodeVariants::correct());
        let run = run_slow_disk(seed, ranges, nodes, (disk, within));
        run.check()?;
        run.is_behind()?;
        let Some(served) = run.served() else {
            return Err(format!(
                "seed {seed}: at {disk:?} an operation range {} answered no write within \
                 {within:?}; its second copy was there after {:?}, and its leaders were {:?}",
                run.right,
                run.copied(),
                run.leaders()
            ));
        };
        Ok((disk, run.copied(), served, run.offices()))
    });
    let took = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let took = took.unwrap_or_else(|why| panic!("{why}"));
    for (disk, _) in SLOW_DISKS {
        let of = || took.iter().filter(|took| took.0 == disk);
        println!(
            "one copy on a slow disk, {disk:?} an operation: {} seeds; the second copy was there \
             after {:?} at most and the first write was answered after {:?}, in {:?} offices",
            of().count(),
            of().filter_map(|took| took.1).max(),
            of().map(|took| took.2).max(),
            of().map(|took| took.3).max()
        );
    }
}

/// Seed 1457 of the same: the node that is left takes the snapshots of six ranges one after the other,
/// and R's is the last. Meanwhile range 2 has more to apply than the disk takes. Where the whole line of
/// a range goes before the next take (`WholeLineBeforeATake`), R's own take waits for that line for 6 s.
/// So R has no second copy for 14 s, and in 35 s it answers no write. A range has four of its jobs before
/// the next take, and so R has the copy within 12 s and answers.
///
/// **D-282 moved the seed off it.** It runs on the store of its time. Seed 4 stands beside it on the store
/// of today, the only one of the first thousand where both are so without the limit.
// D-278
// D-282: seed 1457 as it was found. D-289: both seeds are asked without the limit too.
#[test]
fn a_range_with_one_copy_does_not_wait_for_the_whole_line_of_a_busy_one() {
    let before = RangeVariants::of(&[RangeVariant::MetaReadAtEachApply]);
    let (disk, within) = SLOW_DISKS[2];
    for (seed, ranges) in [(1457, before), (4, RangeVariants::correct())] {
        let without = ranges.with(RangeVariant::WholeLineBeforeATake);
        for (ranges, limit) in [(ranges, true), (without, false)] {
            let run = run_slow_disk(seed, ranges, NodeVariants::correct(), (disk, within));
            run.check().unwrap_or_else(|why| panic!("{why}"));
            run.is_behind().expect("R's other voters have no copy");
            let (copied, served) = (run.copied(), run.served());
            println!(
                "seed {seed}, a limit {limit}: the second copy was there after {copied:?}, the first write \
                 answered after {served:?}"
            );
            let soon = copied.is_some_and(|after| after < Duration::from_secs(12));
            assert_eq!(
                (soon, served.is_some()),
                (limit, limit),
                "seed {seed}, a limit {limit}: a second copy within 12 s, a write answered within {within:?}. \
                 Where all goes well without the limit, another change has moved the seed: run it as it was \
                 found (CONTRIBUTING.md)"
            );
        }
    }
}

/// The same under `StreamOfOneOffice`, the node before D-270, at the slowest of [`SLOW_DISKS`]: every
/// office opens the stream anew, and few see it through. On no more than a quarter of the seeds does
/// R answer a write in the time in which it always does now.
// D-270: 18 of seeds 0 to 999.
#[test]
fn a_range_with_one_copy_on_a_slow_disk_seldom_came_back_where_a_stream_was_of_one_office() {
    let one_office = NodeVariants::of(&[NodeVariant::StreamOfOneOffice]);
    let (disk, within) = SLOW_DISKS[2];
    let outcomes = sweep(seeds(), |seed| -> Result<_, String> {
        let run = run_slow_disk(seed, RangeVariants::correct(), one_office, (disk, within));
        run.check()?;
        Ok((run.copied().is_some(), run.served().is_some()))
    });
    let back = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let back = back.unwrap_or_else(|why| panic!("{why}"));
    let copied = back.iter().filter(|back| back.0).count();
    let served = back.iter().filter(|back| back.1).count();
    println!(
        "one copy on a slow disk where a stream is of one office: {} seeds, a second copy on \
         {copied}, an answered write on {served}",
        back.len()
    );
    assert!(
        4 * served <= back.len(),
        "{served} of {} seeds came back",
        back.len()
    );
}

/// What a range that lost no store does with that disk on one of its three nodes: on every seed it
/// answers a write within [`AFTER_THE_LOSS`], at [`SLOWEST_DISK`] too, because another node leads.
// D-270: the measure of the two tests above.
#[test]
fn a_whole_range_serves_with_a_slow_disk_on_one_node() {
    let disks = SLOW_DISKS.map(|(disk, _)| disk);
    let disks: Vec<_> = disks.into_iter().chain([SLOWEST_DISK]).collect();
    let outcomes = sweep(seeds(), |seed| -> Result<_, String> {
        let disk = disks[usize::try_from(seed).expect("small") % disks.len()];
        let run = run_slow_disk_whole(seed, disk);
        run.check()?;
        let served = run.served();
        let served = served.ok_or_else(|| {
            let leaders = run.leaders();
            format!("seed {seed}: at {disk:?} an operation no write was answered: {leaders:?}")
        })?;
        Ok((served, run.offices()))
    });
    let took = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let took = took.unwrap_or_else(|why| panic!("{why}"));
    println!(
        "a whole range with a slow disk on one node: {} seeds; the first write was answered after \
         {:?} at most, in {:?} offices at most",
        took.len(),
        took.iter().map(|took| took.0).max(),
        took.iter().map(|took| took.1).max()
    );
}

/// The same under `PlaceholderNeverVotes`, as the node was before D-251: on every seed R has no
/// leader again, for as long as the run lasts, and no check says so.
// D-251
#[test]
fn a_range_with_one_store_lost_and_another_node_behind_was_lost_without_a_placeholders_vote() {
    let never = RangeVariants::of(&[RangeVariant::PlaceholderNeverVotes]);
    let outcomes = sweep(seeds(), |seed| -> Result<(), String> {
        let run = run_lost_and_behind(seed, never);
        run.check()?;
        run.is_behind()?;
        let (leaders, served) = (run.leaders(), run.served());
        if !leaders.is_empty() || served.is_some() {
            return Err(format!(
                "seed {seed}: in {AFTER_THE_LOSS:?} range {} had the leaders {leaders:?} and \
                 answered a write after {served:?}",
                run.right
            ));
        }
        Ok(())
    });
    verdict(&outcomes).unwrap_or_else(|why| panic!("{why}"));
}

/// Two candidates of R ask `x` for its vote in one term. `x`'s placeholder votes for the first, and
/// then `x` starts again, or applies the split and has a replica of R. On every seed the second gets
/// no vote of `x` in that term, and leads in a later one, or `x` does.
// D-251
#[test]
fn a_placeholder_votes_once_in_a_term_over_a_restart_and_over_the_split() {
    for between in [Between::Restart, Between::TheSplit] {
        let outcomes = sweep(seeds(), |seed| -> Result<(), String> {
            let run = run_two_candidates(seed, RangeVariants::correct(), between);
            run.check()?;
            voted_first_for_the_one_that_was_left(&run)?;
            let (leaders, votes) = (run.leaders(), run.votes_of_x());
            let of = votes[0].1;
            let again = votes[1..].iter().any(|vote| vote.1 <= of);
            if again || run.led_twice().is_some() || !leaders.iter().any(|led| led.1 > of) {
                return Err(format!(
                    "seed {seed}, {between:?}: node {} voted {votes:?}, and range {} had the \
                     leaders {leaders:?}",
                    run.x, run.right
                ));
            }
            Ok(())
        });
        verdict(&outcomes).unwrap_or_else(|why| panic!("{why}"));
    }
}

/// The two seeds on which the first night of ananke#422 had a node come back without its ranges, on a
/// correct server. R's leader crashes in the moment that the night found, which the run reads from
/// its trace: the end of a split had no sync, the flush synced the log through it before the manifest
/// named it, and the crash came before another sync. The node keeps its store. None of seeds 0 to
/// 999 meets that moment, so where the schedule moves off it, look for others among more.
///
/// **D-282 moved both off it.** They run on the store of their time. As things stand neither meets the
/// moment, which is asserted, and none of seeds 0 to 999 does.
// D-266: the log is synced through what a manifest names as flushed.
// D-282: run as found.
#[test]
fn a_crash_behind_the_flush_of_a_splits_end_costs_no_store() {
    let before = RangeVariants::of(&[RangeVariant::MetaReadAtEachApply]);
    for seed in [2635, 3497] {
        for (ranges, meets) in [(before, true), (RangeVariants::correct(), false)] {
            let run = run_two_candidates(seed, ranges, Between::TheSplit);
            run.check().unwrap_or_else(|why| panic!("{why}"));
            assert_eq!(
                run.flushed_the_end_of_a_split().is_some(),
                meets,
                "seed {seed}: whether the crash meets the moment, on the store before D-282 {meets}: \
                 where it does as things stand, run the pin there (CONTRIBUTING.md)"
            );
        }
    }
}

/// That `x` voted first as a placeholder and for the node that was left, which led in that term.
fn voted_first_for_the_one_that_was_left(run: &Stood) -> Result<(), String> {
    let (leaders, votes) = (run.leaders(), run.votes_of_x());
    let first = votes.first().filter(|vote| vote.0 == run.stays && !vote.2);
    if first.is_some_and(|vote| leaders.iter().any(|led| (led.0, led.1) == (vote.0, vote.1))) {
        return Ok(());
    }
    Err(format!(
        "seed {}: node {} voted {votes:?}, and range {} had the leaders {leaders:?}",
        run.seed, run.x, run.right
    ))
}

/// The same where the vote is lost: under `PlaceholderVoteNotDurable` at the restart, and under
/// `ReplicaForgetsPromise` where the split makes the replica. On every seed two servers lead R in
/// one term, and check 1 says so. The first of the two can have led before the crash: the split
/// that made the replica of the node that was left forgot its placeholder's vote too.
// D-251
#[test]
fn a_placeholders_vote_that_is_lost_elects_two_leaders_in_one_term() {
    for (between, broken) in [
        (Between::Restart, RangeVariant::PlaceholderVoteNotDurable),
        (Between::TheSplit, RangeVariant::ReplicaForgetsPromise),
    ] {
        let outcomes = sweep(seeds(), |seed| -> Result<bool, String> {
            let run = run_two_candidates(seed, RangeVariants::of(&[broken]), between);
            voted_first_for_the_one_that_was_left(&run)?;
            let said = run.check().err().unwrap_or_default();
            match run.led_twice() {
                Some((_, before)) if said.contains("election safety") => Ok(before),
                twice => Err(format!(
                    "seed {seed}, {broken:?}: range {} had the leaders {:?} by the votes {:?}, \
                     two of them in one term: {twice:?}, and the checks say {said:?}",
                    run.right,
                    run.leaders(),
                    run.votes_of_x()
                )),
            }
        });
        let told = outcomes.iter().filter(|told| told.is_ok()).count();
        let before = outcomes.iter().filter(|told| **told == Ok(true)).count();
        println!(
            "two leaders in one term under {broken:?}: {told} of {} seeds, the first of them from \
             before the crash on {before}",
            outcomes.len()
        );
        let outcomes: Vec<_> = outcomes.into_iter().map(|told| told.map(drop)).collect();
        verdict(&outcomes).unwrap_or_else(|why| panic!("{why}"));
    }
}

/// What a run of [`first_copy`] was built for: the nodes that had R at the loss were `holders`.
fn first_copy_stood(run: &FirstCopyLost, holders: &[u64]) -> Result<(), String> {
    let had = run.holders();
    if had != holders.iter().copied().collect() {
        return Err(format!(
            "seed {}: at the loss of node {}'s store range {} was on the nodes {had:?} and not on \
             {holders:?}",
            run.seed, run.first, run.right
        ));
    }
    Ok(())
}

/// Check 26's fold and its plain form find the same in `records`.
fn both_forms_agree(seed: u64, records: &[TraceRecord]) -> Result<(), String> {
    let (fold, plain) = (FirstCopies::found(records), found_plainly(records));
    if fold == plain {
        return Ok(());
    }
    Err(format!(
        "seed {seed}: the fold finds {fold:?}, and its plain form {plain:?}"
    ))
}

/// How often check 26 had an install or a deletion to judge in the run: a voter of R that was given
/// P from after the split, or deleted its P, before R's first commit.
fn judged_by_26(run: &FirstCopyLost) -> usize {
    let mut fold = FirstCopies::default();
    run.records.iter().for_each(|record| fold.push(record));
    fold.judged().1
}

/// A run of [`first_copy`] with the rule. The node that had the split in its log applies it before
/// it loses the entry, so R is on two nodes when the first of them loses its store. R has a leader
/// again within [`first_copy::LED_WITHIN`], and every write of R's keys that was acknowledged
/// before the split is read back. Check 26 has the third node's install to judge on every seed, and
/// the answer is in how many runs it had something of the second node's too.
fn a_right_half_outlives(by: &str, run: fn(u64, RangeVariants) -> FirstCopyLost) -> usize {
    let count = seeds();
    let outcomes = sweep(count, |seed| -> Result<_, String> {
        let run = run(seed, RangeVariants::correct());
        run.check()?;
        first_copy_stood(&run, &[run.first, run.second])?;
        both_forms_agree(seed, &run.records)?;
        match (run.led(), run.read_back(), run.second_committed()) {
            (Some((_, led)), read, true) if read == run.read.len() => {
                let refused = run.refused.first().map(|answer| format!("{answer:?}"));
                Ok((led, run.committed(), refused, judged_by_26(&run)))
            }
            facts => Err(format!(
                "seed {seed}: R's leader after the loss, the keys read back and whether the second \
                 node had committed the split: {facts:?}"
            )),
        }
    });
    let led = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    let led = led.unwrap_or_else(|why| panic!("{why}"));
    let most = led.iter().map(|(led, ..)| *led).max().unwrap_or_default();
    let committed = led.iter().filter(|(_, committed, ..)| *committed).count();
    let refused: Vec<&String> = led
        .iter()
        .filter_map(|(_, _, one, _)| one.as_ref())
        .collect();
    let (times, answers) = (refused.len(), refused.iter().collect::<BTreeSet<_>>());
    let [one, both] =
        [1, 2].map(|least| led.iter().filter(|(.., judged)| *judged >= least).count());
    println!(
        "the first copy's store lost after {by}: {count} seeds; R had a leader after {most:?} at \
         most, and in {committed} runs it had committed an entry before the loss; in {times} runs \
         the change of P's voters was refused at first, by {answers:?}; check 26 judged an \
         install or a deletion in \
         {one} runs and two in {both}"
    );
    assert!(
        most <= first_copy::LED_WITHIN,
        "R had no leader for {most:?}"
    );
    assert_eq!(one as u64, count, "check 26 had nothing to judge");
    both
}

/// The same where nobody names the open split (`OpenSplitsUnnamed`). The second node loses the
/// split's entry unapplied, on every seed, and R was on the first node alone. No node leads R after
/// the loss, and no key of R is read back. Check 26 names what the second node did, which is a
/// `deletion` or an install, and then that too few are left.
fn a_right_half_was_lost(deletion: bool, run: fn(u64, RangeVariants) -> FirstCopyLost) {
    let found = RangeVariants::of(&[RangeVariant::OpenSplitsUnnamed]);
    let outcomes = sweep((seeds() / 10).max(20), |seed| -> Result<(), String> {
        let run = run(seed, found);
        first_copy_stood(&run, &[run.first])?;
        let named = run.check().err().unwrap_or_default();
        if !named.contains(Fold::RightHalfMajority.words()) {
            return Err(format!(
                "seed {seed}: check 26 did not name the run: {named:?}"
            ));
        }
        both_forms_agree(seed, &run.records)?;
        let found = FirstCopies::found(&run.records);
        let whats: Vec<&What> = found.iter().map(|wrong| &wrong.what).collect();
        let second = match whats[..] {
            [What::Deleted { node }, What::Few { .. }] if deletion => *node,
            [What::Installed { node, .. }, What::Few { .. }] if !deletion => *node,
            _ => 0,
        };
        if second != run.second {
            return Err(format!("seed {seed}: check 26 found {found:?}"));
        }
        let judged = judged_by_26(&run);
        match (run.led(), run.read_back(), run.second_committed()) {
            (None, 0, false) if !run.committed() && judged >= 2 => Ok(()),
            facts => Err(format!(
                "seed {seed}: R's leader after the loss, the keys read back and whether the second \
                 node had committed the split: {facts:?}; check 26 judged {judged}"
            )),
        }
    });
    let lost = outcomes.into_iter().collect::<Result<Vec<_>, _>>();
    lost.unwrap_or_else(|why| panic!("{why}"));
}

/// The first copy of a right half and a snapshot of P from after the split (SHARD.md §5, #406).
// D-262
#[test]
fn a_right_half_outlives_the_store_of_the_node_that_split_first() {
    let both = a_right_half_outlives("a snapshot", run_by_a_snapshot);
    // The second node's install is over within a step or two, and R can commit before it.
    assert!(both as u64 * 2 >= seeds(), "{both} installs were judged");
}

/// The snapshot takes the split out of the second node's log, and nobody has named it.
// D-262
#[test]
fn a_right_half_was_lost_with_the_store_of_the_node_that_split_first() {
    a_right_half_was_lost(false, run_by_a_snapshot);
}

/// The first copy of a right half and a node that is taken off P and deletes its replica, with the
/// split unapplied in its log (SHARD.md §5 and §7, #406). It applies the split when it is told, and
/// deletes P when it asks again, ten election timeouts later. R had committed by then on each of
/// 1,000 seeds, so check 26 asks nothing of the deletion itself here.
// D-262
#[test]
fn a_right_half_outlives_a_deletion_and_the_store_of_the_node_that_split_first() {
    a_right_half_outlives("a deletion", run_by_a_deletion);
}

/// The deletion takes the split out of the second node's log, and nobody has named it.
// D-262
#[test]
fn a_right_half_was_lost_with_a_deletion_and_the_store_of_the_node_that_split_first() {
    a_right_half_was_lost(true, run_by_a_deletion);
}
