//! Temporary, never merged: runs of the review of D-214.

use std::time::Duration;

use ananke_env::{RangeCause, TraceEvent};
use ananke_raft::apply::{Command, user_key, user_key_of};
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::reseed::generation_dir;
use bytes::Bytes;

use super::placeholder::{Run, on, sound};
use super::{FIRST_RANGE, NODES};
use crate::raft;
use crate::reseed::keys_on_disk;

const PARENT: u64 = FIRST_RANGE;
const SETTLE: Duration = Duration::from_millis(500);

fn put(run: &mut Run, range: u64, key: &'static str) -> Result<(), String> {
    let (key, value) = (Bytes::from(key), Bytes::from(key));
    run.done(range, Command::Put { key, value }).map(|_| ())
}

fn user(key: &Bytes) -> String {
    String::from_utf8_lossy(user_key_of(key).unwrap_or(key)).into_owned()
}

/// What the node traced of `range`'s descriptors from `from` on.
fn spans(run: &mut Run, from: usize, node: u64, range: u64) -> Vec<String> {
    run.sim()
        .trace_from(from)
        .iter()
        .filter(|record| on(record, node))
        .filter_map(|record| match &record.event {
            TraceEvent::RangeDescriptor {
                range: of,
                index,
                start,
                end,
                generation,
                ..
            } if *of == range => Some(format!(
                "at {index} [{}, {}) generation {generation}",
                user(start),
                user(end)
            )),
            _ => None,
        })
        .collect()
}

fn failing(records: &[ananke_env::sim::TraceRecord]) -> Vec<String> {
    invariants::folded_for_moves(records)
        .verdicts()
        .into_iter()
        .filter_map(|(fold, verdict)| verdict.err().map(|_| format!("{fold:?}")))
        .collect()
}

/// P, `[k0, k2)`, splits at `k15` and then at `k1`. The node, a voter all along, loses its
/// store. The second right half, `[k1, k15)`, reaches it first. No voter is ever changed. With
/// `stop`, the node stops right after its apply of the first split, and P's leader compacts past
/// the second meanwhile.
pub fn twice(seed: u64, range: RangeVariants, stop: bool) -> Result<String, String> {
    let mut run = Run::of(seed, NODES, |config| {
        config.range_variants = range;
        if stop {
            config.raft.snapshot_threshold = 60;
        }
    })?;
    let voters = [1, 2, 3];
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    let (_, s1) = run.split(PARENT, "k15", voters)?;
    for _ in 0..8 {
        put(&mut run, PARENT, "k0")?;
    }
    let (inner, s2) = run.split(PARENT, "k1", voters)?;
    run.lead(inner, second, voters)?;
    run.lead(PARENT, first, voters)?;
    for key in ["k1", "k10", "k11", "k12"] {
        put(&mut run, inner, key)?;
    }
    run.crash(node);
    let (lost, parents_leader) = (run.node(node), run.node(first));
    run.sim().partition(&[lost], &[parents_leader]);
    let from = run.restart(node, true, |_| {});
    let installed = run.until(
        from,
        "the node was not fed the second right half",
        |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == inner)
        },
    )?;
    run.until(installed, "the range did not start there", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. } if of == inner)
    })?;
    run.sim().heal();
    let note = if stop {
        let deadline = run.sim().now() + Duration::from_secs(8);
        let mut scanned = from;
        loop {
            let records = run.sim().trace_from(scanned);
            if records.iter().any(|record| {
                on(record, node)
                    && matches!(record.event, TraceEvent::RangeDescriptor { range: PARENT, index, .. }
                        if index == s1)
            }) {
                break;
            }
            scanned += records.len();
            if run.sim().now() >= deadline {
                return run.not_built("the first split did not come");
            }
            run.sim().run_for(Duration::from_micros(50));
        }
        run.crash(node);
        let past = run.sim().trace_from(from).iter().any(|record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                    if index == s2)
        });
        for _ in 0..90 {
            put(&mut run, PARENT, "k0")?;
        }
        let back = run.restart(node, false, |_| {});
        let sent = run.until(back, "no snapshot of P came", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RaftSnapshot {
                    range: PARENT, taken: false, last_index, ..
                } if last_index > s2)
        });
        format!(
            "the second split was applied before the stop: {past}; P's snapshot: {}; ",
            sent.map_or_else(|why| why, |_| "installed".to_owned())
        )
    } else {
        let applied = run.until(from, "the log did not bring the second split", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                    if index == s2)
        })?;
        let before = run.sim().trace();
        let folds = invariants::folded(&before[..applied]);
        put(&mut run, inner, "k13")?;
        format!(
            "before the second split the overlap clause says {:?}; ",
            folds
                .verdict_of(Fold::Overlap)
                .err()
                .map(|why| why.replace("\\0", ""))
        )
    };
    run.sim().run_for(SETTLE);
    let records = run.sim().trace();
    let changes = records
        .iter()
        .filter(|record| {
            matches!(
                record.event,
                TraceEvent::RaftConfig {
                    range: PARENT,
                    joint: true,
                    ..
                }
            )
        })
        .count();
    let parents = spans(&mut run, from, node, PARENT);
    let at = usize::try_from(node - 1).expect("small");
    let store = generation_dir(&run.cluster.nodes[at].1.engine.dir, 1);
    run.crash(node);
    run.sim().restart(lost);
    let keys = keys_on_disk(run.sim(), lost, &store, user_key(b"k1"), user_key(b"k15"));
    Ok(format!(
        "splits at {s1} and {s2}, node {node}, joint configurations of P {changes}; {note}P on \
         the node: {parents:?}; keys of the second right half on its disk at the end: {keys:?}; \
         folds that fail: {:?}",
        failing(&records)
    ))
}

/// The node, a voter of P and of R all along, loses its store. R has split into R and D. D
/// reaches the node first, P's log second, and R's leader, which is P's, is cut off until then.
/// Says whether R reached the node at the end by its own leader's stream, and the fold's wait.
pub fn later(seed: u64, range: RangeVariants) -> Result<String, String> {
    let mut run = Run::of(seed, NODES, |config| config.range_variants = range)?;
    let voters = [1, 2, 3];
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    let (right, s) = run.split(PARENT, "k1", voters)?;
    run.lead(right, first, voters)?;
    let (part, _) = run.split(right, "k11", voters)?;
    run.lead(part, second, voters)?;
    run.lead(PARENT, first, voters)?;
    if raft::leader_of_range(&run.cluster.sim, right) != first {
        return run.not_built("R's lead moved");
    }
    for key in ["k11", "k12"] {
        put(&mut run, part, key)?;
    }
    put(&mut run, right, "k10")?;
    run.crash(node);
    let (lost, parents_leader) = (run.node(node), run.node(first));
    run.sim().partition(&[lost], &[parents_leader]);
    let from = run.restart(node, true, |_| {});
    let installed = run.until(from, "the node was not fed the part", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == part)
    })?;
    run.until(installed, "the range did not start there", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. } if of == part)
    })?;
    run.sim().heal();
    let applied = run.until(from, "the log did not bring the split", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                if index == s)
    })?;
    let came = run.until(from, "R did not come", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, ..
            } if of == right)
    });
    put(&mut run, right, "k1")?;
    put(&mut run, part, "k13")?;
    run.sim().run_for(SETTLE);
    let records = run.sim().trace();
    let folds = invariants::folded_for_moves(&records);
    let waits: Vec<_> = folds
        .owners()
        .installed_voters()
        .iter()
        .filter(|wait| wait.node == node)
        .map(|wait| {
            (
                wait.parent,
                wait.right,
                wait.ended
                    .map(|(at, how)| (at.duration_since(wait.since), how)),
            )
        })
        .collect();
    let cause = came.as_ref().ok().map(|at| match &records[*at].event {
        TraceEvent::RangeCreated {
            cause, start, end, ..
        } => format!("{cause:?} of [{}, {})", user(start), user(end)),
        other => format!("{other:?}"),
    });
    let refused = records[from..]
        .iter()
        .filter(|record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RaftSnapshotStartOver { range: of, .. }
                    if of == right)
        })
        .count();
    let at = usize::try_from(node - 1).expect("small");
    let store = generation_dir(&run.cluster.nodes[at].1.engine.dir, 1);
    run.crash(node);
    run.sim().restart(lost);
    let keys = keys_on_disk(run.sim(), lost, &store, user_key(b"k1"), user_key(b"k2"));
    Ok(format!(
        "split at {s}, node {node}; R came: {}, by {cause:?}, after the split: {}; streams of R started over \
         {refused}; beside {}; waits {waits:?}; keys {keys:?}; sound {:?}; folds that fail {:?}",
        came.as_ref()
            .map_or_else(Clone::clone, |_| "yes".to_owned()),
        came.as_ref().is_ok_and(|at| *at > applied),
        folds.owners().splits_beside_their_right_half(),
        sound(seed, &records).err(),
        failing(&records),
    ))
}
