//! Temporary, never committed: how long a fence is open, and what the wait costs (D-212).
use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{raft, shard, sweep};

/// One fence: when its leader heard of the loss, when it was committed there, and when the
/// follower's store first held the log up to it.
#[derive(Clone, Debug)]
struct Fence {
    leader: (u64, u64, u64),
    follower: u64,
    index: u64,
    heard: Instant,
    committed: Option<Instant>,
    held: Option<Instant>,
}

#[derive(Clone, Debug, Default)]
struct Run {
    fences: Vec<Fence>,
    refusals: usize,
    reseeded: usize,
    words: usize,
    quorum_lost: usize,
    with_uncounted: usize,
    leaders: usize,
    commits: usize,
}

fn measure(records: &[TraceRecord]) -> Run {
    let mut run = Run::default();
    let mut open: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftFenced {
                server,
                range,
                term,
                follower,
                index,
            } => {
                open.entry(*range).or_default().push(run.fences.len());
                run.fences.push(Fence {
                    leader: (*server, *range, *term),
                    follower: *follower,
                    index: *index,
                    heard: record.decided,
                    committed: None,
                    held: None,
                });
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                run.commits += 1;
                for &i in open.get(range).into_iter().flatten() {
                    let fence = &mut run.fences[i];
                    if fence.leader == (*server, *range, *term) && *index >= fence.index {
                        fence.committed.get_or_insert(record.decided);
                    }
                }
            }
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } => {
                for &i in open.get(range).into_iter().flatten() {
                    let fence = &mut run.fences[i];
                    if fence.follower == *server && *index >= fence.index {
                        fence.held.get_or_insert(record.at);
                    }
                }
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                taken: false,
                ..
            } => {
                for &i in open.get(range).into_iter().flatten() {
                    let fence = &mut run.fences[i];
                    if fence.follower == *server && *last_index >= fence.index {
                        fence.held.get_or_insert(record.at);
                    }
                }
            }
            TraceEvent::RaftRefused { .. } => run.refusals += 1,
            TraceEvent::RaftReseeded { .. } => run.reseeded += 1,
            TraceEvent::RaftReseedSettled { .. } => run.words += 1,
            TraceEvent::RaftLeader { .. } => run.leaders += 1,
            TraceEvent::RaftQuorumLost { uncounted, .. } => {
                run.quorum_lost += 1;
                run.with_uncounted += usize::from(!uncounted.is_empty());
            }
            _ => {}
        }
    }
    run
}

fn at(sorted: &[Duration], share: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let i = ((sorted.len() - 1) as f64 * share).round() as usize;
    sorted[i]
}

fn print(name: &str, seeds: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let runs = sweep(seeds, |seed| measure(&run(seed)));
    let sum = |of: fn(&Run) -> usize| runs.iter().map(of).sum::<usize>();
    let fences: Vec<&Fence> = runs.iter().flat_map(|r| &r.fences).collect();
    let mut waits: Vec<Duration> = fences
        .iter()
        .filter_map(|f| f.committed.map(|c| c.duration_since(f.heard)))
        .collect();
    waits.sort_unstable();
    let mut held: Vec<Duration> = fences
        .iter()
        .filter_map(|f| f.held.map(|c| c.duration_since(f.heard)))
        .collect();
    held.sort_unstable();
    // The follower held the log up to its fence before the others had committed it: the time in
    // which it could have helped and did not.
    let mut lost: Vec<Duration> = fences
        .iter()
        .filter_map(|f| match (f.held, f.committed) {
            (Some(held), Some(committed)) if held < committed => {
                Some(committed.duration_since(held))
            }
            _ => None,
        })
        .collect();
    lost.sort_unstable();
    let open_and_held = fences
        .iter()
        .filter(|f| f.committed.is_none() && f.held.is_some())
        .count();
    println!(
        "FENCES {name}: {seeds} seeds, {} refusals, {} re-seeded restatements, {} fences of {} leaders, {} \
         commits; {} words; {} leaders left without their majority, {} of them with somebody \
         uncounted",
        sum(|r| r.refusals),
        sum(|r| r.reseeded),
        fences.len(),
        sum(|r| r.leaders),
        sum(|r| r.commits),
        sum(|r| r.words),
        sum(|r| r.quorum_lost),
        sum(|r| r.with_uncounted),
    );
    println!(
        "FENCES {name}: committed {} of {}, after {:?} (half), {:?} (nine in ten), {:?} (99 of \
         100), {:?} (longest)",
        waits.len(),
        fences.len(),
        at(&waits, 0.5),
        at(&waits, 0.9),
        at(&waits, 0.99),
        at(&waits, 1.0),
    );
    println!(
        "FENCES {name}: the follower held its log up to the fence {} times, after {:?} (half), \
         {:?} (one in ten); before the commit {} times, by {:?} (half), {:?} (longest); and {} \
         times where the leader never committed it",
        held.len(),
        at(&held, 0.5),
        at(&held, 0.1),
        lost.len(),
        at(&lost, 0.5),
        at(&lost, 1.0),
        open_and_held,
    );
}

#[test]
fn waits_shard() {
    print("sharded", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn waits_node() {
    print("node", 1000, |seed| {
        raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records
    });
}

#[test]
fn waits_one_group() {
    print("one group", 1000, |seed| {
        raft::run(seed, Variants::default()).records
    });
}
