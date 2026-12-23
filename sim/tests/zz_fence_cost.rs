//! What the fence costs in the sweeps' own runs, beside the leader as built (issue 348).
//! It prints; it checks nothing. For the reader of one trial run.

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::{self, Report};
use ananke_sim::{seeds, sweep};

#[derive(Clone, Debug, Default)]
struct Look {
    /// Whether every range keeps a majority of replicas that can elect.
    whole: bool,
    /// Keys that some client wrote to after the last heal and none of whose writes completed.
    stuck: usize,
    /// The slowest write after the heal, from its call.
    slowest: Duration,
    /// Writes completed after the heal, and in all.
    after: usize,
    all: usize,
    /// From a fence's append to its commit by the leader that appended it.
    waits: Vec<Duration>,
    /// Fences whose leader did not commit them, and how long it stayed in its term.
    open: usize,
    /// Steps down by check quorum.
    left: usize,
}

fn look(report: &Report) -> Look {
    let mut look = Look {
        whole: report.majority_up(),
        ..Look::default()
    };
    for took in report.writes_after_heal_by_key().into_values() {
        match took {
            Some(took) => look.slowest = look.slowest.max(took),
            None => look.stuck += 1,
        }
    }
    for op in report
        .history
        .ops
        .iter()
        .filter(|op| op.op.is_write() && op.ret.is_some())
    {
        look.all += 1;
        look.after += usize::from(op.call >= report.last_heal);
    }
    let mut open: BTreeMap<(u64, u64, u64, u64), (u64, Instant)> = BTreeMap::new();
    for r in &report.records {
        match &r.event {
            TraceEvent::RaftFenced {
                server,
                range,
                term,
                follower,
                index,
            } => {
                open.insert((*server, *range, *term, *follower), (*index, r.at));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                let done: Vec<_> = open
                    .iter()
                    .filter(|((s, g, t, _), (fence, _))| {
                        (s, g, t) == (server, range, term) && fence <= index
                    })
                    .map(|(key, (_, at))| (*key, *at))
                    .collect();
                for (key, at) in done {
                    open.remove(&key);
                    look.waits.push(r.at.duration_since(at));
                }
            }
            TraceEvent::RaftQuorumLost { .. } => look.left += 1,
            _ => {}
        }
    }
    look.open = open.len();
    look
}

const SHOWN: [&str; 17] = [
    "RaftRefused",
    "RaftReplicaRefused",
    "RaftReseeded",
    "RaftFenced",
    "RaftLeader",
    "RaftQuorumLost",
    "RaftTransfer",
    "RaftRecovered",
    "RaftMatchStarted",
    "RaftServerFailed",
    "NodeCrashed",
    "NodeRestarted",
    "PartitionStarted",
    "PartitionHealed",
    "LinkBlocked",
    "LinkUnblocked",
    "RaftReadRefused",
];

fn shown(report: &Report) {
    println!(
        "   last heal {:?}, ended {:?}",
        report.last_heal, report.ended
    );
    let mut last_commit = Instant::ZERO;
    let mut refused_reads = 0usize;
    for r in &report.records {
        if let TraceEvent::RaftCommit { index, server, .. } = &r.event {
            if let Some(gap) = r.at.checked_duration_since(last_commit)
                && gap > Duration::from_millis(250)
            {
                println!(
                    "   {:?} server {server} commits {index}, the first commit of any in {gap:?}",
                    r.at
                );
            }
            last_commit = last_commit.max(r.at);
            continue;
        }
        let text = match &r.event {
            TraceEvent::RaftRefused { .. }
            | TraceEvent::RaftReplicaRefused { .. }
            | TraceEvent::RaftReseeded { .. }
            | TraceEvent::RaftFenced { .. }
            | TraceEvent::RaftLeader { .. }
            | TraceEvent::RaftQuorumLost { .. }
            | TraceEvent::RaftTransfer { .. }
            | TraceEvent::RaftRecovered { .. }
            | TraceEvent::RaftMatchStarted { .. }
            | TraceEvent::RaftServerFailed { .. }
            | TraceEvent::NodeCrashed { .. }
            | TraceEvent::NodeRestarted { .. }
            | TraceEvent::PartitionStarted { .. }
            | TraceEvent::PartitionHealed { .. }
            | TraceEvent::LinkBlocked { .. }
            | TraceEvent::LinkUnblocked { .. } => format!("{:?}", r.event),
            TraceEvent::RaftReadRefused { .. } => {
                refused_reads += 1;
                continue;
            }
            _ => continue,
        };
        let name = text.split([' ', '{']).next().unwrap_or("");
        if SHOWN.contains(&name) {
            println!(
                "   {:?} {}",
                r.at,
                text.chars().take(210).collect::<String>()
            );
        }
    }
    println!("   {refused_reads} reads refused");
}

fn compare(kind: &str, run: impl Fn(u64, Variant) -> Report + Sync + Send + Copy) {
    let both = sweep(seeds(), |seed| {
        (
            look(&run(seed, Variant::Correct)),
            look(&run(seed, Variant::ReseededCountsAtOnce)),
        )
    });
    for (name, which) in [("with the fence", 0), ("as built", 1)] {
        let looks: Vec<&Look> = both
            .iter()
            .map(|(fence, built)| if which == 0 { fence } else { built })
            .collect();
        let mut waits: Vec<Duration> = looks.iter().flat_map(|l| l.waits.clone()).collect();
        waits.sort_unstable();
        let at = |per_mille: usize| {
            waits
                .get((waits.len() * per_mille / 1000).min(waits.len().saturating_sub(1)))
                .copied()
                .unwrap_or_default()
        };
        println!(
            "== {kind}, {name}: {} runs, {} keep a whole majority; writes {} in all, {} after the heal; \
             runs with a key nobody could write after the heal {} (of whole ones {}); \
             steps down {}; fences committed {} open {}; waits p50 {:?} p90 {:?} p99 {:?} p99.9 {:?} max {:?}",
            looks.len(),
            looks.iter().filter(|l| l.whole).count(),
            looks.iter().map(|l| l.all).sum::<usize>(),
            looks.iter().map(|l| l.after).sum::<usize>(),
            looks.iter().filter(|l| l.stuck > 0).count(),
            looks.iter().filter(|l| l.stuck > 0 && l.whole).count(),
            looks.iter().map(|l| l.left).sum::<usize>(),
            waits.len(),
            looks.iter().map(|l| l.open).sum::<usize>(),
            at(500),
            at(900),
            at(990),
            at(999),
            waits.last().copied().unwrap_or_default(),
        );
    }
    let mut worst: Vec<(u64, &Look, &Look)> = both
        .iter()
        .enumerate()
        .map(|(seed, (fence, built))| (seed as u64, fence, built))
        .filter(|(_, fence, built)| {
            (fence.stuck > 0) != (built.stuck > 0)
                || fence.slowest > Duration::from_millis(600)
                || built.slowest > Duration::from_millis(600)
        })
        .collect();
    worst.sort_by_key(|(seed, fence, _)| (std::cmp::Reverse((fence.stuck, fence.slowest)), *seed));
    for (seed, fence, built) in worst.iter().take(40) {
        println!(
            "   seed {seed}: fence whole {} stuck {} slowest {:?} after {} of {}; as built whole {} stuck {} slowest {:?} after {} of {}",
            fence.whole,
            fence.stuck,
            fence.slowest,
            fence.after,
            fence.all,
            built.whole,
            built.stuck,
            built.slowest,
            built.after,
            built.all,
        );
    }
    println!("   {} such seeds", worst.len());
    for (seed, _, _) in worst.iter().take(3) {
        println!("== {kind}: seed {seed} with the fence");
        shown(&run(*seed, Variant::Correct));
    }
}

#[test]
fn what_the_fence_costs_the_one_group_sweep() {
    compare("one group", |seed, variant| raft::run(seed, variant));
}

#[test]
fn what_the_fence_costs_the_node_sweep() {
    compare("node", |seed, variant| {
        raft::run_on_the_node(
            seed,
            variant,
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
    });
}
