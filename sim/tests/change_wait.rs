//! Temporary, never committed: how long a change that brings in a server on a rebuilt store
//! takes to its joint entry, and how many joint entries go in beside an open fence (D-212).
use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_sim::{shard, sweep};

#[derive(Clone, Debug)]
struct Change {
    voters: Vec<u64>,
    accepted: Instant,
    /// The arriving servers' fences: the follower, the index, and whether it is committed.
    fences: Vec<(u64, u64, bool)>,
    joint: Option<Instant>,
    /// Fences of arriving servers that were open when the joint entry went in.
    open: usize,
    /// Arriving servers of the joint entry with a fence.
    fenced: usize,
}

fn measure(records: &[TraceRecord]) -> Vec<Change> {
    let mut all: Vec<Change> = Vec::new();
    // The change under way at a leader: range, server, term.
    let mut under_way: BTreeMap<(u64, u64, u64), usize> = BTreeMap::new();
    // Which server a node is, from the elections it won.
    let mut servers: BTreeMap<_, u64> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftLeader { server, .. } => {
                servers.insert(record.node, *server);
            }
            TraceEvent::RaftChangeAccepted { range, voters, term, .. } => {
                let server = servers[&record.node];
                under_way.insert((*range, server, *term), all.len());
                all.push(Change {
                    voters: voters.clone(),
                    accepted: record.decided,
                    fences: Vec::new(),
                    joint: None,
                    open: 0,
                    fenced: 0,
                });
            }
            TraceEvent::RaftFenced { server, range, term, follower, index } => {
                if let Some(&i) = under_way.get(&(*range, *server, *term))
                    && all[i].joint.is_none()
                    && all[i].voters.contains(follower)
                {
                    all[i].fences.push((*follower, *index, false));
                }
            }
            TraceEvent::RaftCommit { server, range, term, index } => {
                if let Some(&i) = under_way.get(&(*range, *server, *term)) {
                    for fence in &mut all[i].fences {
                        fence.2 |= *index >= fence.1;
                    }
                }
            }
            TraceEvent::RaftConfig { server, range, old, new, joint: true, .. } => {
                let change = under_way
                    .range((*range, *server, 0)..=(*range, *server, u64::MAX))
                    .next_back()
                    .map(|(_, &i)| i);
                if let Some(i) = change
                    && all[i].joint.is_none()
                    && all[i].voters == *new
                {
                    let mine: Vec<_> = all[i]
                        .fences
                        .iter()
                        .filter(|(follower, _, _)| !old.contains(follower))
                        .copied()
                        .collect();
                    all[i].fenced = mine.len();
                    all[i].open = mine.iter().filter(|(_, _, committed)| !committed).count();
                    all[i].joint = Some(record.decided);
                }
            }
            _ => {}
        }
    }
    all
}

fn at(sorted: &[Duration], share: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, clippy::cast_precision_loss)]
    let i = ((sorted.len() - 1) as f64 * share).round() as usize;
    sorted[i]
}

#[test]
fn changes_shard() {
    let runs = sweep(1000, |seed| measure(shard::run(seed).records()));
    let all: Vec<&Change> = runs.iter().flatten().collect();
    let took = |of: &dyn Fn(&Change) -> bool| {
        let mut took: Vec<Duration> = all
            .iter()
            .filter(|c| of(c))
            .filter_map(|c| c.joint.map(|joint| joint.duration_since(c.accepted)))
            .collect();
        took.sort_unstable();
        format!(
            "{} joint entries after {:?} (half), {:?} (nine in ten), {:?} (99 of 100), {:?} (longest)",
            took.len(),
            at(&took, 0.5),
            at(&took, 0.9),
            at(&took, 0.99),
            at(&took, 1.0)
        )
    };
    println!(
        "CHANGES sharded: 1000 seeds, {} changes accepted, {} with a joint entry, {} of these with \
         a fenced server among the arriving, {} of these with its fence open at the joint entry",
        all.len(),
        all.iter().filter(|c| c.joint.is_some()).count(),
        all.iter().filter(|c| c.fenced > 0).count(),
        all.iter().filter(|c| c.open > 0).count(),
    );
    println!("CHANGES sharded, no fence: {}", took(&|c| c.fenced == 0));
    println!("CHANGES sharded, a fence: {}", took(&|c| c.fenced > 0));
    println!(
        "CHANGES sharded, no joint entry: {}, of them with a fence raised: {}",
        all.iter().filter(|c| c.joint.is_none()).count(),
        all.iter().filter(|c| c.joint.is_none() && !c.fences.is_empty()).count()
    );
}
