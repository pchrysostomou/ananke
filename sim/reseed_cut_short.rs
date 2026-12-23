//! A re-seed that a crash cuts short (issues #99 and #100, met by issue #348): the node is
//! refused as in `reseed`'s shape, and it crashes a chosen time after the refusal, while the
//! re-seed opens its fresh engine and marks one replica after the other. What the next start
//! finds is read off its restatement, and then a server goes away, so that the ranges need
//! the victim's vote to elect anyone.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, FileSystem, Instant, NodeId, RecoveredAs, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::variant::NodeVariants;

use crate::reseed::{SERVERS, VICTIM, config, server_config};

const BEFORE: Duration = Duration::from_secs(5);
const GONE: Duration = Duration::from_secs(4);
const DOWN: Duration = Duration::from_millis(300);
const WHOLE: Duration = Duration::from_secs(4);
const ALONE: Duration = Duration::from_secs(4);
/// The refusal is looked for in slices of this length, so the crash is aimed this finely.
const SLICE: Duration = Duration::from_micros(20);
const BUDGET: Duration = Duration::from_secs(4);

/// One run.
#[derive(Clone, Debug)]
pub struct CutShort {
    /// The seed.
    pub seed: u64,
    /// How long after its refusal the victim crashed.
    pub after: Duration,
    /// How the start after that crash restated each range; empty if the node was refused
    /// again, and re-seeded from the beginning.
    pub restated: BTreeMap<u64, RecoveredAs>,
    /// Whether that start refused the store again.
    pub refused_again: bool,
    /// The votes the victim granted after it on replicas that start restated without a mark,
    /// by range.
    pub votes: BTreeMap<u64, usize>,
    /// The ranges whose unmarked replica was given nothing, no entry and no snapshot, in the
    /// seconds after that start in which all three servers ran.
    pub empty: BTreeSet<u64>,
    /// The ranges that got a leader after server 1 went away, from the victim's vote.
    pub elected: BTreeSet<u64>,
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl CutShort {
    /// The ranges whose replica came back without a mark.
    #[must_use]
    pub fn unmarked(&self) -> BTreeSet<u64> {
        self.restated
            .iter()
            .filter(|(_, state)| **state == RecoveredAs::Neither)
            .map(|(&range, _)| range)
            .collect()
    }

    /// Checks 1 to 4 and the commit majority.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        let seed = self.seed;
        ananke_raft::invariants::all(crate::traced(&self.records))
            .and_then(|()| {
                ananke_raft::invariants::commit_majority(
                    crate::traced(&self.records),
                    usize::try_from(SERVERS).expect("small"),
                )
            })
            .map_err(|violation| format!("seed {seed}: {violation}"))
    }
}

/// Runs `seed` with the victim's crash `after` its refusal.
#[must_use]
pub fn run(seed: u64, after: Duration, node_variants: NodeVariants) -> CutShort {
    run_on(seed, after, node_variants, false)
}

/// The same run with an operator who clears the refused directory away while the node is
/// down: what is left is the directory that the re-seed did not finish.
#[must_use]
pub fn run_cleared(seed: u64, after: Duration, node_variants: NodeVariants) -> CutShort {
    run_on(seed, after, node_variants, true)
}

fn run_on(seed: u64, after: Duration, node_variants: NodeVariants, cleared: bool) -> CutShort {
    let variants = Variants::default();
    let mut sim = Sim::new(config(seed));
    let nodes: Vec<NodeId> = (0..SERVERS as usize).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let committed: Arc<Mutex<u64>> = Arc::default();
    for id in 1..=SERVERS {
        crate::reseed::spawn(&sim, nodes[id as usize - 1], id, variants, node_variants, false);
    }
    for i in 0..crate::ranges::RANGES {
        let env = sim.env(client);
        let inner = env.clone();
        let committed = committed.clone();
        env.spawn(
            "client",
            crate::reseed::writer(inner, i + 1, crate::ranges::FIRST_RANGE + i, committed),
        );
    }
    sim.run_for(BEFORE);
    let at = nodes[VICTIM as usize - 1];
    sim.crash(at);
    sim.run_for(GONE);
    sim.restart(at);
    crate::reseed::spawn(&sim, at, VICTIM, variants, node_variants, true);
    let refused = refusal(&mut sim);
    let deadline = refused.at + after;
    if sim.now() < deadline {
        sim.run_until(deadline);
    }
    sim.crash(at);
    sim.run_for(DOWN);
    let start = sim.trace_len();
    sim.restart(at);
    if cleared {
        clear(&mut sim, at);
    }
    crate::reseed::spawn(&sim, at, VICTIM, variants, node_variants, false);
    sim.run_for(WHOLE);
    let alone = sim.trace_len();
    sim.crash(nodes[0]);
    sim.run_for(ALONE);

    let records = sim.trace();
    let refused_again = records[start..]
        .iter()
        .any(|r| matches!(r.event, TraceEvent::RaftRefused { server, .. } if server == VICTIM));
    let mut restated = BTreeMap::new();
    if !refused_again {
        for record in &records[start..] {
            if let TraceEvent::RaftRecovered {
                server,
                range,
                state,
                ..
            } = record.event
                && server == VICTIM
            {
                restated.entry(range).or_insert(state);
            }
        }
    }
    let unmarked = |range: u64| restated.get(&range) == Some(&RecoveredAs::Neither);
    let mut empty: BTreeSet<u64> = restated.keys().copied().filter(|&r| unmarked(r)).collect();
    for record in &records[start..alone] {
        match record.event {
            TraceEvent::RaftAppend { server, range, .. }
            | TraceEvent::RaftSnapshot { server, range, .. }
                if server == VICTIM =>
            {
                empty.remove(&range);
            }
            _ => {}
        }
    }
    let mut votes = BTreeMap::new();
    let mut granted: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
    let mut elected = BTreeSet::new();
    for (index, record) in records.iter().enumerate().skip(start) {
        match record.event {
            TraceEvent::RaftVote {
                server,
                range,
                term,
                candidate,
                granted: true,
                pre: false,
            } if server == VICTIM && unmarked(range) => {
                *votes.entry(range).or_insert(0) += 1;
                granted.insert((range, term, candidate));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if index >= alone && granted.contains(&(range, term, server)) => {
                elected.insert(range);
            }
            _ => {}
        }
    }
    CutShort {
        seed,
        after,
        restated,
        refused_again,
        votes,
        empty,
        elected,
        records,
    }
}

/// Removes every file under the node's configured directory.
fn clear(sim: &mut Sim, at: NodeId) {
    let removed: Arc<Mutex<Option<usize>>> = Arc::default();
    let out = removed.clone();
    let env = sim.env(at);
    let inner = env.clone();
    env.spawn("operator", async move {
        let mut dirs = vec![PathBuf::from(crate::ranges::DIR)];
        let mut files = 0;
        while let Some(dir) = dirs.pop() {
            let Ok(names) = inner.fs().read_dir(&dir).await else {
                continue;
            };
            for name in names {
                let path = dir.join(name);
                if inner.fs().remove_file(&path).await.is_ok() {
                    files += 1;
                } else {
                    dirs.push(path);
                }
            }
            let _ = inner.fs().sync_dir(&dir).await;
        }
        *out.lock().expect("the count") = Some(files);
    });
    let mut waited = Duration::ZERO;
    while waited < BUDGET && removed.lock().expect("the count").is_none() {
        sim.run_for(Duration::from_millis(1));
        waited += Duration::from_millis(1);
    }
    let files = removed.lock().expect("the count").unwrap_or(0);
    assert!(files > 0, "the refused directory held a store");
}

struct Refusal {
    at: Instant,
}

/// Runs until the victim is refused.
fn refusal(sim: &mut Sim) -> Refusal {
    let mut scanned = sim.trace_len();
    let mut waited = Duration::ZERO;
    while waited < BUDGET {
        sim.run_for(SLICE);
        waited += SLICE;
        let records = sim.trace_from(scanned);
        scanned += records.len();
        for record in &records {
            if matches!(record.event, TraceEvent::RaftRefused { server, .. } if server == VICTIM) {
                return Refusal { at: record.at };
            }
        }
    }
    panic!("the victim, whose store is marked lost, is refused");
}
