//! A node that is far behind comes back as the leader restarts (issue #348's cost): server 3
//! was re-seeded long ago and is whole; one of the two others is away while the writes go on;
//! then the leader restarts, and the one that was away returns and votes. The leader it elects
//! has two followers: the re-seeded one, which holds the log, and the one that must first be
//! given a snapshot of every range.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::variant::NodeVariants;

use crate::ranges::{FIRST_RANGE, RANGES};
use crate::reseed::{SERVERS, VICTIM, config};

const BEFORE: Duration = Duration::from_secs(4);
const RESEEDED: Duration = Duration::from_secs(5);
const AWAY: Duration = Duration::from_secs(8);
const DOWN: Duration = Duration::from_millis(300);
const AFTER: Duration = Duration::from_secs(8);

/// One run.
#[derive(Clone, Debug)]
pub struct FarBehind {
    /// The seed.
    pub seed: u64,
    /// The server that led while the other was away, and then restarted.
    pub stays: u64,
    /// The server that was away.
    pub away: u64,
    /// The user ranges that committed while it was away: the ranges `stays` led.
    pub went_on: BTreeSet<u64>,
    /// For each of those, how long after the first election that followed the restart a leader
    /// committed something of its own term. `None` if none did.
    pub waits: BTreeMap<u64, Option<Duration>>,
    /// The checks that failed.
    pub check: Result<(), String>,
}

/// Runs `seed`.
#[must_use]
pub fn run(seed: u64, node_variants: NodeVariants) -> FarBehind {
    let variants = Variants::default();
    let mut sim = Sim::new(config(seed));
    let nodes: Vec<NodeId> = (0..SERVERS as usize).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let committed: Arc<Mutex<u64>> = Arc::default();
    let at = |id: u64| nodes[id as usize - 1];
    for id in 1..=SERVERS {
        crate::reseed::spawn(&sim, at(id), id, variants, node_variants, false);
    }
    for i in 0..RANGES {
        let env = sim.env(client);
        let inner = env.clone();
        let committed = committed.clone();
        ananke_env::Environment::spawn(
            &env,
            "client",
            crate::reseed::writer(inner, i + 1, FIRST_RANGE + i, committed),
        );
    }
    sim.run_for(BEFORE);
    sim.crash(at(VICTIM));
    sim.run_for(DOWN);
    sim.restart(at(VICTIM));
    crate::reseed::spawn(&sim, at(VICTIM), VICTIM, variants, node_variants, true);
    sim.run_for(RESEEDED);

    // The server that leads more of the user ranges stays, and the other goes away.
    let user = |range: u64| (FIRST_RANGE..FIRST_RANGE + RANGES).contains(&range);
    let mut leader: BTreeMap<u64, u64> = BTreeMap::new();
    for record in sim.trace() {
        if let TraceEvent::RaftLeader { server, range, .. } = record.event
            && user(range)
        {
            leader.insert(range, server);
        }
    }
    let ones = leader.values().filter(|&&server| server == 1).count();
    let (stays, away) = if 2 * ones >= leader.len() { (1, 2) } else { (2, 1) };
    let gone = sim.trace_len();
    sim.crash(at(away));
    sim.run_for(AWAY);
    let went_on: BTreeSet<u64> = sim
        .trace_from(gone)
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RaftCommit { server, range, .. } if server == stays && user(range) => {
                Some(range)
            }
            _ => None,
        })
        .collect();

    sim.crash(at(stays));
    sim.run_for(DOWN);
    let start = sim.trace_len();
    for id in [stays, away] {
        sim.restart(at(id));
        crate::reseed::spawn(&sim, at(id), id, variants, node_variants, false);
    }
    sim.run_for(AFTER);

    let records = sim.trace();
    let mut elected: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut leads: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut waits: BTreeMap<u64, Option<Duration>> =
        went_on.iter().map(|&range| (range, None)).collect();
    for record in &records[start..] {
        match record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                elected.entry(range).or_insert(record.at);
                leads.insert(range, (server, term));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                ..
            } if leads.get(&range) == Some(&(server, term)) => {
                if let Some(wait) = waits.get_mut(&range)
                    && wait.is_none()
                {
                    *wait = Some(record.at.duration_since(elected[&range]));
                }
            }
            _ => {}
        }
    }
    FarBehind {
        seed,
        stays,
        away,
        went_on,
        waits,
        check: check(seed, &records),
    }
}

fn check(seed: u64, records: &[TraceRecord]) -> Result<(), String> {
    ananke_raft::invariants::all(crate::traced(records))
        .and_then(|()| {
            ananke_raft::invariants::commit_majority(
                crate::traced(records),
                usize::try_from(SERVERS).expect("small"),
            )
        })
        .map_err(|violation| format!("seed {seed}: {violation}"))
}
