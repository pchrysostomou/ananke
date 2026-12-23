//! A server that is far behind comes back as the whole cluster restarts (RAFT.md §1; #348,
//! D-212).
//!
//! A replica that was re-seeded stays quarantined until it is moved, so a cluster that lost
//! one disk has such replicas for a long time. A leader that has settled their loss counts
//! them. Its term ends, and the next leader must count them too without a fence of its own:
//! the fence needs the third server, and that one may just have come back with a log that ends
//! long ago. This is no rare failure. It is a restart of one server after the other.
//!
//! **The shape.** Three servers of six replicas, as in [`mod@crate::reseed`], and a writer for
//! each user range. Two things happen, in an order that the run chooses ([`Order`]):
//!
//! - server 3 loses its store and is re-seeded;
//! - one of the two others goes away for six seconds while the writes go on. The ranges
//!   compact past it, so it needs a snapshot of each when it comes back.
//!
//! Then it comes back as the two others restart. Server 3 votes for nobody, so the server that
//! stayed is elected, with the vote of the one that is far behind.
//!
//! **What it measures** ([`FarBehind::waits`]). For every range that committed while the other
//! server was away: how long after its first election the new leader committed.
//!
//! **The two orders.** With the loss first, a leader told server 3's replicas that it is
//! settled, they kept that word over the restart, and the new leader commits with them on the
//! next round trip. With the other server away first, nobody could settle the loss, and each
//! range waits until that server has its snapshot. No rule can avoid that. It is the control:
//! the measure sees the wait where there is one.
// D-212: a re-seeded follower counts behind a fence.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::variant::NodeVariants;

use crate::ranges::{FIRST_RANGE, RANGES};
use crate::reseed::{DOWN, SERVERS, VICTIM, config, spawn, writer};

/// How long the three servers run before anything happens.
const BEFORE: Duration = Duration::from_secs(4);
/// How long the cluster runs after the victim's loss: longer than the re-seed and the streams
/// that fill its replicas take.
const RESEEDED: Duration = Duration::from_secs(4);
/// How long the other server is away. In this time a writer takes its range several times past
/// [`crate::reseed::SNAPSHOT_THRESHOLD`].
const AWAY: Duration = Duration::from_secs(6);
/// The longest the run waits for a commit in every range after the restart.
const AFTER: Duration = Duration::from_secs(12);
/// The slice in which it waits.
const SLICE: Duration = Duration::from_millis(100);

/// Which of the two comes first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    /// Server 3 loses its store while everybody is there, so its loss is settled.
    LossFirst,
    /// The other server goes away first, and server 3 loses its store before it is back.
    AwayFirst,
}

/// One run.
#[derive(Clone, Debug)]
pub struct FarBehind {
    /// The seed.
    pub seed: u64,
    /// What came first.
    pub order: Order,
    /// The server that was away.
    pub away: u64,
    /// For each user range that committed while that server was away: how long after the first
    /// election that followed the restart a leader committed in its own term. `None` if none
    /// did.
    pub waits: BTreeMap<u64, Option<Duration>>,
    /// The ranges whose replica on server 3 was told before the restart that its loss is
    /// settled.
    pub told: BTreeSet<u64>,
    /// The ranges in which a leader raised a fence for server 3 after the restart.
    pub fenced: BTreeSet<u64>,
    /// The ranges whose log on the server that stayed begins after the last entry that the
    /// other one holds, at the restart. It needs a snapshot of each.
    pub behind: BTreeSet<u64>,
    /// The run.
    pub records: Vec<TraceRecord>,
}

impl FarBehind {
    /// What holds on every run, whatever the times: the checks that every scenario asks, a
    /// commit in every range, and what makes the two orders different.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed and the order.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("seed {}, {:?}: {what}", self.seed, self.order));
        crate::raft_checks(&self.records, SERVERS, Variants::default()).or_else(fail)?;
        ananke_shard::invariants::all(&self.records).or_else(fail)?;
        if self.waits.is_empty() {
            return fail("no range committed while the other server was away".to_owned());
        }
        for (&range, wait) in &self.waits {
            if wait.is_none() {
                return fail(format!(
                    "range {range} committed nothing in {AFTER:?} after the restart"
                ));
            }
            let (told, fenced) = (self.told.contains(&range), self.fenced.contains(&range));
            let settled = self.order == Order::LossFirst;
            if told != settled || (settled && fenced) {
                return fail(format!(
                    "server {VICTIM}'s replica of range {range}: told before the restart {told}, \
                     a fence for it after the restart {fenced}"
                ));
            }
        }
        if self.order == Order::AwayFirst && self.fenced.is_empty() {
            return fail(format!("no leader raised a fence for server {VICTIM}"));
        }
        // Last, so a run that breaks another check names that one.
        ananke_raft::invariants::no_vote_after_a_loss(crate::traced(&self.records)).or_else(fail)
    }
}

/// Runs `seed` on the correct system.
///
/// # Panics
///
/// Panics if the client's counter is poisoned.
#[must_use]
pub fn run(seed: u64, order: Order) -> FarBehind {
    let (variants, node) = (Variants::default(), NodeVariants::correct());
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..SERVERS).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    let at = |id: u64| nodes[usize::try_from(id - 1).expect("small")];
    let committed: Arc<Mutex<u64>> = Arc::default();
    for id in 1..=SERVERS {
        spawn(&sim, at(id), id, variants, node, false);
    }
    for i in 0..RANGES {
        let env = sim.env(client);
        let inner = env.clone();
        let committed = committed.clone();
        env.spawn("client", writer(inner, i + 1, FIRST_RANGE + i, committed));
    }
    let lose = |sim: &mut Sim| {
        sim.crash(at(VICTIM));
        sim.run_for(DOWN);
        sim.restart(at(VICTIM));
        spawn(sim, at(VICTIM), VICTIM, variants, node, true);
        sim.run_for(RESEEDED);
    };

    sim.run_for(BEFORE);
    if order == Order::LossFirst {
        lose(&mut sim);
    }
    // The server that leads more of the user ranges stays, and the other goes away.
    let leaders = Leaders::of(&sim.trace());
    let leads = |id: u64| {
        leaders
            .0
            .values()
            .filter(|(server, _)| *server == id)
            .count()
    };
    let (stays, away) = if leads(1) >= leads(2) { (1, 2) } else { (2, 1) };
    let gone = sim.trace_len();
    sim.crash(at(away));
    sim.run_for(AWAY);
    let went_on = leaders.clone().commits(&sim.trace_from(gone));
    if order == Order::AwayFirst {
        lose(&mut sim);
    }

    let behind = behind(&sim.trace(), stays, away);
    sim.crash(at(stays));
    sim.crash(at(VICTIM));
    sim.run_for(DOWN);
    let start = sim.trace_len();
    for id in 1..=SERVERS {
        sim.restart(at(id));
        spawn(&sim, at(id), id, variants, node, false);
    }
    let mut waits = BTreeMap::new();
    let mut waited = Duration::ZERO;
    while waited < AFTER && (waits.is_empty() || waits.values().any(Option::is_none)) {
        sim.run_for(SLICE);
        waited += SLICE;
        let first = Leaders::default().commits(&sim.trace_from(start));
        waits = went_on
            .keys()
            .map(|range| (*range, first.get(range).copied()))
            .collect();
    }

    let records = sim.trace();
    let ranges = |records: &[TraceRecord], of: &dyn Fn(&TraceEvent) -> Option<u64>| {
        records
            .iter()
            .filter_map(|record| of(&record.event))
            .collect()
    };
    FarBehind {
        seed,
        order,
        away,
        waits,
        told: ranges(&records[..start], &|event| match event {
            TraceEvent::RaftReseedSettled { server, range, .. } if *server == VICTIM => {
                Some(*range)
            }
            _ => None,
        }),
        fenced: ranges(&records[start..], &|event| match event {
            TraceEvent::RaftFenced {
                follower, range, ..
            } if *follower == VICTIM => Some(*range),
            _ => None,
        }),
        behind,
        records,
    }
}

/// The user ranges whose log on `stays` begins after the last entry that `away` holds.
fn behind(records: &[TraceRecord], stays: u64, away: u64) -> BTreeSet<u64> {
    let mut last: BTreeMap<u64, u64> = BTreeMap::new();
    let mut compacted: BTreeMap<u64, u64> = BTreeMap::new();
    for record in records {
        match record.event {
            TraceEvent::RaftAppend {
                server,
                range,
                index,
                ..
            } if server == away => {
                last.insert(range, index);
            }
            TraceEvent::RaftCompacted {
                server,
                range,
                through,
            } if server == stays => {
                compacted.insert(range, through);
            }
            _ => {}
        }
    }
    (FIRST_RANGE..FIRST_RANGE + RANGES)
        .filter(|range| last.get(range) < compacted.get(range))
        .collect()
}

/// The leader of each user range and its term, as a trace names them.
#[derive(Clone, Debug, Default)]
struct Leaders(BTreeMap<u64, (u64, u64)>);

impl Leaders {
    fn of(records: &[TraceRecord]) -> Self {
        let mut leaders = Self::default();
        leaders.commits(records);
        leaders
    }

    /// Follows the leaders through `records`. For each range in which one of them committed:
    /// how long after the first election in these records, or after their start if the leader
    /// was in office already.
    fn commits(&mut self, records: &[TraceRecord]) -> BTreeMap<u64, Duration> {
        let mut elected: BTreeMap<u64, Instant> = BTreeMap::new();
        let mut first = BTreeMap::new();
        for record in records {
            match record.event {
                TraceEvent::RaftLeader {
                    server,
                    range,
                    term,
                    ..
                } if (FIRST_RANGE..FIRST_RANGE + RANGES).contains(&range) => {
                    self.0.insert(range, (server, term));
                    elected.entry(range).or_insert(record.at);
                }
                TraceEvent::RaftCommit {
                    server,
                    range,
                    term,
                    ..
                } if self.0.get(&range) == Some(&(server, term)) => {
                    let since = elected.get(&range).copied().unwrap_or(records[0].at);
                    first
                        .entry(range)
                        .or_insert_with(|| record.at.duration_since(since));
                }
                _ => {}
            }
        }
        first
    }
}
