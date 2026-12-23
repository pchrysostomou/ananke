//! Directed replica moves on a compacted range (SHARD.md §10).

mod collection_time;

use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Instant, RangeRemovedCause, RebalancePhase, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::{Fold, folded};
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use crate::raft::{leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, MoveResult, add, config, start, start_move};
use crate::ranges::{FIRST_RANGE, META_RANGE, ROOT_RANGE};

const SOURCE: u64 = 3;
const DESTINATION: u64 = 4;
const MAX_CRASH_DELAY: Duration = Duration::from_millis(5);

/// A fault on the move scenario's own stream.
#[derive(Clone, Copy, Debug)]
pub enum Fault {
    /// Observe the outgoing replica's collection at these intervals and
    /// crash it on the first observation. The interval is at most five ms.
    CrashCollecting {
        /// How often the crash watch samples the removal trace.
        interval: Duration,
    },
}

impl Fault {
    fn collecting(seed: u64) -> Self {
        let mut draw = moirae_sched::stream(seed, "collect-crash");
        Self::CrashCollecting {
            interval: Duration::from_micros(250 + draw.below(4751)),
        }
    }
}

/// Shape (c)'s observed times and the records that establish the verdict.
pub struct CollectionCrash {
    /// The scenario seed.
    pub seed: u64,
    /// When node 3 traced the deletion.
    pub removed: Option<Instant>,
    /// When the arm crashed node 3.
    pub crashed: Option<Instant>,
    /// All five participants, including the operator, from the initial start.
    pub records: Vec<TraceRecord>,
}

impl CollectionCrash {
    /// Every run must hit the crash window on a removal with committed evidence.
    ///
    /// # Errors
    ///
    /// The missing event, an out-of-window crash or the collection proof violation.
    pub fn shape(&self) -> Result<(), String> {
        let (Some(removal_time), Some(crash_time)) = (self.removed, self.crashed) else {
            return Err(format!(
                "seed {}: the collection crash did not fire",
                self.seed
            ));
        };
        let elapsed = crash_time
            .checked_duration_since(removal_time)
            .ok_or_else(|| format!("seed {}: crash preceded collection", self.seed))?;
        if elapsed > MAX_CRASH_DELAY {
            return Err(format!(
                "seed {}: the crash followed collection by {elapsed:?}",
                self.seed
            ));
        }
        let removed = self
            .records
            .iter()
            .position(|r| {
                r.node.is_some_and(|id| u64::from(id.get()) == SOURCE)
                    && matches!(
                        r.event,
                        TraceEvent::RangeRemoved {
                            range: FIRST_RANGE,
                            cause: RangeRemovedCause::Collected,
                            ..
                        }
                    )
            })
            .ok_or_else(|| format!("seed {}: no removal of X on node 3", self.seed))?;
        let after = &self.records[removed + 1..];
        let crash = after.iter().position(|r| matches!(r.event, TraceEvent::NodeCrashed { node } if u64::from(node.get()) == SOURCE))
            .ok_or_else(|| format!("seed {}: no crash of the removed voter", self.seed))?;
        if self.records[removed].at != removal_time || after[crash].at != crash_time {
            return Err(format!(
                "seed {}: recorded fault times disagree with its trace",
                self.seed
            ));
        }
        if after[..crash].iter().any(|r| {
            matches!(
                &r.event,
                TraceEvent::RaftApply {
                    server: SOURCE,
                    key: Some(_),
                    effect: ananke_env::ApplyEffect::Applied,
                    ..
                }
            )
        }) {
            return Err(format!(
                "seed {}: node 3 applied a user request in the crash window",
                self.seed
            ));
        }
        if !after[crash + 1..].iter().any(|r| {
            r.node.is_some_and(|id| u64::from(id.get()) == SOURCE)
                && matches!(r.event, TraceEvent::RangesRestated { .. })
        }) {
            return Err(format!(
                "seed {}: the victim did not restart after the observed crash",
                self.seed
            ));
        }
        folded(&self.records).verdict_of(Fold::RemovalProof)
    }

    /// Check 21, asked separately so the unsynced variant has to fail this fold.
    ///
    /// # Errors
    ///
    /// The removed replica was recovered before any new creation.
    pub fn durability(&self) -> Result<(), String> {
        folded(&self.records).verdict_of(Fold::RemovalDurability)
    }
}

fn ready_cluster(seed: u64, variants: RangeVariants) -> Cluster {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let mut cluster = Cluster::with_sim(
        simulation,
        (1..=4).map(|id| {
            let mut cfg = config(id);
            cfg.raft.snapshot_threshold = 4;
            cfg.range_variants = variants;
            cfg
        }),
    );
    assert_eq!(
        cluster.call(ROOT_RANGE, add(DESTINATION, server_addr(DESTINATION))),
        Reply::Outcome(Outcome::Value(Some(Bytes::from(
            server_addr(DESTINATION).to_string()
        ))))
    );
    for range in [ROOT_RANGE, META_RANGE, FIRST_RANGE] {
        if leader_of_range(&cluster.sim, range) == SOURCE {
            assert_eq!(
                cluster.call(range, Command::Transfer { to: 1 }),
                Reply::Outcome(Outcome::Done)
            );
            cluster.sim.run_for(Duration::from_secs(1));
            assert_ne!(leader_of_range(&cluster.sim, range), SOURCE);
        }
    }
    cluster
}

fn compact_first_range(cluster: &mut Cluster, seed: u64) -> RangeDescriptor {
    let key = Bytes::from_static(b"k0");
    cluster.write_first_range(&key, 8);
    let lead = leader_of_range(&cluster.sim, FIRST_RANGE);
    assert!(cluster.sim.trace().iter().any(|r| matches!(r.event,
        TraceEvent::RaftCompacted {server, range: FIRST_RANGE, through} if server == lead && through > 0)));
    let Reply::Outcome(Outcome::Value(Some(bytes))) =
        cluster.call(META_RANGE, Command::Lookup { key })
    else {
        panic!("seed {seed}: no initial descriptor for X");
    };
    RangeDescriptor::decode(bytes).expect("a range descriptor")
}

/// Move X from 3 to 4, crash 3 at its collection, and restart it. Isolate
/// 3 during the move so its descriptor stays a generation behind C_new.
/// All user writes finish before the move and its collection.
///
/// # Panics
///
/// A live directed-cluster setup could not place the move or compact X.
#[must_use]
pub fn crash_collecting(seed: u64, variants: RangeVariants) -> CollectionCrash {
    let mut cluster = ready_cluster(seed, variants);
    let initial = compact_first_range(&mut cluster, seed);
    let (victim, cfg) = cluster.nodes[SOURCE as usize - 1].clone();
    cluster.isolate(victim);
    let attempt = start_move(&mut cluster, initial, SOURCE, DESTINATION);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}"
    );
    cluster.sim.heal();

    let Fault::CrashCollecting { interval } = Fault::collecting(seed);
    let mut cursor = cluster.sim.trace_len();
    let mut removed = None;
    let mut crashed = None;
    let end = cluster
        .sim
        .now()
        .checked_add(Duration::from_secs(8))
        .expect("short watch");
    while cluster.sim.now() < end {
        cluster.sim.run_for(interval);
        let fresh = cluster.sim.trace_from(cursor);
        cursor += fresh.len();
        if let Some(record) = fresh.iter().find(|r| {
            r.node == Some(victim)
                && matches!(
                    r.event,
                    TraceEvent::RangeRemoved {
                        range: FIRST_RANGE,
                        cause: RangeRemovedCause::Collected,
                        ..
                    }
                )
        }) {
            removed = Some(record.at);
            crashed = Some(cluster.sim.now());
            cluster.sim.crash(victim);
            cluster.sim.restart(victim);
            start(&cluster.sim, victim, cfg);
            cluster.sim.run_for(Duration::from_secs(1));
            break;
        }
    }
    CollectionCrash {
        seed,
        removed,
        crashed,
        records: cluster.sim.trace(),
    }
}

/// Records from shape (a), including the frame limit, stayer crash, client
/// write and the eventual restart. The client and operator use independent sockets.
pub struct HeldMove {
    /// Simulation seed.
    pub seed: u64,
    /// The stayer that crashed.
    pub stayer: u64,
    /// The leader that appended the configuration excluding the outgoing voter.
    pub leader: u64,
    /// The event index of that configuration.
    pub departure: usize,
    /// The trace from bootstrap through the heal and the stayer's restart.
    pub records: Vec<TraceRecord>,
}

const HOLD_CLIENT: u64 = 79;
const FRAME_LIMIT: usize = 1024;
// The twenty-seed measurement under a one-second hold peaked at 47.43 ms.
const HOLD: Duration = Duration::from_millis(200);

impl HeldMove {
    /// Validate the directed fault. Report the completion latency from the
    /// stayer's crash, or `None` if X accepted no write before the heal.
    ///
    /// # Errors
    ///
    /// The required departure, directed limits, crash or client invocation was missing.
    pub fn hold_write(&self) -> Result<Option<Duration>, String> {
        use ananke_env::{ClientOp, ClientResult};
        let suffix = &self.records[self.departure..];
        let failure = || format!("seed {}: incomplete hold on range {FIRST_RANGE}", self.seed);
        if !matches!(&suffix[0].event, TraceEvent::RaftConfig {range: FIRST_RANGE, server, old, joint:false, ..}
            if *server == self.leader && !old.contains(&SOURCE)
                && old.contains(&self.leader) && old.contains(&self.stayer)
                && [1,2].contains(&self.stayer) && self.stayer != self.leader)
        {
            return Err(failure());
        }
        let crash = suffix.iter().position(|r| matches!(r.event, TraceEvent::NodeCrashed {node} if u64::from(node.get()) == self.stayer)).ok_or_else(failure)?;
        if suffix[crash].at.duration_since(suffix[0].at) > Duration::from_millis(1) {
            return Err(failure());
        }
        let mut sources = std::collections::BTreeSet::new();
        for r in &suffix[..crash] {
            if let TraceEvent::LinkLimited {
                from,
                to,
                max_len: FRAME_LIMIT,
            } = r.event
                && u64::from(to.get()) == DESTINATION
            {
                sources.insert(u64::from(from.get()));
            }
        }
        if sources != std::collections::BTreeSet::from([1, 2, 3]) {
            return Err(failure());
        }
        let live = &suffix[crash + 1..];
        let end = live.iter().position(|r| matches!(r.event, TraceEvent::LinkUnlimited {to,..} if u64::from(to.get())==DESTINATION)).ok_or_else(failure)?;
        let restart = live.iter().position(|r| matches!(r.event, TraceEvent::NodeRestarted {node} if u64::from(node.get()) == self.stayer)).ok_or_else(failure)?;
        if restart <= end || live[end].at.duration_since(suffix[crash].at) != HOLD {
            return Err(format!(
                "seed {}: the stayer did not remain down throughout the hold",
                self.seed
            ));
        }
        let invoked = live[..end].iter().position(|r| matches!(&r.event,
            TraceEvent::ClientInvoke {client:HOLD_CLIENT,seq:0,op:ClientOp::Put{key,..}} if key.as_ref()==b"k0")).ok_or_else(failure)?;
        Ok(live[invoked + 1..end].iter().find_map(|r| {
            matches!(
                r.event,
                TraceEvent::ClientReturn {
                    client: HOLD_CLIENT,
                    seq: 0,
                    result: ClientResult::Done
                }
            )
            .then(|| r.at.duration_since(suffix[crash].at))
        }))
    }

    /// During the hold, count dropped X snapshot frames and delivered X
    /// AppendEntries frames to the incoming node by their network message IDs.
    #[must_use]
    pub fn incoming_traffic(&self) -> (usize, usize) {
        use ananke_env::DropReason;
        use ananke_raft::message::Message;
        use std::collections::BTreeSet;
        let mut chunks = BTreeSet::new();
        let mut appends = BTreeSet::new();
        let mut dropped = 0;
        let mut delivered = 0;
        for r in &self.records[self.departure..] {
            match &r.event {
                TraceEvent::LinkUnlimited { to, .. } if u64::from(to.get()) == DESTINATION => break,
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if *to == server_addr(DESTINATION) => {
                    for (range, m) in crate::raft::messages_of(payload) {
                        if range == FIRST_RANGE {
                            match m {
                                Message::InstallSnapshot { .. } => {
                                    chunks.insert(*id);
                                }
                                Message::AppendEntries { .. } => {
                                    appends.insert(*id);
                                }
                                _ => {}
                            }
                        }
                    }
                }
                TraceEvent::MessageDropped {
                    id,
                    reason: DropReason::Oversized,
                    ..
                } if chunks.remove(id) => dropped += 1,
                TraceEvent::MessageDelivered { id, .. } if appends.remove(id) => delivered += 1,
                _ => {}
            }
        }
        (dropped, delivered)
    }
}

/// Move X, wait for the outgoing node to leave the leader's active configuration,
/// then crash the other stayer and hold large frames to node 4.
///
/// # Panics
///
/// A live directed fixture failed to establish or complete the move.
#[must_use]
pub fn crash_stayer(seed: u64, variants: RangeVariants) -> HeldMove {
    use ananke_env::{ClientOp, Environment, Network};
    let mut cluster = ready_cluster(seed, variants);
    assert_eq!(
        cluster.call(
            FIRST_RANGE,
            Command::Put {
                key: Bytes::from_static(b"k1"),
                value: Bytes::from(vec![0x3e; 8192])
            }
        ),
        Reply::Outcome(Outcome::Done)
    );
    let initial = compact_first_range(&mut cluster, seed);
    let generation = initial.generation;
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    let stayer = match leader {
        1 => 2,
        2 => 1,
        _ => panic!("seed {seed}: outgoing leader"),
    };
    let mut cursor = cluster.sim.trace_len();
    let attempt = start_move(&mut cluster, initial, SOURCE, DESTINATION);
    let deadline = cluster.sim.now() + Duration::from_secs(3);
    let departure = loop {
        assert!(
            cluster.sim.now() < deadline,
            "seed {seed}: source stayed in force"
        );
        cluster.sim.run_for(Duration::from_millis(1));
        let fresh = cluster.sim.trace_from(cursor);
        if let Some(position) = fresh.iter().position(|r| {
            matches!(&r.event,
            TraceEvent::RaftConfig {server, range:FIRST_RANGE, old, joint: false,..}
            if *server==leader && !old.contains(&SOURCE))
        }) {
            break cursor + position;
        }
        cursor += fresh.len();
    };
    let (victim, cfg) = cluster.nodes[stayer as usize - 1].clone();
    let incoming = cluster.nodes[DESTINATION as usize - 1].0;
    for &(source, _) in &cluster.nodes[..3] {
        cluster.sim.limit_frames(source, incoming, FRAME_LIMIT);
    }
    cluster.sim.crash(victim);
    let client = cluster.sim.add_node();
    let env = cluster.sim.env(client);
    env.clone().spawn("hold write", async move {
        let socket = env
            .net()
            .bind(crate::raft::admin_addr(HOLD_CLIENT))
            .await
            .unwrap();
        crate::shard::ask_once(
            &env,
            &socket,
            HOLD_CLIENT,
            leader,
            FIRST_RANGE,
            generation,
            ClientOp::Put {
                key: Bytes::from_static(b"k0"),
                value: Bytes::from_static(b"hold"),
            },
        )
        .await;
    });
    cluster.sim.run_for(HOLD);
    cluster.sim.heal();
    cluster.sim.restart(victim);
    start(&cluster.sim, victim, cfg);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: move after heal"
    );
    HeldMove {
        seed,
        stayer,
        leader,
        departure,
        records: cluster.sim.trace(),
    }
}

/// Shape (b). The departing replica is the old leader, so it appends the
/// final configuration locally even though it no longer sends entries to node 3.
/// Keep it isolated through the next leader's election and first commit.
///
/// # Panics
///
/// The intended leader did not take office or never appended the final entry.
#[must_use]
pub fn isolate_departing_leader(seed: u64, variants: RangeVariants) -> Vec<TraceRecord> {
    let mut cluster = ready_cluster(seed, variants);
    assert_eq!(
        cluster.call(FIRST_RANGE, Command::Transfer { to: SOURCE }),
        Reply::Outcome(Outcome::Done)
    );
    cluster.sim.run_for(Duration::from_secs(1));
    assert_eq!(leader_of_range(&cluster.sim, FIRST_RANGE), SOURCE);
    let initial = compact_first_range(&mut cluster, seed);
    let mut cursor = cluster.sim.trace_len();
    let _attempt = start_move(&mut cluster, initial, SOURCE, DESTINATION);
    let deadline = cluster.sim.now() + Duration::from_secs(3);
    loop {
        assert!(
            cluster.sim.now() < deadline,
            "seed {seed}: no final configuration on node 3"
        );
        cluster.sim.run_steps(1);
        let fresh = cluster.sim.trace_from(cursor);
        if fresh.iter().any(|r| {
            matches!(&r.event,
            TraceEvent::RaftConfig { server: SOURCE, range: FIRST_RANGE, old, joint: false, .. }
            if old == &[1, 2, 4])
        }) {
            break;
        }
        cursor += fresh.len();
    }
    let source = cluster.nodes[SOURCE as usize - 1].0;
    cluster.isolate(source);
    cluster.sim.run_for(Duration::from_secs(1));
    cluster.sim.trace()
}

/// Identify the old leader's uncommitted final entry and the new leader's
/// different entry at that index. The cut and both logs come from trace records.
///
/// # Errors
///
/// The cut, replacement election or conflicting entries were missing, or the
/// old leader committed its entry before the other voters replaced it.
pub fn superseded_configuration(records: &[TraceRecord]) -> Result<(u64, u64), String> {
    use std::collections::BTreeSet;
    // The operator stays connected. Sim records this partial partition as six
    // directed cuts, all at the instant the outgoing leader was isolated.
    let cut = records
        .iter()
        .position(|r| matches!(r.event, TraceEvent::LinkBlocked { .. }))
        .ok_or("no partition of the departing leader")?;
    let edges: BTreeSet<_> = records[cut..]
        .iter()
        .take_while(|r| r.at == records[cut].at)
        .filter_map(|r| match r.event {
            TraceEvent::LinkBlocked { from, to } => Some((from.get(), to.get())),
            _ => None,
        })
        .collect();
    if edges != BTreeSet::from([(1, 3), (3, 1), (2, 3), (3, 2), (4, 3), (3, 4)]) {
        return Err(format!(
            "incomplete partition of the departing leader: {edges:?}"
        ));
    }
    let before = &records[..cut];
    let index = before
        .iter()
        .rev()
        .find_map(|r| match &r.event {
            TraceEvent::RaftConfig {
                server: SOURCE,
                range: FIRST_RANGE,
                index,
                joint: false,
                old,
                ..
            } if old == &[1, 2, 4] => Some(*index),
            _ => None,
        })
        .ok_or("no final configuration appended on node 3 before its cut")?;
    let term = before
        .iter()
        .rev()
        .find_map(|r| match r.event {
            TraceEvent::RaftAppend {
                server: SOURCE,
                range: FIRST_RANGE,
                index: i,
                entry_term,
                ..
            } if i == index => Some(entry_term),
            _ => None,
        })
        .ok_or("no durable append of the old leader's final entry before its cut")?;
    let office = before.iter().rev().find_map(|r| match r.event {
        TraceEvent::RaftTerm {
            server: SOURCE,
            range: FIRST_RANGE,
            term,
            role,
            ..
        } => Some((term, role)),
        _ => None,
    });
    if office != Some((term, "leader")) {
        return Err(format!(
            "node 3 appended the final entry while in office {office:?}"
        ));
    }
    if records.iter().any(|r| matches!(r.event,
        TraceEvent::RaftCommit {server:SOURCE,range:FIRST_RANGE,index:i,..} if i>=index)
        || matches!(r.event,
        TraceEvent::RaftAppend {server,range:FIRST_RANGE,index:i,entry_term,..} if server!=SOURCE && i==index && entry_term==term)) {
        return Err("the old final entry reached another replica or the old leader committed it".into());
    }
    let after = &records[cut + 1..];
    let (election, server, next_term) = after
        .iter()
        .enumerate()
        .find_map(|(i, r)| match r.event {
            TraceEvent::RaftTerm {
                server,
                range: FIRST_RANGE,
                term: t,
                role: "leader",
                ..
            } if server != SOURCE && t > term => Some((i, server, t)),
            _ => None,
        })
        .ok_or("no replacement leader on the majority side")?;
    let mut replaced = false;
    for r in &after[election..] {
        match r.event {
            TraceEvent::RaftAppend {
                server: s,
                range: FIRST_RANGE,
                index: i,
                entry_term,
                ..
            } if s == server && i == index && entry_term == next_term => replaced = true,
            TraceEvent::RaftCommit {
                server: s,
                range: FIRST_RANGE,
                index: i,
                ..
            } if s == server && i >= index && replaced => return Ok((server, index)),
            _ => {}
        }
    }
    Err(format!(
        "leader {server} did not replace and commit index {index} in term {next_term}"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::admin_addr;
    use ananke_env::{Clock, Environment, RangeCause};
    use ananke_raft::ServerId;
    use ananke_raft::queue::Queue;
    use ananke_shard::movement::{MoveDriver, MoveStart};

    // The operator stays up when the donor crashes. Its original admission is
    // the only evidence distinguishing this installed learner from old state
    // that a newly started operator might find at the same address.
    fn retry_after_install(split_before_retry: bool) {
        let seed = 159;
        let mut cluster = ready_cluster(seed, RangeVariants::correct());
        let initial = compact_first_range(&mut cluster, seed);
        let original_inventory = initial.encode();
        let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
        let before = cluster.sim.trace_len();
        let operator = cluster.sim.add_node();
        let env = cluster.sim.env(operator);
        let resume = Queue::new();
        let observed = Queue::new();
        let (go, result) = (resume.clone(), observed.clone());
        env.clone().spawn("retry installed learner", async move {
            let roots: std::collections::BTreeMap<_, _> =
                (1..=3).map(|id| (ServerId(id), server_addr(id))).collect();
            let timeout = Duration::from_millis(100);
            let mut driver =
                MoveDriver::bind(env.clone(), admin_addr(77), 877, roots.clone(), timeout)
                    .await
                    .unwrap();
            let (from, to) = (ServerId(SOURCE), ServerId(DESTINATION));
            let bound = Duration::from_secs(2);
            let MoveStart::Started(mut attempt) =
                driver.begin(&initial, from, to, bound).await.unwrap()
            else {
                panic!("first move was not admitted")
            };
            assert!(!driver.retry(&mut attempt, bound).await.unwrap());
            while driver.poll(&mut attempt).await.unwrap() == RebalancePhase::Began {
                env.clock().sleep(Duration::from_millis(40)).await;
            }
            assert_eq!(
                driver.poll(&mut attempt).await.unwrap(),
                RebalancePhase::Abandoned
            );
            result.push(RebalancePhase::Abandoned);
            go.pop().await.expect("retry signal");
            let mut fresh = MoveDriver::bind(env.clone(), admin_addr(78), 878, roots, timeout)
                .await
                .unwrap();
            assert!(matches!(
                fresh.begin(&initial, from, to, bound).await.unwrap(),
                MoveStart::Ineligible
            ));
            let restarted = driver.retry(&mut attempt, bound).await.unwrap();
            assert_eq!(restarted, !split_before_retry);
            while restarted && driver.poll(&mut attempt).await.unwrap() == RebalancePhase::Began {
                env.clock().sleep(Duration::from_millis(40)).await;
            }
            result.push(driver.poll(&mut attempt).await.unwrap());
        });
        let mut cursor = before;
        let end = cluster.sim.now() + Duration::from_secs(1);
        loop {
            assert!(
                cluster.sim.now() < end,
                "incoming learner never installed X"
            );
            cluster.sim.run_steps(1);
            let fresh = cluster.sim.trace_from(cursor);
            if fresh.iter().any(|r| r.node.is_some_and(|id| id.get()==4) && matches!(&r.event,
                TraceEvent::RangeCreated {range:FIRST_RANGE,cause:RangeCause::Snapshot,generation:1,voters,..} if voters==&[1,2,3])) {break}
            cursor += fresh.len();
        }
        let (victim, cfg) = cluster.nodes[leader as usize - 1].clone();
        cluster.sim.crash(victim);
        assert!(!cluster.sim.trace_from(before).iter().any(|r| matches!(
            r.event,
            TraceEvent::RaftConfig {
                range: FIRST_RANGE,
                joint: true,
                ..
            }
        )));
        cluster.sim.run_for(Duration::from_secs(3));
        assert_eq!(
            observed.remove_first(|_| true),
            Some(RebalancePhase::Abandoned)
        );
        cluster.sim.restart(victim);
        start(&cluster.sim, victim, cfg);
        cluster.sim.run_for(Duration::from_secs(1));
        if split_before_retry {
            // Keep the installed learner at its original descriptor while the
            // voters split. Otherwise Q27 can collect it on the new generation.
            let learner = cluster.nodes[DESTINATION as usize - 1].0;
            cluster.isolate(learner);
            let reply = cluster.call(
                FIRST_RANGE,
                Command::Split {
                    key: Bytes::from_static(b"k1"),
                    right: 0,
                },
            );
            assert!(
                matches!(
                    reply,
                    Reply::Outcome(Outcome::Done | Outcome::Value(Some(_)))
                ),
                "{reply:?}"
            );
            assert!(
                cluster
                    .sim
                    .trace_from(before)
                    .iter()
                    .any(|r| matches!(r.event, TraceEvent::RangeSplit { .. }))
            );
        }
        assert_eq!(
            cluster.call_at(FIRST_RANGE, Command::ProbeReplica, server_addr(DESTINATION)),
            Reply::Outcome(Outcome::Value(Some(original_inventory))),
        );
        let retry_from = cluster.sim.trace_len();
        resume.push(());
        cluster.sim.run_for(Duration::from_secs(3));
        let expected = if split_before_retry {
            RebalancePhase::Abandoned
        } else {
            RebalancePhase::Done
        };
        assert_eq!(observed.remove_first(|_| true), Some(expected));
        let wanted = if split_before_retry { 2 } else { 1 };
        assert!(cluster.sim.trace_from(retry_from).iter().any(|r| matches!(
            &r.event,
            TraceEvent::RangeDescriptorRead { range: FIRST_RANGE, generation: Some(g), voters, .. }
            if *g == wanted && voters == &[1, 2, 3]
        )), "the retry did not read the current placement from the range leader");
        let phases: Vec<_> = cluster
            .sim
            .trace_from(before)
            .iter()
            .filter_map(|r| match r.event {
                TraceEvent::RebalanceMove {
                    range: FIRST_RANGE,
                    from: SOURCE,
                    to: DESTINATION,
                    phase,
                } => Some(phase),
                _ => None,
            })
            .collect();
        use RebalancePhase::{Abandoned, Began, Done};
        if split_before_retry {
            assert_eq!(phases, [Began, Abandoned]);
        } else {
            assert_eq!(phases, [Began, Abandoned, Began, Done]);
        }
    }

    /// A snapshot feeds the learner before the change and a retained voter after the
    /// change. Each must state the configuration its core will use for quorum checks.
    #[test]
    fn a_live_install_restates_the_membership_used_by_the_restored_replica() {
        let seed = 96;
        let mut cluster = ready_cluster(seed, RangeVariants::correct());
        let initial = compact_first_range(&mut cluster, seed);
        let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
        let lagging = if leader == 1 { 2 } else { 1 };
        let node = cluster.nodes[lagging as usize - 1].0;
        cluster.isolate(node);
        let before = cluster.sim.trace_len();
        let change = start_move(&mut cluster, initial, SOURCE, DESTINATION);
        cluster.sim.run_for(Duration::from_secs(3));
        assert_eq!(
            *change.lock().unwrap(),
            Some(MoveResult::Finished(RebalancePhase::Done))
        );
        cluster.write_first_range(&Bytes::from_static(b"k0"), 12);
        cluster.sim.heal();
        cluster.sim.run_for(Duration::from_secs(2));

        let records = cluster.sim.trace_from(before);
        for (server, voters) in [(DESTINATION, [1, 2, 3]), (lagging, [1, 2, 4])] {
            let switch = records.iter().position(|r| matches!(r.event,
                TraceEvent::RaftSnapshot { server: who, range: FIRST_RANGE, taken: false, .. }
                    if who == server
            )).expect("the replica installed a snapshot");
            let TraceEvent::RaftSnapshot { last_index, .. } = records[switch].event else {
                unreachable!()
            };
            let recovery = records[switch + 1..]
                .iter()
                .position(|r| {
                    matches!(r.event,
                        TraceEvent::RaftRecovered { server: who, range: FIRST_RANGE, applied, .. }
                            if who == server && applied == last_index
                    )
                })
                .expect("the replica recovered at the installed floor")
                + switch
                + 1;
            assert!(
                matches!(&records[recovery - 1].event,
                    TraceEvent::RaftConfig { server: who, range: FIRST_RANGE, index, old, joint: false, new, .. }
                        if *who == server && *index >= last_index && old == &voters && new.is_empty()
                ),
                "server {server} recovered at {last_index} without stating voters {voters:?}"
            );
        }
    }

    #[test]
    fn an_abandoned_move_can_reuse_its_installed_learner_at_the_same_generation() {
        retry_after_install(false);
    }

    #[test]
    fn a_split_expires_an_abandoned_moves_admission_of_an_installed_learner() {
        retry_after_install(true);
    }
}
