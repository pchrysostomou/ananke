//! Shape (iii), a power loss at the split apply's first WAL sync.

use super::*;
use crate::ranges::fixture::{Cluster, MoveResult, add, start, start_move};
use crate::ranges::{META_RANGE, ROOT_RANGE};
use ananke_env::RebalancePhase;

const VICTIM: u64 = 4;
const STALE_WRITER: u64 = 2 << 32;
const STALE_VALUE: &[u8] = b"before route refresh";
const POLL: Duration = Duration::from_micros(250);

/// A split scenario fault drawn on its own stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Poll for the victim's first WAL sync after its commit of the split.
    CrashSplitting {
        /// Position of the first observation within one polling interval.
        first: Duration,
        /// Downtime before restarting the same disk.
        downtime: Duration,
    },
}

impl Fault {
    fn splitting(seed: u64) -> Self {
        let mut draw = moirae_sched::stream(seed, "split-crash");
        Self::CrashSplitting {
            first: Duration::from_micros(1 + draw.below(250)),
            downtime: Duration::from_millis(100 + draw.below(301)),
        }
    }
}

/// The real-node trace and the operator sequence identifying the split.
pub struct SplitCrash {
    /// Records in simulator order, including the recovered descriptor and client history.
    pub records: Vec<TraceRecord>,
    /// Sequence of the operator's split request.
    pub seq: u64,
    /// The right half named by the split.
    pub right: u64,
}

impl SplitCrash {
    /// Verify the actual placement, committed split, first sync and crash.
    /// Returns the index of the split and how long after the sync the crash fired.
    ///
    /// # Errors
    ///
    /// The trace fails to establish one of the conditions of shape (iii).
    pub fn first_sync(&self) -> Result<(u64, Duration), String> {
        let (proposal, index) = self
            .records
            .iter()
            .enumerate()
            .find_map(|(i, r)| match r.event {
                TraceEvent::RaftProposed {
                    range: PARENT,
                    client: 80,
                    seq,
                    index,
                    ..
                } if seq == self.seq => Some((i, index)),
                _ => None,
            })
            .ok_or_else(|| "split was never proposed".to_owned())?;
        let victim = |r: &TraceRecord| r.node.is_some_and(|id| u64::from(id.get()) == VICTIM);
        let before = &self.records[..proposal];
        let voters = before.iter().rev().find_map(|r| match &r.event {
            TraceEvent::RangeDescriptor {
                range: PARENT,
                voters,
                ..
            } if victim(r) => Some(voters.as_slice()),
            _ => None,
        });
        let applied = before.iter().rev().find_map(|r| match r.event {
            TraceEvent::RaftApply {
                server: VICTIM,
                range: PARENT,
                index: prior,
                ..
            } if prior.checked_add(1) == Some(index) => Some(r.at),
            _ => None,
        });
        let heartbeat = TICK * u32::try_from(RaftConfig::default().heartbeat_ticks).expect("small");
        if voters != Some(&[2, 3, 4][..])
            || applied.is_none_or(|at| self.records[proposal].at.duration_since(at) < heartbeat)
        {
            return Err(format!(
                "node 4 had not held voters 2–4 and applied the previous entry a heartbeat before split {index}"
            ));
        }
        let commit = self.records[proposal..]
            .iter()
            .position(|r| {
                victim(r)
                    && matches!(r.event,
            TraceEvent::RaftCommit {range:PARENT,index:committed,..} if committed >= index)
            })
            .ok_or_else(|| format!("victim never committed split {index}"))?
            + proposal;
        if !self.records[proposal..commit].iter().any(|r| {
            victim(r)
                && matches!(r.event,
            TraceEvent::RaftAppend {range:PARENT,index:appended,..} if appended == index)
        }) {
            return Err(format!(
                "victim had not appended split {index} before commit"
            ));
        }
        if self.records[..commit].iter().any(|r| {
            victim(r)
                && match &r.event {
                    TraceEvent::RangeCreated { range, .. }
                    | TraceEvent::RaftRecovered { range, .. } => *range != PARENT,
                    TraceEvent::RangesRestated { ranges, .. } => {
                        ranges.iter().any(|range| *range != PARENT)
                    }
                    _ => false,
                }
        }) {
            return Err("victim hosted another range before the split".into());
        }
        let after = &self.records[commit + 1..];
        let sync = after
            .iter()
            .position(|r| victim(r) && matches!(r.event, TraceEvent::WalSynced { .. }))
            .ok_or_else(|| "no WAL sync after the split commit".to_owned())?;
        let crash = after.iter().position(|r| matches!(r.event,TraceEvent::NodeCrashed {node} if u64::from(node.get()) == VICTIM))
            .ok_or_else(|| "the split victim did not crash".to_owned())?;
        if crash <= sync || after[crash].at.duration_since(after[sync].at) > POLL {
            return Err(format!(
                "crash at {:?}, first WAL sync at {:?}",
                after[crash].at, after[sync].at
            ));
        }
        Ok((index, after[crash].at.duration_since(after[sync].at)))
    }
    /// Check the victim's first recovered inventory and the client's read-back
    /// on each half. Return the observed delay from the first apply sync to the crash.
    ///
    /// # Errors
    ///
    /// The fault missed its target, either half recovered with the wrong span,
    /// or the recovered cluster violated an invariant or returned the wrong value.
    pub fn verify_recovery(&self) -> Result<Duration, String> {
        let (index, delay) = self.first_sync()?;
        if split_of(&self.records) != Some((index, self.right)) {
            return Err(format!(
                "the split at {index} did not create range {}",
                self.right
            ));
        }
        let after = self.recovered_halves(index)?;
        if let Some(reason) = failures_of(&self.records).first() {
            return Err(reason.to_owned());
        }
        let mut raft = invariants::Checker::new(BOOTSTRAP as usize);
        raft.extend(crate::traced(&self.records));
        raft.verdict()?;
        let ranges = ananke_shard::invariants::folded_for_moves(&self.records);
        ranges.verdict()?;
        ranges.verdict_of(ananke_shard::invariants::Fold::RightHalf)?;
        verify_read_back(after, self.right)?;
        Ok(delay)
    }

    fn recovered_halves(&self, index: u64) -> Result<&[TraceRecord], String> {
        let restart = self
            .records
            .iter()
            .position(|r| {
                matches!(r.event,
            TraceEvent::NodeRestarted { node } if u64::from(node.get()) == VICTIM)
            })
            .ok_or("node 4 never restarted")?;
        let after = &self.records[restart + 1..];
        let victim = |r: &TraceRecord| r.node.is_some_and(|node| u64::from(node.get()) == VICTIM);
        let (end, ranges) = after
            .iter()
            .enumerate()
            .find_map(|(i, r)| match &r.event {
                TraceEvent::RangesRestated { ranges, .. } if victim(r) => Some((i, ranges)),
                _ => None,
            })
            .ok_or("node 4 never finished its restart inventory")?;
        if ranges.as_slice() != [PARENT, self.right] {
            return Err(format!(
                "node 4 recovered ranges {ranges:?} at split {index}"
            ));
        }
        let original = self.records[..restart]
            .iter()
            .rev()
            .find_map(|r| match &r.event {
                TraceEvent::RangeDescriptor {
                    range: PARENT,
                    applied,
                    start,
                    end,
                    generation,
                    ..
                } if victim(r) && *applied < index => Some((start, end, generation)),
                _ => None,
            })
            .ok_or("node 4 had no parent descriptor before the split")?;
        let cut = user_key(SPLIT_KEY.as_bytes());
        for (range, lo, hi) in [(PARENT, original.0, &cut), (self.right, &cut, original.1)] {
            if !after[..end].iter().any(|r| victim(r) && matches!(&r.event,
                TraceEvent::RangeDescriptor { range: group, applied, start, end, generation, voters, .. }
                    if *group == range && *applied >= index && start == lo && end == hi &&
                       original.2.checked_add(1) == Some(*generation) && voters == &[2,3,4])) {
                return Err(format!("node 4 did not restate the expected descriptor of range {range} at split {index}"));
            }
        }
        Ok(after)
    }
}

fn verify_read_back(after: &[TraceRecord], right: u64) -> Result<(), String> {
    let history = crate::lin::History::from_trace(after);
    let stale = history
        .ops
        .iter()
        .find(|op| op.process == STALE_WRITER)
        .ok_or("no write from the pre-split route")?;
    let read = history
        .ops
        .iter()
        .find(|op| op.process == LATE_COPY_CLIENT)
        .ok_or("no read from the fresh route")?;
    if !matches!(&stale.op, ClientOp::Put { key, value }
        if key.as_ref() == RIGHT_KEY.as_bytes() && value.as_ref() == STALE_VALUE)
        || stale.result != Some(ClientResult::Done)
        || stale.ret.is_none_or(|ret| ret >= read.call)
    {
        return Err("the fresh read did not follow the stale write's acknowledgement".into());
    }
    let sends: Vec<_> = after
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::ClientSend {
                client: STALE_WRITER,
                invoked,
                range,
                to,
                ..
            } if invoked == stale.seq => Some((range, to)),
            _ => None,
        })
        .collect();
    if sends.first() != Some(&(PARENT, VICTIM))
        || sends.last().is_none_or(|(range, _)| *range != right)
    {
        return Err(format!(
            "the stale writer did not retry on the right half: {sends:?}"
        ));
    }
    for (key, value) in [
        (LEFT_KEY, b"left".as_slice()),
        (RIGHT_KEY, b"right".as_slice()),
    ] {
        let key = Bytes::copy_from_slice(key.as_bytes());
        let value = Bytes::copy_from_slice(value);
        let observations: Vec<_> = history
            .ops
            .iter()
            .filter(|op| op.process == LATE_COPY_CLIENT && op.op.key() == &key)
            .map(|op| (&op.op, op.result.as_ref()))
            .collect();
        let put = ClientOp::Put {
            key: key.clone(),
            value: value.clone(),
        };
        let right = key.as_ref() == RIGHT_KEY.as_bytes();
        let get = ClientOp::Get { key };
        let observed_stale_write = ClientResult::Value(Some(Bytes::from_static(STALE_VALUE)));
        let observed_fresh_write = ClientResult::Value(Some(value));
        let mut expected = Vec::new();
        if right {
            expected.push((&get, Some(&observed_stale_write)));
        }
        expected.extend([
            (&put, Some(&ClientResult::Done)),
            (&get, Some(&observed_fresh_write)),
        ]);
        if observations != expected {
            return Err(format!("post-restart read-back failed: {observations:?}"));
        }
    }
    crate::lin::check(&history).map_err(|why| why.to_string())?;
    Ok(())
}

fn lookup(cluster: &mut Cluster, key: &str) -> RangeDescriptor {
    let reply = cluster.call(
        META_RANGE,
        Command::Lookup {
            key: Bytes::copy_from_slice(key.as_bytes()),
        },
    );
    let Reply::Outcome(Outcome::Value(Some(bytes))) = reply else {
        panic!("meta did not locate {key}: {reply:?}");
    };
    RangeDescriptor::decode(bytes).expect("a range descriptor from meta")
}

fn prepare(seed: u64, variants: RangeVariants) -> (Cluster, RangeDescriptor) {
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let mut cluster = Cluster::with_sim(
        simulation,
        (1..=NODES).map(|id| server_config(id, variants)),
    );
    assert!(matches!(
        cluster.call(ROOT_RANGE, add(VICTIM, server_addr(VICTIM))),
        Reply::Outcome(Outcome::Value(Some(_)))
    ));
    cluster.write_first_range(&Bytes::from_static(LEFT_KEY.as_bytes()), 14);
    if crate::raft::leader_of_range(&cluster.sim, PARENT) == 1 {
        assert_eq!(
            cluster.call(PARENT, Command::Transfer { to: 2 }),
            Reply::Outcome(Outcome::Done)
        );
        cluster.sim.run_for(Duration::from_secs(1));
    }
    let initial = lookup(&mut cluster, LEFT_KEY);
    let moved = start_move(&mut cluster, initial, 1, VICTIM);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *lock(&moved),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: initial move"
    );
    let parent = lookup(&mut cluster, LEFT_KEY);
    assert_eq!(parent.voters, [ServerId(2), ServerId(3), ServerId(4)]);
    (cluster, parent)
}

fn final_write(cluster: &mut Cluster, parent: &RangeDescriptor, leader: u64) {
    let (seq, answer) = cluster.send_at(
        PARENT,
        parent.generation,
        Command::Put {
            key: Bytes::from_static(LEFT_KEY.as_bytes()),
            value: Bytes::from_static(b"before split"),
        },
        server_addr(leader),
    );
    let mut cursor = cluster.sim.trace_len();
    let mut proposal = None;
    let deadline = cluster.sim.now() + Duration::from_secs(2);
    let mut applied = false;
    while cluster.sim.now() < deadline && !(applied && lock(&answer).is_some()) {
        cluster.sim.run_for(POLL);
        let fresh = cluster.sim.trace_from(cursor);
        cursor += fresh.len();
        for r in fresh {
            match r.event {
                TraceEvent::RaftProposed {
                    range: PARENT,
                    client: 80,
                    seq: found,
                    index,
                    ..
                } if found == seq => proposal = Some(index),
                TraceEvent::RaftApply {
                    server: VICTIM,
                    range: PARENT,
                    index,
                    ..
                } if proposal == Some(index) => applied = true,
                _ => {}
            }
        }
    }
    assert!(applied);
    assert_eq!(*lock(&answer), Some(Reply::Outcome(Outcome::Done)));
    cluster
        .sim
        .run_for(TICK * u32::try_from(RaftConfig::default().heartbeat_ticks).expect("small"));
}

fn crash_at_sync(cluster: &mut Cluster, seq: u64, fault: Fault) {
    let Fault::CrashSplitting { first, downtime } = fault;
    let (victim, config) = cluster.nodes[VICTIM as usize - 1].clone();
    let mut cursor = cluster.sim.trace_len();
    let mut split = None;
    let mut committed = false;
    let mut step = first;
    let end = cluster.sim.now() + Duration::from_secs(2);
    while cluster.sim.now() < end {
        cluster.sim.run_for(step);
        step = POLL;
        let fresh = cluster.sim.trace_from(cursor);
        cursor += fresh.len();
        for r in fresh {
            match r.event {
                TraceEvent::RaftProposed {
                    range: PARENT,
                    client: 80,
                    seq: found,
                    index,
                    ..
                } if found == seq => split = Some(index),
                TraceEvent::RaftCommit {
                    server: VICTIM,
                    range: PARENT,
                    index,
                    ..
                } if split.is_some_and(|s| index >= s) => committed = true,
                TraceEvent::WalSynced { .. } if committed && r.node == Some(victim) => {
                    cluster.sim.crash(victim);
                    cluster.sim.run_for(downtime);
                    cluster.sim.restart(victim);
                    start(&cluster.sim, victim, config);
                    return;
                }
                _ => {}
            }
        }
    }
    panic!("no split sync: proposal {split:?}, committed {committed}");
}

fn resume_client(cluster: &mut Cluster, original: &RangeDescriptor) -> u64 {
    // The restarted replica can lead P while R has a leader on a different node.
    // The stale writer tries its pre-split route; the fresh reader asks R.
    if crate::raft::leader_of_range(&cluster.sim, PARENT) != VICTIM {
        assert_eq!(
            cluster.call(PARENT, Command::Transfer { to: VICTIM }),
            Reply::Outcome(Outcome::Done)
        );
        cluster.sim.run_for(Duration::from_secs(1));
    }
    assert_eq!(crate::raft::leader_of_range(&cluster.sim, PARENT), VICTIM);
    let stale: SharedClient = Arc::default();
    lock(&stale).cache.learn(original);
    let writer_node = cluster.sim.add_node();
    let env = cluster.sim.env(writer_node);
    let finished = Arc::new(Mutex::new(None));
    let observed = finished.clone();
    env.clone()
        .spawn("writer with the pre-split route", async move {
            let socket = env.net().bind(client_addr(2)).await.unwrap();
            let put = ClientOp::Put {
                key: Bytes::from_static(RIGHT_KEY.as_bytes()),
                value: Bytes::from_static(STALE_VALUE),
            };
            *lock(&observed) =
                Some(operate_as(&env, &socket, &stale, STALE_WRITER, put, Some(VICTIM)).await);
        });
    let deadline = cluster.sim.now() + OPERATION_BUDGET + TICK;
    while lock(&finished).is_none() && cluster.sim.now() < deadline {
        cluster.sim.run_for(TICK);
    }
    assert_eq!(lock(&finished).take(), Some(Ok(())));

    // The reader obtains a fresh route after the other client has received its reply.
    // These real meta lookups also place the operations in distinct clock instants.
    let left = lookup(cluster, LEFT_KEY);
    let right = lookup(cluster, RIGHT_KEY);
    assert_eq!(left.range.get(), PARENT);
    assert_ne!(right.range.get(), PARENT);
    let client = cluster.sim.add_node();
    let env = cluster.sim.env(client);
    let state: SharedClient = Arc::default();
    lock(&state).cache.learn(&left);
    lock(&state).cache.learn(&right);
    let left_leader = crate::raft::leader_of_range(&cluster.sim, PARENT);
    let right_leader = crate::raft::leader_of_range(&cluster.sim, right.range.get());
    let result = Arc::new(Mutex::new(None));
    let finished = result.clone();
    env.clone().spawn("post-split client", async move {
        let key = Bytes::from_static(RIGHT_KEY.as_bytes());
        let sock = env.net().bind(client_addr(1)).await.unwrap();
        if let Err(why) = operate(
            &env,
            &sock,
            &state,
            ClientOp::Get { key },
            Some(right_leader),
        )
        .await
        {
            *lock(&finished) = Some(Err(why));
            return;
        }
        for (k, v, leader) in [
            (LEFT_KEY, b"left".as_slice(), left_leader),
            (RIGHT_KEY, b"right".as_slice(), right_leader),
        ] {
            let key = Bytes::copy_from_slice(k.as_bytes());
            for op in [
                ClientOp::Put {
                    key: key.clone(),
                    value: Bytes::copy_from_slice(v),
                },
                ClientOp::Get { key: key.clone() },
            ] {
                if let Err(why) = operate(&env, &sock, &state, op, Some(leader)).await {
                    *lock(&finished) = Some(Err(why));
                    return;
                }
            }
        }
        *lock(&finished) = Some(Ok(()));
    });
    cluster.sim.run_for(OPERATION_BUDGET * 6);
    assert_eq!(lock(&result).take(), Some(Ok(())));
    right.range.get()
}

/// Move P to 2–4, stop the writes, observe the split, crash node 4 and
/// resume a client on both halves after its restart.
///
/// # Panics
///
/// The directed cluster could not reach one of these events.
#[must_use]
pub fn crash_splitting(seed: u64, variants: RangeVariants) -> SplitCrash {
    let (mut cluster, parent) = prepare(seed, variants);
    let leader = crate::raft::leader_of_range(&cluster.sim, PARENT);
    final_write(&mut cluster, &parent, leader);
    let (seq, _) = cluster.send_at(
        PARENT,
        parent.generation,
        Command::Split {
            key: Bytes::from_static(SPLIT_KEY.as_bytes()),
            right: 0,
        },
        server_addr(leader),
    );
    crash_at_sync(&mut cluster, seq, Fault::splitting(seed));
    cluster.sim.run_for(Duration::from_secs(1));
    let right = resume_client(&mut cluster, &parent);
    SplitCrash {
        records: cluster.sim.trace(),
        seq,
        right,
    }
}
