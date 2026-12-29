//! `sim/move.rs` (SHARD.md §10): directed moves of a replica of range X, its log
//! compacted, from node 3 to node 4. Nodes 1 to 3 are the bootstrap nodes and node 4 a
//! node that joins and holds nothing. X is the first user range.
//!
//! **Shape (a), the hold** ([`crash_stayer`]). The operator asks for the move. The moment
//! node 3 leaves the configuration in force on X's leader, the other node that stays
//! crashes, and every link to node 4 is limited to frames of [`FRAME_LIMIT`] bytes, which
//! an append of a small write passes and a chunk of X's snapshot does not. A client then
//! writes to X. The hold lasts [`HOLD`]; after it the links heal and the crashed node
//! restarts. The correct system commits the write in the hold, through X's leader and node
//! 4, which holds X's log since before the joint entry (D-029).
//!
//! **What is asserted per seed of (a)**: the shape was built — the crash within a
//! millisecond of that configuration, the three limits on before it, the crashed node down
//! for the whole hold, the client's write invoked inside it — and the client listened for
//! as long as the hold lasted, so that a write it reports unanswered was unanswered
//! ([`HeldMove::hold_write`]). The verdict is [`HeldMove::check`]: every check of the range
//! layer, check 15 among them, with check 16's clause for a run's end, and then every Raft
//! check for a group whose voters change. Node 3 stays connected, so it collects the replica
//! it lost before the run ends ([`HeldMove::outgoing_collected`]).
//!
//! **The receiver's restart** ([`restart_receiver`]). The move ends, and node 4 crashes and
//! starts again. Its start states X, whose replica it has from the move alone and not from its
//! configuration: check 23's fourth clause asks for it, and no other check does (D-211, D-216).
//!
//! **Shape (b)**, X's leader cut off with the last configuration uncommitted, is in [`superseded`],
//! and **shape (c)**, a crash at the collection of node 3's replica, in [`collecting`].
//!
//! **The replayed split**, a move of X just after X has split, whose incoming learner applies the
//! split from X's log, is in [`replaying`].
//!
//! **The move that comes to nothing**, whose leader crashes while it feeds node 4, and which the
//! operator begins again, is in [`retried`].
//!
//! **The move whose new server falls silent**, whose change the leader itself gives up, is in
//! [`silent`].
// D-168
// D-216: the receiver's restart.
// D-167: shape (c).
// D-228: the replayed split.
// D-229: shape (b).
// D-234: the move that is begun again, and how long a dropped replica stays.
// D-245: the move whose new server falls silent.

pub mod collecting;
pub mod replaying;
pub mod retried;
pub mod silent;
pub mod superseded;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{
    ClientOp, ClientResult, Clock, CollectionRefusal, DropReason, Either, Environment, Instant,
    Network, NodeId, RangeRemovedCause, RebalancePhase, Socket, TraceEvent, race,
};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::invariants::{Checker, IncomingJudged, no_vote_after_a_loss, settled_once};
use ananke_raft::message::Message;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use crate::raft::{admin_addr, leader_of_range, messages_of, server_addr, to_command, to_result};
use crate::ranges::fixture::{Cluster, MoveResult, add, config, start, start_move};
use crate::ranges::{FIRST_RANGE, META_RANGE, NODES, ROOT_RANGE};
use crate::traced;

#[cfg(test)]
mod asked;
#[cfg(test)]
mod rebuilt;

/// The replica X loses.
const OUTGOING: u64 = 3;
/// The node that takes its place.
const INCOMING: u64 = 4;
/// The hold's client.
const HOLD_CLIENT: u64 = 79;
/// The longest frame that reaches node 4 during the hold.
pub const FRAME_LIMIT: usize = 1024;
/// How long the hold lasts: over four times the slowest write of the correct system over a
/// thousand seeds, 48.64 ms under a hold of one second, measured before this was asserted
/// (Q39, D-168).
pub const HOLD: Duration = Duration::from_millis(200);
/// How far apart the driver looks for the configuration without node 3, and so how late
/// the crash can be.
const LOOK: Duration = Duration::from_millis(1);

/// One run of shape (a).
pub struct HeldMove {
    /// The seed.
    pub seed: u64,
    /// X's leader, which stays.
    pub leader: u64,
    /// The other node that stays, which the driver crashed.
    pub stayer: u64,
    /// The place among the records of the first configuration in force on the leader
    /// without node 3.
    departure: usize,
    /// When the hold's client had its answer, or stopped listening for one.
    listened: Option<Instant>,
    /// The records, from the first start to a while after the hold.
    pub records: Vec<TraceRecord>,
}

/// The hold's two ends among the records: the stayer's crash and the first link healed.
struct Hold {
    crash: usize,
    end: usize,
}

/// A node's id as its servers have it.
fn id(node: NodeId) -> u64 {
    u64::from(node.get())
}

impl HeldMove {
    /// Every check of the run: the range layer's with check 15, to the run's end
    /// ([`invariants::all_for_moves`]), and then the Raft checks for a group whose voters
    /// change, check 13 among them ([`Self::raft_checks`]), that no store was told twice that
    /// its loss is settled, and that no server voted after it lost its store.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        self.checked().map(|_| ())
    }

    /// [`Self::check`], and how often check 13 had an incoming voter to judge.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    // D-216
    pub fn checked(&self) -> Result<IncomingJudged, String> {
        checked(self.seed, &self.records)
    }

    /// [`raft_checker`]'s checks, folded over the whole run.
    #[must_use]
    pub fn raft_checks(&self) -> Checker {
        raft_checks(&self.records)
    }

    /// The hold check of SHARD.md §8: how long after the stayer's crash the client's write
    /// to X was answered, or `None` if the hold ended first.
    ///
    /// # Errors
    ///
    /// The shape was not built, the client was answered anything but `Done`, or it stopped
    /// listening before the hold ended, so that its silence says nothing about X.
    pub fn hold_write(&self) -> Result<Option<Duration>, String> {
        let hold = self.hold()?;
        let (from, until) = (self.records[hold.crash].at, self.records[hold.end].at);
        let held = &self.records[hold.crash..hold.end];
        let invoked = held.iter().any(|record| {
            matches!(&record.event, TraceEvent::ClientInvoke { client: HOLD_CLIENT, op, .. }
                if op.is_write() && op.key().as_ref() == b"k0")
        });
        if !invoked {
            return Err(self.lost("the client did not write during the hold"));
        }
        let answer = held.iter().find_map(|record| match &record.event {
            TraceEvent::ClientReturn {
                client: HOLD_CLIENT,
                result,
                ..
            } => Some((record.at, result.clone())),
            _ => None,
        });
        match answer {
            Some((at, ClientResult::Done)) => Ok(Some(at.duration_since(from))),
            Some((_, other)) => Err(self.lost(&format!("the hold's write was answered {other:?}"))),
            None if self.listened.is_some_and(|at| at >= until) => Ok(None),
            None => Err(self.lost(&format!(
                "the hold's client stopped listening at {:?}, before the hold ended at {until:?}",
                self.listened
            ))),
        }
    }

    /// The traffic of X toward node 4 from the departure to the hold's end: the frames of
    /// its snapshot dropped as oversized, and the appends delivered.
    ///
    /// # Errors
    ///
    /// The shape was not built.
    pub fn incoming_traffic(&self) -> Result<(usize, usize), String> {
        let hold = self.hold()?;
        let (mut chunks, mut appends) = (BTreeSet::new(), BTreeSet::new());
        let (mut dropped, mut delivered) = (0, 0);
        for record in &self.records[self.departure..hold.end] {
            match &record.event {
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if *to == server_addr(INCOMING) => {
                    for (range, message) in messages_of(payload) {
                        match message {
                            Message::InstallSnapshot { .. } if range == FIRST_RANGE => {
                                chunks.insert(*id);
                            }
                            Message::AppendEntries { .. } if range == FIRST_RANGE => {
                                appends.insert(*id);
                            }
                            _ => {}
                        }
                    }
                }
                TraceEvent::MessageDropped {
                    id,
                    reason: DropReason::Oversized,
                    ..
                } => dropped += usize::from(chunks.remove(id)),
                TraceEvent::MessageDelivered { id, .. } => {
                    delivered += usize::from(appends.remove(id));
                }
                _ => {}
            }
        }
        Ok((dropped, delivered))
    }

    /// That X's leader committed `index` on the word of a node that holds nothing: when it
    /// did, node 4 had told it, in that term, that it matched through `index`, and node 4 had
    /// traced neither a creation of X nor an append to it.
    ///
    /// # Errors
    ///
    /// What was not so.
    // D-170
    pub fn commits_on_node_4s_word(&self, index: u64) -> Result<(), String> {
        let lost = |what: &str| Err(self.lost(&format!("at X's commit of {index}, {what}")));
        let (mut sent, mut told) = (BTreeMap::new(), None);
        for record in &self.records {
            match &record.event {
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE, ..
                } if record.node.map(id) == Some(INCOMING) => {
                    return lost("node 4 had created X");
                }
                TraceEvent::RaftAppend {
                    server: INCOMING,
                    range: FIRST_RANGE,
                    ..
                } => return lost("node 4 had appended to X"),
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                    ..
                } if *from == server_addr(INCOMING) && *to == server_addr(self.leader) => {
                    for (range, message) in messages_of(payload) {
                        if let Message::AppendEntriesResponse {
                            term,
                            success: true,
                            match_index,
                            ..
                        } = message
                            && range == FIRST_RANGE
                            && match_index >= index
                        {
                            sent.insert(*id, term);
                        }
                    }
                }
                TraceEvent::MessageDelivered { id, .. } => told = sent.remove(id).or(told),
                TraceEvent::RaftCommit {
                    server,
                    range: FIRST_RANGE,
                    index: committed,
                    term,
                } if *server == self.leader && *committed >= index => {
                    if told == Some(*term) {
                        return Ok(());
                    }
                    return lost("node 4 had told the leader of no such match");
                }
                _ => {}
            }
        }
        lost("the leader made none")
    }

    /// How long after it left the configuration in force on X's leader node 3 collected its
    /// replica of X (SHARD.md §7, Q27). Node 3 stays connected and hears no leader of X any
    /// more, so its collector asks, and X's leader, which names it in nothing, answers. That
    /// the removal follows that answer is check 14's, which [`Self::check`] asks.
    ///
    /// # Errors
    ///
    /// Node 3 did not collect X once after it left, or a node collected something else.
    // D-166
    pub fn outgoing_collected(&self) -> Result<Duration, String> {
        let left = self.records[self.departure].at;
        let removed: Vec<(Option<u64>, u64, Instant)> = self
            .records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RangeRemoved { range, .. } => {
                    Some((record.node.map(id), range, record.at))
                }
                _ => None,
            })
            .collect();
        match removed[..] {
            [(Some(OUTGOING), FIRST_RANGE, at)] if at > left => Ok(at.duration_since(left)),
            _ => Err(self.lost(&format!(
                "node 3 left X at {left:?} and was to collect it once, and the removals are \
                 {removed:?}"
            ))),
        }
    }

    /// Where the hold lies, once its shape is read off the trace.
    fn hold(&self) -> Result<Hold, String> {
        let departure = &self.records[self.departure];
        let stays = |old: &[u64]| {
            !old.contains(&OUTGOING) && old.contains(&self.leader) && old.contains(&self.stayer)
        };
        if !matches!(&departure.event, TraceEvent::RaftConfig {
                server, range: FIRST_RANGE, old, joint: false, ..
            } if *server == self.leader && stays(old))
        {
            return Err(self.lost("node 3 did not leave the leader's configuration in force"));
        }
        let first = |from: usize, what: &str, is: &dyn Fn(&TraceEvent) -> bool| {
            self.records[from..]
                .iter()
                .position(|record| is(&record.event))
                .map(|at| from + at)
                .ok_or_else(|| self.lost(what))
        };
        let crash = first(
            self.departure,
            "no crash of the stayer",
            &|event| matches!(event, TraceEvent::NodeCrashed { node } if id(*node) == self.stayer),
        )?;
        let end = first(
            crash,
            "the links to node 4 did not heal",
            &|event| matches!(event, TraceEvent::LinkUnlimited { to, .. } if id(*to) == INCOMING),
        )?;
        let restart = first(
            crash,
            "no restart of the stayer",
            &|event| matches!(event, TraceEvent::NodeRestarted { node } if id(*node) == self.stayer),
        )?;
        let limited: BTreeSet<u64> = self.records[self.departure..crash]
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::LinkLimited {
                    from,
                    to,
                    max_len: FRAME_LIMIT,
                } if id(to) == INCOMING => Some(id(from)),
                _ => None,
            })
            .collect();
        if limited != (1..=NODES).collect() {
            return Err(self.lost(&format!("only {limited:?} were limited toward node 4")));
        }
        let (left, crashed) = (departure.at, self.records[crash].at);
        if crashed.duration_since(left) > LOOK
            || restart < end
            || self.records[end].at.duration_since(crashed) != HOLD
        {
            return Err(self.lost("the stayer was not down from the departure to the hold's end"));
        }
        Ok(Hold { crash, end })
    }

    fn lost(&self, what: &str) -> String {
        format!("seed {}: {what}", self.seed)
    }
}

/// Every check over `records`, one seed's whole run of a move ([`HeldMove::check`]), and how
/// often check 13 had an incoming voter to judge.
pub(crate) fn checked(seed: u64, records: &[TraceRecord]) -> Result<IncomingJudged, String> {
    invariants::all_for_moves(records)
        .and_then(|()| {
            let raft = raft_checks(records);
            raft.verdict().map(|()| raft.incoming_judged())
        })
        .and_then(|judged| settled_once(traced(records)).map(|()| judged))
        .and_then(|judged| no_vote_after_a_loss(traced(records)).map(|()| judged))
        .map_err(|violation| format!("seed {seed}: {violation}"))
}

/// A replica that a node deleted after the range had left the node out.
// D-234
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Departed {
    /// How long after the configuration without the node had committed on the range's leader.
    pub after: Duration,
    /// Whether the answer that it rested on was of a later generation than the replica's own
    /// descriptor. If not, it was that very descriptor, since the replica had applied its removal.
    pub later: bool,
    /// Why leaders refused the node's questions about the range in the meantime.
    pub refused: Vec<CollectionRefusal>,
}

/// How long after the end of the change that left it out each node deleted its replica (Q39). A
/// deletion with no such change before it in the records is not among them.
// D-234
#[must_use]
pub fn departed(records: &[TraceRecord]) -> Vec<Departed> {
    type Replica = (u64, u64); // (range, node)
    let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
    let mut plain: BTreeMap<Replica, (u64, BTreeSet<u64>)> = BTreeMap::new();
    let mut voters: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
    let mut left: BTreeMap<Replica, (Instant, Vec<CollectionRefusal>)> = BTreeMap::new();
    let mut departed = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::RangeCreated {
                range, voters: of, ..
            } => {
                let named = || of.iter().copied().collect();
                voters.entry(*range).or_insert_with(named);
            }
            TraceEvent::RaftLeader { range, server, .. } => {
                leaders.insert(*range, *server);
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                joint,
                ..
            } => {
                if *joint {
                    plain.remove(&(*range, *server));
                } else {
                    let named = old.iter().copied().collect();
                    plain.insert((*range, *server), (*index, named));
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } if leaders.get(range) == Some(server) => {
                let Some((_, now)) = (plain.get(&(*range, *server))).filter(|(at, _)| at <= index)
                else {
                    continue;
                };
                let before = voters.insert(*range, now.clone()).unwrap_or_default();
                for node in before.difference(now) {
                    left.insert((*range, *node), (record.at, Vec::new()));
                }
                left.retain(|(of, node), _| of != range || !now.contains(node));
            }
            TraceEvent::RangeCollectionRefused {
                range,
                asker,
                cause,
                ..
            } => {
                if let Some((_, refused)) = left.get_mut(&(*range, *asker)) {
                    refused.push(*cause);
                }
            }
            TraceEvent::RangeRemoved {
                range,
                generation,
                cause: RangeRemovedCause::Collected,
                kept: Some(kept),
                ..
            } => {
                let node = record.node.map_or(0, id);
                if let Some((at, refused)) = left.remove(&(*range, node)) {
                    departed.push(Departed {
                        after: record.at.duration_since(at),
                        later: kept.excluded_at > *generation,
                        refused,
                    });
                }
            }
            _ => {}
        }
    }
    departed
}

/// The median, the 95th of a hundred and the longest of `times`, which are in order, as text.
// D-234
#[must_use]
pub fn percentiles(times: &[Duration]) -> String {
    let Some(last) = times.len().checked_sub(1) else {
        return "none".to_owned();
    };
    format!(
        "{:?} at the median, {:?} at the 95th of 100, {:?} at most, of {}",
        times[last / 2],
        times[last * 95 / 100],
        times[last],
        last + 1
    )
}

/// What `departed` comes to, as two lines for `run`: how long the replicas stayed, and why leaders
/// refused the questions about them before they went (Q39; Q27's ten maximum election timeouts are
/// 2 s).
// D-234
#[must_use]
pub fn departures<'a>(run: &str, departed: impl Iterator<Item = &'a Departed>) -> String {
    let (later, own): (Vec<&Departed>, Vec<&Departed>) = departed.partition(|one| one.later);
    let line = |what: &str, of: &[&Departed]| {
        let mut times: Vec<Duration> = of.iter().map(|one| one.after).collect();
        times.sort_unstable();
        let mut refused: BTreeMap<String, usize> = BTreeMap::new();
        for cause in of.iter().flat_map(|one| &one.refused) {
            *refused.entry(format!("{cause:?}")).or_default() += 1;
        }
        format!(
            "{run}: from the commit of the configuration without a node to its deletion of the \
             replica, on an answer of {what} generation: {}; refused before it: {refused:?}",
            percentiles(&times)
        )
    };
    format!("{}\n{}", line("a later", &later), line("its own", &own))
}

/// [`raft_checker`]'s checks, folded over `records`.
pub(crate) fn raft_checks(records: &[TraceRecord]) -> Checker {
    crate::answers::judged(raft_checker(), records)
}

/// The Raft checks of a group whose voters change, check 13 among them, with nothing folded
/// yet.
#[must_use]
pub fn raft_checker() -> Checker {
    let nodes = usize::try_from(NODES).expect("small");
    Checker::for_membership(nodes, RaftConfig::default().election_ticks.0)
}

/// Nodes 1 to 4 with `variants`, node 4 registered, and nothing led from node 3, so that
/// the move is of a follower and the other two stay.
fn ready_cluster(seed: u64, variants: RangeVariants) -> Cluster {
    ready_cluster_in_chunks(seed, variants, RaftConfig::default().snapshot_chunk)
}

/// [`ready_cluster`], with a snapshot sent in chunks of at most `chunk` bytes.
// D-234
fn ready_cluster_in_chunks(seed: u64, variants: RangeVariants, chunk: usize) -> Cluster {
    ready_cluster_to(INCOMING, seed, variants, Variants::correct(), chunk)
}

/// The same with nodes 1 to `last`, those that are no bootstrap nodes registered, and with `core`
/// in every core.
// D-245
fn ready_cluster_to(
    last: u64,
    seed: u64,
    variants: RangeVariants,
    core: Variants,
    chunk: usize,
) -> Cluster {
    let mut simulation = SimConfig::new(seed);
    simulation.lean = crate::lean::chosen();
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let mut cluster = Cluster::with_sim(
        simulation,
        (1..=last).map(|id| {
            let mut config = config(id);
            config.raft.variants = core;
            config.raft.snapshot_threshold = 4;
            config.raft.snapshot_chunk = chunk;
            config.range_variants = variants;
            config
        }),
        start,
    );
    for node in INCOMING..=last {
        let address = server_addr(node);
        assert_eq!(
            cluster.call(ROOT_RANGE, add(node, address)),
            Reply::Outcome(Outcome::Value(Some(Bytes::from(address.to_string())))),
            "seed {seed}: node {node} was not registered"
        );
    }
    for range in [ROOT_RANGE, META_RANGE, FIRST_RANGE] {
        if leader_of_range(&cluster.sim, range) == OUTGOING {
            assert_eq!(
                cluster.call(range, Command::Transfer { to: 1 }),
                Reply::Outcome(Outcome::Done),
                "seed {seed}: node 3 kept range {range}"
            );
            cluster.sim.run_for(Duration::from_secs(1));
            assert_ne!(
                leader_of_range(&cluster.sim, range),
                OUTGOING,
                "seed {seed}: node 3 still leads range {range}"
            );
        }
    }
    cluster
}

/// Writes X past its cores' snapshot threshold, so that node 4 can only start from a
/// snapshot, and one larger than [`FRAME_LIMIT`]. What meta says X is.
fn compact_first_range(cluster: &mut Cluster) -> RangeDescriptor {
    let seed = cluster.sim.seed();
    let large = Command::Put {
        key: Bytes::from_static(b"k1"),
        value: Bytes::from(vec![0x3e; 8 * FRAME_LIMIT]),
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, large),
        Reply::Outcome(Outcome::Done),
        "seed {seed}: X's large value"
    );
    let key = Bytes::from_static(b"k0");
    cluster.write_first_range(&key, 8);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    assert!(
        cluster.sim.trace().iter().any(|record| matches!(
            record.event,
            TraceEvent::RaftCompacted { server, range: FIRST_RANGE, through }
                if server == leader && through > 0
        )),
        "seed {seed}: X's leader {leader} did not compact its log"
    );
    described(cluster)
}

/// What meta says X is.
fn described(cluster: &mut Cluster) -> RangeDescriptor {
    let seed = cluster.sim.seed();
    let key = Bytes::from_static(b"k0");
    match cluster.call(META_RANGE, Command::Lookup { key }) {
        Reply::Outcome(Outcome::Value(Some(bytes))) => RangeDescriptor::decode(bytes)
            .unwrap_or_else(|why| panic!("seed {seed}: meta's record of X: {why}")),
        other => panic!("seed {seed}: meta holds no descriptor of X: {other:?}"),
    }
}

/// The hold's client: one write of `k0`, sent to X's leader. A `NotLeader` is a refusal at
/// the step, so the write goes on to the node it names, or else to the next. A silent node
/// may have proposed the write, so nothing is asked again after a silence (`sim/shard.rs`'s
/// one-shot client, D-131). The client listens until `until`, the hold's end, and hands
/// back when it stopped.
///
/// # Errors
///
/// A socket error, or an answer that is neither an outcome nor a `NotLeader`.
async fn hold_client<E: Environment>(
    env: E,
    mut target: u64,
    generation: u64,
    until: Instant,
) -> io::Result<Instant> {
    let op = ClientOp::Put {
        key: Bytes::from_static(b"k0"),
        value: Bytes::from_static(b"hold"),
    };
    let request = RangedRequest {
        range: RangeId(FIRST_RANGE),
        generation,
        request: Request {
            client: HOLD_CLIENT,
            seq: 0,
            command: to_command(&op),
        },
    }
    .encode();
    env.trace(TraceEvent::ClientInvoke {
        client: HOLD_CLIENT,
        seq: 0,
        op,
    });
    let socket = env.net().bind(admin_addr(HOLD_CLIENT)).await?;
    socket.send(server_addr(target), request.clone()).await?;
    loop {
        let answer = pin!(socket.recv());
        let timer = pin!(env.clock().sleep_until(until));
        let (_, bytes) = match race(&env, answer, timer).await {
            Either::Left(answer) => answer?,
            Either::Right(()) => return Ok(env.clock().now()),
        };
        match RangedResponse::decode(bytes)?.response.reply {
            Reply::Outcome(outcome) => {
                env.trace(TraceEvent::ClientReturn {
                    client: HOLD_CLIENT,
                    seq: 0,
                    result: to_result(outcome),
                });
                return Ok(env.clock().now());
            }
            Reply::NotLeader { leader } => {
                target = leader.map_or(target % NODES + 1, |leader| leader.0);
                socket.send(server_addr(target), request.clone()).await?;
            }
            refused => return Err(io::Error::other(format!("refused: {refused:?}"))),
        }
    }
}

/// Shape (a) on one seed: the move of X from node 3 to node 4 with the other stayer down
/// from the moment node 3 is out of the configuration in force on X's leader.
///
/// # Panics
///
/// A step of the shape's start or end did not happen on a live cluster. The message names
/// the seed.
#[must_use]
pub fn crash_stayer(seed: u64, variants: RangeVariants) -> HeldMove {
    let mut cluster = ready_cluster(seed, variants);
    let initial = compact_first_range(&mut cluster);
    let generation = initial.generation;
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    let stayer = match leader {
        1 => 2,
        2 => 1,
        other => panic!("seed {seed}: X is led from node {other}"),
    };

    let mut seen = cluster.sim.trace_len();
    let attempt = start_move(&mut cluster, initial, OUTGOING, INCOMING);
    let give_up = cluster.sim.now() + Duration::from_secs(3);
    let departure = loop {
        assert!(
            cluster.sim.now() < give_up,
            "seed {seed}: node 3 stayed in the configuration in force"
        );
        cluster.sim.run_for(LOOK);
        let fresh = cluster.sim.trace_from(seen);
        let left = fresh.iter().position(|record| {
            matches!(&record.event, TraceEvent::RaftConfig {
                    server, range: FIRST_RANGE, old, joint: false, ..
                } if *server == leader && !old.contains(&OUTGOING))
        });
        if let Some(at) = left {
            break seen + at;
        }
        seen += fresh.len();
    };

    let ((victim, victim_config), (incoming, _)) = (cluster.node(stayer), cluster.node(INCOMING));
    for server in 1..=NODES {
        let (sender, _) = cluster.node(server);
        cluster.sim.limit_frames(sender, incoming, FRAME_LIMIT);
    }
    cluster.sim.crash(victim);
    // The simulation's own clock, so that the client's end of the hold is the driver's.
    let client = cluster.sim.add_node_with_clock(0, 0);
    let env = cluster.sim.env(client);
    let until = cluster.sim.now() + HOLD;
    let listened = Arc::new(Mutex::new(None));
    let stopped = listened.clone();
    env.clone().spawn("hold client", async move {
        let at = hold_client(env, leader, generation, until)
            .await
            .unwrap_or_else(|why| panic!("seed {seed}: the hold's write: {why}"));
        *stopped.lock().unwrap() = Some(at);
    });
    cluster.sim.run_for(HOLD);

    cluster.sim.heal();
    cluster.sim.restart(victim);
    start(&cluster.sim, victim, victim_config);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end after the hold"
    );
    let listened = *listened.lock().unwrap();
    HeldMove {
        seed,
        leader,
        stayer,
        departure,
        listened,
        records: cluster.sim.trace(),
    }
}

/// One run in which node 4 restarts after a move put X on it.
// D-216
pub struct ReceiverRestart {
    /// The seed.
    pub seed: u64,
    /// The place among the records of node 4's crash.
    crash: usize,
    /// The records, from the first start to a while after the restart.
    pub records: Vec<TraceRecord>,
}

impl ReceiverRestart {
    /// Every check of the run, as [`HeldMove::check`] asks them.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        self.checked().map(|_| ())
    }

    /// [`Self::check`], and how often check 13 had an incoming voter to judge.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    // D-216
    pub fn checked(&self) -> Result<IncomingJudged, String> {
        checked(self.seed, &self.records)
    }

    /// The ranges that node 4's start after the crash stated replicas of.
    ///
    /// # Errors
    ///
    /// No start of node 4 closed after the crash.
    pub fn stated(&self) -> Result<&[u64], String> {
        self.records[self.crash..]
            .iter()
            .find_map(|record| match &record.event {
                TraceEvent::RangesRestated { ranges, .. }
                    if record.node.map(id) == Some(INCOMING) =>
                {
                    Some(ranges.as_slice())
                }
                _ => None,
            })
            .ok_or_else(|| format!("seed {}: node 4 did not start again", self.seed))
    }
}

/// The receiver's restart on one seed: X moves from node 3 to node 4, node 4 crashes a while
/// after the move has ended, and it starts again.
///
/// # Panics
///
/// The move did not end on a live cluster. The message names the seed.
// D-216
#[must_use]
pub fn restart_receiver(seed: u64, variants: RangeVariants) -> ReceiverRestart {
    let mut cluster = ready_cluster(seed, variants);
    let initial = compact_first_range(&mut cluster);
    let attempt = start_move(&mut cluster, initial, OUTGOING, INCOMING);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end"
    );
    let receiver = cluster.nodes.iter().find(|(node, _)| id(*node) == INCOMING);
    let (node, config) = receiver.expect("one of the four").clone();
    let crash = cluster.sim.trace_len();
    cluster.sim.crash(node);
    cluster.sim.run_for(Duration::from_millis(100));
    cluster.sim.restart(node);
    start(&cluster.sim, node, config);
    cluster.sim.run_for(Duration::from_secs(1));
    ReceiverRestart {
        seed,
        crash,
        records: cluster.sim.trace(),
    }
}

#[cfg(test)]
mod tests {
    //! What a run of shape (a) must not lose: either half of [`HeldMove::check`], the
    //! clause for a run's end, a client that listens for as long as the hold lasts, and
    //! where a commit that counts node 4 came from.

    use ananke_shard::range_variant::RangeVariant;

    use super::*;
    use crate::raft::run_end::{STILL_WAITS, left_waiting, two_voters_in_force};

    /// Seed 0's correct move passes, and fails with one more thing wrong in its records: a
    /// configuration of two voters in force on X's leader, a second leader of a term, or a
    /// descriptor that still waits at the run's end. Each is one that only its part sees.
    #[test]
    fn a_moves_check_asks_both_layers_to_the_runs_end() {
        let mut run = crash_stayer(0, RangeVariants::correct());
        assert_eq!(run.check(), Ok(()));
        let records = run.records.clone();
        run.records = two_voters_in_force(&records);
        let why = run.check().expect_err("two voters are too few");
        assert!(why.starts_with("seed 0: replication factor: "), "{why}");

        let led = records.iter().rev().find(|record| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        let mut second = led.expect("X has a leader").clone();
        let TraceEvent::RaftLeader { server, .. } = &mut second.event else {
            unreachable!("found by its event");
        };
        *server = if *server == INCOMING { 1 } else { INCOMING };
        run.records.clone_from(&records);
        run.records.push(second);
        let why = run.check().expect_err("one term has two leaders");
        assert!(why.starts_with("seed 0: election safety: "), "{why}");

        run.records = left_waiting(&records);
        let why = run.check().expect_err("a descriptor still waits");
        assert!(
            why.starts_with("seed 0: ") && why.contains(STILL_WAITS),
            "{why}"
        );
    }

    /// Removal first leaves the hold's write unanswered. The run says so of a client that
    /// listened to the hold's end, and fails if the client stopped before it.
    #[test]
    fn a_client_that_stops_before_the_holds_end_proves_no_silence() {
        let variants = RangeVariants::of(&[RangeVariant::RemoveBeforeCaughtUp]);
        let mut run = crash_stayer(0, variants);
        assert_eq!(run.hold_write(), Ok(None));
        let end = run.listened.expect("the client listened").as_nanos();
        for early in [None, Some(Instant::from_nanos(end - 1))] {
            run.listened = early;
            let why = run.hold_write().expect_err("the client stopped early");
            assert!(
                why.starts_with("seed 0: the hold's client stopped listening"),
                "{why}"
            );
        }
    }

    /// Under `PlaceholderAcknowledges` X's leader commits the hold's write, its last commit,
    /// on node 4's word. The run does not say so of records in which node 4 told the leader
    /// nothing, or had created X or appended to it first.
    // D-170
    #[test]
    fn a_commit_is_on_node_4s_word_only_if_node_4_gave_it_and_held_nothing() {
        let variants = RangeVariants::of(&[RangeVariant::PlaceholderAcknowledges]);
        let mut run = crash_stayer(0, variants);
        let records = run.records.clone();
        let committed = records.iter().rev().find_map(|record| match record.event {
            TraceEvent::RaftCommit {
                server,
                range: FIRST_RANGE,
                index,
                ..
            } if server == run.leader => Some(index),
            _ => None,
        });
        let index = committed.expect("the hold's write committed");
        assert_eq!(run.commits_on_node_4s_word(index), Ok(()));

        let first = |is: fn(&TraceEvent) -> bool| {
            let found = records.iter().find(|record| is(&record.event));
            found.expect("X has replicas").clone()
        };
        let mut created = first(|event| {
            matches!(
                event,
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        created.node = Some(NodeId::new(4));
        let mut appended = first(|event| {
            matches!(
                event,
                TraceEvent::RaftAppend {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        let TraceEvent::RaftAppend { server, .. } = &mut appended.event else {
            unreachable!("found by its event");
        };
        *server = INCOMING;
        let with = |record: TraceRecord| [vec![record], records.clone()].concat();
        let mut silent = records.clone();
        silent.retain(|record| {
            !matches!(record.event, TraceEvent::MessageSent { from, .. }
                if from == server_addr(INCOMING))
        });
        for (records, what) in [
            (with(created), "node 4 had created X"),
            (with(appended), "node 4 had appended to X"),
            (silent, "node 4 had told the leader of no such match"),
        ] {
            run.records = records;
            let why = run.commits_on_node_4s_word(index).expect_err(what);
            assert!(why.ends_with(what), "{why}");
        }
    }
}
