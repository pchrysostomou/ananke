//! Large values written to one range at the same moment, and followers that lack them (RAFT.md §1).
//!
//! Three servers as in [`mod@crate::reseed`]. Their frames are 64 times shorter than the product's, 256 KiB
//! ([`FRAME`]), and what counts in bytes is as much smaller: an append has 16 KiB, for 1 MiB, and a value 5 KiB, for
//! 320 KiB. The number of entries in an append is the product's, 64, so 64 of these values are more than a frame.
//!
//! [`Lack::One`]: server [`AWAY`] is away while the values are written, eight at a time, and comes back.
//! [`Lack::Both`]: all clients write at the moment in which the leader is cut off from both followers, for
//! [`CUT`]. It stays the leader, and nothing commits until a follower has what came meanwhile.
//!
//! [`Large`] says which writes had no answer within [`BACK`], which server lacked what was committed, and for whom a
//! message was made that fits no frame.
// D-329: an append is cut by its bytes too.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Clock, Either, Environment, Network, NodeId, Socket, TraceEvent, race};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{FRAME_ROOM, Variants};
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::identity::Named;
use ananke_shard::range::RangeId;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use bytes::Bytes;

pub use crate::copies::BACK;
use crate::raft::{client_addr, server_addr};
use crate::ranges::FIRST_RANGE;
use crate::reseed::{SERVERS, config, server_config};

/// The server that is away in [`Lack::One`].
pub const AWAY: u64 = 3;
/// The longest frame of a run's servers, in bytes.
pub const FRAME: usize = 256 << 10;
/// How many bytes an append of a run counts for at most.
pub const APPEND: u64 = 16 << 10;
/// The length of a value.
pub const VALUE: usize = 5 << 10;
/// How many clients write one value each, where one server is away and where nobody is.
pub const WRITES: (u64, u64) = (80, 200);

/// How long the leader and both followers do not hear each other. That is shorter than an election timeout, which is
/// one to two seconds as in the program.
pub const CUT: Duration = Duration::from_millis(600);
/// How long the three servers run before anything happens, and how long the other two have for an election.
const BEFORE: Duration = Duration::from_secs(5);
/// After how long a command without an outcome is sent again. It gets a new number then: a copy under the old one hears
/// nothing more once its entry has applied. Where more than eight wait it is five times as long, so that the log does
/// not fill with copies.
const AGAIN: Duration = Duration::from_millis(200);
const SLICE: Duration = Duration::from_millis(50);

/// Who lacks the values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lack {
    /// One follower, which was away.
    One,
    /// Both followers, since all values come at once.
    Both,
}

/// What a run came to.
#[derive(Debug)]
pub struct Large {
    /// Which run it is.
    pub seed: u64,
    /// Who lacked the values.
    pub lack: Lack,
    /// How many writes had no answer within [`BACK`].
    pub unanswered: usize,
    /// The servers that lacked something of what was committed, [`BACK`] after they could have it.
    pub lacking: BTreeSet<u64>,
    /// The servers for which a message was made that fits no frame.
    pub never_sent: BTreeSet<u64>,
    /// How long the writes took, and how long the servers needed after that until they had it all.
    pub took: (Duration, Duration),
    /// The first violation of an invariant of the group.
    pub broken: Option<String>,
}

impl Large {
    /// Whether every write was answered and every server has them all.
    ///
    /// # Errors
    ///
    /// What is not so.
    pub fn check(&self) -> Result<(), String> {
        if self.unanswered > 0 {
            return Err(format!("{} writes have no answer", self.unanswered));
        }
        if let Some(server) = self.lacking.first() {
            return Err(format!("server {server} lacks what was committed"));
        }
        self.broken.clone().map_or(Ok(()), Err)
    }
}

fn server(id: u64, variants: Variants) -> ServerConfig {
    let mut server = server_config(id, variants, NodeVariants::correct());
    server.raft.max_command = FRAME - FRAME_ROOM;
    server.raft.max_append_bytes = APPEND;
    server.raft.tick_nanos = 100_000_000;
    // No log is cut in a run, so a server that lacks entries gets them from the log or not at all.
    server.raft.snapshot_threshold = 4_096;
    server.engine.memtable_bytes = crate::copies::MEMTABLE;
    server.engine.segment_bytes = crate::copies::MEMTABLE;
    server
}

/// The answers of a run's clients, by client.
type Answers = Arc<Mutex<BTreeMap<u64, Outcome>>>;

/// Sends the commands of `waves` to the range, one wave after the other. All of a wave are sent at once, each from a
/// client of its own, and sent again until each has its outcome.
async fn clients<E: Environment>(
    env: E,
    waves: Vec<Vec<(u64, Command)>>,
    answers: Answers,
    leader: u64,
) {
    let Ok(sock) = env.net().bind(client_addr(1)).await else {
        return;
    };
    let sock = Named::plain(env.clone(), sock);
    let (mut target, mut seq) = (leader, 0);
    for wave in waves {
        let mut open: BTreeMap<u64, Command> = wave.into_iter().collect();
        while !open.is_empty() {
            seq += 1;
            for (&client, command) in &open {
                let request = RangedRequest {
                    generation: FIRST_GENERATION,
                    range: RangeId(FIRST_RANGE),
                    request: Request {
                        client,
                        seq,
                        command: command.clone(),
                    },
                };
                let _ = sock.send(server_addr(target), request.encode()).await;
            }
            let deadline = env.clock().now() + AGAIN * if open.len() > 8 { 5 } else { 1 };
            let mut elsewhere = None;
            while !open.is_empty() && elsewhere.is_none() {
                let recv = pin!(sock.recv());
                let timer = pin!(env.clock().sleep_until(deadline));
                let Either::Left(received) = race(&env, recv, timer).await else {
                    break;
                };
                let Ok((_, bytes)) = received else { return };
                let Ok(answer) = RangedResponse::decode(bytes) else {
                    continue;
                };
                let client = answer.response.client;
                match answer.response.reply {
                    Reply::Outcome(outcome) => {
                        open.remove(&client);
                        let mut answers = answers.lock().unwrap_or_else(PoisonError::into_inner);
                        answers.insert(client, outcome);
                    }
                    Reply::NotLeader { leader } => {
                        elsewhere = leader.map(|leader| leader.0).or(Some(1 + target % SERVERS));
                    }
                    _ => {}
                }
            }
            target = match elsewhere {
                Some(leader) => leader,
                None if open.is_empty() => target,
                None => 1 + target % SERVERS,
            };
        }
    }
}

/// Who led the range last, by `records`.
fn leader(records: &[TraceRecord]) -> u64 {
    let of = |record: &TraceRecord| match record.event {
        TraceEvent::RaftLeader {
            server,
            range: FIRST_RANGE,
            ..
        } => Some(server),
        _ => None,
    };
    records.iter().rev().find_map(of).unwrap_or(1)
}

/// Up to which index `server` has applied the range's log, by `records`.
fn applied(records: &[TraceRecord], server: u64) -> u64 {
    let of = |record: &TraceRecord| match record.event {
        TraceEvent::RaftApply {
            server: at,
            range: FIRST_RANGE,
            index,
            ..
        } if at == server => Some(index),
        _ => None,
    };
    records.iter().filter_map(of).max().unwrap_or(0)
}

/// Starts server `id` on its node.
fn spawn(sim: &Sim, node: NodeId, id: u64, variants: Variants) {
    let env = sim.env(node);
    let inner = env.clone();
    env.spawn("node", async move {
        let _ = ananke_shard::server::run(inner, server(id, variants)).await;
    });
}

/// The three servers, [`BEFORE`] after their start, and a node for the clients.
fn started(seed: u64, variants: Variants) -> (Sim, Vec<NodeId>, NodeId) {
    let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
    let nodes: Vec<NodeId> = (0..SERVERS).map(|_| sim.add_node()).collect();
    let client = sim.add_node();
    for (id, &node) in (1..).zip(&nodes) {
        spawn(&sim, node, id, variants);
    }
    sim.run_for(BEFORE);
    (sim, nodes, client)
}

/// What the range answers to `commands`, one after the other, and how far each server has applied its log then.
#[must_use]
pub fn asked(seed: u64, commands: Vec<Command>) -> (Vec<Outcome>, Vec<u64>) {
    let (mut sim, _, client) = started(seed, Variants::correct());
    let waves: Vec<_> = (1..).zip(commands).map(|asks| vec![asks]).collect();
    let (answers, asked) = (Answers::default(), waves.len());
    let env = sim.env(client);
    env.spawn("client", clients(env.clone(), waves, answers.clone(), 1));
    let all = || answers.lock().unwrap_or_else(PoisonError::into_inner).len() == asked;
    let mut waited = Duration::ZERO;
    while !all() && waited < BACK {
        sim.run_for(SLICE);
        waited += SLICE;
    }
    sim.run_for(Duration::from_secs(1));
    let records = sim.trace();
    let answers = answers.lock().unwrap_or_else(PoisonError::into_inner);
    (
        answers.values().cloned().collect(),
        (1..=SERVERS).map(|id| applied(&records, id)).collect(),
    )
}

/// One run.
#[must_use]
pub fn run(seed: u64, lack: Lack, variants: Variants) -> Large {
    let (mut sim, nodes, client) = started(seed, variants);
    let at = |id: u64| nodes[usize::try_from(id - 1).expect("small")];
    let put = |client: u64| {
        let key = Bytes::from(format!("k0-{client}"));
        let value = Bytes::from(vec![b'v'; VALUE]);
        (client, Command::Put { key, value })
    };
    let (writes, at_once) = match lack {
        Lack::One => (WRITES.0, 8),
        Lack::Both => (WRITES.1, WRITES.1),
    };
    let all: Vec<u64> = (1..=writes).collect();
    let waves = all.chunks(usize::try_from(at_once).expect("small"));
    let waves = waves
        .map(|wave| wave.iter().map(|&client| put(client)).collect())
        .collect();
    if lack == Lack::One {
        sim.crash(at(AWAY));
        sim.run_for(BEFORE);
    }
    let answers = Answers::default();
    let left = || {
        let answers = answers.lock().unwrap_or_else(PoisonError::into_inner);
        let done = answers
            .values()
            .filter(|outcome| **outcome == Outcome::Done);
        all.len() - done.count()
    };
    let began = sim.now();
    let env = sim.env(client);
    let leader = leader(&sim.trace());
    env.spawn(
        "client",
        clients(env.clone(), waves, answers.clone(), leader),
    );
    if lack == Lack::Both {
        let followers: Vec<NodeId> = (1..=SERVERS).filter(|&id| id != leader).map(at).collect();
        sim.partition(&[at(leader)], &followers);
        sim.run_for(CUT);
        sim.heal();
    }
    while left() > 0 && sim.now().duration_since(began) < BACK {
        sim.run_for(SLICE);
    }
    let written = sim.now();
    if lack == Lack::One {
        sim.restart(at(AWAY));
        spawn(&sim, at(AWAY), AWAY, variants);
    }
    let records = sim.trace();
    let committed = (1..=SERVERS).map(|id| applied(&records, id)).max();
    let committed = committed.unwrap_or(0);
    let mut lacking: BTreeSet<u64> = (1..=SERVERS).collect();
    while !lacking.is_empty() && sim.now().duration_since(written) < BACK {
        sim.run_for(SLICE);
        let since = sim.trace_from(records.len());
        lacking.retain(|&id| applied(&records, id).max(applied(&since, id)) < committed);
    }
    let records = sim.trace();
    let never_sent = records.iter().filter_map(|record| match record.event {
        TraceEvent::RaftMessageTooLarge { to, .. } => Some(to),
        _ => None,
    });
    Large {
        seed,
        lack,
        unanswered: left(),
        lacking,
        never_sent: never_sent.collect(),
        took: (
            written.duration_since(began),
            sim.now().duration_since(written),
        ),
        broken: ananke_raft::invariants::all(crate::traced(&records)).err(),
    }
}
