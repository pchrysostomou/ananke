//! Every node is asked every 100 ms which replicas it holds, and each answer is put beside what
//! the trace says of that node at that moment (SHARD.md §7, Q31).
//!
//! In one run X splits and moves from node 3 to node 4, range 0's leader hands over to a voter
//! that is behind, node 3 loses its engine and builds another, and nodes restart. The driver
//! draws each step out over several questions: it cuts links and heals them. So every flag of an
//! answer is seen on and off on every seed.
// D-NNN

mod trace;

use std::pin::pin;
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Network, RebalancePhase, Socket, race};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_shard::client::RangedRequest;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use self::trace::{Told, Words, answers};
use super::rebuilt::restart_without_its_store;
use super::{FRAME_LIMIT, INCOMING, OUTGOING, checked, compact_first_range, ready_cluster};
use crate::raft::{admin_addr, leader_of_range, server_addr};
use crate::ranges::fixture::{Cluster, MoveResult, add, start, start_move};
use crate::ranges::{FIRST_RANGE, META_RANGE, NODES, ROOT_RANGE};
use crate::{sweep, tally, verdict};

/// How many seeds the test runs. There are no faults but the driver's.
const SEEDS: u64 = 20;
/// How often each node is asked.
const EVERY: Duration = Duration::from_millis(100);
/// How long a step is drawn out: several questions fall in it.
const HELD: Duration = Duration::from_millis(400);
/// The client that asks. The operator's own requests count from 1.
const ASKER: u64 = 90;
/// Where X is cut.
const CUT: &[u8] = b"k4";

/// What an answer says of a node or of one of its replicas, in the order of [`Seen::flags`].
const FLAGS: [&str; 6] = [
    "leads",
    "quarantined",
    "under change",
    "handing over",
    "live",
    "on a rebuilt engine",
];

/// Asks every node for its summary every `every`, for as long as the run goes on. The range that
/// a question names decides nothing, so it is one that the node holds or one that it does not.
fn ask(cluster: &Cluster, every: Duration) {
    let env = cluster.operator();
    env.clone().spawn("asker", async move {
        let bound = env.net().bind(admin_addr(ASKER)).await;
        let socket = bound.expect("the asker's address is free");
        let mut seq = 0;
        loop {
            let next = env.clock().now() + every;
            for node in 1..=INCOMING {
                seq += 1;
                let question = RangedRequest {
                    range: RangeId(seq % 7),
                    generation: 0,
                    request: Request {
                        client: ASKER,
                        seq,
                        command: Command::NodeSummary,
                    },
                };
                let sent = socket.send(server_addr(node), question.encode()).await;
                sent.expect("the question leaves");
            }
            // The answers are read from the trace. They are taken off the socket here.
            loop {
                let answer = pin!(socket.recv());
                let timer = pin!(env.clock().sleep_until(next));
                if let Either::Right(()) = race(&env, answer, timer).await {
                    break;
                }
            }
        }
    });
}

/// What meta says of the range that holds `key`.
fn record_of(cluster: &mut Cluster, key: &'static [u8]) -> RangeDescriptor {
    let key = Bytes::from_static(key);
    match cluster.call(META_RANGE, Command::Lookup { key }) {
        Reply::Outcome(Outcome::Value(Some(bytes))) => {
            RangeDescriptor::decode(bytes).expect("meta's record of a range")
        }
        other => panic!("seed {}: meta answered {other:?}", cluster.sim.seed()),
    }
}

/// `server` crashes and starts again on what its disk holds.
fn restart(cluster: &mut Cluster, server: u64) {
    let (at, config) = cluster.node(server);
    cluster.sim.crash(at);
    cluster.sim.run_for(EVERY);
    cluster.sim.restart(at);
    start(&cluster.sim, at, config);
    cluster.sim.run_for(Duration::from_secs(1));
}

/// The run that the module's words tell.
fn busy(seed: u64, every: Duration) -> Cluster {
    let mut cluster = ready_cluster(seed, RangeVariants::correct());
    ask(&cluster, every);
    compact_first_range(&mut cluster);
    let split = Command::Split {
        key: Bytes::from_static(CUT),
        right: 0,
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, split),
        Reply::Outcome(Outcome::Done),
        "seed {seed}: X's split"
    );
    cluster.sim.run_for(Duration::from_millis(500));

    // X's snapshot does not pass to node 4 at first, and heartbeats do: X is under change, and
    // node 4 has a placeholder for it.
    let x = record_of(&mut cluster, b"k0");
    let incoming = cluster.node(INCOMING).0;
    for stays in 1..=NODES {
        let from = cluster.node(stays).0;
        cluster.sim.limit_frames(from, incoming, FRAME_LIMIT);
    }
    let attempt = start_move(&mut cluster, x, OUTGOING, INCOMING);
    cluster.sim.run_for(HELD);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end"
    );

    // Range 0's leader is asked to hand over to a voter that is cut off and lacks an entry. It
    // waits for it.
    let leader = leader_of_range(&cluster.sim, ROOT_RANGE);
    let to = if leader == OUTGOING { 1 } else { OUTGOING };
    cluster.isolate(cluster.node(to).0);
    let again = add(INCOMING, server_addr(INCOMING));
    cluster.call_at(ROOT_RANGE, again, server_addr(leader));
    cluster.send_at(ROOT_RANGE, Command::Transfer { to }, server_addr(leader));
    cluster.sim.run_for(HELD);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(1));
    assert_eq!(
        leader_of_range(&cluster.sim, ROOT_RANGE),
        to,
        "seed {seed}: range 0's leader {leader} kept it"
    );

    // Node 3 loses its engine. Nobody reaches it at first, so its replicas wait for a snapshot.
    cluster.isolate(cluster.node(OUTGOING).0);
    restart_without_its_store(&mut cluster, OUTGOING);
    cluster.sim.run_for(HELD);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(2));
    restart(&mut cluster, OUTGOING);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    restart(&mut cluster, leader);
    cluster
}

/// What the answers of a run said, all of it as the trace has it.
#[derive(Clone, Debug, Default)]
struct Seen {
    answers: u64,
    replicas: u64,
    /// For each of [`FLAGS`], how often an answer had it off and on.
    flags: [[u64; 2]; FLAGS.len()],
    /// The answers of a node that had a placeholder, and none of them named it.
    placeholders: u64,
    /// The answers of a node that a replica had left, and none of them named it.
    left: u64,
    /// The answers of a node that had restarted on the engine a re-seed built.
    again: u64,
    /// The longest time between a question's coming and its answer's going.
    longest: Duration,
}

impl Seen {
    fn count(&mut self, told: &Told, words: &Words, at: ananke_env::Instant) {
        self.answers += 1;
        self.longest = self.longest.max(told.told.duration_since(told.asked));
        for says in &told.says.replicas {
            self.replicas += 1;
            let flags = [
                says.leads,
                says.quarantined,
                says.changing,
                says.handing_over,
                says.live,
            ];
            for (seen, on) in self.flags.iter_mut().zip(flags) {
                seen[usize::from(on)] += 1;
            }
        }
        let (reseeded, again) = words.reseeded(told.node, at);
        self.flags[FLAGS.len() - 1][usize::from(reseeded)] += 1;
        self.again += u64::from(again);
        let now = words.at(told.node, at);
        let any = |is: fn(&trace::Replica) -> bool| {
            let mut last = now.values().filter_map(|words| words.last());
            u64::from(last.any(|(_, word)| is(word)))
        };
        self.placeholders += any(|word| word.placeholder);
        self.left += any(|word| word.left.is_some());
    }

    fn add(&mut self, other: &Self) {
        self.answers += other.answers;
        self.replicas += other.replicas;
        self.placeholders += other.placeholders;
        self.left += other.left;
        self.again += other.again;
        self.longest = self.longest.max(other.longest);
        for (flag, other) in self.flags.iter_mut().zip(other.flags) {
            flag[0] += other[0];
            flag[1] += other[1];
        }
    }

    /// Whether the comparison had something to compare: every flag on and off, a placeholder, a
    /// replica that had left, and a second start on the engine that the re-seed built.
    fn all(&self) -> Result<(), String> {
        for (flag, [off, on]) in FLAGS.iter().zip(self.flags) {
            if off == 0 || on == 0 {
                return Err(format!(
                    "no answer had \"{flag}\" both on and off: {self:?}"
                ));
            }
        }
        if [self.placeholders, self.left, self.again].contains(&0) {
            return Err(format!("the run did not come to all it is for: {self:?}"));
        }
        Ok(())
    }
}

/// Every answer of a run beside the trace. How many differ, and the first of them.
fn compared(cluster: &Cluster) -> Result<Seen, String> {
    let records = cluster.sim.trace();
    checked(cluster.sim.seed(), &records)?;
    let words = Words::of(&records);
    let mut seen = Seen::default();
    let mut wrong = Vec::new();
    for told in answers(&records, admin_addr(ASKER), EVERY)? {
        match words.judge(&told) {
            Ok(at) => seen.count(&told, &words, at),
            Err(why) => wrong.push(why),
        }
    }
    if wrong.is_empty() {
        return seen.all().map(|()| seen);
    }
    let first: Vec<String> = wrong.iter().take(6).cloned().collect();
    Err(format!(
        "{} answers are not what the trace says, {} are: {}",
        wrong.len(),
        seen.answers,
        first.join(" | ")
    ))
}

/// Every answer of every node is what the trace says of it at one instant between the question's
/// coming and the answer's going, all of its replicas and all of their flags.
#[test]
fn a_node_says_what_the_trace_says_that_it_holds() {
    let sum = Mutex::new(Seen::default());
    let run = |seed: u64| -> Result<(), String> {
        let cluster = busy(seed, EVERY);
        let seen = compared(&cluster).map_err(|why| format!("seed {seed}: {why}"))?;
        tally(&sum).add(&seen);
        Ok(())
    };
    let runs = sweep(SEEDS, run);
    println!("asked every {EVERY:?}, {SEEDS} seeds: {:?}", *tally(&sum));
    verdict(&runs).expect("a node says what it holds");
}
