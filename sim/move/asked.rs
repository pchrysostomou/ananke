//! Every node is asked every 100 ms which replicas it holds, and each answer is put beside what
//! the trace says of that node at that moment (SHARD.md §7, Q31).
//!
//! In one run X's leader gives up a change whose new server is cut off (D-245), X splits and moves
//! from node 3 to node 4, range 0's leader hands over to a voter that is behind, node 3 loses its
//! engine and builds another, and nodes restart. The driver draws each step out over several
//! questions: it cuts links and heals them. So every flag of an answer is seen on and off on every
//! seed, but for "live". Only a merge makes a range that is not live, so until there is one no node
//! may say it of any replica.
// D-246

mod trace;

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Mutex;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Network, RebalancePhase, Socket, TraceEvent, race};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_shard::client::RangedRequest;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::rebalance::View;
use ananke_shard::registry::NodeRecord;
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
/// How often a leader is asked to hand over while the voter that is to lead is cut off. A hand-over
/// ends after 100 ms, so some of these requests begin one and some come while one is under way.
const HAND_OVERS: u32 = 5;
/// How long the run waits for a leader to give a change up. It does so after ten of the longest
/// election timeouts of its clock, 2 s, in which nothing came from the new server.
// D-245
const GIVES_UP_WITHIN: Duration = Duration::from_secs(4);
/// The client that asks. The operator's own requests count from 1.
const ASKER: u64 = 90;
/// Where X is cut: behind its last key, so that the large value stays in X and a snapshot of X
/// is longer than [`FRAME_LIMIT`].
const CUT: &[u8] = b"k1x";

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
    cluster.sim.run_for(Duration::from_millis(100));
    cluster.sim.restart(at);
    start(&cluster.sim, at, config);
    cluster.sim.run_for(Duration::from_secs(1));
}

/// X's leader is asked for a change that brings node 4 in, while node 4 is cut off from every server.
/// So X is under change until the leader gives that up, and is not after it, though nobody has left
/// office and no configuration has come.
// D-245
fn give_a_change_up(cluster: &mut Cluster) {
    let seed = cluster.sim.seed();
    let from = cluster.sim.trace_len();
    cluster.isolate(cluster.node(INCOMING).0);
    let voters = (1..=INCOMING).filter(|server| *server != OUTGOING);
    let change = Command::Change {
        voters: voters.collect(),
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, change),
        Reply::Outcome(Outcome::Done),
        "seed {seed}: X's leader did not take the change on"
    );
    let end = cluster.sim.now() + GIVES_UP_WITHIN;
    let given_up = |cluster: &Cluster| {
        cluster.sim.trace_from(from).iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::RaftChangeGivenUp {
                    range: FIRST_RANGE,
                    silent: INCOMING,
                    ..
                }
            )
        })
    };
    while !given_up(cluster) {
        assert!(
            cluster.sim.now() < end,
            "seed {seed}: X's leader did not give the change up"
        );
        cluster.sim.run_for(Duration::from_millis(10));
    }
    cluster.sim.run_for(HELD);
    cluster.sim.heal();
}

/// The run that the module's words tell, and what meta says at its end of X's two halves.
fn busy(seed: u64, every: Duration) -> (Cluster, [RangeDescriptor; 2]) {
    let mut cluster = ready_cluster(seed, RangeVariants::correct());
    ask(&cluster, every);
    compact_first_range(&mut cluster);
    give_a_change_up(&mut cluster);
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
    // waits for it as long as an election timeout, and then it leads on (D-250). It is asked again,
    // and once more when the voter is back.
    let leader = leader_of_range(&cluster.sim, ROOT_RANGE);
    let to = if leader == OUTGOING { 1 } else { OUTGOING };
    cluster.isolate(cluster.node(to).0);
    let again = add(INCOMING, server_addr(INCOMING));
    cluster.call_at(ROOT_RANGE, again, server_addr(leader));
    for _ in 0..HAND_OVERS {
        cluster.send_at(ROOT_RANGE, Command::Transfer { to }, server_addr(leader));
        cluster.sim.run_for(HELD / HAND_OVERS);
    }
    cluster.sim.heal();
    // The last of those has ended by then, or the voter has taken over by it.
    cluster.sim.run_for(HELD);
    cluster.send_at(ROOT_RANGE, Command::Transfer { to }, server_addr(leader));
    cluster.sim.run_for(Duration::from_secs(1));
    assert_eq!(
        leader_of_range(&cluster.sim, ROOT_RANGE),
        to,
        "seed {seed}: range 0's leader {leader} kept it"
    );

    // Node 3 loses its engine. No server reaches it for a while once it has started. It has
    // replicas of ranges 0 and 1 then, and at most a placeholder for any other range.
    let from = cluster.sim.trace_len();
    restart_without_its_store(&mut cluster, OUTGOING);
    let lost = cluster.node(OUTGOING).0;
    let started = |cluster: &Cluster| {
        let records = cluster.sim.trace_from(from);
        records.iter().any(|record| {
            record.node == Some(lost) && matches!(record.event, TraceEvent::RangesRestated { .. })
        })
    };
    for _ in 0..1_000 {
        if started(&cluster) {
            break;
        }
        cluster.sim.run_for(Duration::from_millis(1));
    }
    assert!(started(&cluster), "seed {seed}: node 3 did not start again");
    cluster.isolate(lost);
    cluster.sim.run_for(HELD);
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(2));
    restart(&mut cluster, OUTGOING);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    restart(&mut cluster, leader);
    let halves = [&b"k0"[..], CUT].map(|key| record_of(&mut cluster, key));
    (cluster, halves)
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
        self.left += any(trace::Replica::gone);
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
    ///
    /// "Live" is off in no answer. A node has a replica's descriptor before it has its core, on a
    /// rebuilt engine too, and every descriptor is live until a merge begins. The first merge in
    /// this run makes a replica that is not live, and then this has to turn red: from there on
    /// "live" is to be seen off as every other flag is.
    fn all(&self) -> Result<(), String> {
        for (flag, [off, on]) in FLAGS.iter().zip(self.flags) {
            let can_be_off = *flag != "live";
            if on == 0 || (off > 0) != can_be_off {
                return Err(format!(
                    "\"{flag}\" was on {on} times and off {off} times: {self:?}"
                ));
            }
        }
        if [self.placeholders, self.left, self.again].contains(&0) {
            return Err(format!("the run did not come to all it is for: {self:?}"));
        }
        Ok(())
    }
}

/// The view that the rebalancer makes at the run's end of `meta` and each node's last answer is
/// the one that the trace gives.
fn viewed(
    words: &Words,
    last: &BTreeMap<u64, Told>,
    meta: &[RangeDescriptor],
) -> Result<(), String> {
    let record = |node| NodeRecord {
        address: server_addr(node),
        draining: false,
        changes: 1,
        store: None,
    };
    let nodes = (1..=INCOMING).map(|node| (ServerId(node), record(node)));
    let answers = last
        .iter()
        .map(|(node, told)| (ServerId(*node), told.says.clone()));
    let view = View::of(&nodes.collect(), meta, &answers.collect(), false);
    for (node, told) in last {
        let is = view.nodes.get(&ServerId(*node));
        let reseeded = words.reseeded(*node, told.told).0;
        if is.is_none_or(|is| is.silent || is.reseeded != reseeded) {
            return Err(format!("node {node} stands in the view as {is:?}"));
        }
    }
    let end = last.values().map(|told| told.told).max();
    let end = end.ok_or("no node answered")?;
    for range in meta.iter().map(|described| described.range) {
        let (is, should) = (view.ranges.get(&range), words.view(range.get(), end));
        if is.is_none() || is != should.as_ref() {
            return Err(format!(
                "{range:?} is {is:?} in the view, and {should:?} in the trace"
            ));
        }
    }
    Ok(())
}

/// Every answer of a run beside the trace. How many differ, and the first of them.
fn compared(cluster: &Cluster, meta: &[RangeDescriptor]) -> Result<Seen, String> {
    let records = cluster.sim.trace();
    checked(cluster.sim.seed(), &records)?;
    let words = Words::of(&records);
    let mut seen = Seen::default();
    let mut wrong = Vec::new();
    let mut last = BTreeMap::new();
    for told in answers(&records, admin_addr(ASKER), HELD)? {
        match words.judge(&told) {
            Ok(at) => seen.count(&told, &words, at),
            Err(why) => wrong.push(why),
        }
        last.insert(told.node, told);
    }
    if wrong.is_empty() {
        viewed(&words, &last, meta)?;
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
/// coming and the answer's going, all of its replicas and all of their flags. The rebalancer's
/// view of the last ones is the trace's too.
#[test]
fn a_node_says_what_the_trace_says_that_it_holds() {
    let sum = Mutex::new(Seen::default());
    let run = |seed: u64| -> Result<(), String> {
        let (cluster, meta) = busy(seed, EVERY);
        let seen = compared(&cluster, &meta).map_err(|why| format!("seed {seed}: {why}"))?;
        tally(&sum).add(&seen);
        Ok(())
    };
    let runs = sweep(SEEDS, run);
    println!("asked every {EVERY:?}, {SEEDS} seeds: {:?}", *tally(&sum));
    verdict(&runs).expect("a node says what it holds");
}
