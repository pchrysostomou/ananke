//! The node's `meta` task on a cluster (D-209), and the two commands it sends, a refill of the
//! node's block of range ids and an update of the meta range, when their answers are lost
//! (D-210).
//!
//! Each test builds one situation and runs it on one seed twice or more: with the correct
//! nodes, and with every node carrying the variant that keeps what the decision changed. Each
//! reads the task's requests and answers from the network's records, so it asserts the
//! situation it was built for and not only its end. The task alone, with every answer given by
//! the test, is in the unit tests of `ananke_shard::server`.
// D-209, D-210

use std::net::SocketAddr;

use ananke_raft::apply::SplitRefusal;
use ananke_raft::queue::Queue;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::range_variant::RangeVariant;
use ananke_shard::server::meta_client;
use ananke_shard::system::LeaseRecord;

use super::fixture::{Cluster, add, config, start};
use super::*;

/// How long a run waits for one step of its situation.
const BUDGET: Duration = Duration::from_secs(4);
/// The slice a run advances by while it waits: a message's delay, so that a fault placed after
/// a wait falls before anything that the message waited for sets off.
const SLICE: Duration = Duration::from_millis(1);
/// The task's resend period, the minimum election timeout.
const PERIOD: Duration = raft::ELECTION_MIN;

const OUTLIVES: RangeVariant = RangeVariant::MetaHintOutlivesItsLeader;
const TWICE: RangeVariant = RangeVariant::RefillTurnMovesTwice;
const DROPPED: RangeVariant = RangeVariant::AppliedCopyDropped;

/// `nodes` nodes that all carry `variants`, each configured by `tune` as well.
fn cluster(nodes: u64, variants: &[RangeVariant], tune: impl Fn(&mut ServerConfig)) -> Cluster {
    Cluster::new((1..=nodes).map(|node| {
        let mut config = config(node);
        config.range_variants = RangeVariants::of(variants);
        tune(&mut config);
        config
    }))
}

/// The machine that server `server` runs on.
fn machine(cluster: &Cluster, server: u64) -> NodeId {
    cluster.nodes[usize::try_from(server).expect("small") - 1].0
}

fn crash(cluster: &mut Cluster, server: u64) {
    let machine = machine(cluster, server);
    cluster.sim.crash(machine);
}

/// Starts `server` again on what its disk holds.
fn come_back(cluster: &mut Cluster, server: u64) {
    let (machine, config) = cluster.nodes[usize::try_from(server).expect("small") - 1].clone();
    cluster.sim.restart(machine);
    start(&cluster.sim, machine, config);
}

/// Runs until `reached`, or fails after [`BUDGET`].
fn until(cluster: &mut Cluster, what: &str, reached: impl Fn(&Cluster) -> bool) {
    let mut waited = Duration::ZERO;
    while !reached(cluster) {
        assert!(waited < BUDGET, "{what}: not in {BUDGET:?}");
        cluster.sim.run_for(SLICE);
        waited += SLICE;
    }
}

/// Makes `to` the leader of `range`, whoever leads it.
fn hand(cluster: &mut Cluster, range: u64, to: u64) {
    let leader = raft::leader_of_range(&cluster.sim, range);
    if leader == to {
        return;
    }
    assert_eq!(
        cluster.call_at(range, Command::Transfer { to }, server_addr(leader)),
        Reply::Outcome(Outcome::Done)
    );
    until(cluster, "the transfer", |cluster| {
        raft::leader_of_range(&cluster.sim, range) == to
    });
    // The new leader's first entry commits.
    cluster.sim.run_for(PERIOD);
}

/// Registers node 4 and gives it the place of server `leaves` in the first user range, which
/// server 3 leads. Server `root` leads range 0, and node 4 holds no replica of that. The
/// cluster's snapshot threshold is below the 16 values written first, so that node 4 joins by a
/// snapshot.
fn node_4_joins(cluster: &mut Cluster, root: u64, leaves: u64) {
    let registered = cluster.call(ROOT_RANGE, add(4, server_addr(4)));
    assert!(matches!(
        registered,
        Reply::Outcome(Outcome::Value(Some(_)))
    ));
    cluster.write_first_range(&Bytes::from_static(b"k0"), 16);
    hand(cluster, FIRST_RANGE, 3);
    hand(cluster, ROOT_RANGE, root);
    let voters = (1..=4).filter(|voter| *voter != leaves).collect();
    assert_eq!(
        cluster.call(FIRST_RANGE, Command::Change { voters }),
        done()
    );
    cluster.sim.run_for(Duration::from_secs(2));
}

/// The answer of server `at` to a split of the first user range at `key`.
fn split(cluster: &mut Cluster, at: u64, key: &'static str) -> Reply {
    let command = Command::Split {
        key: Bytes::from_static(key.as_bytes()),
        right: 0,
    };
    cluster.call_at(FIRST_RANGE, command, server_addr(at))
}

/// The meta range's descriptor for `key`.
fn located(cluster: &mut Cluster, key: &'static str) -> RangeDescriptor {
    let lookup = Command::Lookup {
        key: Bytes::from_static(key.as_bytes()),
    };
    let Reply::Outcome(Outcome::Value(Some(found))) = cluster.call(META_RANGE, lookup) else {
        panic!("the meta range answers a lookup of {key}")
    };
    RangeDescriptor::decode(found).expect("a descriptor")
}

/// A request that a node's `meta` task sent: to which server, under which number.
#[derive(Clone, Copy, Debug)]
struct Ask {
    to: u64,
    seq: u64,
}

/// What `node`'s `meta` task asked of `range` since the trace's record `from`.
fn asked(cluster: &Cluster, node: u64, range: u64, from: usize) -> Vec<Ask> {
    let machine = machine(cluster, node);
    let mut asked = Vec::new();
    for record in cluster.sim.trace_from(from) {
        let TraceEvent::MessageSent { to, payload, .. } = record.event else {
            continue;
        };
        if record.node == Some(machine)
            && let Ok(sent) = RangedRequest::decode(payload)
            && sent.range == RangeId(range)
            && sent.request.client == meta_client(ServerId(node))
        {
            asked.push(Ask {
                to: (1..=5)
                    .find(|server| server_addr(*server) == to)
                    .expect("a server"),
                seq: sent.request.seq,
            });
        }
    }
    asked
}

/// The servers asked, in order.
fn targets(asked: &[Ask]) -> Vec<u64> {
    asked.iter().map(|ask| ask.to).collect()
}

/// The answers of `range` that reached `node`'s `meta` task since the trace's record `from`.
fn answered(cluster: &Cluster, node: u64, range: u64, from: usize) -> Vec<Reply> {
    let mut on_the_way = BTreeMap::new();
    let mut answered = Vec::new();
    for record in cluster.sim.trace_from(from) {
        match record.event {
            TraceEvent::MessageSent {
                id, to, payload, ..
            } if to == server_addr(node) => {
                if let Ok(sent) = RangedResponse::decode(payload)
                    && sent.range == RangeId(range)
                    && sent.response.client == meta_client(ServerId(node))
                {
                    on_the_way.insert(id, sent.response.reply);
                }
            }
            TraceEvent::MessageDelivered { id, .. } => answered.extend(on_the_way.remove(&id)),
            _ => {}
        }
    }
    answered
}

/// The run that `node`'s last start drew.
fn run_of(cluster: &Cluster, node: u64) -> u64 {
    let machine = machine(cluster, node);
    cluster
        .sim
        .trace()
        .iter()
        .rev()
        .find_map(|record| match record.event {
            TraceEvent::RangesRestated { run, .. } if record.node == Some(machine) => Some(run),
            _ => None,
        })
        .expect("the node started")
}

/// The blocks that range 0 granted to `node`'s run `run`, each as its first and last id, in
/// the order of their entries. Every replica of range 0 traces each, so they are read by entry.
fn granted(cluster: &Cluster, node: u64, run: u64) -> Vec<(u64, u64)> {
    let mut granted = BTreeMap::new();
    for record in cluster.sim.trace() {
        if let TraceEvent::RangeIdsLeased {
            node: to,
            run: of,
            first,
            last,
            index,
        } = record.event
            && (to, of) == (node, run)
        {
            granted.insert(index, (first, last));
        }
    }
    granted.into_values().collect()
}

/// The applies of `range`'s descriptor of `generation` in the meta range since the trace's
/// record `from`: for each entry, whether the descriptor won any part of its span.
fn landed(cluster: &Cluster, range: u64, generation: u64, from: usize) -> Vec<bool> {
    let mut landed = BTreeMap::new();
    for record in cluster.sim.trace_from(from) {
        if let TraceEvent::MetaApplied { index, descriptors } = record.event {
            for named in descriptors {
                if (named.range, named.generation) == (range, generation) {
                    landed.insert(index, !named.won.is_empty());
                }
            }
        }
    }
    landed.into_values().collect()
}

fn no_leader() -> Reply {
    Reply::NotLeader { leader: None }
}

fn led_by(server: u64) -> Reply {
    Reply::NotLeader {
        leader: Some(ServerId(server)),
    }
}

fn done() -> Reply {
    Reply::Outcome(Outcome::Done)
}

fn no_range_id() -> Reply {
    Reply::Outcome(Outcome::Refused(SplitRefusal::NoRangeId))
}

/// The leader of range 0 is lost for good just after a node was told its name (issue #355).
/// Server 2 leads range 0. Node 3 comes back with no block of ids and asks server 1, which
/// names 2, and server 2 crashes before node 3's next resend. That resend goes to 2 and is not
/// answered. The one after leaves 2 for server 3, the node itself, and the refill finds the new
/// leader and is granted. Then node 3 leads a user range and splits it.
///
/// With `MetaHintOutlivesItsLeader` every resend goes to 2. Node 3 never gets a block in this
/// run, and refuses the split `NoRangeId`.
// D-209
#[test]
fn a_refill_leaves_a_leader_of_range_0_that_is_lost_for_good() {
    let lost = |variants: &[RangeVariant]| {
        let mut cluster = cluster(NODES, variants, |_| {});
        hand(&mut cluster, ROOT_RANGE, 2);
        crash(&mut cluster, 3);
        cluster.sim.run_for(Duration::from_secs(1));
        assert_eq!(raft::leader_of_range(&cluster.sim, ROOT_RANGE), 2);
        let from = cluster.sim.trace_len();
        come_back(&mut cluster, 3);
        until(&mut cluster, "server 1 names 2 to node 3", |cluster| {
            answered(cluster, 3, ROOT_RANGE, from) == [led_by(2)]
        });
        assert_eq!(targets(&asked(&cluster, 3, ROOT_RANGE, from)), [1]);
        crash(&mut cluster, 2);
        cluster.sim.run_for(Duration::from_secs(2));
        let asked = targets(&asked(&cluster, 3, ROOT_RANGE, from));
        let granted = granted(&cluster, 3, run_of(&cluster, 3)).len();
        hand(&mut cluster, FIRST_RANGE, 3);
        (asked, granted, split(&mut cluster, 3, "k1"))
    };
    let (asked, granted, split) = lost(&[]);
    assert_eq!(asked[..3], [1, 2, 3], "{asked:?}");
    assert!(
        !asked[3..].contains(&2),
        "{asked:?}: server 2 is asked once"
    );
    assert_eq!((granted, split), (1, done()));

    let (asked, granted, split) = lost(&[OUTLIVES]);
    assert!(asked.len() > 10, "{asked:?}");
    assert!(asked[1..].iter().all(|to| *to == 2), "{asked:?}");
    assert_eq!((granted, split), (0, no_range_id()));
}

/// The same for an update of the meta range (issue #355). Server 2 leads the meta range, and
/// node 3 knows it by the name that server 1 gave. Server 2 crashes for good, and node 3 splits
/// the range that it leads. The two halves' descriptors go to 2 and are not answered. The next
/// resend leaves 2, and both land at the meta range's new leader.
///
/// With `MetaHintOutlivesItsLeader` every resend goes to 2, and the meta range still gives the
/// range's descriptor from before the split for a key of either half.
// D-209
#[test]
fn an_update_leaves_a_leader_of_the_meta_range_that_is_lost_for_good() {
    let lost = |variants: &[RangeVariant]| {
        let mut cluster = cluster(NODES, variants, |_| {});
        // Node 3 takes the range over twice: first with the meta range led by server 1, whom it
        // then has for its target, and then with it led by 2, whom 1 names.
        hand(&mut cluster, META_RANGE, 1);
        hand(&mut cluster, FIRST_RANGE, 1);
        hand(&mut cluster, FIRST_RANGE, 3);
        cluster.sim.run_for(PERIOD * 5);
        hand(&mut cluster, META_RANGE, 2);
        hand(&mut cluster, FIRST_RANGE, 1);
        let from = cluster.sim.trace_len();
        hand(&mut cluster, FIRST_RANGE, 3);
        cluster.sim.run_for(PERIOD * 5);
        assert_eq!(
            answered(&cluster, 3, META_RANGE, from),
            [led_by(2), done()],
            "server 1 names 2, and 2 acknowledges"
        );
        let from = cluster.sim.trace_len();
        crash(&mut cluster, 2);
        assert_eq!(split(&mut cluster, 3, "k1"), done());
        cluster.sim.run_for(Duration::from_secs(2));
        let asked = targets(&asked(&cluster, 3, META_RANGE, from));
        let halves = ["k0", "k1"].map(|key| {
            let half = located(&mut cluster, key);
            (half.range.get(), half.generation)
        });
        (asked, halves)
    };
    let (asked, [left, right]) = lost(&[]);
    assert_eq!(asked[0], 2, "{asked:?}");
    assert!(asked.iter().any(|to| *to != 2), "{asked:?}");
    assert_eq!(left, (FIRST_RANGE, FIRST_GENERATION + 1));
    assert!(right.0 >= FIRST_RANGE + RANGES, "{right:?} is a new range");

    let (asked, halves) = lost(&[OUTLIVES]);
    assert!(asked.len() > 10, "{asked:?}");
    assert!(asked.iter().all(|to| *to == 2), "{asked:?}");
    assert_eq!(halves, [(FIRST_RANGE, FIRST_GENERATION); 2]);
}

/// A refill answered `NotLeader` with no name goes to the next server and not past it (issue
/// #260). At a cluster's start no range has a leader for a minimum election timeout at least, so
/// server 1 answers every node's first refill that way. The second goes to server 2, and with
/// `RefillTurnMovesTwice` to 3.
// D-209
#[test]
fn a_refill_answered_with_no_name_goes_to_the_next_server() {
    let first_two = |variants: &[RangeVariant]| {
        let cluster = cluster(NODES, variants, |_| {});
        [1, 2, 3].map(|node| {
            assert_eq!(answered(&cluster, node, ROOT_RANGE, 0)[0], no_leader());
            let asked = asked(&cluster, node, ROOT_RANGE, 0);
            assert_eq!(asked[0].seq, asked[1].seq, "node {node}'s refill, resent");
            [asked[0].to, asked[1].to]
        })
    };
    assert_eq!(first_two(&[]), [[1, 2]; 3]);
    assert_eq!(first_two(&[TWICE]), [[1, 3]; 3]);
}

/// Passes every packet between `node` and server `far` on after `wait`. The machine that does it
/// has the address `at`, which is the one that `node` is configured with for `far`.
fn long_link(cluster: &mut Cluster, node: u64, far: u64, at: SocketAddr, wait: Duration) {
    let machine = cluster.sim.add_node();
    let env = cluster.sim.env(machine);
    env.clone().spawn("long link", async move {
        let socket = Arc::new(env.net().bind(at).await.expect("a bind"));
        while let Ok((from, bytes)) = socket.recv().await {
            let to = if from == server_addr(node) { far } else { node };
            let (socket, host) = (socket.clone(), env.clone());
            env.clone().spawn("packet", async move {
                host.clock().sleep(wait).await;
                let _ = socket.send(server_addr(to), bytes).await;
            });
        }
    });
}

/// A server that an answer named since the last tick has not been asked by it, so the next tick
/// does not pass it over. Server 3 leads range 0. Server 2 is near node 4 and names 3. Server 1
/// is far: its answer takes a period and a half. The link from 3 to 1 is cut, so 1 knows no
/// leader. Node 4 holds no replica of range 0 and comes back with no block of ids. It asks 1, and
/// at the first tick 2. Server 2 names 3, and then the answer of server 1 comes and names nobody.
/// The second tick drops the name and asks 3 in its turn. The refill is granted, and node 4 leads
/// a user range and splits it.
///
/// The task before D-209, which both of its variants together keep, asks servers 1 and 2 by turns
/// and never 3. Node 4 gets no block, and refuses the split `NoRangeId`.
// D-209
#[test]
fn a_refill_reaches_a_leader_that_a_near_voter_names_and_a_far_one_does_not_know() {
    /// Server 1 to node 4: the machine that keeps up the long link has server 5's address.
    const FAR: u64 = 5;
    let far = |variants: &[RangeVariant]| {
        let mut cluster = cluster(4, variants, |config| {
            config.raft.snapshot_threshold = 12;
            if config.id == ServerId(4) {
                config.servers[0].1 = server_addr(FAR);
            }
        });
        long_link(
            &mut cluster,
            4,
            1,
            server_addr(FAR),
            Duration::from_millis(73),
        );
        node_4_joins(&mut cluster, 3, 1);
        crash(&mut cluster, 4);
        let (leader, cut_off) = (machine(&cluster, 3), machine(&cluster, 1));
        cluster.sim.block(leader, cut_off);
        cluster.sim.run_for(Duration::from_secs(1));
        let from = cluster.sim.trace_len();
        come_back(&mut cluster, 4);
        cluster.sim.run_for(Duration::from_secs(2));
        assert_eq!(raft::leader_of_range(&cluster.sim, ROOT_RANGE), 3);
        assert_eq!(
            answered(&cluster, 4, ROOT_RANGE, from)[..2],
            [led_by(3), no_leader()],
            "2 names 3, and then the answer of 1 comes"
        );
        let asked = targets(&asked(&cluster, 4, ROOT_RANGE, from));
        let granted = granted(&cluster, 4, run_of(&cluster, 4)).len();
        hand(&mut cluster, FIRST_RANGE, 4);
        (asked, granted, split(&mut cluster, 4, "k1"))
    };
    assert_eq!(far(&[]), (vec![FAR, 2, 3], 1, done()));

    let (asked, granted, split) = far(&[OUTLIVES, TWICE]);
    assert!(asked.len() > 10, "{asked:?}");
    assert!(!asked.contains(&3), "{asked:?}");
    assert_eq!((granted, split), (0, no_range_id()));
}

/// What became of a request whose first answer was lost and of the one copy sent after.
#[derive(Debug, PartialEq, Eq)]
struct Copied {
    /// The entries that the leader made of the request.
    entries: usize,
    /// What reached the asker, all of it after the copy.
    answers: Vec<Reply>,
}

/// Asks `range`'s leader for `command` from the address of server 5, a machine that holds no
/// replica, over a link cut from the leader to it. Runs `between` once the entry has applied and
/// its answer is lost, makes the link whole, and sends the same bytes again.
fn copied(
    cluster: &mut Cluster,
    range: u64,
    command: Command,
    between: impl FnOnce(&mut Cluster),
) -> Copied {
    const SEQ: u64 = 123_457;
    let client = meta_client(ServerId(5));
    let leader = raft::leader_of_range(&cluster.sim, range);
    let asker = cluster.sim.add_node();
    let at_leader = machine(cluster, leader);
    cluster.sim.block(at_leader, asker);
    let request = RangedRequest {
        range: RangeId(range),
        generation: FIRST_GENERATION,
        request: Request {
            client,
            seq: SEQ,
            command,
        },
    };
    let env = cluster.sim.env(asker);
    let send: Queue<()> = Queue::new();
    let answers: Arc<Mutex<Vec<Reply>>> = Arc::default();
    env.clone().spawn("asker", {
        let (send, answers) = (send.clone(), answers.clone());
        async move {
            let socket = env.net().bind(server_addr(5)).await.expect("a bind");
            let socket = Arc::new(socket);
            env.clone().spawn("answers", {
                let socket = socket.clone();
                async move {
                    while let Ok((_, bytes)) = socket.recv().await {
                        let answer = RangedResponse::decode(bytes).expect("an answer");
                        assert_eq!((answer.response.client, answer.response.seq), (client, SEQ));
                        answers.lock().unwrap().push(answer.response.reply);
                    }
                }
            });
            while let Some(()) = send.pop().await {
                let bytes = request.encode();
                socket
                    .send(server_addr(leader), bytes)
                    .await
                    .expect("a send");
            }
        }
    });
    let entries = |cluster: &Cluster| {
        let trace = cluster.sim.trace();
        let made = trace.iter().filter(|record| {
            matches!(record.event, TraceEvent::RaftProposed { client: by, seq: SEQ, .. } if by == client)
        });
        made.count()
    };
    send.push(());
    cluster.sim.run_for(PERIOD * 3);
    assert_eq!(entries(cluster), 1, "the leader proposed the request");
    assert!(answers.lock().unwrap().is_empty(), "its answer is lost");
    between(cluster);
    cluster.sim.heal();
    send.push(());
    cluster.sim.run_for(PERIOD * 3);
    assert_eq!(
        raft::leader_of_range(&cluster.sim, range),
        leader,
        "the same leader took both"
    );
    let answers = answers.lock().unwrap().clone();
    Copied {
        entries: entries(cluster),
        answers,
    }
}

/// A leader proposes a copy of a refill again once its entry has applied. The asker holds no
/// replica of range 0, so the network is the only way its grant can reach it, and the first
/// answer was lost. The copy is a second entry, and its grant is a second block that shares no
/// id with the first (SHARD.md §5, Q17). The asker gets the second.
///
/// With `AppliedCopyDropped` the copy makes no entry and gets no answer.
// D-210
#[test]
fn a_copy_of_a_refill_whose_answer_was_lost_is_granted_a_second_block() {
    const RUN: u64 = 123_456;
    let refill = |variants: &[RangeVariant]| {
        let mut cluster = cluster(NODES, variants, |_| {});
        let command = Command::Refill { node: 5, run: RUN };
        let copied = copied(&mut cluster, ROOT_RANGE, command, |cluster| {
            assert_eq!(granted(cluster, 5, RUN).len(), 1);
        });
        (copied, granted(&cluster, 5, RUN))
    };
    let (copied, granted) = refill(&[]);
    let [first, second] = granted[..] else {
        panic!("two blocks: {granted:?}")
    };
    assert!(second.0 > first.1, "{granted:?} share no id");
    let record = LeaseRecord {
        run: RUN,
        first: second.0,
        last: second.1,
    };
    assert_eq!(
        copied,
        Copied {
            entries: 2,
            answers: vec![Reply::Outcome(Outcome::Value(Some(record.encode())))],
        }
    );

    let (copied, granted) = refill(&[DROPPED]);
    assert_eq!(
        copied,
        Copied {
            entries: 1,
            answers: Vec::new(),
        }
    );
    assert_eq!(granted.len(), 1);
}

/// The same for an update of the meta range whose `Done` was lost, and here a newer update of
/// the same range lands before the copy. The copy is a second entry and is answered. Its
/// descriptor wins nothing, since the meta range keeps the highest generation (SHARD.md §1), so
/// the newer one stays.
///
/// With `AppliedCopyDropped` the copy makes no entry and gets no answer.
// D-210
#[test]
fn a_copy_of_an_update_whose_answer_was_lost_is_answered_and_changes_nothing() {
    let update = |variants: &[RangeVariant]| {
        let mut cluster = cluster(NODES, variants, |_| {});
        let descriptor = located(&mut cluster, "k0");
        let at = |generation| RangeDescriptor {
            generation,
            ..descriptor.clone()
        };
        let command = |generation| Command::MetaUpdate {
            descriptors: vec![at(generation).encode()],
        };
        let (old, new) = (FIRST_GENERATION + 1, FIRST_GENERATION + 2);
        let copied = copied(&mut cluster, META_RANGE, command(old), |cluster| {
            assert_eq!(landed(cluster, FIRST_RANGE, old, 0), [true]);
            assert_eq!(cluster.call(META_RANGE, command(new)), done());
        });
        assert_eq!(located(&mut cluster, "k0"), at(new));
        (copied, landed(&cluster, FIRST_RANGE, old, 0))
    };
    let answered = Copied {
        entries: 2,
        answers: vec![done()],
    };
    assert_eq!(update(&[]), (answered, vec![true, false]));
    let dropped = Copied {
        entries: 1,
        answers: Vec::new(),
    };
    assert_eq!(update(&[DROPPED]), (dropped, vec![true]));
}

/// The whole of D-210 for a node with no replica of range 0. Node 4 joined, and votes in the
/// first user range. It starts again, with no block of ids, while the link from range 0's leader
/// to it is cut, for a second. Its refill applies there, and the answer is lost. Its copies
/// reach that leader every second period, since the task leaves a silent server and the next one
/// names it (D-209): each is an entry and a block, and none of the blocks share an id. The link
/// heals, the next copy's grant arrives, and node 4 asks no more. Then it leads the range and
/// splits it.
///
/// With `AppliedCopyDropped` there is one grant. Two seconds after the heal node 4 still asks,
/// nothing has answered it but servers that name the leader, and it refuses the split
/// `NoRangeId`.
// D-210
#[test]
fn a_node_with_no_replica_of_range_0_gets_its_block_once_an_answer_arrives() {
    let lost = |variants: &[RangeVariant]| {
        // Range 0's log stays below the threshold under the variant, so its leader still holds
        // the refill's entry.
        let mut cluster = cluster(4, variants, |config| config.raft.snapshot_threshold = 12);
        node_4_joins(&mut cluster, 2, 2);
        crash(&mut cluster, 4);
        let (leader, node) = (machine(&cluster, 2), machine(&cluster, 4));
        cluster.sim.block(leader, node);
        let from = cluster.sim.trace_len();
        come_back(&mut cluster, 4);
        cluster.sim.run_for(Duration::from_secs(1));
        let run = run_of(&cluster, 4);
        let in_the_cut = granted(&cluster, 4, run);
        let reached = targets(&asked(&cluster, 4, ROOT_RANGE, from))
            .iter()
            .filter(|to| **to == 2)
            .count();
        assert!(reached >= 4, "node 4 asks the leader again and again");
        assert!(
            answered(&cluster, 4, ROOT_RANGE, from)
                .iter()
                .all(|answer| *answer == led_by(2)),
            "nothing else reaches node 4 in the cut"
        );

        cluster.sim.heal();
        let healed = cluster.sim.trace_len();
        cluster.sim.run_for(Duration::from_secs(1));
        let later = cluster.sim.trace_len();
        cluster.sim.run_for(Duration::from_secs(1));
        let still_asked = asked(&cluster, 4, ROOT_RANGE, later).len();
        let answers = answered(&cluster, 4, ROOT_RANGE, healed);
        let outcome = answers
            .into_iter()
            .find(|answer| matches!(answer, Reply::Outcome(_)));
        let granted = granted(&cluster, 4, run);
        hand(&mut cluster, FIRST_RANGE, 4);
        let split = split(&mut cluster, 4, "k1");
        (
            reached,
            in_the_cut.len(),
            still_asked,
            outcome,
            granted,
            split,
        )
    };
    let (reached, in_the_cut, still_asked, outcome, granted, split) = lost(&[]);
    assert_eq!(in_the_cut, reached, "each copy that arrived is a grant");
    assert_eq!(granted.len(), in_the_cut + 1, "and one more after the heal");
    assert!(
        granted.windows(2).all(|pair| pair[1].0 > pair[0].1),
        "{granted:?} share no id"
    );
    let (first, last) = granted[in_the_cut];
    let Some(Reply::Outcome(Outcome::Value(Some(bytes)))) = outcome else {
        panic!("the last grant reaches node 4: {outcome:?}")
    };
    let record = LeaseRecord::decode(bytes).expect("a lease record");
    assert_eq!((record.first, record.last), (first, last));
    assert_eq!((still_asked, split), (0, done()));

    let (reached, in_the_cut, still_asked, outcome, granted, split) = lost(&[DROPPED]);
    assert!(reached > 1, "copies arrived");
    assert_eq!((in_the_cut, granted.len()), (1, 1));
    assert!(still_asked >= 5, "node 4 asks on: {still_asked}");
    assert_eq!((outcome, split), (None, no_range_id()));
}

/// The whole of D-210 for an update. Server 2 leads the meta range and node 3 splits the range
/// that it leads, over a link cut from 2 to 3. Both halves' descriptors land and their answers
/// are lost, so node 3 sends them again for as long as the link is cut. The link heals, the next
/// copies are answered, and node 3 sends no more. No copy won anything after the first apply.
///
/// With `AppliedCopyDropped` node 3 still sends both two seconds after the heal.
// D-210
#[test]
fn a_node_sends_an_update_no_more_once_an_answer_to_a_copy_arrives() {
    let lost = |variants: &[RangeVariant]| {
        let mut cluster = cluster(NODES, variants, |_| {});
        hand(&mut cluster, META_RANGE, 2);
        hand(&mut cluster, FIRST_RANGE, 3);
        cluster.sim.run_for(PERIOD * 5);
        let (leader, node) = (machine(&cluster, 2), machine(&cluster, 3));
        cluster.sim.block(leader, node);
        let from = cluster.sim.trace_len();
        assert_eq!(split(&mut cluster, 3, "k1"), done());
        cluster.sim.run_for(Duration::from_secs(1));
        assert!(
            !answered(&cluster, 3, META_RANGE, from).contains(&done()),
            "no acknowledgement reaches node 3 in the cut"
        );
        let generation = FIRST_GENERATION + 1;
        let in_the_cut = landed(&cluster, FIRST_RANGE, generation, from).len();

        cluster.sim.heal();
        let healed = cluster.sim.trace_len();
        cluster.sim.run_for(Duration::from_secs(1));
        let later = cluster.sim.trace_len();
        cluster.sim.run_for(Duration::from_secs(1));
        assert_eq!(located(&mut cluster, "k0").generation, generation);
        (
            in_the_cut,
            landed(&cluster, FIRST_RANGE, generation, from),
            answered(&cluster, 3, META_RANGE, healed).contains(&done()),
            asked(&cluster, 3, META_RANGE, later).len(),
        )
    };
    let (in_the_cut, landed, acknowledged, still_asked) = lost(&[]);
    assert!(in_the_cut > 1, "copies landed in the cut");
    assert_eq!(landed.len(), in_the_cut + 1, "and one after the heal");
    assert_eq!(
        landed.iter().filter(|won| **won).count(),
        1,
        "{landed:?}: the first apply alone won"
    );
    assert!(landed[0], "{landed:?}");
    assert_eq!((acknowledged, still_asked), (true, 0));

    let (_, landed, acknowledged, still_asked) = lost(&[DROPPED]);
    assert_eq!(landed, [true]);
    assert!(!acknowledged);
    assert!(still_asked >= 10, "node 3 sends on: {still_asked}");
}

/// The second refill of a run on a node with a replica of range 0, while range 0 has no leader.
/// A block here is three ids, and node 3 asks for the next once two are left, so its first split
/// asks for one. The leader of range 0 has just crashed, and the refill is not answered within a
/// period. Node 3 reads its lease record back then and finds the block that it holds already.
/// That is no answer to this refill, so it asks on, range 0 elects, and the fourth split has an
/// id.
///
/// The task before D-209, which both of its variants together keep, took that record for the
/// answer and asked no more, while the node's block still counted a refill as outstanding: the
/// fourth split is refused `NoRangeId`, and so is one two seconds later.
// D-209
#[test]
fn a_second_refill_outlasts_an_election_of_range_0_on_a_node_with_a_replica_of_it() {
    let spent = |variants: &[RangeVariant]| {
        let mut cluster = cluster(NODES, variants, |config| {
            config.id_block = 3;
            config.refill_at = 2;
        });
        hand(&mut cluster, ROOT_RANGE, 2);
        hand(&mut cluster, FIRST_RANGE, 3);
        let run = run_of(&cluster, 3);
        assert_eq!(
            granted(&cluster, 3, run).len(),
            1,
            "node 3 holds its first block"
        );
        let from = cluster.sim.trace_len();
        crash(&mut cluster, 2);
        let splits = ["k1", "k05", "k04", "k03"].map(|key| split(&mut cluster, 3, key));
        cluster.sim.run_for(Duration::from_secs(2));
        let last = split(&mut cluster, 3, "k02");
        let asked = asked(&cluster, 3, ROOT_RANGE, from);
        let refills: BTreeSet<u64> = asked.iter().map(|ask| ask.seq).collect();
        (splits, last, asked.len(), refills.len())
    };
    let (splits, last, asked, _) = spent(&[]);
    assert_eq!(splits, [done(), done(), done(), done()]);
    assert_eq!(last, done());
    assert!(asked > 1, "the second refill is sent again");

    let (splits, last, asked, refills) = spent(&[OUTLIVES, TWICE]);
    assert_eq!(splits, [done(), done(), done(), no_range_id()]);
    assert_eq!(last, no_range_id());
    assert_eq!((asked, refills), (1, 1), "the second refill is sent once");
}

mod review {
    use std::net::SocketAddr;

    use super::*;

    /// A machine between a node and server `far`, which holds every packet for `wait`, in both
    /// directions. The node's configuration names this machine for that server, so the two have a
    /// long link between them and nothing else is changed.
    fn relay(cluster: &mut Cluster, at: SocketAddr, node: u64, far: u64, wait: Duration) {
        let machine = cluster.sim.add_node();
        let env = cluster.sim.env(machine);
        env.clone().spawn("relay", async move {
            let socket = Arc::new(env.net().bind(at).await.expect("a bind"));
            while let Ok((from, bytes)) = socket.recv().await {
                let to = if from == server_addr(node) {
                    server_addr(far)
                } else {
                    server_addr(node)
                };
                let (socket, host) = (socket.clone(), env.clone());
                env.clone().spawn("packet", async move {
                    host.clock().sleep(wait).await;
                    let _ = socket.send(to, bytes).await;
                });
            }
        });
    }

    /// Server `leader` leads range 0 for the whole run. The link from it to `far` is cut, so `far`
    /// knows no leader. Server `near` follows and names the leader. Node 4 holds no replica of range
    /// 0 and starts with no block of ids. A question to `far` and its answer take 150 ms together.
    /// Where `lost` is set, the network also loses what the two near servers send to node 4 in that
    /// time from its start.
    ///
    /// Gives when and whom node 4 asked, how many blocks it was granted, whether a grant reached it,
    /// and the answer to a split of a range that it leads: in the cut, and one second after the heal.
    fn far_voter(
        variants: &[RangeVariant],
        leader: u64,
        near: u64,
        far: u64,
        lost: Option<Duration>,
    ) -> (Vec<(u64, u64)>, usize, bool, Reply, Reply) {
        let at = SocketAddr::from(([10, 0, 1, 1], 7000));
        let mut cluster = cluster(4, variants, |config| {
            config.raft.snapshot_threshold = 12;
            if config.id == ServerId(4) {
                for (server, address) in &mut config.servers {
                    if server.0 == far {
                        *address = at;
                    }
                }
            }
        });
        relay(&mut cluster, at, 4, far, Duration::from_millis(73));
        let registered = cluster.call(ROOT_RANGE, add(4, server_addr(4)));
        assert!(matches!(
            registered,
            Reply::Outcome(Outcome::Value(Some(_)))
        ));
        cluster.write_first_range(&Bytes::from_static(b"k0"), 16);
        hand(&mut cluster, FIRST_RANGE, leader);
        hand(&mut cluster, ROOT_RANGE, leader);
        let mut voters = vec![leader, near, 4];
        voters.sort_unstable();
        assert_eq!(
            cluster.call(FIRST_RANGE, Command::Change { voters }),
            done()
        );
        cluster.sim.run_for(Duration::from_secs(2));

        crash(&mut cluster, 4);
        let node = machine(&cluster, 4);
        let cut = (machine(&cluster, leader), machine(&cluster, far));
        cluster.sim.block(cut.0, cut.1);
        cluster.sim.run_for(Duration::from_secs(1));
        assert_eq!(raft::leader_of_range(&cluster.sim, ROOT_RANGE), leader);
        let from = cluster.sim.trace_len();
        let begun = cluster.sim.now();
        if let Some(lost) = lost {
            for server in [leader, near] {
                let server = machine(&cluster, server);
                cluster.sim.block(server, node);
            }
            come_back(&mut cluster, 4);
            cluster.sim.run_for(lost);
            cluster.sim.heal();
            cluster.sim.block(cut.0, cut.1);
        } else {
            come_back(&mut cluster, 4);
        }
        cluster.sim.run_for(Duration::from_secs(10));
        assert_eq!(raft::leader_of_range(&cluster.sim, ROOT_RANGE), leader);
        let run = run_of(&cluster, 4);
        let asked: Vec<(u64, u64)> = cluster
            .sim
            .trace_from(from)
            .into_iter()
            .filter(|record| record.node == Some(node))
            .filter_map(|record| {
                let TraceEvent::MessageSent { to, payload, .. } = record.event else {
                    return None;
                };
                let sent = RangedRequest::decode(payload).ok()?;
                (sent.range == RangeId(ROOT_RANGE)
                    && sent.request.client == meta_client(ServerId(4)))
                .then(|| {
                    let server = if to == at {
                        far
                    } else {
                        (1..=3)
                            .find(|server| server_addr(*server) == to)
                            .expect("a server")
                    };
                    let after = record.at - begun;
                    (u64::try_from(after.as_millis()).expect("small"), server)
                })
            })
            .collect();
        let blocks = granted(&cluster, 4, run).len();
        let reached = answered(&cluster, 4, ROOT_RANGE, from)
            .iter()
            .any(|answer| matches!(answer, Reply::Outcome(_)));
        hand(&mut cluster, FIRST_RANGE, 4);
        let in_the_cut = split(&mut cluster, 4, "k1");
        cluster.sim.heal();
        cluster.sim.run_for(Duration::from_secs(1));
        let healed = split(&mut cluster, 4, "k05");
        (asked, blocks, reached, in_the_cut, healed)
    }

    fn show(name: &str, what: &(Vec<(u64, u64)>, usize, bool, Reply, Reply)) {
        let (asked, blocks, reached, in_the_cut, healed) = what;
        let of = |server| asked.iter().filter(|(_, to)| *to == server).count();
        println!(
            "REVIEW cluster {name}: {} questions, 1:{} 2:{} 3:{}, {blocks} blocks granted, one reached it: {reached}, split in the cut {in_the_cut:?}, after the heal {healed:?}, first {:?}",
            asked.len(),
            of(1),
            of(2),
            of(3),
            asked.iter().take(12).collect::<Vec<_>>()
        );
    }

    /// Server 3 leads, 2 is near and names it, 1 is far and knows no leader. Nothing is lost.
    #[test]
    fn review_cluster_a_refill_finds_the_leader_that_a_near_voter_names() {
        let old = far_voter(&[OUTLIVES, TWICE], 3, 2, 1, None);
        show("near 2 names 3, as it was", &old);
        let new = far_voter(&[], 3, 2, 1, None);
        show("near 2 names 3, as it stands", &new);
        assert_eq!((new.2, new.3), (true, done()));
    }

    /// Server 2 leads, 1 is near and names it, 3 is far and knows no leader. The answers of the
    /// first 210 ms are lost.
    #[test]
    fn review_cluster_a_refill_finds_the_leader_after_two_lost_answers() {
        let lost = Some(Duration::from_millis(210));
        let old = far_voter(&[OUTLIVES, TWICE], 2, 1, 3, lost);
        show("near 1 names 2, as it was", &old);
        let new = far_voter(&[], 2, 1, 3, lost);
        show("near 1 names 2, as it stands", &new);
        assert_eq!((new.2, new.3), (true, done()));
    }
}
