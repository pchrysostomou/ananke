//! Nodes beyond the three that founded the cluster (D-327). Each node has a line for each of them in `NODE`, by the
//! words of that node itself or of a member, and hears it by the store on that line alone. Range 0 holds the names.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{Clock, Environment, Network, Socket, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::types::ServerId;
use ananke_shard::client::RangedRequest;
use ananke_shard::identity::head::{Kind, Take};
use ananke_shard::identity::named::name;
use ananke_shard::identity::{Identity, Named, Variant};
use ananke_shard::range::RangeId;
use bytes::Bytes;

use super::replacing::{has_its_place, person};
use super::{FOUNDED, SECOND, starts, until};
use crate::identity::{FOUNDING, found_by, founder, member, process, store};
use crate::raft::{self, client_addr, server_addr};
use crate::ranges::fixture::{self, Cluster};
use crate::ranges::{FIRST_RANGE, ROOT_RANGE};

/// When node 5 starts, where there is one: node 4 has all its answers from the three by then, and nobody tells it of node
/// 5 but that node itself.
const LATER: Duration = Duration::from_secs(4);

/// The three and the nodes up to `last`, which range 0 has by their names. Each goes by `rules`.
fn cluster(seed: u64, rules: Variant, last: u64) -> Cluster {
    let configs = (1..=last).map(fixture::config);
    let mut cluster = Cluster::with_sim(SimConfig::new(seed), configs, |sim, at, config| {
        let env = sim.env(at);
        env.clone().spawn("node", async move {
            let written = found_by(env.clone(), &config, rules).await;
            written.expect("the disk takes it");
            if config.id.0 == 5 {
                env.clock().sleep(LATER).await;
            }
            process(env, config, rules).await;
        });
    });
    cluster.named = true;
    if last > 4 {
        cluster.sim.run_for(LATER);
    }
    for id in 4..=last {
        let at = name(ServerId(id));
        let answer = cluster.call(ROOT_RANGE, fixture::add(id, at));
        let record = Outcome::Value(Some(at.to_string().into()));
        assert_eq!(answer, Reply::Outcome(record), "seed {seed}: node {id}");
    }
    cluster
}

fn put(value: &'static [u8]) -> Command {
    Command::Put {
        key: Bytes::from_static(b"k0"),
        value: Bytes::from_static(value),
    }
}

/// [`cluster`] up to node `last`. Its first range goes to each of `voters` in turn, and node 3 leads it.
fn on(seed: u64, rules: Variant, last: u64, voters: &[[u64; 3]]) -> Cluster {
    let mut cluster = cluster(seed, rules, last);
    let done = Reply::Outcome(Outcome::Done);
    assert_eq!(cluster.call(FIRST_RANGE, put(b"before")), done);
    if raft::leader_of_range(&cluster.sim, FIRST_RANGE) != 3 {
        let handed = cluster.call(FIRST_RANGE, Command::Transfer { to: 3 });
        assert_eq!(handed, done, "seed {seed}: node 3 is to lead");
        cluster.sim.run_for(Duration::from_secs(1));
    }
    for voters in voters.iter().map(Vec::from) {
        let changed = cluster.call(FIRST_RANGE, Command::Change { voters });
        assert_eq!(changed, done, "seed {seed}: a voter for another");
        cluster.sim.run_for(Duration::from_secs(2));
    }
    cluster
}

/// [`cluster`] of five, whose first range is on nodes 3, 4 and 5.
fn on_three_four_five(seed: u64, rules: Variant) -> Cluster {
    on(seed, rules, 5, &[[2, 3, 4], [3, 4, 5]])
}

/// Nodes 4 and 5 after a loss of all power.
#[derive(Clone, Debug)]
pub struct Alone {
    /// How long they were back alone until one of them led the range on nodes 3, 4 and 5.
    pub led: Option<Duration>,
    /// What a client read there then.
    pub read: Option<Reply>,
    /// Which of the others had heard node 4 at its new address five seconds after they were back too.
    pub heard: Vec<u64>,
}

/// All power goes, and nodes 4 and 5 alone come back, node 4 at address 14, which no file but its own has. They are two
/// of the three voters of a range. Range 0 is on nodes 1, 2 and 3, so nobody can ask it. Then the others come back.
///
/// # Panics
///
/// A step before the loss of power fails.
#[must_use]
pub fn alone(seed: u64, rules: Variant) -> Alone {
    let mut cluster = on_three_four_five(seed, rules);
    let nodes = [1, 2, 3, 4, 5].map(|id| cluster.node(id));
    for (at, _) in &nodes {
        cluster.sim.crash(*at);
    }
    cluster.sim.run_for(Duration::from_secs(1));
    let place = |id| if id == 4 { 14 } else { id };
    let back = |cluster: &mut Cluster, id: u64| {
        let (at, mut config) = nodes[usize::try_from(id - 1).expect("small")].clone();
        config.listen = server_addr(place(id));
        cluster.sim.restart(at);
        starts(&cluster.sim, at, config, rules);
    };
    back(&mut cluster, 4);
    back(&mut cluster, 5);
    let from = cluster.sim.now();
    let mark = cluster.sim.trace_len();
    let leads = |record: &TraceRecord| match record.event {
        TraceEvent::RaftLeader { server, range, .. } => range == FIRST_RANGE && server > 3,
        _ => false,
    };
    let led = until(&mut cluster.sim, leads);
    let read = led.map(|_| {
        let records = cluster.sim.trace_from(mark);
        let last = records.iter().rev().find_map(|record| match record.event {
            TraceEvent::RaftLeader { server, .. } if leads(record) => Some(server),
            _ => None,
        });
        let at = server_addr(place(last.expect("one leads")));
        let key = Bytes::from_static(b"k0");
        cluster.call_at(FIRST_RANGE, Command::Get { key }, at)
    });
    let mark = cluster.sim.trace_len();
    for id in [1, 2, 3] {
        back(&mut cluster, id);
    }
    cluster.sim.run_for(Duration::from_secs(5));
    let records = cluster.sim.trace_from(mark);
    let hears = |id: &u64| {
        records.iter().any(|record| {
            matches!(record.event, TraceEvent::NodeHears { node, from: 4, at, .. }
                if node == *id && at == server_addr(14))
        })
    };
    Alone {
        led: led.map(|at| at.duration_since(from)),
        read,
        heard: [1, 2, 3].into_iter().filter(hears).collect(),
    }
}

/// A second store of node 4 beside the first.
#[derive(Clone, Debug)]
pub struct TwoStores {
    /// Which stores of node 4 each other node came to hear from the second one's first packet on, in this order.
    pub heard: BTreeMap<u64, Vec<u64>>,
    /// How long after that packet the process of the first store had ended for it.
    pub ended: Option<Duration>,
    /// What a client heard that wrote at the end.
    pub wrote: Reply,
}

/// The first store of node 4 votes in a range with nodes 3 and 5. Another machine has a second store for the same number,
/// with the count `count`, and speaks to each of the others every 200 ms: it has no server, so it says nothing else.
///
/// # Panics
///
/// A step before the second store speaks fails.
#[must_use]
pub fn two_stores(seed: u64, rules: Variant, count: u64) -> TwoStores {
    let mut cluster = on_three_four_five(seed, rules);
    let second = cluster.sim.add_node();
    let (env, mut config) = (cluster.sim.env(second), cluster.node(4).1);
    config.listen = server_addr(6);
    let mut node = member(&config);
    // It has nobody who asks the three for it where node 5 is.
    node.peers.extend(member(&cluster.node(5).1).peers);
    (node.count, node.store) = (count, SECOND);
    let listed = node.peers.get_mut(&4).expect("its own line");
    (listed.count, listed.store) = (count, SECOND);
    let (from, mark) = (cluster.sim.now(), cluster.sim.trace_len());
    env.clone().spawn("speaks", async move {
        let is = Identity::new(&config, node, Variant::Correct).expect("three nodes");
        let sock = env.net().bind(config.listen).await.expect("a socket");
        let sock = Arc::new(Named::node(env.clone(), sock, is));
        let hears = sock.clone();
        env.spawn("hears", async move { while hears.next().await.is_ok() {} });
        let key = Bytes::from_static(b"k0");
        let asks = RangedRequest {
            range: RangeId(FIRST_RANGE),
            generation: 1,
            request: Request {
                client: (1 << 62) | 77,
                seq: 1,
                command: Command::Get { key },
            },
        };
        loop {
            for id in [1, 2, 3, 5] {
                let _ = sock.send(name(ServerId(id)), asks.encode()).await;
            }
            env.clock().sleep(Duration::from_millis(200)).await;
        }
    });
    cluster.sim.run_for(Duration::from_secs(20));
    let mut heard: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    let records = cluster.sim.trace_from(mark);
    for record in &records {
        if let TraceEvent::NodeHears {
            node,
            from: 4,
            store,
            ..
        } = record.event
        {
            heard.entry(node).or_default().push(store);
        }
    }
    let first = cluster.node(4).0;
    let words = "another disk has taken the place of this one";
    let ends = |record: &&TraceRecord| {
        record.node == Some(first)
            && matches!(&record.event, TraceEvent::RaftServerFailed { server: 4, reason } if reason.contains(words))
    };
    let ended = records
        .iter()
        .find(ends)
        .map(|it| it.at.duration_since(from));
    TwoStores {
        heard,
        ended,
        wrote: cluster.call(FIRST_RANGE, put(b"after")),
    }
}

/// The number of the first store of node `id`.
#[must_use]
pub fn first_store(id: u64) -> u64 {
    store(id)
}

/// Node 3 loses its disk, and a person orders `replace 3` at a blank machine, while nodes 1 and 2 have node 4 on file.
/// Gives after how many seconds node 3 is a member, a minute at most, and whom its `NODE` has by then.
///
/// # Panics
///
/// A step before the disk is lost fails.
#[must_use]
pub fn replaced_beside_a_fourth(seed: u64, rules: Variant) -> Option<(u64, Vec<u64>)> {
    let mut cluster = cluster(seed, rules, 4);
    cluster.sim.run_for(FOUNDED);
    let (at, mut config) = cluster.node(3);
    cluster.sim.crash(at);
    config.listen = server_addr(13);
    for (_, there) in config.servers.iter_mut().filter(|(id, _)| id.0 == 3) {
        *there = server_addr(13);
    }
    let new = cluster.sim.add_node();
    let env = cluster.sim.env(new);
    let mark = cluster.sim.trace_len();
    env.clone()
        .spawn("node", founder(env, config, FOUNDING, rules));
    let operator = cluster.operator();
    let types = Arc::new(AtomicBool::new(true));
    let person = person(operator.clone(), client_addr(13), server_addr(13), 3, types);
    operator.spawn("person", person);
    (1..=60).find_map(|second| {
        cluster.sim.run_for(Duration::from_secs(1));
        let records = cluster.sim.trace_from(mark);
        let landed = records.iter().find(|record| has_its_place(3)(record))?;
        let TraceEvent::NodeWritten { known, .. } = &landed.event else {
            return None;
        };
        Some((second, known.clone()))
    })
}

/// What came of a new store of node 3 that node 2 alone has taken, and that nodes 1 and 3 have refused.
#[derive(Clone, Debug)]
pub struct Refused {
    /// Why the old node 3 ended, if it did.
    pub ended: Option<String>,
    /// Which store of each of the three node 4 has on file and hears anything of, behind a start at the end. That can be an
    /// answer alone.
    pub hears: BTreeMap<u64, u64>,
    /// What a client heard within three seconds that wrote in the range on nodes 2, 3 and 4 then.
    pub wrote: Option<Reply>,
    /// Whether node 4 then commits what nobody had committed before its start. So it hears the server of another one.
    pub commits: bool,
}

/// Node 4 votes in a range with nodes 2 and 3. Nodes 2 and 4 are cut off from the two others, and a second store of node 3
/// gets its place at node 2 alone: the test's hand sends that one `Take`. Node 4 hears of it there. Then a person orders
/// `replace 2` on the other side, and nodes 1 and 3 take the new store of node 2. So the first one has another disk in its
/// place, and what it says of node 3 is refused. At last all hear each other again, and node 4 starts once more.
///
/// # Panics
///
/// A step before all hear each other again fails.
#[must_use]
pub fn refused(seed: u64, rules: Variant) -> Refused {
    let mut cluster = on(seed, rules, 4, &[[2, 3, 4]]);
    let [one, two, three, four] = [1, 2, 3, 4].map(|id| cluster.node(id));
    let (taker, new) = (cluster.sim.add_node(), cluster.sim.add_node());
    let (here, there) = ([two.0, four.0, taker], [one.0, three.0, new]);
    cluster.sim.partition(&here, &there);
    let (env, mut config) = (cluster.sim.env(taker), three.1);
    config.listen = server_addr(13);
    let mut node = member(&config);
    (node.count, node.store) = (2, SECOND);
    let listed = node.peers.get_mut(&3).expect("its own line");
    (listed.count, listed.store) = (2, SECOND);
    env.clone().spawn("takes", async move {
        let is = Identity::new(&config, node, Variant::Correct).expect("three nodes");
        let sock = env.net().bind(config.listen).await.expect("a socket");
        let sock = Named::node(env.clone(), sock, is);
        let take = Take {
            question: 1,
            gone: false,
        };
        for _ in 0..5 {
            let body = take.encode();
            let _ = sock.say(server_addr(2), Kind::Take, store(2), &body).await;
            env.clock().sleep(Duration::from_millis(200)).await;
        }
    });
    cluster.sim.run_for(Duration::from_secs(5));
    let mut config = two.1;
    config.listen = server_addr(12);
    for (_, there) in config.servers.iter_mut().filter(|(id, _)| id.0 == 2) {
        *there = server_addr(12);
    }
    let (env, mark) = (cluster.sim.env(new), cluster.sim.trace_len());
    env.clone()
        .spawn("node", founder(env, config, FOUNDING, rules));
    let operator = cluster.operator();
    let types = Arc::new(AtomicBool::new(true));
    let person = person(operator.clone(), client_addr(12), server_addr(12), 2, types);
    operator.spawn("person", person);
    let placed = (1..=60).any(|_| {
        cluster.sim.run_for(Duration::from_secs(1));
        cluster.sim.trace_from(mark).iter().any(has_its_place(2))
    });
    assert!(
        placed,
        "seed {seed}: node 2 has no new store after a minute"
    );
    cluster.sim.heal();
    cluster.sim.run_for(Duration::from_secs(20));
    let ended = cluster.sim.trace_from(mark);
    let ended = ended.iter().find_map(|record| match &record.event {
        TraceEvent::RaftServerFailed { server: 3, reason } if record.node == Some(three.0) => {
            Some(reason.clone())
        }
        _ => None,
    });
    let committed = |records: &[TraceRecord], by: &dyn Fn(u64) -> bool| {
        let all = records.iter().filter_map(|record| match record.event {
            TraceEvent::RaftCommit {
                server,
                range: FIRST_RANGE,
                index,
                ..
            } if by(server) => Some(index),
            _ => None,
        });
        all.max().unwrap_or(0)
    };
    let before = committed(&cluster.sim.trace_from(0), &|_| true);
    let mark = cluster.sim.trace_len();
    cluster.sim.crash(four.0);
    cluster.sim.restart(four.0);
    starts(&cluster.sim, four.0, four.1, rules);
    cluster.sim.run_for(Duration::from_secs(5));
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let at = server_addr(if leader == 2 { 12 } else { leader });
    let (_, answer) = cluster.send_at(FIRST_RANGE, put(b"after"), at);
    cluster.sim.run_for(Duration::from_secs(3));
    let records = cluster.sim.trace_from(mark);
    let hears = records.iter().filter_map(|record| match record.event {
        TraceEvent::NodeHears {
            node: 4,
            from,
            store,
            ..
        } => Some((from, store)),
        _ => None,
    });
    let wrote = answer.lock().expect("the client does not panic").take();
    Refused {
        ended,
        hears: hears.collect(),
        wrote,
        commits: committed(&records, &|server| server == 4) > before,
    }
}
