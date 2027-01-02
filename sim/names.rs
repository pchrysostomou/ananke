//! Nodes that know each other by names, and packets that say which store they are for (ananke#43).
//!
//! Six courses, each driven by hand on a network that loses nothing, so that every seed comes to what
//! its course is about. The seed changes how long each packet and each write takes, and the elections.
//!
//! - [`exchanged`]: two nodes exchange their addresses while a yes to a vote is under way.
//! - [`first_states`]: files that differ in addresses alone, at a founding and at a re-seed.
//! - [`to_the_end`]: the node of a dropped replica asks for its descriptor, and a leader looks up where
//!   another node is.
//! - [`moved`]: each node gets another address, which its own file alone has.
//! - [`stuck`]: a node cannot write down where another one is.
//! - [`rebuilt`]: a node whose store was built anew hears its leader in packets that name that store.
// D-308, D-311, D-312

pub mod beyond;
pub mod replacing;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Refused, Sim, SimConfig, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, RangeRemovedCause, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_raft::invariants::election_safety;
use ananke_raft::message::Message;
use ananke_raft::store::mark_store_lost;
use ananke_raft::types::ServerId;
use ananke_shard::client::CollectionRead;
use ananke_shard::generation_dir;
use ananke_shard::identity::Variant;
use ananke_shard::identity::head::{Head, Kind, Read};
use ananke_shard::identity::named::name;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use ananke_storage::{Engine, EngineConfig};
use bytes::Bytes;

use crate::identity::{found_by, found_with, member, process};
use crate::raft::{self, server_addr};
use crate::ranges::fixture::{self, Cluster};
use crate::ranges::{FIRST_RANGE, ROOT_RANGE};
use crate::reseed::server_config;

/// How long a founding is given, and the read of a disk.
const FOUNDED: Duration = Duration::from_secs(2);

/// How often the network keeps a second delivery of what is under way: less than any packet needs.
const STEP: Duration = Duration::from_micros(50);

/// Longer than any packet is under way.
const UNDER_WAY: Duration = Duration::from_millis(5);

/// How long a course waits for what has to happen.
const WAITS: Duration = Duration::from_secs(10);

/// The file of node `id`, which has each node at the address of node `at(id)`.
fn file(id: u64, at: impl Fn(u64) -> u64) -> ServerConfig {
    let mut config = server_config(id, Variants::default(), NodeVariants::correct());
    for (server, place) in &mut config.servers {
        *place = server_addr(at(server.0));
    }
    config.listen = server_addr(at(id));
    config
}

/// Leaves the disk of `at` as an `init` that has ended does.
fn founds(sim: &Sim, at: NodeId, config: &ServerConfig, rules: Variant) {
    let (env, config) = (sim.env(at), config.clone());
    env.clone().spawn("found", async move {
        let written = found_by(env, &config, rules).await;
        written.expect("the disk takes it");
    });
}

fn starts(sim: &Sim, at: NodeId, config: ServerConfig, rules: Variant) {
    let env = sim.env(at);
    env.clone().spawn("node", process(env, config, rules));
}

/// The ranges that `server` came to lead in these records, and the term of the last time.
fn led(records: &[TraceRecord], of: u64) -> BTreeMap<u64, u64> {
    let leads = |record: &TraceRecord| match record.event {
        TraceEvent::RaftLeader {
            server,
            range,
            term,
            ..
        } if server == of => Some((range, term)),
        _ => None,
    };
    records.iter().filter_map(leads).collect()
}

/// Two nodes that exchanged their addresses.
#[derive(Clone, Debug)]
pub struct Exchanged {
    /// The seed.
    pub seed: u64,
    /// The ranges that the first leader led on a yes of the third node, and the term of each.
    pub before: BTreeMap<u64, u64>,
    /// How many packets to it came a second time, when node 2 had its address.
    pub late: usize,
    /// The ranges that node 2 came to lead with nobody else up, and the term of each.
    pub alone: BTreeMap<u64, u64>,
    /// The nodes that commit in the first user range once all three are back.
    pub commit: BTreeSet<u64>,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

impl Exchanged {
    /// What the check of the elections finds: two leaders in one term of one range.
    #[must_use]
    pub fn two_leaders(&self) -> Option<String> {
        election_safety(crate::traced(&self.records)).err()
    }
}

/// Nodes 1 and 3 elect while node 2 is not up yet, and the network keeps a second delivery of all that is
/// under way between them until one of them leads the first user range. Then all power goes. The leader and
/// node 2 exchange their addresses, in their own files, and node 2 is up first, alone. It has asked for
/// votes in the terms that the leader has had when the second delivery of the yes comes, to its address.
/// Later the two others are back. The third node's file has the old addresses.
///
/// # Panics
///
/// Two of the three elect nobody.
#[must_use]
pub fn exchanged(seed: u64, rules: Variant) -> Exchanged {
    let mut sim = Sim::with_panic_decoder(SimConfig::new(seed), &ananke_shard::frame::studio);
    let nodes = [1, 2, 3].map(|_| sim.add_node());
    let machine = |id: u64| nodes[id as usize - 1];
    let same = |id| id;
    for id in 1..=3 {
        founds(&sim, machine(id), &file(id, same), rules);
    }
    sim.run_for(FOUNDED);
    for id in [1, 3] {
        starts(&sim, machine(id), file(id, same), rules);
    }
    let (mut seen, until) = (sim.trace_len(), sim.now() + WAITS);
    let first = loop {
        assert!(sim.now() < until, "seed {seed}: two of the three elect");
        sim.run_for(STEP);
        sim.copy_frames(machine(1), machine(3));
        sim.copy_frames(machine(3), machine(1));
        let fresh = sim.trace_from(seen);
        seen += fresh.len();
        let leads = |id: &u64| led(&fresh, *id).contains_key(&FIRST_RANGE);
        if let Some(first) = [1, 3].into_iter().find(leads) {
            break first;
        }
    };
    let third = 4 - first;
    let before = led(&sim.trace(), first);
    for id in [first, third] {
        sim.crash(machine(id));
    }
    let other = move |id| match id {
        2 => first,
        _ if id == first => 2,
        _ => id,
    };
    let mark = sim.trace_len();
    starts(&sim, machine(2), file(2, other), rules);
    // Every replica of it has asked for votes by then, and asks again until it hears of a leader.
    sim.run_for(FOUNDED + raft::election_max() * 2);
    let late = sim.release_frames(machine(third), machine(first));
    sim.run_for(Duration::from_secs(1));
    let alone = led(&sim.trace()[mark..], 2);
    let mark = sim.trace_len();
    for id in [first, third] {
        sim.restart(machine(id));
    }
    starts(&sim, machine(first), file(first, other), rules);
    starts(&sim, machine(third), file(third, same), rules);
    sim.run_for(WAITS);
    let records = sim.trace();
    let commits = |record: &TraceRecord| match record.event {
        TraceEvent::RaftCommit { server, range, .. } if range == FIRST_RANGE => Some(server),
        _ => None,
    };
    Exchanged {
        seed,
        before,
        late,
        alone,
        commit: records[mark..].iter().filter_map(commits).collect(),
        records,
    }
}

/// What an engine holds: its keys and values.
pub type State = BTreeMap<Bytes, Bytes>;

/// What node 1 has of the cluster's first state, by two files that differ in addresses alone.
#[derive(Clone, Debug)]
pub struct FirstStates {
    /// At a founding by each of the two.
    pub founded: [State; 2],
    /// Of the same keys, by the second one at a re-seed of the node that the first one founded. A re-seed
    /// writes marks of its own beside them.
    pub again: State,
}

/// Node 1 founds by two files, on two machines, and nobody else is up. Then the first machine's store is
/// lost, its file is now the second one, and it re-seeds.
#[must_use]
pub fn first_states(seed: u64, rules: Variant) -> FirstStates {
    let mut sim = Sim::with_panic_decoder(SimConfig::new(seed), &ananke_shard::frame::studio);
    let machines = [sim.add_node(), sim.add_node()];
    let files = [file(1, |id| id), file(1, |id| id + 10)];
    for (at, file) in machines.iter().zip(&files) {
        founds(&sim, *at, file, rules);
    }
    sim.run_for(FOUNDED);
    let [_, moved] = files;
    let dir = moved.engine.dir.clone();
    let founded = machines.map(|at| on_disk(&mut sim, at, &dir));
    let env = sim.env(machines[0]);
    let lost = dir.clone();
    env.clone().spawn("node", async move {
        let marked = mark_store_lost(&env, &lost, "the scenario lost this node's store").await;
        marked.expect("the store's directory is there");
        process(env, moved, rules).await;
    });
    sim.run_for(FOUNDED);
    let mut again = on_disk(&mut sim, machines[0], &generation_dir(&dir, 1));
    again.retain(|key, _| founded[0].contains_key(key));
    FirstStates { founded, again }
}

/// What the engine at `dir` holds, read after a loss of power. The node is up again and does nothing.
fn on_disk(sim: &mut Sim, at: NodeId, dir: &Path) -> State {
    let found: Arc<Mutex<Option<State>>> = Arc::default();
    sim.crash(at);
    sim.restart(at);
    let (env, out, dir) = (sim.env(at), found.clone(), dir.to_path_buf());
    env.clone().spawn("reads the disk", async move {
        let opened = Engine::open(env, EngineConfig::new(dir)).await;
        let (engine, _) = opened.expect("an engine");
        let (version, last) = (engine.snapshot(), [0xff; 16]);
        let scanned = engine.scan(&[][..]..&last[..], &version).await;
        let scanned = scanned.expect("it reads");
        *out.lock().expect("the read") = Some(scanned.into_iter().collect());
    });
    sim.run_for(FOUNDED);
    sim.crash(at);
    sim.restart(at);
    let state = found.lock().expect("the read").take();
    state.expect("the disk is read in time")
}

/// What has ended of what a node asks another one, which it knows by a name.
#[derive(Clone, Debug)]
pub struct Ended {
    /// The seed.
    pub seed: u64,
    /// How long after its start a node had collected the replica that its range had dropped.
    pub collected: Option<Duration>,
    /// How long after the order a node had its copy whose address range 0 alone has.
    pub looked_up: Option<Duration>,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

/// Five founded nodes, and nodes 4 and 5 are beyond the three. While one of the three is down, node 4 takes
/// its place in the first user range. The node comes back by `rules`, and its replica is to be collected.
/// Then node 4, which goes by `rules` too, leads that range and is told to add node 5: only range 0 knows
/// where that is. Every other node is the right one, so each of the two questions is asked.
///
/// # Panics
///
/// A step before one of the two questions fails.
#[must_use]
pub fn to_the_end(seed: u64, rules: Variant) -> Ended {
    let configs = (1..=5).map(|id| {
        let mut config = fixture::config(id);
        config.raft.snapshot_threshold = 4;
        config
    });
    let mut cluster = Cluster::with_sim(SimConfig::new(seed), configs, |sim, at, config| {
        let env = sim.env(at);
        let rules = if config.id.0 == 4 {
            rules
        } else {
            Variant::Correct
        };
        env.clone().spawn("node", async move {
            let written = found_by(env.clone(), &config, rules).await;
            written.expect("the disk takes it");
            process(env, config, rules).await;
        });
    });
    cluster.named = true;
    let done = Reply::Outcome(Outcome::Done);
    for id in [4, 5] {
        // D-327: range 0 holds the name of every node.
        let at = name(ServerId(id));
        let answer = cluster.call(ROOT_RANGE, fixture::add(id, at));
        let record = Outcome::Value(Some(at.to_string().into()));
        assert_eq!(answer, Reply::Outcome(record), "seed {seed}: node {id}");
    }
    cluster.write_first_range(&Bytes::from_static(b"k0"), 8);
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    let dropped = leader % 3 + 1;
    let (at, config) = cluster.node(dropped);
    cluster.sim.crash(at);
    cluster.sim.run_for(Duration::from_secs(2));
    let voters = vec![leader, 6 - leader - dropped, 4];
    let changed = cluster.call(FIRST_RANGE, Command::Change { voters });
    assert_eq!(changed, done, "seed {seed}: node 4 for node {dropped}");
    cluster.sim.run_for(Duration::from_secs(2));

    let back = cluster.sim.now();
    cluster.sim.restart(at);
    starts(&cluster.sim, at, config, rules);
    let collected = until(&mut cluster.sim, |record| {
        let cause = match record.event {
            TraceEvent::RangeRemoved { range, cause, .. } if range == FIRST_RANGE => cause,
            _ => return false,
        };
        record.node == Some(at) && cause == RangeRemovedCause::Collected
    });

    let handed = cluster.call(FIRST_RANGE, Command::Transfer { to: 4 });
    assert_eq!(handed, done, "seed {seed}: node 4 is to lead");
    cluster.sim.run_for(Duration::from_secs(1));
    let leads = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    assert_eq!(leads, 4, "seed {seed}: node 4 leads");
    let order = cluster.sim.now();
    let voters = vec![leader, 4, 5];
    let _ = cluster.send_at(FIRST_RANGE, Command::Change { voters }, server_addr(4));
    let copied = until(&mut cluster.sim, |record| {
        matches!(record.event, TraceEvent::RaftSnapshot { server: 5, range, taken: false, .. }
            if range == FIRST_RANGE)
    });
    Ended {
        seed,
        collected: collected.map(|at| at.duration_since(back)),
        looked_up: copied.map(|at| at.duration_since(order)),
        records: cluster.sim.trace(),
    }
}

/// What nodes that moved know of each other.
#[derive(Clone, Debug)]
pub struct Moved {
    /// Who heard node 1 at its new address before any timer of an election can have run out there.
    pub soon: BTreeSet<u64>,
    /// Whom node 1 thought to be at an address where it was told of another one, and that one.
    pub wrong: Vec<(u64, u64)>,
    /// Who heard whom at its last address within three seconds, after a loss of all power.
    pub heard: BTreeSet<(u64, u64)>,
    /// What the key has at the end that was written while node 1 was away. None where somebody was not heard.
    pub read: Option<Reply>,
    /// How often a node said of another that it runs on an older copy of its disk. None does.
    pub older: usize,
}

/// Three nodes in a cluster, each a process that goes by `rules`.
fn cluster(seed: u64, rules: Variant) -> Cluster {
    cluster_of(seed, rules, NodeVariants::correct())
}

/// [`cluster`], with nodes that are wrong in these ways.
fn cluster_of(seed: u64, rules: Variant, nodes: NodeVariants) -> Cluster {
    let configs = [1, 2, 3].map(|id| {
        let mut config = file(id, |id| id);
        config.node = nodes;
        config
    });
    let mut cluster = Cluster::with_sim(SimConfig::new(seed), configs, |sim, at, config| {
        let env = sim.env(at);
        env.clone().spawn("node", async move {
            let written = found_by(env.clone(), &config, rules).await;
            written.expect("the disk takes it");
            process(env, config, rules).await;
        });
    });
    cluster.named = true;
    cluster
}

/// The three move, and of a node's new address no file but its own knows, but that node 2 knows node 3's.
///
/// 1. Node 1 leads, and the network keeps a second delivery of what it sends. All power goes, and node 1 comes
///    back last and at address 11. The others hear its question.
/// 2. Node 1 is away, and what it sent before the move comes a second time.
/// 3. Node 3 comes back at address 13, cut off from node 2 at first. Then node 2 comes back at 3, where node 3
///    was. A client writes.
/// 4. Node 1 is back and cut off from node 3 at first. Its file and its `NODE` have node 3 at address 3.
/// 5. All power goes, and all are back.
#[must_use]
pub fn moved(seed: u64, rules: Variant) -> Moved {
    let mut cluster = cluster(seed, rules);
    let [one, two, three] = [1, 2, 3].map(|id| cluster.node(id).0);
    let put = |value| Command::Put {
        key: Bytes::from_static(b"k0"),
        value: Bytes::from_static(value),
    };
    let done = Reply::Outcome(Outcome::Done);
    assert_eq!(cluster.call(FIRST_RANGE, put(b"before")), done);
    if raft::leader_of_range(&cluster.sim, FIRST_RANGE) != 1 {
        let handed = cluster.call(FIRST_RANGE, Command::Transfer { to: 1 });
        assert_eq!(handed, done, "seed {seed}: node 1 is to lead");
        cluster.sim.run_for(Duration::from_secs(1));
    }
    let until = cluster.sim.now() + raft::ELECTION_MIN;
    while cluster.sim.now() < until {
        cluster.sim.run_for(STEP);
        cluster.sim.copy_frames(one, two);
        cluster.sim.copy_frames(one, three);
    }

    // The address of each node, and what the file of node `own` has.
    let place = |id: u64| [11, 3, 13][id as usize - 1];
    let its_file = |own: u64| {
        file(own, |id| {
            let knows = id == own || (own, id) == (2, 3);
            if knows { place(id) } else { id }
        })
    };
    let comes = |sim: &mut Sim, at, config| {
        sim.crash(at);
        sim.restart(at);
        starts(sim, at, config, rules);
    };
    let cut = |sim: &mut Sim, a, b| {
        sim.block(a, b);
        sim.block(b, a);
    };
    // What was on its way is lost with the power. Else a node hears after its start who sent before it.
    let power_goes = |sim: &mut Sim| {
        for at in [one, two, three] {
            sim.crash(at);
        }
        sim.run_for(UNDER_WAY);
    };
    let (sim, while_a_link_is_cut) = (&mut cluster.sim, Duration::from_millis(1500));
    power_goes(sim);
    comes(sim, two, file(2, |id| id));
    comes(sim, three, file(3, |id| id));
    sim.run_for(raft::ELECTION_MIN / 2);
    let mark = sim.trace_len();
    comes(sim, one, its_file(1));
    sim.run_for(raft::ELECTION_MIN);
    let soon = heard(&sim.trace_from(mark), place);
    sim.run_for(FOUNDED);

    sim.crash(one);
    // The late ones are the last that the two hear of it.
    sim.run_for(UNDER_WAY);
    sim.release_frames(one, two);
    sim.release_frames(one, three);
    sim.run_for(FOUNDED);

    cut(sim, two, three);
    comes(sim, three, its_file(3));
    sim.run_for(while_a_link_is_cut);
    sim.heal();
    sim.run_for(FOUNDED);
    comes(sim, two, its_file(2));
    sim.run_for(FOUNDED);
    let leads = raft::leader_of_range(sim, FIRST_RANGE);
    let at = server_addr(place(leads));
    assert_eq!(cluster.call_at(FIRST_RANGE, put(b"while"), at), done);

    let mark = cluster.sim.trace_len();
    let sim = &mut cluster.sim;
    cut(sim, one, three);
    comes(sim, one, its_file(1));
    sim.run_for(while_a_link_is_cut);
    let wrong = |record: &TraceRecord| match record.event {
        TraceEvent::NodeElsewhere {
            node: 1,
            thought,
            answers,
            ..
        } => Some((thought, answers)),
        _ => None,
    };
    sim.heal();
    sim.run_for(FOUNDED);
    let wrong = sim.trace_from(mark).iter().filter_map(wrong).collect();

    power_goes(sim);
    let mark = sim.trace_len();
    for (id, at) in [(1, one), (2, two), (3, three)] {
        comes(sim, at, its_file(id));
    }
    sim.run_for(Duration::from_secs(3));
    let heard = heard(&sim.trace_from(mark), place);
    let read = (heard.len() == 6).then(|| {
        let leads = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
        let key = Bytes::from_static(b"k0");
        cluster.call_at(FIRST_RANGE, Command::Get { key }, server_addr(place(leads)))
    });
    let soon = soon.into_iter().filter(|(_, of)| *of == 1);
    let older = |record: &&TraceRecord| matches!(record.event, TraceEvent::NodeOlder { .. });
    let older = cluster.sim.trace().iter().filter(older).count();
    Moved {
        older,
        soon: soon.map(|(who, _)| who).collect(),
        wrong,
        heard,
        read,
    }
}

/// Who heard which other node in these records where that one is by `place`. A node hears itself too.
fn heard(records: &[TraceRecord], place: impl Fn(u64) -> u64) -> BTreeSet<(u64, u64)> {
    let heard = |record: &TraceRecord| match record.event {
        TraceEvent::NodeHears { node, from, at, .. }
            if node != from && at == server_addr(place(from)) =>
        {
            Some((node, from))
        }
        _ => None,
    };
    records.iter().filter_map(heard).collect()
}

/// The disk of node 1 takes no new `NODE` when node 2 has started again. Then node 3 starts again, and asks node
/// 1 where it is. Gives why node 1 ended, and how many packets it sent afterwards.
#[must_use]
pub fn stuck(seed: u64) -> (Vec<String>, usize) {
    let mut cluster = cluster(seed, Variant::Correct);
    let one = cluster.node(1).0;
    cluster.write_first_range(&Bytes::from_static(b"k0"), 1);
    let disk = cluster.sim.env(one).fs().clone();
    disk.refuse_next(Refused::Create, |path| path.ends_with("NODE.new"));
    let mark = cluster.sim.trace_len();
    for id in [2, 3] {
        let (at, config) = cluster.node(id);
        cluster.sim.crash(at);
        cluster.sim.restart(at);
        starts(&cluster.sim, at, config, Variant::Correct);
        cluster.sim.run_for(FOUNDED);
    }
    let (mut why, mut sent) = (Vec::new(), 0);
    for record in cluster.sim.trace_from(mark) {
        match record.event {
            TraceEvent::RaftServerFailed { server: 1, reason } => why.push(reason),
            TraceEvent::MessageSent { .. } if record.node == Some(one) => {
                sent += usize::from(!why.is_empty());
            }
            _ => {}
        }
    }
    (why, sent)
}

/// Node 3 has lost its store, and its disk takes no mark for the engine that it builds instead. Gives why it
/// ended.
// D-314
#[must_use]
pub fn unmarked(seed: u64) -> Vec<String> {
    let mut cluster = cluster(seed, Variant::Correct);
    cluster.write_first_range(&Bytes::from_static(b"k0"), 1);
    let (at, config) = cluster.node(3);
    cluster.sim.crash(at);
    cluster.sim.run_for(UNDER_WAY);
    cluster.sim.restart(at);
    let (env, mark) = (cluster.sim.env(at), cluster.sim.trace_len());
    env.clone().spawn("node", async move {
        let dir = config.engine.dir.clone();
        let marked = mark_store_lost(&env, &dir, "the scenario lost this node's store").await;
        marked.expect("the store's directory is there");
        env.fs().refuse_next(Refused::Create, |path| {
            path.to_string_lossy().ends_with("-g1/RAFT-STORE.tmp")
        });
        process(env, config, Variant::Correct).await;
    });
    cluster.sim.run_for(FOUNDED);
    let why = |record: TraceRecord| match record.event {
        TraceEvent::RaftServerFailed { server: 3, reason } => Some(reason),
        _ => None,
    };
    let records = cluster.sim.trace_from(mark);
    records.into_iter().filter_map(why).collect()
}

/// Runs until something is traced from here on that `is` it, [`WAITS`] at most, and says when.
fn until(sim: &mut Sim, is: impl Fn(&TraceRecord) -> bool) -> Option<Instant> {
    let mark = sim.trace_len();
    since(sim, mark, Duration::from_millis(10), is)
}

/// [`until`], for what was traced from `mark` on, with a look at it each `step`.
fn since(
    sim: &mut Sim,
    mark: usize,
    step: Duration,
    is: impl Fn(&TraceRecord) -> bool,
) -> Option<Instant> {
    let (mut seen, end) = (mark, sim.now() + WAITS);
    while sim.now() < end {
        sim.run_for(step);
        let fresh = sim.trace_from(seen);
        seen += fresh.len();
        if let Some(record) = fresh.iter().find(|record| is(record)) {
            return Some(record.at);
        }
    }
    None
}

/// What a node with a store that was built anew has heard, and what it has asked.
#[derive(Clone, Debug)]
pub struct Rebuilt {
    /// The seed.
    pub seed: u64,
    /// By range: which kinds of appends the leaders sent it in the time that the course watches.
    pub words: BTreeMap<u64, BTreeSet<&'static str>>,
    /// What it asked meanwhile to find out whether a replica of its own was removed.
    pub asked: Vec<Command>,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

/// Three founded nodes that are written to. Node 3 loses its store and builds it anew. Once each leader has
/// told it that its loss is settled, all that they send it names the new store, their heartbeats too. The
/// course watches for more than ten of the longest election timeouts, after which a node asks about a
/// replica that no leader speaks to.
///
/// # Panics
///
/// A step before that fails.
#[must_use]
pub fn rebuilt(seed: u64) -> Rebuilt {
    const LOST: u64 = 3;
    let rules = Variant::Correct;
    let configs = (1..=3).map(fixture::config);
    let mut cluster = Cluster::with_sim(SimConfig::new(seed), configs, |sim, at, config| {
        let env = sim.env(at);
        env.clone().spawn("node", async move {
            let written = found_by(env.clone(), &config, rules).await;
            written.expect("the disk takes it");
            process(env, config, rules).await;
        });
    });
    cluster.named = true;
    cluster.write_first_range(&Bytes::from_static(b"k0"), 2);
    let (at, config) = cluster.node(LOST);
    cluster.sim.crash(at);
    cluster.sim.run_for(raft::election_max() * 4);
    cluster.sim.restart(at);
    let (env, dir) = (cluster.sim.env(at), config.engine.dir.clone());
    env.clone().spawn("node", async move {
        let marked = mark_store_lost(&env, &dir, "the scenario lost this node's store").await;
        marked.expect("the store's directory is there");
        process(env, config, rules).await;
    });
    // The leaders hear of the new store, and what they commit after that settles the loss.
    cluster.sim.run_for(FOUNDED);
    cluster.write_first_range(&Bytes::from_static(b"k0"), 2);
    let mark = cluster.sim.trace_len();
    cluster.sim.run_for(raft::election_max() * 25);
    let records = cluster.sim.trace();
    let mut words: BTreeMap<u64, BTreeSet<&'static str>> = BTreeMap::new();
    let mut asked = Vec::new();
    for record in &records[mark..] {
        let TraceEvent::MessageSent {
            from, to, payload, ..
        } = &record.event
        else {
            continue;
        };
        if *to == server_addr(LOST) {
            for (range, message) in raft::messages_of(payload) {
                let word = match message {
                    Message::AppendEntries { .. } => "a plain one",
                    Message::SettledAppend { .. } => "one that names the store",
                    _ => continue,
                };
                words.entry(range).or_default().insert(word);
            }
        } else if *from == server_addr(LOST)
            && let Ok(read) = CollectionRead::decode(raft::behind_the_head(payload))
        {
            asked.push(read.request.command);
        }
    }
    Rebuilt {
        seed,
        words,
        asked,
        records,
    }
}

/// The second store of node 3 in [`replaced`].
const SECOND: u64 = 0x37d1_5b0e_88a4_c26f;

/// How long each step of a slow disk takes. While a node writes its `NODE` there, it asks for votes.
const SLOW: Duration = Duration::from_millis(100);

/// How long after one start of the old store its supervisor makes the next.
// D-318
const AGAIN: Duration = Duration::from_millis(500);

/// What the nodes do in whose cluster one of the three has a second store.
#[derive(Clone, Debug)]
pub struct Replaced {
    /// What node 1 did in Raft at the word of the two that go by the old list, while it had the new one and
    /// they heard nothing of it.
    pub took: Vec<TraceEvent>,
    /// The counts on the disk of node 2 when it came back from its crash.
    pub found: Vec<u64>,
    /// How long after that it had the new list on its disk.
    pub joined: Option<Duration>,
    /// And how long after it node 1 or 2 led the first range.
    pub led: Option<Duration>,
    /// What the key has then, which the two with the old list wrote.
    pub read: Option<Reply>,
    /// The answer to one more write.
    pub wrote: Option<Reply>,
    /// How many packets of before the change came a second time after it.
    pub late: usize,
    /// Who heard whom for the first time once the second store was back: it the others, or another one it.
    pub heard: BTreeSet<(u64, u64)>,
    /// What the key has at the end.
    pub last: Option<Reply>,
    /// How long after all links were whole the old store ended.
    // D-318
    pub ended: Option<Duration>,
    /// How many packets came a second time that the old store had sent before it ended, once its machine had
    /// crashed.
    // D-318
    pub late_of_old: usize,
    /// How many packets an old store that runs on sent once the second store was back.
    // D-318
    pub beside: usize,
    /// How long each of the three starts ran that a supervisor made of the old store after that.
    // D-318
    pub starts: Vec<Option<Duration>>,
    /// The counts that the old store wrote in these three.
    // D-318
    pub keeps: Vec<Vec<u64>>,
    /// The terms and votes of nodes 1 and 2 from the first of the three on, and the lists on any other disk.
    // D-318
    pub moved: Vec<TraceEvent>,
    /// What goes against the list that a node has on its disk, in words.
    pub against: Vec<String>,
}

/// When the process at `at` ended for another disk that has its place, from `mark` on.
// D-318
fn replaced_at(sim: &Sim, mark: usize, at: NodeId) -> Option<Instant> {
    let words = "another disk has taken the place of this one (count 2)";
    let ends = |record: &&TraceRecord| {
        record.node == Some(at)
            && matches!(&record.event, TraceEvent::RaftServerFailed { server: 3, reason }
                if reason.contains(words))
    };
    let records = sim.trace_from(mark);
    records.iter().find(ends).map(|record| record.at)
}

/// Leaves the disk of `at` as that of a node which was given a second store: the list names it, and its
/// engine has nothing. A re-seed builds it, and its replicas are silent until their loss is settled.
fn second_store(sim: &Sim, at: NodeId, config: &ServerConfig, rules: Variant) {
    let (env, config) = (sim.env(at), config.clone());
    env.clone().spawn("replace", async move {
        let mut node = member(&config);
        (node.count, node.store) = (2, SECOND);
        let listed = node.peers.get_mut(&config.id.0);
        let listed = listed.expect("it is one of the three");
        (listed.count, listed.store) = (2, SECOND);
        let written = found_with(env.clone(), &config, &node, rules).await;
        written.expect("the disk takes it");
        let why = "the second store has nothing yet";
        let marked = mark_store_lost(&env, &config.engine.dir, why).await;
        marked.expect("the store's directory is there");
    });
}

/// Node 3 has a second store, and the first one runs on at address 13. Only the second store itself says so.
///
/// 1. A client writes, and all power goes. Node 1 and the second store are cut off from node 2 and the old
///    store. Node 1 asks who is at address 3, and has the new list from there. Its disk is slow then, so it
///    speaks for a while between the answer and the end of the write. Then the second store goes.
/// 2. Node 2 and the old store go by the old list. They elect, and a client writes.
/// 3. For a second node 1 hears the two, and they do not hear it. The network keeps a second delivery of the
///    last that they say.
/// 4. All links are whole. Node 2 crashes about when it writes the new list, and comes back. The old store ends
///    by the answer of node 1 (D-318). From then on a program of before D-318 runs on its disk, so an old store
///    stands beside the others to the end of step 5, and nobody may hear it.
/// 5. A client reads and writes at node 1 or 2. The kept packets come. The second store comes back, and a
///    client reads.
/// 6. A supervisor starts the right program on the old store three times.
///
/// # Panics
///
/// A step before the first link is whole fails.
#[must_use]
pub fn replaced(seed: u64, rules: Variant) -> Replaced {
    let mut cluster = cluster(seed, rules);
    let [one, two, old] = [1, 2, 3].map(|id| cluster.node(id).0);
    let new = cluster.sim.add_node();
    let key = || Bytes::from_static(b"k0");
    let put = |value| Command::Put {
        key: key(),
        value: Bytes::from_static(value),
    };
    let done = Reply::Outcome(Outcome::Done);
    assert_eq!(cluster.call(FIRST_RANGE, put(b"before")), done);
    let place = |id: u64| if id == 3 { 13 } else { id };
    let comes = |sim: &mut Sim, at, config| {
        sim.crash(at);
        sim.restart(at);
        starts(sim, at, config, rules);
    };
    let sim = &mut cluster.sim;
    sim.run_for(Duration::from_secs(1));
    for at in [one, two, old] {
        sim.crash(at);
    }
    sim.run_for(UNDER_WAY);
    second_store(sim, new, &file(3, |id| id), rules);
    sim.run_for(FOUNDED);
    for (here, there) in [(one, two), (one, old), (new, two), (new, old)] {
        sim.block(here, there);
        sim.block(there, here);
    }
    let mark = sim.trace_len();
    comes(sim, one, file(1, |id| id));
    comes(sim, two, file(2, |id| id));
    comes(sim, old, file(3, place));
    comes(sim, new, file(3, |id| id));
    let has = |of: u64| {
        move |record: &TraceRecord| {
            matches!(&record.event, TraceEvent::NodeWritten { node, counts, .. }
                if *node == of && counts[..] == [1, 1, 2])
        }
    };
    let asks = |of: u64, whom: u64| {
        move |record: &TraceRecord| {
            matches!(&record.event, TraceEvent::MessageSent { from, to, payload, .. }
            if (*from, *to) == (server_addr(of), server_addr(whom))
                && matches!(Head::read(payload.bytes()), Read::Whole(head, _) if head.kind == Kind::Ask))
        }
    };
    since(sim, mark, STEP, asks(1, 3));
    sim.set_disk_delay(one, SLOW, SLOW);
    let told = until(sim, has(1));
    assert!(told.is_some(), "seed {seed}: node 1 has the new list");
    sim.set_disk_delay(one, Duration::ZERO, Duration::ZERO);
    sim.crash(new);
    sim.run_for(FOUNDED);
    let leads = raft::leader_of_range(sim, FIRST_RANGE);
    assert_ne!(leads, 1, "seed {seed}: nobody votes for node 1");
    let at = server_addr(place(leads));
    assert_eq!(cluster.call_at(FIRST_RANGE, put(b"while"), at), done);

    let sim = &mut cluster.sim;
    let mark = sim.trace_len();
    sim.heal();
    for there in [two, old] {
        sim.block(one, there);
    }
    sim.run_for(Duration::from_secs(1));
    for _ in 0..2000 {
        sim.run_for(STEP);
        for (from, to) in [(two, one), (old, one), (old, two)] {
            sim.copy_frames(from, to);
        }
    }
    let took = sim.trace_from(mark).into_iter().map(|record| record.event);
    let took = took.filter(|event| {
        matches!(
            event,
            TraceEvent::RaftTerm {
                server: 1,
                received: Some(_),
                ..
            } | TraceEvent::RaftVote { server: 1, .. }
                | TraceEvent::RaftAppend { server: 1, .. }
                | TraceEvent::RaftCommit { server: 1, .. }
        )
    });
    let took = took.collect();

    let mark = sim.trace_len();
    sim.heal();
    let (whole, healed) = (sim.now(), mark);
    let mut ended = None;
    let mut runs_on = |sim: &mut Sim| {
        if ended.is_none() {
            ended = replaced_at(sim, healed, old);
            if ended.is_some() {
                sim.crash(old);
                sim.restart(old);
                starts(sim, old, file(3, place), Variant::OldStoreStays);
            }
        }
    };
    since(sim, mark, STEP, asks(2, 1));
    // The seed says how long after that. Some of the crashes come before the list is written, and some after.
    sim.run_for(STEP * u32::try_from(seed % 64).unwrap_or_default());
    sim.crash(two);
    runs_on(sim);
    let (back, mark) = (sim.now(), sim.trace_len());
    comes(sim, two, file(2, |id| id));
    let joined = since(sim, mark, Duration::from_millis(1), has(2));
    runs_on(sim);
    let first = |record: &TraceRecord| match &record.event {
        TraceEvent::NodeWritten {
            node: 2, counts, ..
        } => Some(counts.clone()),
        _ => None,
    };
    let found = sim.trace_from(mark).iter().find_map(first);
    let leads = |record: &TraceRecord| {
        matches!(
            record.event,
            TraceEvent::RaftLeader {
                server: 1 | 2,
                range: FIRST_RANGE,
                ..
            }
        )
    };
    let led = since(sim, mark, Duration::from_millis(1), leads);
    runs_on(sim);
    let says = |cluster: &mut Cluster, command| {
        let leads = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
        let (_, answer) = cluster.send_at(FIRST_RANGE, command, server_addr(leads));
        cluster.sim.run_for(Duration::from_millis(300));
        answer.lock().unwrap().take()
    };
    let read = says(&mut cluster, Command::Get { key: key() });
    let wrote = says(&mut cluster, put(b"after"));

    let sim = &mut cluster.sim;
    runs_on(sim);
    let late = [(two, one), (old, one), (old, two)];
    let (crashed, released) = (replaced_at(sim, healed, old).is_some(), sim.trace_len());
    let late = late.map(|(from, to)| sim.release_frames(from, to));
    sim.run_for(FOUNDED);
    let old_place = server_addr(place(3));
    let sends = |record: &TraceRecord| match &record.event {
        TraceEvent::MessageSent { id, from, .. } if *from == old_place => Some(*id),
        _ => None,
    };
    let fresh = sim.trace_from(healed);
    let fresh: BTreeSet<_> = fresh.iter().filter_map(sends).collect();
    let kept = |record: &&TraceRecord| {
        matches!(&record.event, TraceEvent::MessageDelivered { id, from, dup: true, .. }
            if *from == old_place && !fresh.contains(id))
    };
    let late_of_old = sim.trace_from(released).iter().filter(kept).count();
    runs_on(sim);
    let mark = sim.trace_len();
    comes(sim, new, file(3, |id| id));
    sim.run_for(FOUNDED);
    let second = |record: &TraceRecord| match record.event {
        TraceEvent::NodeHears { node, store, .. } if store == SECOND && node != 3 => {
            Some((node, 3))
        }
        TraceEvent::NodeHears { from, .. } if record.node == Some(new) && from != 3 => {
            Some((3, from))
        }
        _ => None,
    };
    let heard = sim.trace_from(mark).iter().filter_map(second).collect();
    let last = says(&mut cluster, Command::Get { key: key() });

    let sim = &mut cluster.sim;
    let sent = |record: &&TraceRecord| matches!(&record.event, TraceEvent::MessageSent { from, .. } if *from == server_addr(place(3)));
    let beside = sim.trace_from(mark).iter().filter(sent).count();
    let supervised = sim.trace_len();
    let runs = (0..3).map(|_| {
        let (began, mark) = (sim.now(), sim.trace_len());
        comes(sim, old, file(3, place));
        sim.run_for(AGAIN);
        replaced_at(sim, mark, old).map(|at| at.duration_since(began))
    });
    let runs = runs.collect();
    sim.run_for(FOUNDED);
    let (mut keeps, mut moved) = (Vec::new(), Vec::new());
    for record in sim.trace_from(supervised) {
        match &record.event {
            TraceEvent::NodeWritten { counts, .. } if record.node == Some(old) => {
                keeps.push(counts.clone());
            }
            TraceEvent::NodeWritten { .. }
            | TraceEvent::RaftTerm { server: 1 | 2, .. }
            | TraceEvent::RaftVote { server: 1 | 2, .. } => moved.push(record.event),
            _ => {}
        }
    }
    Replaced {
        took,
        found: found.unwrap_or_default(),
        joined: joined.map(|at| at.duration_since(back)),
        led: led.map(|at| at.duration_since(back)),
        read,
        wrote,
        late: late.into_iter().sum(),
        late_of_old: if crashed { late_of_old } else { 0 },
        heard,
        last,
        ended: ended.map(|at| at.duration_since(whole)),
        beside,
        starts: runs,
        keeps,
        moved,
        against: against_the_list(&cluster.sim.trace()),
    }
}

/// The second store of node 3 comes at an address that only its own file has. The two others run on by the old
/// list, and the first store is off. One of the two crashes soon after it has heard the second store, and
/// comes back. Each of the two can lead a range, so each has to hear that store, in the life that it has at
/// the end. Gives which one has not within ten seconds, or how long it took at most.
///
/// # Errors
///
/// The number of the node that never hears the second store.
///
/// # Panics
///
/// The cluster takes no first write.
// D-314
pub fn newcomer(seed: u64, rules: Variant) -> Result<Duration, u64> {
    let mut cluster = cluster(seed, rules);
    let [one, two, old] = [1, 2, 3].map(|id| cluster.node(id).0);
    let new = cluster.sim.add_node();
    cluster.write_first_range(&Bytes::from_static(b"k0"), 1);
    let sim = &mut cluster.sim;
    sim.run_for(Duration::from_secs(1));
    sim.crash(old);
    let own = || file(3, |id| if id == 3 { 23 } else { id });
    second_store(sim, new, &own(), rules);
    sim.run_for(FOUNDED);
    sim.crash(new);
    sim.restart(new);
    let (mark, begins) = (sim.trace_len(), sim.now());
    starts(sim, new, own(), rules);
    let hears = |sim: &mut Sim, id: u64, mark: usize| {
        let heard = |record: &TraceRecord| match record.event {
            TraceEvent::NodeHears { node, store, .. } => node == id && store == SECOND,
            _ => false,
        };
        since(sim, mark, Duration::from_millis(1), heard).ok_or(id)
    };
    let (id, at) = [(1, one), (2, two)][usize::from(seed % 2 == 1)];
    let mut longest = hears(sim, id, mark)?.duration_since(begins);
    // Its next write of `NODE` has the address of the second store. It can come within a millisecond, since both
    // nodes do something once a second. So the seed says in small steps when the crash comes.
    sim.run_for(STEP * u32::try_from(seed / 2 % 64).unwrap_or_default());
    sim.crash(at);
    sim.restart(at);
    let (again, begins) = (sim.trace_len(), sim.now());
    starts(sim, at, file(id, |id| id), rules);
    longest = longest.max(hears(sim, id, again)?.duration_since(begins));
    hears(sim, 3 - id, mark)?;
    Ok(longest)
}

/// What goes against the list that a node has on its disk: a packet that names other counts, a store that is
/// heard and is not on the list, and a list with a lower count than the one before.
fn against_the_list(records: &[TraceRecord]) -> Vec<String> {
    let mut lists: BTreeMap<NodeId, (Vec<u64>, Vec<u64>)> = BTreeMap::new();
    let mut against = Vec::new();
    for record in records {
        let Some(at) = record.node else {
            continue;
        };
        let has = lists.get(&at);
        match &record.event {
            TraceEvent::NodeWritten {
                node,
                counts,
                stores,
                ..
            } => {
                let lower = |(now, before): (&u64, &u64)| now < before;
                if let Some((before, _)) = has
                    && counts.iter().zip(before).any(lower)
                {
                    against.push(format!("node {node} writes {counts:?} after {before:?}"));
                }
                lists.insert(at, (counts.clone(), stores.clone()));
            }
            TraceEvent::NodeHears {
                node, from, store, ..
            } => {
                if let Some((counts, stores)) = has
                    && !stores.contains(store)
                {
                    against.push(format!(
                        "node {node} with the list {counts:?} hears another store of node {from}"
                    ));
                }
            }
            TraceEvent::MessageSent { payload, .. } => {
                if let Some((counts, _)) = has
                    && let Read::Whole(head, _) = Head::read(payload.bytes())
                    && head.node != 0
                    && head.counts.map(u64::from)[..] != counts[..]
                {
                    let (node, says) = (head.node, head.counts);
                    against.push(format!("node {node} says {says:?} and has {counts:?}"));
                }
            }
            _ => {}
        }
    }
    against
}
