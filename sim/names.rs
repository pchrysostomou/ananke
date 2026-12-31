//! Nodes that know each other by names, and packets that say which store they are for (ananke#43).
//!
//! Four courses, each driven by hand on a network that loses nothing, so that every seed comes to what
//! its course is about. The seed changes how long each packet and each write takes, and the elections.
//!
//! - [`exchanged`]: two nodes exchange their addresses while a yes to a vote is under way.
//! - [`first_states`]: files that differ in addresses alone, at a founding and at a re-seed.
//! - [`to_the_end`]: the node of a dropped replica asks for its descriptor, and a leader looks up where
//!   another node is.
//! - [`rebuilt`]: a node whose store was built anew hears its leader in packets that name that store.
// D-308, D-312

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, TraceRecord};
use ananke_env::{Environment, Instant, NodeId, RangeRemovedCause, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_raft::invariants::election_safety;
use ananke_raft::message::Message;
use ananke_raft::store::mark_store_lost;
use ananke_shard::client::CollectionRead;
use ananke_shard::generation_dir;
use ananke_shard::identity::Variant;
use ananke_shard::server::ServerConfig;
use ananke_shard::variant::NodeVariants;
use ananke_storage::{Engine, EngineConfig};
use bytes::Bytes;

use crate::identity::{found_by, process};
use crate::raft::{self, server_addr};
use crate::ranges::fixture::{self, Cluster};
use crate::ranges::{FIRST_RANGE, ROOT_RANGE};
use crate::reseed::server_config;

/// How long a founding is given, and the read of a disk.
const FOUNDED: Duration = Duration::from_secs(2);

/// How often the network keeps a second delivery of what is under way: less than any packet needs.
const STEP: Duration = Duration::from_micros(50);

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
        let answer = cluster.call(ROOT_RANGE, fixture::add(id, server_addr(id)));
        let record = Outcome::Value(Some(server_addr(id).to_string().into()));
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

/// Runs until something is traced from here on that `is` it, [`WAITS`] at most, and says when.
fn until(sim: &mut Sim, is: impl Fn(&TraceRecord) -> bool) -> Option<Instant> {
    let (mut seen, end) = (sim.trace_len(), sim.now() + WAITS);
    while sim.now() < end {
        sim.run_for(Duration::from_millis(10));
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
