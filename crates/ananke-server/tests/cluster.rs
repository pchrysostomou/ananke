//! Three nodes on one machine, each a process of the built program, and the built client (D-302). Keys are
//! written, the node that leads is killed, the keys are read, it starts again, and each of the three gives
//! them.

mod support;
#[path = "support/three.rs"]
mod three;

use std::collections::BTreeMap;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::Duration;

use ananke_env::{Clock, Environment, RealEnv};
use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::store::mark_store_lost;
use ananke_shard::RangeId;
use ananke_shard::identity::file::{self, NodeFile};
use ananke_shard::identity::{Peer, Run, Variant};
use ananke_shard::system::META_RANGE;
use support::{
    KEYS, OPENED, Running, WAITS, addresses, ask, end_of, holds, moves, read, runs, start, typed,
    wait, write,
};
use three::{Ground, Node, three};

/// The exit codes of `ananke-client`: it is done, the key has no value, it has not happened and will not,
/// and nobody can say.
const DONE: i32 = 0;
const NO_VALUE: i32 = 1;
const NOT_DONE: i32 = 3;
const UNKNOWN: i32 = 4;

/// Three nodes that found a cluster, and what each key can have. Node 1 is the first of them.
struct Cluster {
    nodes: Vec<Node>,
    /// A write that is done leaves its value alone. One that ended as unknown may have happened, or may still
    /// happen, so it leaves two: the key has the old value or the new one.
    keys: BTreeMap<String, Vec<Option<String>>>,
    _ground: Ground,
}

impl Drop for Cluster {
    /// Where the test fails it shows what each node said.
    fn drop(&mut self) {
        if std::thread::panicking() {
            for (at, node) in self.nodes.iter().enumerate() {
                eprintln!("--- the log of node {}\n{}", at + 1, node.log());
            }
        }
    }
}

impl Node {
    /// How often the node says `what`.
    fn says(&self, what: &str) -> usize {
        self.log().matches(what).count()
    }

    /// Starts the node again, which has to end as at an error of the disk: the line with the reason.
    fn ends_at_its_disk(&self) -> String {
        let code = end_of("the node", &mut start(&self.dir));
        let log = self.log();
        let last = log.lines().last().unwrap_or_default();
        assert_eq!(code, Some(21), "{last}");
        last.to_owned()
    }

    /// Gives `files` in the data directory the mode `mode`. Both go to the shell as they are.
    fn chmod(&self, mode: &str, files: &str) {
        self.shell("data", &format!("chmod {mode} {files}"));
    }

    /// Runs `line` in the directory `below` of this node's own.
    fn shell(&self, below: &str, line: &str) {
        let line = format!("cd \"$0\" && {line}");
        let there = self.dir.join(below);
        let done = Command::new("sh").args(["-c", &line]).arg(there).status();
        assert!(done.expect("a shell").success(), "{line}");
    }
}

impl Node {
    /// Gives nodes other addresses in this node's own file.
    // D-311
    fn has_in_its_file(&self, places: &[(usize, SocketAddr)]) {
        let path = self.dir.join("node.toml");
        let mut text = read(&path);
        for (id, at) in places {
            let line = |line: &&str| line.starts_with(&format!("{id} = "));
            let old = text.lines().find(line).expect("its line").to_owned();
            text = text.replace(&old, &format!("{id} = \"{at}\""));
        }
        write(&path, text);
    }
}

impl Node {
    /// What this node's `NODE` says.
    // D-318
    fn is(&self) -> NodeFile {
        let text = read(&self.dir.join("data/NODE"));
        let file::Read::Whole(node) = file::read(text.as_bytes(), Variant::Correct) else {
            panic!("no whole NODE: {text}");
        };
        node
    }

    /// The counts and stores of the three that its `NODE` has.
    // D-318
    fn list(&self) -> Vec<(u64, u64)> {
        let node = self.is();
        let one = |peer: &Peer| (peer.count, peer.store);
        node.peers.values().map(one).collect()
    }

    /// The directory of this node, which does not run, at another place beside it.
    // D-318
    fn copied_to(&self, name: &str) -> Self {
        self.shell(".", &format!("cp -R . '../{name}'"));
        let dir = self.dir.with_file_name(name);
        let (text, place) = (read(&dir.join("node.toml")), dir.join("data"));
        let there = text.replace(
            &format!("data = {:?}", self.dir.join("data")),
            &format!("data = {place:?}"),
        );
        assert_ne!(there, text, "the copy has its own data directory");
        write(&dir.join("node.toml"), there);
        let (running, addr) = (None, self.addr);
        Self { running, dir, addr }
    }
}

impl Cluster {
    /// `first` stands at the top of each node's file. A person founds the cluster, with one command.
    fn new(first: &str) -> Self {
        let (mut nodes, ground) = three(first);
        for node in &mut nodes {
            node.running = Some(start(&node.dir));
        }
        let cluster = Self {
            nodes,
            keys: BTreeMap::new(),
            _ground: ground,
        };
        let (code, said) = typed(&cluster.nodes[0].dir, &["--patience", "50"]);
        assert_eq!(code, Some(0), "{said}");
        cluster
    }

    /// The nodes `ids` as the client takes them.
    fn named(&self, ids: &[usize]) -> String {
        let one = |id: &usize| format!("{id}={}", self.nodes[id - 1].addr);
        ids.iter().map(one).collect::<Vec<_>>().join(",")
    }

    /// The node that says of itself that it leads `range`.
    fn leader(&self, range: RangeId) -> Option<usize> {
        (1..=3).find(|id| {
            let node = &self.nodes[id - 1];
            let asked = || ask(node.addr, range, Asked::DescribeRange);
            node.running.is_some()
                && matches!(asked(), Some(Reply::Outcome(Outcome::Value(Some(_)))))
        })
    }

    /// How often a node has begun to lead the keys, by the logs of all three.
    fn led(&self) -> usize {
        let begins = |line: &&str| line.contains("RaftLeader {") && line.contains(" range: 2,");
        let of = |node: &Node| node.log().lines().filter(begins).count();
        self.nodes.iter().map(of).sum()
    }

    /// Asks for the lead of both ranges that a read goes to for node `to`. The one who leads brings that node
    /// up to date before it hands over.
    fn hand_over(&self, to: usize) {
        for range in [META_RANGE, KEYS] {
            if let Some(leads) = self.leader(range).filter(|leads| *leads != to) {
                let to = to as u64;
                ask(self.nodes[leads - 1].addr, range, Asked::Transfer { to });
            }
        }
    }

    fn begin_put(&self, key: &str, value: &str) -> Running {
        begin(&self.named(&[1, 2, 3]), &["put", key, value])
    }

    /// Whether a put of `value` that ended with `code` is done. What the key can have now is written down.
    fn ended(&mut self, key: &str, value: &str, code: i32) -> bool {
        let values = self.keys.entry(key.into()).or_insert_with(|| vec![None]);
        match code {
            DONE => *values = vec![Some(value.into())],
            UNKNOWN => values.push(Some(value.into())),
            _ => assert_eq!(code, NOT_DONE),
        }
        code == DONE
    }

    /// Writes `value` under a new key, one after the other, until `count` of these writes are done. One that
    /// is not done is asked again under the same key.
    fn put(&mut self, value: &str, count: usize) {
        let mut done = 0;
        for at in 0..2 * count {
            let key = format!("{value}-{at}");
            let mut code = NOT_DONE;
            wait("a put ends", || {
                code = end(self.begin_put(&key, value)).0;
                code != NOT_DONE
            });
            done += usize::from(self.ended(&key, value, code));
            if done == count {
                return;
            }
        }
        panic!("too many writes end as unknown: {:?}", self.keys);
    }

    /// Reads every key from the nodes `ids`. If it is one node, it gets the lead first, since only a leader
    /// answers a read.
    fn read_all(&self, ids: &[usize]) {
        let mut lead = ids.len() == 1;
        for (key, values) in &self.keys {
            let mut has = None;
            wait(&format!("{key} is read from {ids:?}"), || {
                if lead {
                    self.hand_over(ids[0]);
                }
                let (code, out) = end(begin(&self.named(ids), &["--timeout", "2", "get", key]));
                has = (code == DONE).then(|| out.trim_end().to_owned());
                assert!([DONE, NO_VALUE, NOT_DONE].contains(&code), "{code}: {out}");
                // It may have lost the lead since the last key, or not have it yet.
                lead = code == NOT_DONE && ids.len() == 1;
                code != NOT_DONE
            });
            assert!(
                values.contains(&has),
                "{key} has {has:?} at {ids:?}, where it can have {values:?}"
            );
        }
    }
}

/// The built `ananke-client`, which lies beside `ananke-server`. Cargo makes it whenever its own crate is
/// tested too, as in every run of the whole workspace. Where nobody has made it yet, this does.
fn client() -> &'static Path {
    static AT: OnceLock<PathBuf> = OnceLock::new();
    AT.get_or_init(|| {
        let at = Path::new(env!("CARGO_BIN_EXE_ananke-server")).with_file_name("ananke-client");
        if !at.is_file() {
            let made = at.parent().expect("a directory");
            let profile = made.file_name().expect("a profile");
            let made = Command::new(env!("CARGO"))
                .args(["build", "-p", "ananke-client", "--profile"])
                .arg(if profile == "debug" {
                    "dev".as_ref()
                } else {
                    profile
                })
                .arg("--target-dir")
                .arg(made.parent().expect("a directory"))
                .status();
            assert!(made.expect("cargo").success(), "the client is not built");
        }
        at
    })
}

/// Starts the client with the nodes `nodes`.
fn begin(nodes: &str, args: &[&str]) -> Running {
    let child = Command::new(client())
        .args(["--nodes", nodes])
        .args(args)
        .stdout(Stdio::piped())
        .spawn();
    Running(child.expect("started"))
}

/// The exit code of the client, and what it wrote.
fn end(mut client: Running) -> (i32, String) {
    let code = end_of("the client", &mut client).expect("an exit code");
    let mut out = String::new();
    let stdout = client.0.stdout.take();
    stdout
        .expect("piped")
        .read_to_string(&mut out)
        .expect("a text");
    (code, out)
}

/// The code with which the client with the nodes `nodes` ends, and what it says of it.
fn told(nodes: &str, args: &[&str]) -> (Option<i32>, String) {
    let client = Command::new(client())
        .args(["--nodes", nodes, "--timeout", "3"])
        .args(args)
        .stderr(Stdio::piped())
        .spawn();
    let mut client = Running(client.expect("started"));
    let code = end_of("the client", &mut client);
    let mut said = String::new();
    let errors = client.0.stderr.as_mut().expect("a pipe");
    errors.read_to_string(&mut said).expect("a text");
    (code, said)
}

/// Asks that the client with the nodes `nodes` says `says` and that nothing was done.
fn is_not_done(nodes: &str, args: &[&str], says: &str) {
    let (code, said) = told(nodes, args);
    assert_eq!(code, Some(NOT_DONE), "{args:?}: {said}");
    assert!(said.contains(says), "{args:?}: {says}: {said}");
}

/// The keys are written before the kill, at the kill and while the node is away. Some of them have an old
/// value on the disk of the node that was killed, which it must not give any more. That node is told too.
fn a_cluster_loses_the_node_that_leads(first: &str, meanwhile: usize) -> (Cluster, usize) {
    let mut cluster = Cluster::new(first);
    cluster.put("before", 4);
    let (mut led, mut leads) = (0, None);
    wait("a node leads", || {
        led = cluster.led();
        leads = cluster.leader(KEYS);
        leads.is_some()
    });
    let leads = leads.expect("a node");

    // The puts go on at once. The first of them that ends says that the others are on their way.
    let keys: Vec<String> = cluster.keys.keys().cloned().collect();
    let mut puts: Vec<Running> = keys.iter().map(|k| cluster.begin_put(k, "at")).collect();
    wait("a put ends", || {
        let ended = |put: &mut Running| put.0.try_wait().expect("a child").is_some();
        puts.iter_mut().any(ended)
    });
    cluster.nodes[leads - 1].running = None;
    for (key, put) in keys.iter().zip(puts) {
        let (code, _) = end(put);
        cluster.ended(key, "at", code);
    }
    cluster.read_all(&[1, 2, 3]);
    // Another node has begun to lead, so the one that was killed had the lead.
    assert!(
        cluster.led() > led,
        "nobody took the lead from node {leads}"
    );

    cluster.put("after", meanwhile);
    let node = &mut cluster.nodes[leads - 1];
    node.running = Some(start(&node.dir));
    for id in 1..=3 {
        cluster.read_all(&[id]);
    }
    for node in &mut cluster.nodes {
        let node_ended = node.running.as_mut().expect("it runs").0.try_wait();
        assert_eq!(node_ended.expect("a child"), None);
        assert!(!node.log().contains(" ERROR "), "a node says an error");
    }
    (cluster, leads)
}

#[test]
fn a_key_outlives_the_node_that_leads() {
    a_cluster_loses_the_node_that_leads("", 4);
}

/// The log goes after 16 writes, or after 64 while a node lacks them. So the one that comes back gets a
/// copy of the whole range.
#[test]
fn a_node_that_was_away_for_long_gets_a_copy() {
    let (cluster, away) = a_cluster_loses_the_node_that_leads("snapshot_threshold = 16", 100);
    assert!(cluster.nodes[away - 1].log().contains("RaftSnapshot {"));
}

/// A node whose store is damaged while it is down starts on a new one. It votes again once the leader of each range has
/// told it so. So the cluster writes and reads on when another node is killed then, with one node left that never lost
/// anything, and the rebuilt one leads when it is asked to.
// D-316
#[test]
fn a_node_that_lost_its_store_votes_again_when_another_one_is_killed() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 4);
    let dir = cluster.nodes[2].dir.clone();
    cluster.nodes[2].running = None;
    let before = cluster.nodes[2].log().len();
    cluster.nodes[2].shell("data/engine", "printf 'no manifest' > CURRENT");
    cluster.nodes[2].running = Some(start(&dir));
    let now = |cluster: &Cluster| cluster.nodes[2].log()[before..].to_owned();
    // The two system ranges and the one with the keys.
    for range in 0..=2 {
        let of_it = format!(" range: {range},");
        wait(&format!("node 3 votes again in range {range}"), || {
            let log = now(&cluster);
            let mut words = log.lines().filter(|line| line.contains("RaftVotesAgain {"));
            words.any(|line| line.contains(&of_it))
        });
    }
    let lost = now(&cluster).contains("RaftRefused {");
    assert!(lost, "node 3 kept its store: {}", now(&cluster));

    cluster.put("meanwhile", 2);
    let mut leads = None;
    wait("a node leads", || {
        leads = cluster.leader(KEYS);
        leads.is_some()
    });
    let gone = leads.filter(|leads| *leads != 3).unwrap_or(1);
    cluster.nodes[gone - 1].running = None;
    cluster.put("after", 4);
    cluster.read_all(&[1, 2, 3]);
    cluster.read_all(&[3]);
}

/// A start that may not read a file of its store ends as at any error of the disk, and has given nothing up:
/// once it may, the node leads and has every key. Where the store is lost and no new one can be made beside
/// it, the start ends so too, and a later one fills the node again. Root sees this fail, since no mode of a
/// file holds it off (D-304).
#[test]
fn a_node_that_may_not_read_its_store_gives_nothing_up() {
    // The copy came in tables, so this node has files of both kinds. The others keep 64 writes for it, and
    // it gets a copy for the rest (D-301).
    let (mut cluster, away) = a_cluster_loses_the_node_that_leads("snapshot_threshold = 16", 100);
    for files in ["engine/*.sst", "engine/*.wal"] {
        let node = &mut cluster.nodes[away - 1];
        node.running = None;
        node.chmod("000", files);
        let last = node.ends_at_its_disk();
        assert!(
            last.contains("opening the store's engine: Permission denied"),
            "{files}: {last}"
        );
        node.chmod("600", files);
        node.running = Some(start(&node.dir));
        cluster.read_all(&[away]);
    }

    let node = &mut cluster.nodes[away - 1];
    assert_eq!(node.says("RaftRefused {"), 0);
    node.running = None;
    let engine = node.dir.join("data/engine");
    RealEnv::run(|env| async move { mark_store_lost(&env, &engine, "given up by hand").await })
        .expect("marked");
    // No file may be longer than a kilobyte or two. `NODE` is not, and the log of the new engine is.
    let little = "trap '' XFSZ; ulimit -f 2; exec \"$0\" node --config \"$1\"";
    let (code, said) = runs(&node.dir, little);
    let last = said.lines().last().unwrap_or_default();
    assert_eq!(code, Some(21), "{last}");
    assert!(last.contains("the re-seed's fresh engine: "), "{last}");
    assert!(last.contains("File too large"), "{last}");
    let begun = Command::new("sh")
        .args(["-c", "test -s \"$0\"/data/engine-g1/*.wal"])
        .arg(&node.dir)
        .status();
    assert!(
        begun.expect("a shell").success(),
        "no new engine was begun: {last}"
    );
    let copies = node.says("RaftSnapshot {");
    node.running = Some(start(&node.dir));
    let node = &cluster.nodes[away - 1];
    wait("the node gets a copy", || {
        node.says("RaftSnapshot {") > copies
    });
    assert!(node.log().contains(" WARN  RaftRefused {"), "it says why");
    cluster.read_all(&[1, 2, 3]);
}

/// ananke#43: the disk of node 2 is not mounted at its start, so it finds an empty directory. As a voter with
/// no memory it could make a majority for a second leader or lose a write that is done. So it waits and says
/// so, and has no vote: without node 3 nothing is written. With its own disk it is the voter that it was.
#[test]
fn a_node_that_finds_an_empty_disk_waits_and_has_no_vote() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 2);
    let dir = cluster.nodes[1].dir.clone();
    let (data, kept) = (dir.join("data"), dir.join("kept"));
    cluster.nodes[1].running = None;
    moves(&data, &kept, true);
    let before = cluster.nodes[1].log().len();
    cluster.nodes[1].running = Some(start(&dir));
    let now = |cluster: &Cluster| cluster.nodes[1].log()[before..].to_owned();
    wait("node 2 waits on its empty disk", || {
        now(&cluster).contains(WAITS)
    });

    cluster.put("meanwhile", 2);
    cluster.read_all(&[1, 3]);
    let alone = cluster.named(&[2]);
    let says = "not done: the node that was asked is in no cluster yet";
    is_not_done(&alone, &["get", "before-0"], says);
    is_not_done(&alone, &["put", "nowhere", "x"], says);

    cluster.nodes[2].running = None;
    let (code, _) = end(begin(
        &cluster.named(&[1, 2]),
        &["--timeout", "8", "put", "alone", "x"],
    ));
    assert!(
        !cluster.ended("alone", "x", code),
        "node 2 has a vote on an empty disk"
    );
    let dir = cluster.nodes[2].dir.clone();
    cluster.nodes[2].running = Some(start(&dir));
    cluster.put("again", 1);
    let said = now(&cluster);
    assert!(!said.contains(OPENED), "a server on an empty disk: {said}");
    assert_eq!(holds(&data), [(data.clone(), None)], "node 2 has a store");

    cluster.nodes[1].running = None;
    moves(&data, &cluster.nodes[1].dir.join("empty"), false);
    moves(&kept, &data, false);
    cluster.nodes[1].running = Some(start(&cluster.nodes[1].dir));
    wait("node 2 runs with its own disk", || {
        now(&cluster).contains(OPENED)
    });
    cluster.read_all(&[2]);
}

/// The file of a client names nodes of two clusters. The one that answers first gives it the number of its
/// cluster, and the other one does nothing under that number. Neither of them leads, so nobody else answers.
/// Where one has begun to lead by the end, it can have answered: two are asked anew then, for a new key.
#[test]
fn a_client_with_the_nodes_of_two_clusters_is_told_and_does_nothing() {
    let clusters = [Cluster::new(""), Cluster::new("")];
    let leads = |cluster: &Cluster| [META_RANGE, KEYS].map(|range| cluster.leader(range));
    let follows = |cluster: &Cluster, id: usize| {
        let leads = leads(cluster);
        leads.iter().all(|it| it.is_some_and(|it| it != id))
    };
    let says = "not done: a node belongs to another cluster than the node that answered first";
    let mut key = String::from("key");
    wait("two nodes are asked that lead nothing", || {
        let any = |cluster| (1..=3).find(|id| follows(cluster, *id));
        let [Some(one), Some(other)] = clusters.each_ref().map(any) else {
            return false;
        };
        let at = [&clusters[0].nodes[one - 1], &clusters[1].nodes[other - 1]].map(|it| it.addr);
        let nodes = format!("1={},2={}", at[0], at[1]);
        key.push('+');
        let ends = [&["get", &key][..], &["put", &key, "x"]].map(|args| told(&nodes, args));
        if !follows(&clusters[0], one) || !follows(&clusters[1], other) {
            return false;
        }
        for (code, said) in ends {
            assert_eq!(code, Some(NOT_DONE), "{said}");
            assert!(said.contains(says), "{said}");
        }
        true
    });
    for cluster in &clusters {
        let mut code = NOT_DONE;
        wait("the key is read", || {
            code = end(begin(&cluster.named(&[1, 2, 3]), &["get", &key])).0;
            code != NOT_DONE
        });
        assert_eq!(code, NO_VALUE, "a write that was not done is there");
    }
}

/// ananke#43: node 3 is away, and node 2 comes back at its address, which only the files of these two say. Node 1
/// goes on with node 2, says who answers there, and keeps it: after its own restart it finds node 2 again. Then
/// node 3 is back at a third address, and goes on with node 2 alone.
// D-311
#[test]
fn a_node_that_moved_is_found_and_who_is_not_there_any_more_is_named() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    let (free, _ports) = addresses();
    let there = cluster.nodes[2].addr;
    let new = free[0];
    for (at, places) in [(1, &[(2, there), (3, new)][..]), (2, &[(3, new)])] {
        let node = &mut cluster.nodes[at];
        node.running = None;
        node.has_in_its_file(places);
        node.addr = places[0].1;
    }
    cluster.nodes[1].running = Some(start(&cluster.nodes[1].dir));
    cluster.put("moved", 3);
    let says = format!("node 3 was thought to be at {there}, and node 2 answers there");
    wait("node 1 says who is there", || {
        cluster.nodes[0].says(&says) == 1
    });
    let log = cluster.nodes[0].log();
    let line = log.lines().find(|line| line.contains(&says));
    assert!(line.is_some_and(|line| line.contains(" WARN ")), "{line:?}");
    let (kept, place) = (
        cluster.nodes[0].dir.join("data/NODE"),
        format!(" at {there}"),
    );
    let of_node_2 = |line: &str| line.starts_with("peer 2 ") && line.ends_with(&place);
    wait("node 1 keeps where node 2 is", || {
        read(&kept).lines().any(of_node_2)
    });

    let node = &mut cluster.nodes[0];
    node.running = None;
    node.running = Some(start(&node.dir));
    cluster.put("again", 3);

    cluster.nodes[2].running = Some(start(&cluster.nodes[2].dir));
    cluster.read_all(&[1, 2, 3]);
    cluster.nodes[0].running = None;
    cluster.put("without node 1", 3);
}

/// ananke#460: node 3 runs on a copy of its directory that was made before its last start. The two others say
/// so while they run, each once. Nothing stops node 3 yet.
// D-311
#[test]
fn a_node_on_an_older_copy_of_its_directory_is_named_by_the_others() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    let runs = |cluster: &Cluster| {
        let of = |id: usize| read(&cluster.nodes[id].dir.join("data/NODE"));
        let three = |text: String| {
            let line = text.lines().find(|line| line.starts_with("peer 3 "));
            line.map(str::to_owned)
        };
        [0, 1].map(|id| three(of(id)))
    };
    cluster.nodes[2].running = None;
    cluster.nodes[2].shell(".", "cp -R data copy");
    let before = runs(&cluster);
    cluster.nodes[2].running = Some(start(&cluster.nodes[2].dir));
    wait("the two others have written the new start down", || {
        let now = runs(&cluster);
        (0..2).all(|id| now[id].is_some() && now[id] != before[id])
    });
    cluster.nodes[2].running = None;
    cluster.nodes[2].shell(".", "mv data last && mv copy data");
    cluster.nodes[2].running = Some(start(&cluster.nodes[2].dir));
    let there = cluster.nodes[2].addr;
    let says = format!("node 3 at {there} runs on an older copy of its disk: ");
    for id in [0, 1] {
        wait("a node says that node 3 is an older copy", || {
            cluster.nodes[id].says(&says) == 1
        });
        let log = cluster.nodes[id].log();
        let line = log.lines().find(|line| line.contains(&says));
        assert!(line.is_some_and(|line| line.contains(" WARN ")), "{line:?}");
    }
}

/// By the list of the two others node 3 has a second store. This test writes that by its own hand, since no program
/// makes such a store yet. The first one is at another place, and somebody starts it there again and again: each
/// start is told, ends and says what to do. Neither its own list changes by that nor what the two others keep, and
/// the two go on.
// D-318
#[test]
fn a_store_that_was_replaced_ends_at_each_start_and_the_two_others_go_on() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    for node in &mut cluster.nodes {
        node.running = None;
    }
    let old = cluster.nodes[2].copied_to("old");
    for node in &mut cluster.nodes[..2] {
        let mut next = node.is();
        let third = next.peers.get_mut(&3).expect("node 3 is on the list");
        (third.count, third.store, third.run) = (2, 0x5ec0_4d57_0e3f_a111, Run::default());
        let text = String::from_utf8(next.encode()).expect("a text");
        write(&node.dir.join("data/NODE"), text);
        node.running = Some(start(&node.dir));
    }
    cluster.put("while", 3);
    let keep = |cluster: &Cluster| [0, 1].map(|id| cluster.nodes[id].is());
    wait("the two have written each other's start down", || {
        let [one, two] = keep(&cluster);
        one.peers[&2].run == two.run && two.peers[&1].run == one.run
    });
    let (list, kept) = (old.list(), keep(&cluster));
    let words = "another disk has taken the place of this one as node 3 (count 2). This disk holds nothing the \
                 cluster needs. Do not start it again";
    for _ in 0..2 {
        let code = end_of("the old store", &mut start(&old.dir));
        let log = old.log();
        let last = log.lines().last().unwrap_or_default();
        assert_eq!(code, Some(16), "{last}");
        assert!(last.contains(words), "{last}");
        assert_eq!(old.list(), list, "the list of the old store");
    }
    // What is new to a node is on its disk within a second.
    RealEnv::run(|env| async move { env.clock().sleep(Duration::from_secs(2)).await });
    assert_eq!(keep(&cluster), kept, "what the two others keep");
    cluster.put("after", 3);
    cluster.read_all(&[1, 2]);
}

/// ananke#43: node 1 may not make a file in its data directory any more while it runs. Node 2 starts again, which
/// node 1 has to write down, so it ends as at a write that fails at a start, and says what it could not write.
// D-311
#[test]
fn a_node_that_cannot_write_its_node_file_while_it_runs_ends_and_says_so() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    cluster.nodes[0].chmod("500", ".");
    let node = &mut cluster.nodes[1];
    node.running = None;
    node.running = Some(start(&node.dir));
    let node = &mut cluster.nodes[0];
    let code = end_of("node 1", node.running.as_mut().expect("it runs"));
    node.chmod("700", ".");
    let log = node.log();
    let last = log.lines().last().unwrap_or_default();
    assert_eq!(code, Some(21), "{last}");
    let says = "data cannot be used: writing NODE: Permission denied";
    assert!(last.contains(says), "{last}");
    node.running = Some(start(&node.dir));
    cluster.put("after", 3);
    cluster.read_all(&[1, 2, 3]);
}
