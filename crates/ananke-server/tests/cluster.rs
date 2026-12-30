//! Three nodes on one machine, each a process of the built program, and the built client (D-302). Keys are
//! written, the node that leads is killed, the keys are read, it starts again, and each of the three gives
//! them.

mod support;

use std::collections::BTreeMap;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use ananke_env::{Environment, FileSystem, Lock, RealEnv};
use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::store::mark_store_lost;
use ananke_shard::RangeId;
use ananke_shard::system::META_RANGE;
use support::{KEYS, Running, addresses, ask, end_of, read, runs, start, typed, wait, write};

/// The exit codes of `ananke-client`: it is done, the key has no value, it has not happened and will not,
/// and nobody can say.
const DONE: i32 = 0;
const NO_VALUE: i32 = 1;
const NOT_DONE: i32 = 3;
const UNKNOWN: i32 = 4;

struct Node {
    /// It stands first, so that it is killed before its directory goes.
    running: Option<Running>,
    dir: PathBuf,
    addr: SocketAddr,
}

/// Three nodes that found a cluster, and what each key can have. Node 1 is the first of them.
struct Cluster {
    nodes: Vec<Node>,
    /// A write that is done leaves its value alone. One that ended as unknown may have happened, or may still
    /// happen, so it leaves two: the key has the old value or the new one.
    keys: BTreeMap<String, Vec<Option<String>>>,
    _dir: tempfile::TempDir,
    _ports: Lock,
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
    fn log(&self) -> String {
        read(&self.dir.join("log"))
    }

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
        let line = format!("cd \"$0\" && chmod {mode} {files}");
        let data = self.dir.join("data");
        let done = Command::new("sh").args(["-c", &line]).arg(data).status();
        assert!(done.expect("a shell").success(), "chmod {mode} {files}");
    }
}

impl Cluster {
    /// `first` stands at the top of each node's file. A person founds the cluster, with one command.
    fn new(first: &str) -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let (ports, lock) = addresses();
        let mut nodes = String::new();
        for (at, addr) in ports.iter().enumerate() {
            nodes += &format!("{} = \"{addr}\"\n", at + 1);
        }
        let node = |(at, addr)| {
            let dir = dir.path().join(format!("node-{}", at + 1));
            let data = dir.join("data");
            let made = data.clone();
            RealEnv::run(|env| async move { env.fs().create_dir_all(&made).await }).expect("made");
            let own = format!("{first}\nballast_mib = 0\nid = {}\ndata = {data:?}", at + 1);
            write(
                &dir.join("node.toml"),
                format!("{own}\n[cluster.nodes]\n{nodes}"),
            );
            let running = Some(start(&dir));
            Node { running, dir, addr }
        };
        let cluster = Self {
            nodes: ports.into_iter().enumerate().map(node).collect(),
            keys: BTreeMap::new(),
            _dir: dir,
            _ports: lock,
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
