//! A cluster of three processes and what it has to hold, for the tests that write to one (D-299, D-324).

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;

use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::RangeId;
use ananke_shard::identity::file::{self, NodeFile};
use ananke_shard::identity::{Peer, Variant};
use ananke_shard::system::META_RANGE;

use crate::support::{KEYS, Running, ask, end_of, read, start, typed, wait, write};
use crate::three::{Ground, Node, three};

/// The exit codes of `ananke-client`: it is done, the key has no value, it has not happened and will not,
/// and nobody can say.
pub const DONE: i32 = 0;
pub const NO_VALUE: i32 = 1;
pub const NOT_DONE: i32 = 3;
pub const UNKNOWN: i32 = 4;

/// Three nodes that found a cluster, and what each key can have. Node 1 is the first of them.
pub struct Cluster {
    pub nodes: Vec<Node>,
    /// A write that is done leaves its value alone. One that ended as unknown may have happened, or may still
    /// happen, so it leaves two: the key has the old value or the new one.
    pub keys: BTreeMap<String, Vec<Option<String>>>,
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
    /// Runs `line` in the directory `below` of this node's own.
    pub fn shell(&self, below: &str, line: &str) {
        let line = format!("cd \"$0\" && {line}");
        let there = self.dir.join(below);
        let done = Command::new("sh").args(["-c", &line]).arg(there).status();
        assert!(done.expect("a shell").success(), "{line}");
    }

    /// What this node's `NODE` says.
    // D-318
    pub fn is(&self) -> NodeFile {
        let text = read(&self.dir.join("data/NODE"));
        let file::Read::Whole(node) = file::read(text.as_bytes(), Variant::Correct) else {
            panic!("no whole NODE: {text}");
        };
        node
    }

    /// The counts and stores of the three that its `NODE` has.
    // D-318
    pub fn list(&self) -> Vec<(u64, u64)> {
        let node = self.is();
        let one = |peer: &Peer| (peer.count, peer.store);
        node.peers.values().map(one).collect()
    }

    /// The directory of this node, which does not run, at another place beside it.
    // D-318
    pub fn copied_to(&self, name: &str) -> Self {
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
    pub fn new(first: &str) -> Self {
        let (nodes, ground) = three(first);
        Self::of(nodes, ground)
    }

    /// The same of `nodes`, which have their files and do not run.
    pub fn of(mut nodes: Vec<Node>, ground: Ground) -> Self {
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
        // `init` ends once node 1 is a member, and the two others can need a second or two more. One that is stopped
        // before that comes back as a node that still joins, and knows nobody but those of its file.
        for node in &cluster.nodes {
            wait("each of the three is a member", || {
                read(&node.dir.join("data/NODE")).contains("state member")
            });
        }
        cluster
    }

    /// The nodes `ids` as the client takes them.
    pub fn named(&self, ids: &[usize]) -> String {
        let one = |id: &usize| format!("{id}={}", self.nodes[id - 1].addr);
        ids.iter().map(one).collect::<Vec<_>>().join(",")
    }

    /// The node that says of itself that it leads `range`.
    pub fn leader(&self, range: RangeId) -> Option<usize> {
        (1..=3).find(|id| {
            let node = &self.nodes[id - 1];
            let asked = || ask(node.addr, range, Asked::DescribeRange);
            node.running.is_some()
                && matches!(asked(), Some(Reply::Outcome(Outcome::Value(Some(_)))))
        })
    }

    /// How often a node has begun to lead the keys, by the logs of all three.
    pub fn led(&self) -> usize {
        let begins = |line: &&str| line.contains("RaftLeader {") && line.contains(" range: 2,");
        let of = |node: &Node| node.log().lines().filter(begins).count();
        self.nodes.iter().map(of).sum()
    }

    /// Asks for the lead of both ranges that a read goes to for node `to`. The one who leads brings that node
    /// up to date before it hands over.
    pub fn hand_over(&self, to: usize) {
        for range in [META_RANGE, KEYS] {
            if let Some(leads) = self.leader(range).filter(|leads| *leads != to) {
                let to = to as u64;
                ask(self.nodes[leads - 1].addr, range, Asked::Transfer { to });
            }
        }
    }

    pub fn begin_put(&self, key: &str, value: &str) -> Running {
        begin(&self.named(&[1, 2, 3]), &["put", key, value])
    }

    /// Whether a put of `value` that ended with `code` is done. What the key can have now is written down.
    pub fn ended(&mut self, key: &str, value: &str, code: i32) -> bool {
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
    pub fn put(&mut self, value: &str, count: usize) {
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
    pub fn read_all(&self, ids: &[usize]) {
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
pub fn client() -> &'static Path {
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
pub fn begin(nodes: &str, args: &[&str]) -> Running {
    let child = Command::new(client())
        .args(["--nodes", nodes])
        .args(args)
        .stdout(Stdio::piped())
        .spawn();
    Running(child.expect("started"))
}

/// The exit code of the client, and what it wrote.
pub fn end(mut client: Running) -> (i32, String) {
    let code = end_of("the client", &mut client).expect("an exit code");
    let mut out = String::new();
    let stdout = client.0.stdout.take();
    stdout
        .expect("piped")
        .read_to_string(&mut out)
        .expect("a text");
    (code, out)
}
