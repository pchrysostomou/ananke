//! `ananke-server node` as a process of its own: how it ends, by its exit code and its last line (D-299).

use std::net::SocketAddr;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use ananke_env::{Clock, Environment, File, FileSystem, Network, OpenOptions, RealEnv, Socket};
use ananke_raft::apply::{Command as Write, Outcome, SplitRefusal};
use ananke_raft::client::{Reply, Request};
use ananke_shard::RangeId;
use ananke_shard::client::{MAX_VALUE_LEN, RangedRequest, RangedResponse};
use bytes::Bytes;

/// A process of the program. It is killed when this is dropped, also where a test fails: one that is left
/// over keeps the output of the tests open, and whoever reads that waits for good.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// One node with a file of its own and an empty data directory.
struct Node {
    /// It stands first, so that it is killed before its directory goes.
    child: Option<Running>,
    dir: tempfile::TempDir,
    ports: Vec<SocketAddr>,
}

impl Node {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let ports = RealEnv::run(|env| async move {
            let mut held = Vec::new();
            for _ in 0..3 {
                let any = "127.0.0.1:0".parse().expect("an address");
                held.push(env.net().bind(any).await.expect("a free port"));
            }
            held.iter().map(Socket::local_addr).collect()
        });
        let data = dir.path().join("data");
        RealEnv::run(|env| async move { env.fs().create_dir_all(&data).await }).expect("made");
        let node = Self {
            dir,
            ports,
            child: None,
        };
        node.file("", &node.ports);
        node
    }

    fn at(&self, name: &str) -> std::path::PathBuf {
        self.dir.path().join(name)
    }

    /// Writes the file of node 1: `first`, then what a file has to say. There is no ballast unless `first`
    /// asks for one.
    fn file(&self, first: &str, nodes: &[SocketAddr]) {
        let data = self.at("data");
        let none = if first.contains("ballast_mib") {
            ""
        } else {
            "ballast_mib = 0\n"
        };
        let mut text = format!("{first}\n{none}id = 1\ndata = {data:?}\n[cluster.nodes]\n");
        for (at, addr) in nodes.iter().enumerate() {
            text += &format!("{} = \"{addr}\"\n", at + 1);
        }
        write(&self.at("node.toml"), text);
    }

    fn start(&self) -> Running {
        let log = "exec \"$0\" node --config \"$1\" 2>> \"$2\"";
        let child = Command::new("sh")
            .args(["-c", log, env!("CARGO_BIN_EXE_ananke-server")])
            .args([self.at("node.toml"), self.at("log")])
            .stdin(Stdio::null())
            .spawn();
        Running(child.expect("started"))
    }

    /// Starts the node and waits until its log has `line` once more than before.
    fn run_until(&mut self, line: &str) {
        let before = self.log().matches(line).count();
        self.child = Some(self.start());
        wait(line, || self.log().matches(line).count() > before);
    }

    fn kill(&mut self) {
        self.child = None;
    }

    fn log(&self) -> String {
        let path = self.at("log");
        RealEnv::run(|env| async move { text(&env, &path).await })
    }

    /// Starts the node, which has to end: its exit code and the last line of the log.
    fn ends(&self) -> (Option<i32>, String) {
        let mut child = self.start();
        let mut code = None;
        wait("the end of the node", || {
            code = child.0.try_wait().expect("a child");
            code.is_some()
        });
        let last = self.log().lines().last().unwrap_or_default().to_owned();
        (code.and_then(|code| code.code()), last)
    }

    fn has_to_end_with(&self, code: i32, says: &[&str]) {
        let (ended, last) = self.ends();
        assert_eq!(ended, Some(code), "{last}");
        for part in says {
            assert!(last.contains(part), "{part:?} is not in {last:?}");
        }
    }
}

/// Asks `done` until it says yes. A minute is far more than any of it takes. `done` can run an environment
/// of its own, so it is not asked inside of one.
fn wait(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..3_000 {
        if done() {
            return;
        }
        RealEnv::run(|env| async move { env.clock().sleep(Duration::from_millis(20)).await });
    }
    panic!("{what}: not within a minute");
}

fn write(path: &Path, text: String) {
    RealEnv::run(|env| async move {
        let options = OpenOptions::new().write(true).create(true).truncate(true);
        let file = env.fs().open(path, options).await?;
        file.write_at(0, Bytes::from(text)).await
    })
    .expect("written");
}

fn size(path: &Path) -> u64 {
    RealEnv::run(|env| async move {
        let file = env.fs().open(path, OpenOptions::new().read(true)).await?;
        file.size().await
    })
    .expect("a size")
}

async fn text(env: &RealEnv, path: &Path) -> String {
    let Ok(file) = env.fs().open(path, OpenOptions::new().read(true)).await else {
        return String::new();
    };
    let size = usize::try_from(file.size().await.expect("a size")).expect("small");
    let bytes = file.read_at(0, size).await.expect("read");
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The node says it before it looks at its store.
const RUNS: &str = "node 1 starts on";

/// The node traces it once at each start. By then it listens, and its store has been compared with its file.
const OPENED: &str = "RangesRestated";

#[test]
fn a_file_that_is_not_right_is_named_with_its_line() {
    let node = Node::new();
    node.file("snapshot_cap = 65", &node.ports);
    node.has_to_end_with(
        10,
        &["ERROR", "node.toml: line 1: snapshot_cap", "1 and 64"],
    );
    node.file("snapshotcap = 2", &node.ports);
    node.has_to_end_with(10, &["line 1: snapshotcap: nobody knows this key"]);
    let mut far = node.ports.clone();
    far[2] = "10.0.0.3:7103".parse().expect("an address");
    node.file("", &far);
    node.has_to_end_with(10, &["cluster.nodes.3", "not a local address"]);
}

#[test]
fn a_data_directory_that_is_missing_or_taken_or_full_is_told() {
    let mut node = Node::new();
    node.file("min_free_mib = 1099511627776", &node.ports);
    node.has_to_end_with(13, &["MiB are free", "min_free_mib"]);
    node.file("", &node.ports);
    node.run_until(RUNS);
    node.has_to_end_with(12, &["another process has the data directory"]);
    node.kill();
    let path = node.at("node.toml");
    let gone = RealEnv::run(|env| async move { text(&env, &path).await });
    write(
        &node.at("node.toml"),
        gone.replace("/data\"", "/unmounted\""),
    );
    node.has_to_end_with(11, &["is not there. Is its disk mounted?"]);
}

/// The first start founds the cluster alone. The second one has another address for node 3, and the third
/// one has the first file again.
#[test]
fn a_store_that_another_cluster_founded_is_refused() {
    let mut node = Node::new();
    node.run_until(OPENED);
    node.kill();
    let mut moved = node.ports.clone();
    moved[2].set_port(1);
    node.file("", &moved);
    node.has_to_end_with(14, &["founded with another configuration"]);
    node.file("", &node.ports);
    let log = node.log();
    let failed = |line: &str| line.contains(" ERROR ") && line.contains("RaftServerFailed");
    assert!(log.lines().any(failed), "{log}");
    assert_eq!(log.matches(OPENED).count(), 1, "{log}");
    node.run_until(OPENED);
}

/// Where there is no room for a ballast the node goes on without one, since its operator may have just
/// deleted it to get the room.
#[test]
fn a_ballast_is_made_where_there_is_room_for_it() {
    let mut node = Node::new();
    node.file("ballast_mib = 2", &node.ports);
    node.run_until(OPENED);
    assert_eq!(size(&node.at("data/ballast")), 2 << 20);
    node.kill();
    // Twice what is free above min_free_mib, so that it does not matter what else writes meanwhile.
    let data = node.at("data");
    let free = RealEnv::run(|env| async move { env.fs().free(&data).await }).expect("told") >> 20;
    let ballast = free.min(1 << 20);
    let least = free - ballast / 2;
    let first = format!("ballast_mib = {ballast}\nmin_free_mib = {least}");
    node.file(&first, &node.ports);
    node.run_until("there is no room for a ballast");
    wait("the node goes on", || {
        node.log().matches(OPENED).count() == 2
    });
    assert_eq!(size(&node.at("data/ballast")), 2 << 20);
}

#[test]
fn a_network_that_is_not_local_is_told_at_each_start() {
    let mut node = Node::new();
    node.file("insecure_network = true", &node.ports);
    for _ in 0..2 {
        node.run_until("WARN  insecure_network is on");
        node.kill();
    }
}

#[test]
fn an_address_that_is_taken_is_told() {
    let mut first = Node::new();
    first.run_until(OPENED);
    let second = Node::new();
    second.file("", &first.ports);
    second.has_to_end_with(20, &["this node ends with exit code 20"]);
}

/// A pipe that nobody reads from stands for a disk that hangs: opening it to write does not return.
#[test]
fn a_disk_that_hangs_ends_the_node() {
    let node = Node::new();
    let pipe = Command::new("mkfifo").arg(node.at("data/LOCK")).status();
    assert!(pipe.expect("mkfifo").success());
    node.file("disk_call_s = 1", &node.ports);
    node.has_to_end_with(22, &["ERROR", "has not returned for", "data/LOCK"]);
}

/// The client asks until the node answers. A node alone has no leader, so a write that is not too large
/// gets another answer.
#[test]
fn a_node_refuses_a_value_that_is_too_large() {
    let mut node = Node::new();
    node.run_until(OPENED);
    let to = node.ports[0];
    let answer = |len: usize| {
        RealEnv::run(|env| async move {
            let any = "127.0.0.1:0".parse().expect("an address");
            let sock = env.net().bind(any).await.expect("a socket");
            let (key, value) = (Bytes::from_static(b"k"), Bytes::from(vec![7; len]));
            let (range, generation) = (RangeId(2), 1);
            let command = Write::Put { key, value };
            let request = Request {
                client: 9,
                seq: 1,
                command,
            };
            let request = RangedRequest {
                range,
                generation,
                request,
            };
            sock.send(to, request.encode()).await.expect("sent");
            let (_, bytes) = sock.recv().await.expect("an answer");
            RangedResponse::decode(bytes)
                .expect("an answer")
                .response
                .reply
        })
    };
    let too_large = Reply::Outcome(Outcome::Refused(SplitRefusal::TooLarge));
    assert_eq!(answer(MAX_VALUE_LEN + 1), too_large);
    assert_ne!(answer(MAX_VALUE_LEN), too_large);
}
