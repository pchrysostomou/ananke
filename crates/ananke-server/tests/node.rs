//! `ananke-server node` as a process of its own: how it ends, by its exit code and its last line (D-299).

#[path = "support/found.rs"]
mod found;
mod support;

use std::net::SocketAddr;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

use ananke_env::{Clock, Environment, File, FileSystem, Lock, OpenOptions, RealEnv};
use ananke_raft::apply::{Command as Asked, Outcome, SplitRefusal};
use ananke_raft::client::Reply;
use ananke_shard::client::MAX_VALUE_LEN;
use ananke_shard::identity::{NodeFile, Order, Standing};
use bytes::Bytes;
use found::{init, member};
use support::{
    KEYS, OPENED, Running, WAITS, addresses, ask, holds, moves, read, runs, start, typed, wait,
    write,
};

/// One node with a file of its own and an empty data directory.
struct Node {
    /// It stands first, so that it is killed before its directory goes.
    child: Option<Running>,
    dir: tempfile::TempDir,
    ports: Vec<SocketAddr>,
    _ports: Lock,
}

impl Node {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let (ports, lock) = addresses();
        let data = dir.path().join("data");
        RealEnv::run(|env| async move { env.fs().create_dir_all(&data).await }).expect("made");
        let node = Self {
            dir,
            ports,
            _ports: lock,
            child: None,
        };
        node.file("", &node.ports);
        node
    }

    /// [`Node::new`] with the data of a member of a cluster of three.
    fn member() -> Self {
        let node = Self::new();
        node.founded(|_| ());
        node
    }

    /// Gives the node the data of a member, whose `NODE` says what `change` makes of it.
    fn founded(&self, change: impl FnOnce(&mut NodeFile)) {
        member(self.dir.path(), change);
    }

    /// Writes 4 in place of 3 in the node's file, so that nodes 1, 2 and 4 found its cluster.
    fn names_another_three(&self) {
        let file = self.at("node.toml");
        write(&file, read(&file).replace("\n3 = ", "\n4 = "));
    }

    /// Everything in the data directory but the lock, with its bytes.
    fn holds(&self) -> Vec<(std::path::PathBuf, Option<Bytes>)> {
        holds(&self.at("data"))
    }

    /// Moves `from` in the node's directory to `kept`, and makes an empty directory in its place if `empty`.
    fn moves(&self, from: &str, empty: bool) {
        let kept = self.at(&format!("kept-{}", from.replace('/', "-")));
        moves(&self.at(from), &kept, empty);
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

    /// Starts the node and waits until its log has `line` once more than before.
    fn run_until(&mut self, line: &str) {
        let before = self.log().matches(line).count();
        self.child = Some(start(self.dir.path()));
        wait(line, || self.log().matches(line).count() > before);
    }

    fn kill(&mut self) {
        self.child = None;
    }

    fn log(&self) -> String {
        read(&self.at("log"))
    }

    /// A process that adds lines to the log without a pause. It ends by itself at 32 MiB.
    fn somebody_writes(&self) -> Running {
        let line = "ulimit -f 65536; while :; do echo another line; done >> \"$0\"";
        let child = Command::new("sh")
            .args(["-c", line])
            .arg(self.at("log"))
            .spawn();
        Running(child.expect("started"))
    }

    /// [`runs`] with this node's file.
    fn runs(&self, line: &str) -> (Option<i32>, String) {
        runs(self.dir.path(), line)
    }

    /// Starts the node, which has to end with `code` and to say why in its last line: all that it said. That
    /// goes into a pipe of its own, since another node can be writing into the log.
    fn has_to_end_with(&self, code: i32, says: &[&str]) -> String {
        let (ended, said) = self.runs("exec \"$0\" node --config \"$1\"");
        let last = said.lines().last().unwrap_or_default();
        assert_eq!(ended, Some(code), "{last}");
        for part in says {
            assert!(last.contains(part), "{part:?} is not in {last:?}");
        }
        said
    }

    /// [`Node::has_to_end_with`] of an end that says that nothing was touched, and is right.
    fn ends_untouched(&self, code: i32, says: &[&str]) {
        let held = self.holds();
        self.has_to_end_with(code, says);
        assert_eq!(self.holds(), held, "code {code}");
    }
}

/// The size of the file at `path`, if there is one.
fn size(path: &Path) -> Option<u64> {
    RealEnv::run(|env| async move {
        let file = env.fs().open(path, OpenOptions::new().read(true)).await;
        Some(file.ok()?.size().await.expect("a size"))
    })
}

/// The node says it before it looks at its store.
const RUNS: &str = "node 1 starts on";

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
    // The log gets a line all the time, and the last line of the second node is still its own.
    node.file("", &node.ports);
    node.run_until(RUNS);
    let writes = node.somebody_writes();
    node.has_to_end_with(12, &["another process has the data directory"]);
    drop(writes);
    node.kill();
    let file = node.at("node.toml");
    write(&file, read(&file).replace("/data\"", "/unmounted\""));
    node.has_to_end_with(11, &["is not there. Is its disk mounted?"]);
    // The line names what in it cannot be used.
    let node = Node::member();
    let ballast = node.at("data/ballast");
    RealEnv::run(|env| async move { env.fs().create_dir_all(&ballast).await }).expect("made");
    node.file("ballast_mib = 2", &node.ports);
    node.has_to_end_with(11, &["cannot be used: ballast: Is a directory"]);
}

/// A fourth node comes with a later version, and a file that has one now is refused.
#[test]
fn a_file_with_a_fourth_node_is_refused() {
    let node = Node::new();
    let mut four = node.ports.clone();
    four.push("127.0.0.1:1".parse().expect("an address"));
    node.file("", &four);
    node.has_to_end_with(10, &["cluster.nodes.4", "takes no fourth one"]);
}

/// Row 10. `NODE` has the three that founded the cluster and no address, so a node may get another one.
#[test]
fn a_store_that_another_cluster_founded_is_refused() {
    let mut node = Node::member();
    node.run_until(OPENED);
    node.kill();
    let held = node.holds();
    node.names_another_three();
    let says = [
        "data/NODE was founded with another part [cluster]",
        "nodes 1, 2, 3 found",
        "nodes 1, 2, 4 in",
    ];
    let said = node.has_to_end_with(14, &says);
    assert!(!said.contains(OPENED), "{said}");
    assert_eq!(node.holds(), held);
    let mut moved = node.ports.clone();
    moved[2].set_port(1);
    for ports in [moved, node.ports.clone()] {
        node.file("", &ports);
        node.run_until(OPENED);
        node.kill();
    }
}

/// Where there is no room for a ballast the node goes on with what is there.
#[test]
fn a_ballast_is_made_where_there_is_room_for_it() {
    let mut node = Node::member();
    write(&node.at("data/ballast"), String::new());
    node.file("ballast_mib = 2", &node.ports);
    node.run_until(OPENED);
    assert_eq!(size(&node.at("data/ballast")), Some(2 << 20));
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
    assert_eq!(size(&node.at("data/ballast")), Some(2 << 20));
}

/// Three nodes of one cluster on empty disks, with `first` in each of their files. None of them runs yet.
fn three(first: &str) -> Vec<Node> {
    let nodes = vec![Node::new(), Node::new(), Node::new()];
    for (id, node) in (1..).zip(&nodes) {
        node.file(first, &nodes[0].ports);
        let file = node.at("node.toml");
        let own = format!("id = {id}\n");
        write(&file, read(&file).replace("id = 1\n", &own));
    }
    nodes
}

/// Asks that `init` with the file of `node` ends with `code` and says each of `says`.
fn init_ends(node: &Node, more: &[&str], code: i32, says: &[&str]) -> String {
    let (ended, said) = typed(node.dir.path(), more);
    assert_eq!(ended, Some(code), "{said}");
    for word in says {
        assert!(said.contains(word), "{word}: {said}");
    }
    said
}

/// A person founds a cluster with one command at the first of its nodes. It ends once that one is a member,
/// and it has begun one founding, whose number it says as the nodes' logs do.
#[test]
fn a_person_founds_a_cluster_with_one_command() {
    let mut nodes = three("");
    nodes.iter_mut().for_each(|node| node.run_until(WAITS));
    let patient = ["--patience", "50"];
    let first = format!(
        "Ask node 1 at {}, with the file of node 1",
        nodes[0].ports[0]
    );
    init_ends(&nodes[1], &patient, 1, &[&first]);
    let said = init_ends(&nodes[0], &patient, 0, &["and node 1 is a member of it"]);
    let begun: Vec<&str> = said.split("node 1 founds cluster ").skip(1).collect();
    assert_eq!(begun.len(), 1, "one founding: {said}");
    let cluster = begun[0].lines().next().expect("a number");
    assert!(
        said.contains(&format!("cluster {cluster} is founded")),
        "{said}"
    );
    // The node has said it too, at that step and not only a minute later.
    let says = format!("node 1 founds cluster {cluster} and waits for an answer of nodes 2 and 3");
    let log = nodes[0].log();
    assert!(log.contains(&says), "the node is silent: {log}");
    for (at, node) in nodes.iter().enumerate() {
        wait("a server at each node", || node.log().contains(OPENED));
        let member = format!(
            "node {} is a member of cluster {cluster} from now on",
            at + 1
        );
        assert!(node.log().contains(&member), "{member}: {}", node.log());
    }
    let before = format!("was a member of cluster {cluster} already, and nothing was done");
    init_ends(&nodes[0], &patient, 0, &[&before]);
}

/// The command ends where it hears nothing new, and the founding goes on without it.
#[test]
fn a_founding_goes_on_by_itself_when_the_command_has_ended() {
    let mut nodes = three("");
    nodes[..2].iter_mut().for_each(|node| node.run_until(WAITS));
    let says = [
        "node 1 waits for an answer of nodes 2 and 3",
        "The last was: node 1 waits for an answer of node 3",
        "goes on with the founding by itself",
        "can be typed again",
    ];
    init_ends(&nodes[0], &["--patience", "3"], 3, &says);
    nodes[2].run_until(WAITS);
    for node in &nodes {
        wait("a server at each node", || node.log().contains(OPENED));
    }
}

/// What nobody but a person can set right: another part `[cluster]` at a node, an address that somebody has,
/// and a file that is not right.
#[test]
fn init_says_what_a_person_has_to_set_right() {
    let mut nodes = three("");
    nodes[1].names_another_three();
    nodes.iter_mut().for_each(|node| node.run_until(WAITS));
    let another = ["the file of node 2 has another part [cluster] than the one of node 1"];
    init_ends(&nodes[0], &["--patience", "50"], 1, &another);
    let taken = nodes[0].ports[0].to_string();
    init_ends(&nodes[0], &["--bind", &taken], 20, &[&taken]);
    nodes[0].file("colour = 1", &nodes[0].ports);
    init_ends(&nodes[0], &[], 10, &["node.toml: ", "colour"]);
}

/// Three processes on empty disks get the order to found a cluster. Each makes its ballast then, unasked.
#[test]
fn three_nodes_found_a_cluster_and_each_makes_its_ballast() {
    let mut nodes = three("ballast_mib = 2");
    for node in &mut nodes {
        node.run_until(WAITS);
        assert_eq!(size(&node.at("data/ballast")), None);
    }
    init(nodes[0].ports[0]);
    for node in &nodes {
        wait("a server at each node", || node.log().contains(OPENED));
        assert_eq!(size(&node.at("data/ballast")), Some(2 << 20));
    }
}

/// Row 3, and row 11 below it. A disk that is not mounted leaves an empty directory where the data was, and
/// the node cannot tell it from that of a new node. It can be the store's own directory that is empty.
#[test]
fn a_node_on_an_empty_disk_waits_and_writes_nothing() {
    let mut node = Node::member();
    node.file("ballast_mib = 2", &node.ports);
    node.run_until(OPENED);
    node.kill();
    node.moves("data", true);
    for _ in 0..2 {
        node.run_until(WAITS);
        let child = node.child.as_mut().expect("a child");
        assert_eq!(child.0.try_wait().expect("a child"), None, "it waits");
        let file = node.at("node.toml");
        let command = format!("type here: ananke-server init --config {}", file.display());
        wait("an empty disk says the command", || {
            node.log().contains(&command)
        });
        assert_eq!(node.holds(), [(node.at("data"), None)]);
        node.kill();
    }
    let engine = [
        "data/NODE says that node 1 has a store",
        "no engine of it",
        "data/engine",
    ];
    for empty in [true, false] {
        let node = Node::member();
        node.moves("data/engine", empty);
        node.ends_untouched(15, &engine);
    }
}

/// Row 7: a node that is on its way into a cluster says for whom it waits.
#[test]
fn a_joining_node_says_for_whom_it_waits() {
    let mut node = Node::new();
    node.founded(|node| node.standing = Standing::Joining(Order::Init));
    node.run_until("goes on");
    let says = "founds cluster 6861968562200950692 and waits for an answer of nodes 2 and 3";
    wait("a joining node says for whom", || node.log().contains(says));
}

/// Rows 4 to 6a, 8, 9 and 12: a directory that is not this node's, or not whole, is told and not touched.
#[test]
fn a_store_that_is_not_the_nodes_own_is_told_and_not_touched() {
    let text = |node: &Node| read(&node.at("data/NODE"));
    let node = Node::member();
    let sound = text(&node);
    node.moves("data/NODE", false);
    let file = node.at("node.toml");
    let back = format!(
        "type here: ananke-server replace 1 --config {}",
        file.display()
    );
    let says = [
        "an engine in",
        "no file NODE",
        "keep what is there",
        back.as_str(),
    ];
    node.ends_untouched(15, &says);
    let node = Node::member();
    node.moves("data/NODE", true);
    node.ends_untouched(21, &["data cannot be used: ", "Is a directory"]);
    let node = Node::member();
    write(&node.at("data/NODE"), sound.replace("store", "stare"));
    node.ends_untouched(15, &["data/NODE is damaged in both its copies"]);
    write(
        &node.at("data/NODE"),
        sound.replace("ananke node 1", "ananke node 2"),
    );
    node.ends_untouched(17, &["a later version", "in form 2", "the disk is healthy"]);
    let with = |change: fn(&mut NodeFile)| {
        let node = Node::new();
        node.founded(change);
        node
    };
    let restores = with(|node| node.standing = Standing::Joining(Order::Restore));
    restores.ends_untouched(15, &["begun to restore this node", "cannot restore"]);
    // D-318
    let adds = with(|node| node.standing = Standing::Joining(Order::Add));
    let says = [
        "a `add` of node 1 has begun",
        "cannot finish",
        "one that has begun it",
    ];
    adds.ends_untouched(18, &says);
    // The disk of node 2 with the file of node 1.
    let others = with(|node| (node.node, node.standing) = (2, Standing::Joining(Order::Add)));
    others.ends_untouched(18, &["a `add` of node 2 has begun"]);
    // D-323: this version goes on with a `replace`, but not with another node's.
    let replaces = with(|node| (node.node, node.standing) = (2, Standing::Joining(Order::Replace)));
    replaces.ends_untouched(
        15,
        &["is the data directory of node 2", "the one of node 1"],
    );
    let second = with(|node| node.node = 2);
    second.ends_untouched(
        15,
        &["is the data directory of node 2", "the one of node 1"],
    );
    let another = with(|node| node.store += 1);
    another.ends_untouched(15, &["data/engine is not the one of", "another store"]);
}

/// Its operator has deleted it to get the room, so the next start must not take the room again.
#[test]
fn a_ballast_that_was_deleted_comes_back_only_when_somebody_asks_for_it() {
    let mut node = Node::member();
    let ballast = node.at("data/ballast");
    write(&ballast, String::new());
    node.file("ballast_mib = 2", &node.ports);
    node.run_until(OPENED);
    assert_eq!(size(&ballast), Some(2 << 20));
    node.kill();
    RealEnv::run(|env| async move { env.fs().remove_file(&ballast).await }).expect("deleted");
    node.run_until(OPENED);
    let ballast = node.at("data/ballast");
    assert_eq!(size(&ballast), None);
    let log = node.log();
    assert!(log.contains("make an empty file named ballast"), "{log}");
    node.kill();
    write(&ballast, String::new());
    node.run_until(OPENED);
    assert_eq!(size(&ballast), Some(2 << 20));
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
    let mut first = Node::member();
    first.run_until(OPENED);
    let second = Node::new();
    second.file("", &first.ports);
    let listen = format!("cannot listen on {}: ", first.ports[0]);
    second.has_to_end_with(20, &["this node ends with exit code 20", &listen]);
}

/// Port 1 is for the system's own services.
#[test]
fn an_address_that_the_node_may_not_use_is_told() {
    let node = Node::new();
    let mut ports = node.ports.clone();
    ports[0].set_port(1);
    node.file("", &ports);
    node.has_to_end_with(20, &["cannot listen on 127.0.0.1:1: "]);
}

/// No file of the node may have more than 512 bytes. The log goes to a pipe, since it would be one too.
#[test]
fn an_error_of_the_disk_is_told_as_one() {
    let node = Node::member();
    let line = "trap '' XFSZ; ulimit -f 1; exec \"$0\" node --config \"$1\"";
    let (code, said) = node.runs(line);
    assert_eq!(code, Some(21), "{said}");
    assert!(said.contains("File too large"), "{said}");
}

/// The directory of an engine that has no mark and may not be read is named in the words of the refusal.
// D-314
#[test]
fn an_engine_directory_that_may_not_be_read_is_named() {
    let node = Node::member();
    let line = "D=\"${1%/*}/data/engine\"; rm \"$D/RAFT-STORE\"; chmod 300 \"$D\"; \
                \"$0\" node --config \"$1\"; code=$?; chmod 700 \"$D\"; exit $code";
    let (code, said) = node.runs(line);
    let last = said.lines().last().unwrap_or_default();
    assert_eq!(code, Some(21), "{last}");
    assert!(last.contains(": engine: Permission denied"), "{last}");
}

/// What a start reads and writes before its store is open, each with an error of the disk: the file of the store's
/// format, and the snapshot that is adopted.
#[test]
fn an_error_of_the_disk_while_the_store_starts_is_told_as_one() {
    let ends = |node: &Node, first: &str, says: &str| {
        let line = format!("{first} exec \"$0\" node --config \"$1\"");
        let (code, said) = node.runs(&line);
        let last = said.lines().last().unwrap_or_default();
        assert_eq!(code, Some(21), "{last}");
        assert!(last.contains(says), "{last}");
    };
    // No file of the node may have a byte.
    let full = "trap '' XFSZ; ulimit -f 0;";
    let mut node = Node::member();
    ends(&node, full, "data cannot be used: File too large");
    node.run_until(OPENED);
    node.kill();
    // The format stands there twice. Without its second half one of the two is left.
    let format = node.at("data/engine/RAFT-FORMAT");
    let half = size(&format).expect("the format") / 2;
    RealEnv::run(|env| async move {
        let file = env.fs().open(&format, OpenOptions::new().write(true));
        file.await?.set_size(half).await
    })
    .expect("cut");
    // Reading a directory is an error.
    let made = |path: std::path::PathBuf| {
        RealEnv::run(|env| async move { env.fs().create_dir_all(&path).await }).expect("made");
    };
    // `NODE` is written before the format, so a disk without room does not get that far. The format is mended
    // in its own file, so that file may be read here and not written.
    let mode = |mode: &str| format!("chmod {mode} \"${{1%/*}}/data/engine/RAFT-FORMAT\";");
    ends(
        &node,
        &mode("400"),
        "healing the store's format record: Permission denied",
    );
    made(node.at("data/engine/install/CURRENT"));
    ends(
        &node,
        &mode("600"),
        "adopting an installed snapshot: Is a directory",
    );
    let node = Node::member();
    node.moves("data/engine/RAFT-FORMAT", true);
    ends(&node, "", "reading the store's format: Is a directory");
    // The format is the first file of a new engine, and a founding makes one where `NODE` has the list.
    let node = Node::new();
    node.founded(|node| node.standing = Standing::Joining(Order::Init));
    node.moves("data/engine", true);
    ends(
        &node,
        "chmod 500 \"${1%/*}/data/engine\";",
        "making the store's engine: recording the store's format: Permission denied",
    );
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

/// Nodes 2 and 3 are not there, and node 1 tries again and again. Then node 2 comes and goes.
#[test]
fn a_node_that_cannot_be_reached_is_told_once_each_time() {
    let mut node = Node::member();
    node.run_until(OPENED);
    let told = |what: &str, id: u64| {
        let of = format!("{what} {{ node: {id},");
        node.log().matches(&of).count()
    };
    for id in [2, 3] {
        wait("a node is not there", || told("PeerUnreachable", id) == 1);
    }
    // The pauses between two tries grow from 50 ms to two seconds.
    RealEnv::run(|env| async move { env.clock().sleep(Duration::from_secs(4)).await });
    let mut second = Node::new();
    second.file("", &node.ports);
    let file = second.at("node.toml");
    write(&file, read(&file).replace("id = 1\n", "id = 2\n"));
    second.founded(|_| ());
    second.run_until(OPENED);
    wait("node 2 is there", || told("PeerReached", 2) == 1);
    assert_eq!(told("PeerUnreachable", 2), 1, "{}", node.log());
    second.kill();
    wait("node 2 is gone", || told("PeerUnreachable", 2) == 2);
    let broken = told("PeerConnectionBroken", 2);
    assert_eq!(broken, 1, "lines that the connection to node 2 has broken");
    assert_eq!((told("PeerUnreachable", 3), told("PeerReached", 3)), (1, 0));
}

/// The process may have one thread, which it has.
#[cfg(target_os = "linux")]
#[test]
fn a_node_does_not_start_without_the_watch_over_its_disk() {
    let node = Node::new();
    let (code, said) = node.runs("exec prlimit --nproc=1 \"$0\" node --config \"$1\"");
    assert_eq!(code, Some(23), "{said}");
    assert!(said.contains("no thread for the watch"), "{said}");
}

/// A node alone has no leader, so a write that is not too large gets another answer.
#[test]
fn a_node_refuses_a_value_that_is_too_large() {
    let mut node = Node::member();
    node.run_until(OPENED);
    let answer = |len: usize| {
        let (key, value) = (Bytes::from_static(b"k"), Bytes::from(vec![7; len]));
        ask(node.ports[0], KEYS, Asked::Put { key, value }).expect("an answer")
    };
    let too_large = Reply::Outcome(Outcome::Refused(SplitRefusal::TooLarge));
    assert_eq!(answer(MAX_VALUE_LEN + 1), too_large);
    assert_ne!(answer(MAX_VALUE_LEN), too_large);
}
