//! A person puts a new disk in the place of a lost one: three processes, and the command `replace` (D-324).

#[path = "support/kept.rs"]
mod kept;
mod support;
#[path = "support/three.rs"]
mod three;

use std::process::{Command, Stdio};
use std::time::Duration;

use ananke_env::{Clock, Environment, RealEnv, Rng};
use ananke_shard::identity::Standing;
use ananke_shard::system::META_RANGE;
use kept::Cluster;
use support::{
    KEYS, OPENED, Running, WAITS, addresses, end_of, heard, holds, moves, read, runs, start, typed,
    wait, write,
};
use three::{Node, three};

impl Node {
    /// Starts the node and waits until its log says `says` once more.
    fn starts(&mut self, says: &str) {
        self.running = None;
        let before = self.log().matches(says).count();
        self.running = Some(start(&self.dir));
        wait(says, || self.log().matches(says).count() > before);
    }

    /// The node is killed, and runs again on an empty directory. What it had is beside it as `kept`.
    fn loses_its_disk(&mut self, kept: &str) {
        self.running = None;
        moves(&self.dir.join("data"), &self.dir.join(kept), true);
        self.starts(WAITS);
    }

    /// Types `replace` for the node `id` with the file of this one.
    fn types(&self, id: usize, more: &[&str]) -> Running {
        let child = Command::new(env!("CARGO_BIN_EXE_ananke-server"))
            .args(["replace", &id.to_string(), "--config"])
            .arg(self.dir.join("node.toml"))
            .args(more)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn();
        Running(child.expect("started"))
    }

    /// Types it and waits for its end: it has to end with `code` and to say each of `says`, one behind the other.
    fn replace(&self, id: usize, more: &[&str], code: i32, says: &[&str]) {
        self.replace_and(id, more, code, says, |_| {});
    }

    /// The same, and `then` is asked as soon as the command has ended, with what it has said.
    fn replace_and(
        &self,
        id: usize,
        more: &[&str],
        code: i32,
        says: &[&str],
        then: impl FnOnce(&str),
    ) {
        // Less than the minute that a test waits for an end.
        let patient: &[&str] = if more.contains(&"--patience") {
            &[]
        } else {
            &["--patience", "50"]
        };
        let more = [patient, more].concat();
        let (ended, said) = heard(self.types(id, &more));
        then(&said);
        assert_eq!(ended, Some(code), "replace {id} {more:?}: {said}");
        let mut rest = said.as_str();
        for word in says {
            let at = rest.find(word);
            rest = &rest[at.unwrap_or_else(|| panic!("replace {id} {more:?}: {word}: {said}"))..];
        }
    }
}

fn sleeps(time: Duration) {
    RealEnv::run(|env| async move { env.clock().sleep(time).await });
}

/// Each node is away once, and all that was written is read from the two others, which take new writes too.
fn is_whole_without_each(cluster: &mut Cluster, name: &str) {
    for away in 1..=3 {
        cluster.nodes[away - 1].running = None;
        let others: Vec<usize> = (1..=3).filter(|id| *id != away).collect();
        cluster.read_all(&others);
        cluster.put(&format!("{name}-without-{away}"), 2);
        cluster.nodes[away - 1].starts(OPENED);
    }
    cluster.read_all(&[1, 2, 3]);
}

/// Node 3 loses its disk, then node 2, and each gets a new one by the order. The old disk of node 3 ends where it is
/// started again, and no range gets another leader by it.
#[test]
fn a_lost_disk_is_replaced_and_then_another_one() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 4);
    cluster.nodes[2].running = None;
    let old = cluster.nodes[2].copied_to("old");
    for (id, others) in [(3, "1 and 2"), (2, "1 and 3")] {
        cluster.nodes[id - 1].loses_its_disk("kept");
        let steps = [
            format!("node {id} asks nodes {others}, and listens for ten seconds"),
            format!("from here on the old disk of node {id} is worthless"),
            format!("node {id} has its place with a new store"),
            format!("node {id} is settled: another disk may be replaced now"),
        ];
        cluster.nodes[id - 1].replace(id, &[], 0, &steps.each_ref().map(String::as_str));
        cluster.put(&format!("behind-{id}"), 4);
    }
    let again = ["this command has changed nothing", "node 3 is settled"];
    cluster.nodes[2].replace(3, &[], 0, &again);
    is_whole_without_each(&mut cluster, "whole");
    wait("node 1 leads", || {
        cluster.hand_over(1);
        [META_RANGE, KEYS].map(|range| cluster.leader(range)) == [Some(1); 2]
    });
    cluster.nodes[2].running = None;
    let (led, list) = (cluster.led(), cluster.nodes[0].list());
    let code = end_of("the old store", &mut start(&old.dir));
    let log = old.log();
    let last = log.lines().last().unwrap_or_default();
    assert_eq!(code, Some(16), "{last}");
    assert!(
        last.contains("another disk has taken the place of this one as node 3"),
        "{last}"
    );
    let now = (cluster.led(), cluster.nodes[0].list());
    assert_eq!(now, (led, list), "something moves for the old disk");
    cluster.nodes[2].starts(OPENED);
    cluster.read_all(&[1, 2, 3]);
}

/// Node 3 is killed while the order is under way, every second time in the seconds in which it writes. Whoever types
/// the order again hears its end.
#[test]
fn a_replacement_comes_to_its_end_whenever_its_node_is_killed() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    for round in 0..4 {
        cluster.nodes[2].loses_its_disk(&format!("kept-{round}"));
        let (from, to) = [(0, 10_000), (10_000, 14_000)][round % 2];
        let after = RealEnv::run(|env| async move { from + env.rng().below(to - from) });
        let first = cluster.nodes[2].types(3, &[]);
        sleeps(Duration::from_millis(after));
        let node = &mut cluster.nodes[2];
        node.running = None;
        drop(first);
        let stands = read(&node.dir.join("data/NODE"));
        let state = stands.lines().find(|line| line.starts_with("state "));
        eprintln!("round {round}: killed {after} ms behind the order, with {state:?}");
        node.starts(if state.is_some() { "starts on" } else { WAITS });
        node.replace(3, &[], 0, &["node 3 is settled"]);
        cluster.put(&format!("round-{round}"), 2);
    }
    is_whole_without_each(&mut cluster, "killed");
}

/// An order with the number of another node, one for a node that has lost nothing, the disk of a node without its
/// engine, and another node that is away.
#[test]
fn an_order_waits_for_who_is_away_and_says_what_is_not_right() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    let file = ["node.toml is the file of node 3", "for node 2"];
    cluster.nodes[2].replace(2, &[], 1, &file);
    let healthy = ["this command has changed nothing", "node 1 is settled"];
    cluster.nodes[0].replace(1, &[], 0, &healthy);
    let node = &mut cluster.nodes[2];
    node.running = None;
    moves(
        &node.dir.join("data/engine"),
        &node.dir.join("engine"),
        false,
    );
    let (code, said) = runs(&node.dir, "exec \"$0\" node --config \"$1\"");
    assert_eq!(code, Some(15), "{said}");
    let back = format!(
        "type here: ananke-server replace 3 --config {}",
        node.dir.join("node.toml").display()
    );
    assert!(
        said.contains("keep what is there") && said.contains(&back),
        "{said}"
    );
    cluster.nodes[1].running = None;
    cluster.nodes[2].loses_its_disk("kept");
    let data = cluster.nodes[2].dir.join("data");
    let before = holds(&data);
    let away = [
        "waits for an answer of node 2",
        "nothing new for 14 seconds",
        "as long as it runs",
    ];
    // Ten seconds are enough for the first write where nobody stands against it.
    cluster.nodes[2].replace_and(3, &["--patience", "14"], 3, &away, |said| {
        let what = "something is written before both have answered";
        assert_eq!(holds(&data), before, "{what}: {said}");
    });
    // The order stays with the node.
    cluster.nodes[1].starts(OPENED);
    wait("node 3 goes on by itself", || {
        read(&data.join("NODE")).contains("state member")
    });
    cluster.nodes[2].replace(3, &[], 0, &["node 3 is settled"]);
    is_whole_without_each(&mut cluster, "away");
}

/// `init` on a blank machine beside two members names the order that it needs. A second disk waits as long as the new
/// store of the first is not filled, and where the old one is put back the cluster goes on.
#[test]
fn a_second_disk_waits_until_the_first_new_one_is_settled() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    cluster.nodes[0].loses_its_disk("kept");
    let (code, said) = typed(&cluster.nodes[0].dir, &["--patience", "50"]);
    assert_eq!(code, Some(1), "{said}");
    assert!(
        said.contains("put this new one in its place: ananke-server replace 1 --config"),
        "{said}"
    );
    cluster.nodes[0].replace(1, &[], 0, &["node 1 is settled"]);
    cluster.nodes[2].loses_its_disk("kept");
    let first = cluster.nodes[2].types(3, &[]);
    let place = cluster.nodes[2].dir.join("data/NODE");
    wait("node 3 has its place", || {
        read(&place).contains("state member")
    });
    // Without node 2 nobody fills the new store.
    cluster.nodes[1].running = None;
    drop(first);
    assert_eq!(cluster.nodes[2].is().standing, Standing::Member);
    cluster.nodes[1].loses_its_disk("kept");
    let waits = [
        "the disk of node 2 can still be read, put it back and wait",
        "goes on by itself once node 3 is settled",
        "only a backup brings them back",
        "--disk-is-gone",
    ];
    cluster.nodes[1].replace(2, &["--patience", "8"], 3, &waits);
    let node = &mut cluster.nodes[1];
    node.running = None;
    moves(&node.dir.join("data"), &node.dir.join("new"), false);
    moves(&node.dir.join("kept"), &node.dir.join("data"), false);
    node.starts(OPENED);
    cluster.nodes[2].replace(3, &[], 0, &["node 3 is settled"]);
    is_whole_without_each(&mut cluster, "second");
}

/// The old node 3 runs on at its place while a new disk gets the order at another one.
#[test]
fn an_order_waits_as_long_as_the_old_node_still_runs() {
    let mut cluster = Cluster::new("");
    cluster.put("before", 3);
    cluster.nodes[2].running = None;
    let mut new = cluster.nodes[2].copied_to("new");
    cluster.nodes[2].starts(OPENED);
    let (places, _lock) = addresses();
    let path = new.dir.join("node.toml");
    let text = read(&path);
    write(
        &path,
        text.replace(&new.addr.to_string(), &places[0].to_string()),
    );
    new.addr = places[0];
    new.loses_its_disk("copy");
    let words = [
        "has heard the old node 3 less than ten seconds ago",
        "nothing new for",
    ];
    let stands = new.dir.join("data/NODE");
    new.replace_and(3, &["--patience", "14"], 3, &words, |said| {
        let what = "something is written beside the old node";
        assert_eq!(read(&stands), "", "{what}: {said}");
    });
    cluster.nodes[2].running = None;
    new.replace(3, &[], 0, &["node 3 has its place", "node 3 is settled"]);
    cluster.nodes[2] = new;
    is_whole_without_each(&mut cluster, "moved");
}

/// Three nodes of no cluster have no place to give.
#[test]
fn a_replacement_without_a_cluster_ends_at_once() {
    let (mut nodes, _ground) = three("");
    for node in &mut nodes {
        node.starts(WAITS);
    }
    let none = ["nodes 1 and 2 belong to no cluster", "ananke-server init"];
    nodes[2].replace(3, &[], 1, &none);
}
