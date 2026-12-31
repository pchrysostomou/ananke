//! Three processes found a cluster while nodes are killed and disks are lost (D-310).

mod support;
#[path = "support/three.rs"]
mod three;

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::{Clock, Environment, FileSystem, RealEnv, Rng};
use ananke_raft::apply::Command as Asked;
use support::{
    KEYS, OPENED, Running, WAITS, ask, end_of, heard, holds, moves, read, runs, start, typed,
    types, wait, write,
};
use three::{Ground, Node, three};

impl Node {
    /// What `NODE` says behind `word`, for each of its lines that begins with it. The file has the same text
    /// twice, and each ends with its sum.
    fn stands(&self, word: &str) -> Vec<String> {
        let text = read(&self.dir.join("data/NODE"));
        let text = text.split("\ncrc ").next().unwrap_or_default();
        let lines = text.lines().filter_map(|line| line.strip_prefix(word));
        lines.map(|rest| rest.trim_start().to_owned()).collect()
    }

    /// The number of the cluster that `NODE` names, and 0 where there is none.
    fn cluster(&self) -> u64 {
        let named = self.stands("cluster ").pop();
        named.map_or(0, |hex| u64::from_str_radix(&hex, 16).expect("a number"))
    }

    /// The three with the store of each. How often a node has started is only its own to say.
    fn list(&self) -> Vec<String> {
        let lines = self.stands("peer ").into_iter();
        let store = |line: String| line.split(" run ").next().unwrap_or_default().to_owned();
        lines.map(store).collect()
    }

    fn is_member(&self) -> bool {
        self.stands("state ") == ["member"]
    }

    /// Whether the node is on its way into a cluster and has the stores of all three.
    fn has_only_the_list(&self) -> bool {
        self.stands("state ") == ["joining init"] && self.list().len() == 3
    }

    /// What the node has said since its last start.
    fn says(&self) -> String {
        let log = self.log();
        log.rsplit("starts on").next().unwrap_or(&log).to_owned()
    }

    /// Starts the node and waits until it has begun, or on an empty disk until it waits.
    fn starts(&mut self, says: &str) {
        self.running = None;
        let before = self.log().matches(says).count();
        self.running = Some(start(&self.dir));
        wait(says, || self.log().matches(says).count() > before);
    }

    /// The node is killed, and it starts again where its disk was: on an empty directory.
    fn loses_its_disk(&mut self) {
        self.running = None;
        let (data, kept) = (self.dir.join("data"), self.dir.join("kept"));
        moves(&data, &kept, true);
        self.starts(WAITS);
    }

    /// Types `init` with the file of this node and `more`. It has to end with `code` and to say each of `says`.
    fn init(&self, more: &[&str], code: i32, says: &[&str]) {
        let more: Vec<&str> = ["--patience", "50"].iter().chain(more).copied().collect();
        let (ended, said) = typed(&self.dir, &more);
        assert_eq!(ended, Some(code), "init {more:?}: {said}");
        for word in says {
            assert!(said.contains(word), "init {more:?}: {word}: {said}");
        }
    }
}

/// Three nodes that found a cluster.
struct Three {
    nodes: Vec<Node>,
    _ground: Ground,
}

impl Drop for Three {
    /// Where the test fails it shows how each node stands and the last that it said.
    fn drop(&mut self) {
        if std::thread::panicking() {
            for (at, node) in self.nodes.iter().enumerate() {
                let stands = read(&node.dir.join("data/NODE"));
                let log = node.log();
                let last: Vec<&str> = log.lines().rev().take(12).collect();
                eprintln!("--- node {}\n{stands}\n{last:#?}", at + 1);
            }
        }
    }
}

impl Three {
    /// Three nodes on empty disks. Those of `run` run and wait for an order.
    fn new(run: &[usize]) -> Self {
        let (nodes, _ground) = three("");
        let mut three = Self { nodes, _ground };
        for id in run {
            three.nodes[id - 1].starts(WAITS);
        }
        three
    }

    /// The number of the one cluster of which all three are members, each with a server, once they are. None
    /// was ever a member of another one, but for `gone`, whose only member has lost its disk.
    fn is_one_cluster(&self, name: &str, gone: Option<u64>) -> u64 {
        for (at, node) in self.nodes.iter().enumerate() {
            let what = format!("{name}: node {} is a member and has a server", at + 1);
            wait(&what, || node.is_member() && node.says().contains(OPENED));
            let answer = ask(node.addr, KEYS, Asked::DescribeRange);
            assert!(answer.is_some(), "{what}: no answer");
        }
        let cluster = self.nodes[0].cluster();
        let list = self.nodes[0].list();
        assert_eq!(list.len(), 3, "{name}: {list:?}");
        for node in &self.nodes {
            let stands = (node.cluster(), node.list());
            assert_eq!(stands, (cluster, list.clone()), "{name}: two clusters");
        }
        let member = "is a member of cluster ";
        let logs = self.nodes.iter().map(Node::log).collect::<String>();
        let of = logs.split(member).skip(1);
        let of: BTreeSet<&str> = of.filter_map(|rest| rest.split(' ').next()).collect();
        let only: Vec<String> = gone.iter().chain([&cluster]).map(u64::to_string).collect();
        let only: BTreeSet<&str> = only.iter().map(String::as_str).collect();
        assert_eq!(of, only, "{name}: a node was a member of another cluster");
        cluster
    }
}

/// How many foundings the test disturbs, and how many of them at once.
const FOUNDINGS: u64 = 20;
const AT_ONCE: u64 = 5;

/// The seed of another run, where a test is to do again what that one did.
const SEED: &str = "ANANKE_FOUNDING_SEED";

/// Numbers that come from a seed.
struct Draws(u64);

impl Draws {
    /// The next number below `end`.
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % end
    }
}

/// One kill, in milliseconds after the command was typed.
#[derive(Debug)]
struct Kill {
    node: usize,
    at: u64,
    back: u64,
    killed: bool,
}

/// A founding in which nodes are killed.
struct Disturbed {
    name: String,
    three: Three,
    kills: Vec<Kill>,
    began: Duration,
    order: Option<Running>,
    orders: usize,
    /// The words of the command that found the cluster.
    said: Option<String>,
}

impl Disturbed {
    fn new(name: String, draws: &mut Draws, now: impl Fn() -> Duration) -> Self {
        let first = draws.below(3);
        let second = (draws.below(3) == 0).then(|| (first + 1 + draws.below(2)) % 3);
        let kill = |node| {
            let at = draws.below(4_000);
            let back = at + draws.below(1_000);
            let node = usize::try_from(node).expect("small");
            Kill {
                node,
                at,
                back,
                killed: false,
            }
        };
        let kills = std::iter::once(first).chain(second).map(kill).collect();
        let three = Three::new(&[1, 2, 3]);
        let order = types(&three.nodes[0].dir, &["--patience", "8"]);
        Self {
            name,
            three,
            kills,
            began: now(),
            order: Some(order),
            orders: 1,
            said: None,
        }
    }

    /// Kills and starts what is due. Where the first command has ended without a member, another one is
    /// typed as soon as each node is back. Whether a command says that the cluster is founded.
    fn goes_on(&mut self, now: Duration) -> bool {
        let now = u64::try_from((now - self.began).as_millis()).expect("small");
        let mut away = false;
        for kill in &mut self.kills {
            let node = &mut self.three.nodes[kill.node];
            if !kill.killed && now >= kill.at {
                node.running = None;
                kill.killed = true;
            }
            if kill.killed && node.running.is_none() && now >= kill.back {
                node.running = Some(start(&node.dir));
            }
            away |= !kill.killed || node.running.is_none();
        }
        if away || self.said.is_some() {
            return self.said.is_some() && !away;
        }
        let order = self.order.as_mut().expect("a command");
        if order.0.try_wait().expect("a child").is_none() {
            return false;
        }
        let (code, said) = heard(self.order.take().expect("a command"));
        match code {
            Some(0) => self.said = Some(said),
            Some(1 | 3) if self.orders == 1 => {
                self.order = Some(types(&self.three.nodes[0].dir, &["--patience", "40"]));
                self.orders = 2;
            }
            _ => panic!(
                "{} after {:?}: command {} ends with {code:?}: {said}",
                self.name, self.kills, self.orders
            ),
        }
        false
    }

    /// The founding has ended with one cluster, and it is the one that the command has named.
    fn ends(self) -> usize {
        let name = format!("{} after {:?}", self.name, self.kills);
        let cluster = self.three.is_one_cluster(&name, None);
        let said = self.said.expect("a command that ended");
        let names = format!("of cluster {cluster} already");
        let founded = format!("cluster {cluster} is founded");
        assert!(
            said.contains(&names) || said.contains(&founded),
            "{name}: cluster {cluster} is not the one of the command: {said}"
        );
        println!("{name}: cluster {cluster} with {} commands", self.orders);
        self.orders
    }
}

/// While a cluster is founded one node is killed at any moment, and sometimes a second one. They start again,
/// and all three come into one cluster, with one more command where the first one ended without it.
#[test]
fn a_cluster_is_founded_whatever_is_killed() {
    let seed = std::env::var(SEED).map_or_else(
        |_| RealEnv::run(|env| std::future::ready(env.rng().next_u64())),
        |seed| seed.parse().expect("a number"),
    );
    println!("{FOUNDINGS} foundings of {SEED}={seed}");
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let zero = clock.now();
    let now = || clock.now() - zero;
    let mut again = 0;
    for first in (0..FOUNDINGS).step_by(usize::try_from(AT_ONCE).expect("small")) {
        let founding = |at: u64| {
            let name = format!("founding {at} of {SEED}={seed}");
            Disturbed::new(name, &mut Draws(seed ^ at.rotate_left(32)), now)
        };
        let end = FOUNDINGS.min(first + AT_ONCE);
        let mut foundings: Vec<Disturbed> = (first..end).map(founding).collect();
        let what = format!("foundings {first} to {} of {SEED}={seed} end", end - 1);
        wait(&what, || {
            let mut ended = foundings.iter_mut().map(|one| one.goes_on(now()));
            ended.by_ref().fold(true, |all, one| all & one)
        });
        for founding in foundings {
            again += usize::from(founding.ends() == 2);
        }
    }
    println!("{again} of {FOUNDINGS} foundings of {SEED}={seed} needed a second command");
}

/// Three nodes that found a cluster, up to where node 3 cannot write a byte of `NODE` and ends, as at any error
/// of its disk. So no node has the list. The command that began it has ended too.
fn without_the_list() -> Three {
    let three = Three::new(&[1, 2]);
    let _order = types(&three.nodes[0].dir, &["--patience", "50"]);
    let line = "trap '' XFSZ; ulimit -f 0; exec \"$0\" node --config \"$1\"";
    let (code, said) = runs(&three.nodes[2].dir, line);
    assert_eq!(code, Some(21), "{said}");
    assert!(said.contains("File too large"), "{said}");
    assert!(three.nodes[2].stands("node ").is_empty(), "node 3 has NODE");
    let node = &three.nodes[1];
    wait("node 2 joins", || node.stands("state ") == ["joining init"]);
    assert!(three.nodes[0].list().len() < 3, "node 1 has the list");
    three
}

/// Three nodes that found a cluster, up to where nodes 1 and 2 have the list. Node 3 is killed before it has
/// it, so nobody is a member.
fn with_the_list() -> Three {
    for _ in 0..5 {
        let mut three = Three::new(&[1, 2, 3]);
        let _order = types(&three.nodes[0].dir, &["--patience", "50"]);
        wait("node 1 has the list", || three.nodes[0].list().len() == 3);
        three.nodes[2].running = None;
        if three.nodes[2].list().len() < 3 {
            for node in &three.nodes[..2] {
                wait("two nodes have the list", || node.has_only_the_list());
            }
            return three;
        }
    }
    panic!("node 3 had the list each time");
}

/// The words with which `init` says that node `node` has the list of `cluster` from a lost disk.
fn held(node: u64, cluster: u64) -> [String; 2] {
    [
        format!("node {node} has the list of cluster {cluster} from another node 1"),
        format!("--give-up {cluster}"),
    ]
}

/// Node 1 has an empty disk, and the others have the list of `cluster` from it. Its `init` says so and founds
/// nothing, also with a wrong number. With the right one it founds another cluster. `gone` is `cluster` where
/// node 1 was a member of it.
fn is_given_up(three: &Three, node: u64, cluster: u64, gone: Option<u64>) {
    let first = &three.nodes[0];
    let words = held(node, cluster);
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    let wrong = (cluster ^ 1).to_string();
    for more in [&[][..], &["--give-up", &wrong]] {
        first.init(more, 1, &words);
        let data = first.dir.join("data");
        assert_eq!(holds(&data), [(data.clone(), None)], "init {more:?}");
    }
    let right = cluster.to_string();
    first.init(&["--give-up", &right], 0, &["is founded"]);
    let another = three.is_one_cluster("given up", gone);
    assert_ne!(another, cluster, "the cluster that was given up");
}

/// No node has the list when node 1 or node 2 loses its disk. One more `init` founds a cluster then.
#[test]
fn a_disk_lost_before_the_list_costs_one_more_order() {
    for lost in [1, 2] {
        let mut three = without_the_list();
        three.nodes[lost - 1].loses_its_disk();
        three.nodes[2].starts(WAITS);
        three.nodes[0].init(&[], 0, &["is founded"]);
        three.is_one_cluster(&format!("without the disk of node {lost}"), None);
    }
}

/// Nodes 1 and 2 have the list and are no members when one of them loses its disk.
#[test]
fn a_disk_lost_with_the_list_says_how_to_go_on() {
    for lost in [1, 2] {
        let mut three = with_the_list();
        let cluster = three.nodes[0].cluster();
        three.nodes[lost - 1].loses_its_disk();
        three.nodes[2].starts("starts on");
        if lost == 1 {
            is_given_up(&three, 2, cluster, None);
        } else {
            three.nodes[0].init(&[], 0, &["is founded"]);
            let another = three.is_one_cluster("without the disk of node 2", None);
            assert_ne!(another, cluster, "a list with a disk that is gone");
        }
    }
}

/// Node 1 is a member, and the two others have not heard of it: they are killed at that moment.
fn a_first_member() -> Three {
    for _ in 0..5 {
        let mut three = Three::new(&[1, 2, 3]);
        let _order = types(&three.nodes[0].dir, &["--patience", "50"]);
        wait("node 1 is a member", || three.nodes[0].is_member());
        three.nodes[1].running = None;
        three.nodes[2].running = None;
        if three.nodes[1..].iter().all(Node::has_only_the_list) {
            return three;
        }
    }
    panic!("another node was a member each time");
}

/// The disk of a first member is lost before anybody has heard of it: that cluster can be given up. With the
/// disk of node 2 lost instead, the cluster lives with nodes 1 and 3.
#[test]
fn a_disk_lost_at_a_first_member_says_how_to_go_on() {
    let mut three = a_first_member();
    let cluster = three.nodes[0].cluster();
    three.nodes[0].loses_its_disk();
    three.nodes[1].starts("starts on");
    three.nodes[2].starts("starts on");
    is_given_up(&three, 2, cluster, Some(cluster));

    let mut three = a_first_member();
    let cluster = three.nodes[0].cluster();
    three.nodes[1].loses_its_disk();
    three.nodes[2].starts("starts on");
    let node = &three.nodes[2];
    wait("node 3 hears of the member", || {
        node.is_member() && node.says().contains(OPENED)
    });
    assert_eq!(node.cluster(), cluster);
    stays(
        &three,
        (1, 1),
        0,
        cluster,
        "of cluster {} already, and nothing was done",
    );
}

/// `init` at node 1, with and without `--give-up` for `cluster`, ends with `code` and `says`, and no node has
/// changed what its disk says of it. The one at `lost` of the three has an empty disk, and each of the others
/// is a member that has never heard as many of the three as `unheard` says.
fn stays(three: &Three, (lost, unheard): (usize, usize), code: i32, cluster: u64, says: &str) {
    let stand = || -> Vec<String> {
        let of = |node: &Node| read(&node.dir.join("data/NODE"));
        three.nodes.iter().map(of).collect()
    };
    // D-311: a member writes down where it heard each other node, within a second or so, and that is no work of
    // `init`. So the first picture has the start of each one that it hears, and has stood for longer than lies
    // between two such writes.
    let mut before = stand();
    wait("the members have written down whom they heard", || {
        RealEnv::run(|env| async move { env.clock().sleep(Duration::from_millis(1500)).await });
        let last = std::mem::replace(&mut before, stand());
        // The file has its text twice, so one copy of it is counted.
        let copy = |node: &String| node.split("\ncrc ").next().map(str::to_owned);
        let starts = |node| copy(node).map_or(0, |it| it.matches(" run 0 ").count());
        let mut members = before.iter().filter(|node| !node.is_empty());
        last == before && members.all(|node| starts(node) == unheard)
    });
    let number = cluster.to_string();
    for more in [&[][..], &["--give-up", &number]] {
        three.nodes[0].init(more, code, &[&says.replace("{}", &number)]);
        assert_eq!(stand(), before, "init {more:?}");
        assert_eq!(before[lost], "", "a store on an empty disk");
    }
}

/// Where another node is a member, the cluster lives, and nobody gives it up from an empty disk.
#[test]
fn a_cluster_with_a_member_is_not_given_up() {
    let mut three = Three::new(&[1, 2, 3]);
    three.nodes[0].init(&[], 0, &["is founded"]);
    let cluster = three.is_one_cluster("founded", None);
    // The node that runs says what it is, also to the file of another cluster at its address.
    let file = three.nodes[0].dir.join("node.toml");
    let own = read(&file);
    write(&file, own.replace("\n3 = ", "\n4 = "));
    let already = format!("node 1 was a member of cluster {cluster} already, and nothing was done");
    three.nodes[0].init(&[], 0, &[&already]);
    write(&file, own);
    three.nodes[0].loses_its_disk();
    let says = "belongs to cluster {}, so no other one is founded with it";
    stays(&three, (0, 0), 1, cluster, says);
}

/// While node 2 waits, a disk comes there with the engine of an earlier version, and `init` is typed before the
/// node has looked again. It ends, and nothing on that disk has changed.
#[test]
fn a_disk_that_comes_while_a_node_waits_is_not_written_to() {
    let mut three = Three::new(&[1, 2, 3]);
    let data = three.nodes[1].dir.join("data");
    let engine = data.join("engine");
    RealEnv::run(|env| async move { env.fs().create_dir_all(&engine).await }).expect("made");
    write(
        &data.join("engine/CURRENT"),
        "of an earlier version".to_owned(),
    );
    let before = holds(&data);
    let _order = types(&three.nodes[0].dir, &["--patience", "50"]);
    let mut node = three.nodes[1].running.take().expect("node 2 runs");
    let code = end_of("node 2", &mut node);
    assert_eq!(holds(&data), before, "node 2 has changed that disk");
    assert_eq!(code, Some(11), "{}", three.nodes[1].says());
}

/// The disk of node 2, which has the list, is mounted at node 1. `init` there says that it belongs to that
/// founding and may have the wrong file, and founds nothing.
#[test]
fn init_on_the_disk_of_another_node_founds_nothing() {
    let mut three = with_the_list();
    let cluster = three.nodes[0].cluster();
    three.nodes[0].running = None;
    three.nodes[1].running = None;
    let data = |at: usize| three.nodes[at].dir.join("data");
    let (first, second) = (data(0), data(1));
    moves(&first, &three.nodes[0].dir.join("kept"), false);
    moves(&second, &first, true);
    let before = holds(&first);
    three.nodes[0].starts("starts on");
    three.nodes[1].starts(WAITS);
    three.nodes[2].starts("starts on");
    let says = format!(
        "the disk of node 1 at {} belongs to cluster {cluster}, which another node has begun to found",
        first.display()
    );
    three.nodes[0].init(&[], 1, &[&says, "may be the wrong file"]);
    assert_eq!(
        holds(&first),
        before,
        "init has changed another node's disk"
    );
}
