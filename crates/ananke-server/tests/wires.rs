//! Three real nodes on wires that two machines have and one does not (D-328). Each listens on another address than the
//! one that the others know, and a client reaches them through the wire alone. No wire gives a node back to itself, as
//! not every router does. The one between two nodes is cut without a word and is whole again later.

#[path = "support/kept.rs"]
#[allow(dead_code, reason = "another test uses the rest")]
mod kept;
#[allow(dead_code, reason = "another test uses the rest")]
mod support;
#[path = "support/three.rs"]
mod three;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ananke_env::{Clock, Environment, Lock, RealEnv, Wire};
use ananke_raft::apply::{Command as Asked, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::system::{META_RANGE, ROOT_RANGE};
use bytes::Bytes;
use kept::Cluster;
use support::{KEYS, addresses, ask, read, wait, write};
use three::three;

/// After so long at most two nodes have noticed that the wire between them is cut, or that it is whole again: five
/// seconds without a word and two until the next try, and as much again for a machine that is busy.
const NOTICED: Duration = Duration::from_secs(14);

/// How long until `seen` says yes.
fn until(what: &str, seen: impl FnMut() -> bool) -> Duration {
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let from = clock.now();
    wait(what, seen);
    clock.now() - from
}

/// The wires of three nodes, and the lock on the ports where these listen.
type Wires = (Vec<Wire>, Lock);

/// Three nodes that know each other by the near ends of their wires. Nothing passes between nodes 1 and 2 while it is
/// `cut`, and never anything from a node to itself.
fn on_wires(cut: &Arc<AtomicBool>) -> (Cluster, Wires) {
    let (nodes, ground) = three("insecure_network = true");
    let (listens, lock) = addresses();
    // What the first words of a node end with.
    let ends: Vec<String> = nodes
        .iter()
        .map(|node| format!(" at {}", node.addr))
        .collect();
    let mut wires = Vec::new();
    for (nth, (node, listen)) in nodes.iter().zip(listens).enumerate() {
        let file = node.dir.join("node.toml");
        // The address of no machine for the first, and for each of the others one that nobody is told.
        let on = match nth {
            0 => format!("0.0.0.0:{}", listen.port()),
            _ => listen.to_string(),
        };
        write(&file, format!("listen = \"{on}\"\n{}", read(&file)));
        let (itself, cut) = (ends[nth].clone(), cut.clone());
        let other = [1, 0].get(nth).map(|other: &usize| ends[*other].clone());
        let lets = move |hello: &str| {
            let is_cut = cut.load(Ordering::SeqCst);
            let other = other.as_ref().filter(|_| is_cut);
            let stops =
                hello.ends_with(&itself) || other.is_some_and(|other| hello.ends_with(other));
            (!stops).then(|| hello.to_owned())
        };
        wires.push(Wire::new(node.addr, listen, lets).expect("a wire"));
    }
    (Cluster::of(nodes, ground), (wires, lock))
}

#[test]
fn nodes_and_a_client_work_on_wires_between_machines_and_a_cut_heals() {
    let cut = Arc::new(AtomicBool::new(false));
    let (mut cluster, _wires) = on_wires(&cut);
    cluster.put("before", 5);
    cluster.read_all(&[1, 2, 3]);

    // How often node `of` has said `what` of node `other`.
    let told = |cluster: &Cluster, of: usize, what: &str, other: usize| {
        let (event, whom) = (format!("{what} {{"), format!(" node: {other},"));
        let says = |line: &&str| line.contains(&event) && line.contains(&whom);
        cluster.nodes[of - 1].log().lines().filter(says).count()
    };
    let both = |what: &str, were: [usize; 2]| {
        told(&cluster, 1, what, 2) > were[0] && told(&cluster, 2, what, 1) > were[1]
    };
    let were = |what: &str| [told(&cluster, 1, what, 2), told(&cluster, 2, what, 1)];
    let (gone, back) = (were("PeerUnreachable"), were("PeerReached"));
    cut.store(true, Ordering::SeqCst);
    let noticed = until("nodes 1 and 2 say that they are apart", || {
        both("PeerUnreachable", gone)
    });
    let broken = |of: usize, other: usize| {
        let (event, why) = (
            format!("Broken {{ node: {other},"),
            "no answer for 5 seconds",
        );
        let says = |line: &str| line.contains(&event) && line.contains(why);
        cluster.nodes[of - 1].log().lines().any(says)
    };
    assert!(
        broken(1, 2) && broken(2, 1),
        "no line says that the connection between nodes 1 and 2 has broken, and why"
    );
    cut.store(false, Ordering::SeqCst);
    let healed = until("nodes 1 and 2 say that they are together again", || {
        both("PeerReached", back)
    });
    eprintln!("apart after {noticed:?}, together after {healed:?}");
    assert!(healed < NOTICED, "together only after {healed:?}");
    cluster.put("after", 5);
    cluster.read_all(&[1, 2, 3]);
}

/// The leader of a range that is split asks the leader of the first two for the number of the new one, by the address
/// that the cluster has for it. Here that is the same node.
#[test]
fn a_range_is_split_where_no_wire_gives_a_node_back_to_itself() {
    let (mut cluster, _wires) = on_wires(&Arc::default());
    cluster.put("left", 3);
    let leads = |range, node: usize| match cluster.leader(range) {
        Some(leads) if leads != node => {
            let to = node as u64;
            ask(cluster.nodes[leads - 1].addr, range, Asked::Transfer { to });
            false
        }
        leads => leads.is_some(),
    };
    wait("node 1 leads all ranges", || {
        [ROOT_RANGE, META_RANGE, KEYS].map(|range| leads(range, 1)) == [true; 3]
    });
    let (key, right) = (Bytes::from_static(b"m"), 0);
    let split = Asked::Split { key, right };
    let mut answer = None;
    wait("the keys are split", || {
        let now = ask(cluster.nodes[0].addr, KEYS, split.clone());
        if now != answer {
            eprintln!("node 1 answers to the split: {now:?}");
        }
        answer = now;
        matches!(&answer, Some(Reply::Outcome(outcome)) if !matches!(outcome, Outcome::Refused(_)))
    });
    cluster.put("right", 3);
    cluster.put("left again", 3);
    cluster.read_all(&[1, 2, 3]);
}
