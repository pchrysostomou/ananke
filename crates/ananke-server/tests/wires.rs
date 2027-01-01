//! Three real nodes on wires that two machines have and one does not (D-328). Each listens on another address than the
//! one that the others know, a client reaches them through the wire alone, and the wire between two nodes is cut
//! without a word and is whole again later.

#[path = "support/kept.rs"]
#[allow(dead_code, reason = "another test uses the rest")]
mod kept;
#[allow(dead_code, reason = "another test uses the rest")]
mod support;
#[path = "support/three.rs"]
mod three;

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use ananke_env::{Clock, Environment, RealEnv};
use kept::Cluster;
use support::{Running, addresses, read, wait, write};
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

#[test]
fn nodes_and_a_client_work_on_wires_between_machines_and_a_cut_heals() {
    let (nodes, ground) = three("insecure_network = true");
    let (listens, _lock) = addresses();
    let mut wires = Vec::new();
    for (node, listen) in nodes.iter().zip(&listens) {
        let file = node.dir.join("node.toml");
        // The address of no machine for the first, and for each of the others one that nobody is told.
        let on = match wires.is_empty() {
            true => format!("0.0.0.0:{}", listen.port()),
            false => listen.to_string(),
        };
        write(&file, format!("listen = \"{on}\"\n{}", read(&file)));
        wires.push(format!("{}={listen}", node.addr));
    }
    let cut = nodes[0].dir.join("cut");
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/support/wire.py");
    let says = nodes[0].dir.join("wire");
    let line = "exec python3 -I \"$0\" \"$@\" > \"$WIRE_SAYS\"";
    let wire = Command::new("sh")
        .args(["-c", line])
        .args([&script, &cut])
        .args(&wires)
        .env("WIRE_SAYS", &says)
        .stdin(Stdio::null())
        .spawn();
    let _wire = Running(wire.expect("started"));
    wait("the wire is there", || read(&says).contains("there"));

    let mut cluster = Cluster::of(nodes, ground);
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
    let ends = format!("{} {}", cluster.nodes[0].addr, cluster.nodes[1].addr);
    write(&cut, ends);
    let noticed = until("nodes 1 and 2 say that they are apart", || {
        both("PeerUnreachable", gone)
    });
    write(&cut, String::new());
    let healed = until("nodes 1 and 2 say that they are together again", || {
        both("PeerReached", back)
    });
    eprintln!("apart after {noticed:?}, together after {healed:?}");
    assert!(healed < NOTICED, "together only after {healed:?}");
    cluster.put("after", 5);
    cluster.read_all(&[1, 2, 3]);
}
