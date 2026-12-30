//! `ananke-client` as a process: its exit code and its output, against a server that the test plays (D-300).

use std::io::Read;
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use ananke_env::{Clock, Environment, Network, RangeState, RealEnv, Socket};
use ananke_raft::apply::{Command as Asked, Outcome, user_key};
use ananke_raft::client::{Reply, Response};
use ananke_raft::types::ServerId;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::identity::{Identity, Named, NodeFile, Order, Peer, Run, Standing, Variant};

/// A server that leads the one range of all texts. It has a value under "k", takes a put of "v" and says
/// nothing to any other.
fn says(asked: &RangedRequest) -> Option<Outcome> {
    let descriptor = RangeDescriptor {
        range: asked.range,
        generation: 1,
        since: 0,
        start: user_key(b""),
        end: user_key(&[0xff]),
        voters: vec![ServerId(1)],
        state: RangeState::Live,
    };
    match &asked.request.command {
        Asked::DescribeRange | Asked::Lookup { .. } => {
            Some(Outcome::Value(Some(descriptor.encode())))
        }
        Asked::Get { key } => Some(Outcome::Value((key == "k").then(|| "the value".into()))),
        Asked::Put { value, .. } if value != "v" => None,
        _ => Some(Outcome::Done),
    }
}

/// Node 1 at `at`, whose cluster has the number 77. Its socket hears nobody whose packets have no head.
fn node(at: SocketAddr, standing: Standing) -> Identity {
    let peer = |id| Peer {
        count: 1,
        store: 100 + id,
        run: Run::default(),
        at: at.to_string(),
    };
    Identity {
        node: NodeFile {
            node: 1,
            cluster: 77,
            store: 101,
            count: 1,
            run: Run::default(),
            standing,
            rebuilt: false,
            founding: 9,
            peers: (1..=3).map(|id| (id, peer(id))).collect(),
            gave_up: Vec::new(),
        },
        three: [1, 2, 3],
        places: (1..=3).map(|id| (id, at)).collect(),
        listen: at,
        rules: Variant::Correct,
    }
}

async fn serve(sock: Named<RealEnv>) {
    while let Ok((from, bytes)) = sock.recv().await {
        let asked = RangedRequest::decode(bytes).expect("a request");
        let Some(outcome) = says(&asked) else {
            continue;
        };
        let response = Response {
            client: asked.request.client,
            seq: asked.request.seq,
            reply: Reply::Outcome(outcome),
        };
        let range = asked.range;
        let answer = RangedResponse { range, response }.encode();
        sock.send(from, answer).await.expect("sent");
    }
}

/// It is killed when this is dropped, also where a test fails.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Runs the program with `args` against such a server: its exit code, its standard output, and its standard
/// error output.
fn client(args: &'static [&'static str]) -> (i32, String, String) {
    client_of(Standing::Member, args)
}

/// The same where the server's node has this standing.
fn client_of(standing: Standing, args: &'static [&'static str]) -> (i32, String, String) {
    RealEnv::run(|env| async move {
        let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
        let sock = env.net().bind(any).await.expect("a socket");
        let nodes = format!("1={}", sock.local_addr());
        let is = node(sock.local_addr(), standing);
        let sock = Named::node(env.clone(), sock, is);
        let _server = env.spawn("server", serve(sock));
        let child = Command::new(env!("CARGO_BIN_EXE_ananke-client"))
            .args(["--nodes", &nodes, "--timeout", "2"])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn();
        let mut child = Running(child.expect("started"));
        for _ in 0..3_000 {
            if let Some(ended) = child.0.try_wait().expect("a child") {
                let (mut out, mut err) = (String::new(), String::new());
                let (stdout, stderr) = (child.0.stdout.take(), child.0.stderr.take());
                stdout
                    .expect("piped")
                    .read_to_string(&mut out)
                    .expect("a text");
                stderr
                    .expect("piped")
                    .read_to_string(&mut err)
                    .expect("a text");
                return (ended.code().expect("an exit code"), out, err);
            }
            env.clock().sleep(Duration::from_millis(20)).await;
        }
        panic!("the program has not ended within a minute");
    })
}

#[test]
fn a_value_is_all_that_a_read_writes() {
    let (code, out, err) = client(&["get", "k"]);
    assert_eq!((code, out.as_str(), err.as_str()), (0, "the value\n", ""));
    let (code, out, err) = client(&["get", "nothing"]);
    assert_eq!((code, out.as_str()), (1, ""), "{err}");
    assert!(err.contains("no value"), "{err}");
}

#[test]
fn a_write_says_that_it_is_done() {
    for args in [
        &["put", "k", "v"][..],
        &["put", "--", "-k", "v"],
        &["delete", "k"],
    ] {
        let (code, out, err) = client(args);
        assert_eq!((code, out.as_str(), err.as_str()), (0, "done\n", ""));
    }
}

#[test]
fn a_write_without_an_answer_is_unknown() {
    let (code, out, err) = client(&["put", "k", "nobody answers"]);
    assert_eq!((code, out.as_str()), (4, ""), "{err}");
    assert!(
        err.starts_with("unknown: ") && err.contains("it can still happen"),
        "{err}"
    );
}

#[test]
fn what_is_not_done_and_a_wrong_call_have_codes_of_their_own() {
    // A key of more than 4 KiB, which no node takes.
    const LONG: &str = match std::str::from_utf8(&[b'k'; 5_000]) {
        Ok(long) => long,
        Err(_) => panic!(),
    };
    let (code, out, err) = client(&["put", LONG, "v"]);
    assert_eq!((code, out.as_str()), (3, ""), "{err}");
    assert!(err.starts_with("not done: "), "{err}");
    for args in [
        &["put", "k"][..],
        &["put", "-k", "v"],
        &["--nodes", "127.0.0.1:7101", "get", "k"],
        &[],
    ] {
        assert_eq!(client(args).0, 2, "{args:?}");
    }
}

/// The node's own socket refuses here (`Named`), and nothing of the server is asked.
#[test]
fn a_node_without_a_cluster_says_how_to_found_one() {
    for args in [&["put", "k", "v"][..], &["get", "k"]] {
        let (code, out, err) = client_of(Standing::Joining(Order::Init), args);
        assert_eq!((code, out.as_str()), (3, ""), "{err}");
        assert!(
            err.starts_with("not done: ") && err.contains("ananke-server init"),
            "{err}"
        );
    }
}
