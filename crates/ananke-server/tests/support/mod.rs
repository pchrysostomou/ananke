//! What the tests share that run the built program as a process (D-299, D-302).

use std::net::SocketAddr;
use std::path::Path;
use std::pin::pin;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use ananke_env::{
    Clock, Either, Environment, File, FileSystem, Lock, Network, OpenOptions, RealEnv, Socket, race,
};
use ananke_raft::apply::Command as Asked;
use ananke_raft::client::{Reply, Request};
use ananke_server::file;
use ananke_shard::RangeId;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::identity::head::Kind;
use ananke_shard::identity::{
    Asked as Ordered, Disk, Identity, Named, NodeFile, Order, Peer, Run, Standing, Variant, Wire,
};
use ananke_shard::server::founding;
use bytes::Bytes;

/// The range that has every key of a user, until somebody splits it.
pub const KEYS: RangeId = RangeId(2);

/// A process of the program. It is killed when this is dropped, also where a test fails: one that is left
/// over keeps the output of the tests open, and whoever reads that waits for good.
pub struct Running(pub Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts a node with the file `node.toml` in `dir`. What it says is added to the file `log` there.
pub fn start(dir: &Path) -> Running {
    let log = "exec \"$0\" node --config \"$1\" 2>> \"$2\"";
    let child = Command::new("sh")
        .args(["-c", log, env!("CARGO_BIN_EXE_ananke-server")])
        .args([dir.join("node.toml"), dir.join("log")])
        .stdin(Stdio::null())
        .spawn();
    Running(child.expect("started"))
}

/// Three addresses of this machine that no other run of these tests has while the lock is held.
///
/// Their ports lie below those that a system gives to whoever asks for any, which begin at 32768 on Linux
/// and at 49152 on macOS. From among those, the port of a node that was killed could go to somebody else
/// before the node is back.
pub fn addresses() -> (Vec<SocketAddr>, Lock) {
    let dir = std::env::temp_dir();
    RealEnv::run(|env| async move {
        for first in (13_000..19_000).step_by(3) {
            // The file of another user cannot be opened, and then the ports are his.
            let file = dir.join(format!("ananke-test-ports-{first}"));
            let Ok(Some(lock)) = env.fs().lock(&file).await else {
                continue;
            };
            let mut held = Vec::new();
            for port in first..first + 3 {
                held.extend(env.net().bind(([127, 0, 0, 1], port).into()).await);
            }
            if held.len() == 3 {
                return (held.iter().map(Socket::local_addr).collect(), lock);
            }
        }
        panic!("no three ports are free");
    })
}

/// Asks `done` until it says yes. A minute is far more than any of it takes. `done` can run an environment
/// of its own, so it is not asked inside of one.
pub fn wait(what: &str, mut done: impl FnMut() -> bool) {
    let clock = RealEnv::run(|env| std::future::ready(*env.clock()));
    let end = clock.now() + Duration::from_secs(60);
    while !done() {
        assert!(clock.now() < end, "{what}: not within a minute");
        RealEnv::run(|env| async move { env.clock().sleep(Duration::from_millis(5)).await });
    }
}

/// The exit code of `child`, which is `who` and has to end.
pub fn end_of(who: &str, child: &mut Running) -> Option<i32> {
    let mut code = None;
    wait(&format!("the end of {who}"), || {
        code = child.0.try_wait().expect("a child");
        code.is_some()
    });
    code.and_then(|code| code.code())
}

/// What the node at `to` answers to `command` for `range`, if it does within ten seconds.
pub fn ask(to: SocketAddr, range: RangeId, command: Asked) -> Option<Reply> {
    RealEnv::run(|env| async move {
        let any = "127.0.0.1:0".parse().expect("an address");
        let sock = env.net().bind(any).await.expect("a socket");
        let request = Request {
            client: 9,
            seq: 1,
            command,
        };
        let request = RangedRequest {
            range,
            generation: 1,
            request,
        };
        sock.send(to, request.encode()).await.expect("sent");
        let until = env.clock().now() + Duration::from_secs(10);
        let answer = pin!(sock.recv());
        match race(&env, answer, pin!(env.clock().sleep_until(until))).await {
            Either::Left(Ok((_, bytes))) => {
                let answer = RangedResponse::decode(bytes).expect("an answer");
                Some(answer.response.reply)
            }
            _ => None,
        }
    })
}

pub fn write(path: &Path, text: String) {
    RealEnv::run(|env| async move {
        let options = OpenOptions::new().write(true).create(true).truncate(true);
        let file = env.fs().open(path, options).await?;
        file.write_at(0, Bytes::from(text)).await
    })
    .expect("written");
}

/// The text of the file at `path`, and an empty one where it is missing.
pub fn read(path: &Path) -> String {
    RealEnv::run(|env| async move {
        let Ok(file) = env.fs().open(path, OpenOptions::new().read(true)).await else {
            return String::new();
        };
        let size = usize::try_from(file.size().await.expect("a size")).expect("small");
        let bytes = file.read_at(0, size).await.expect("read");
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

/// Makes the data directory of the file `node.toml` in `dir` that of a member, as an `init` that has ended
/// leaves it: the engine with the first state of the cluster, and then `NODE`. `change` may change what
/// `NODE` says, and the engine stays the node's own.
pub fn member(dir: &Path, change: impl FnOnce(&mut NodeFile)) {
    let file = file::read(&read(&dir.join("node.toml"))).expect("a file");
    let config = file.settings.server_config().expect("a configuration");
    let blank = Wire::<RealEnv>::blank(config.id.0, founding(&config));
    let who = Identity::new(&config, blank, Variant::Correct).expect("three nodes");
    let store = |id: u64| 0x91ab_03c2_d4e5_f600 + id;
    let peer = |(id, at): (&u64, &SocketAddr)| {
        let (store, run, at) = (store(*id), Run::default(), at.to_string());
        (
            *id,
            Peer {
                count: 1,
                store,
                run,
                at,
            },
        )
    };
    let mut node = NodeFile {
        cluster: 0x5f3a_9c0d_11e2_b7a4,
        store: store(config.id.0),
        count: 1,
        standing: Standing::Member,
        peers: who.places.iter().map(peer).collect(),
        ..who.node.clone()
    };
    let (own, first) = (node.store, who.first_state(&config));
    change(&mut node);
    RealEnv::run(|env| async move {
        let disk = Disk::new(env, config.engine, first, Variant::Correct);
        disk.make_engine(None, own).await?;
        disk.write(None, &node).await
    })
    .expect("a member");
}

/// Gives the node at `to` the order to found its cluster with the two others, and waits for a word of it.
pub fn init(to: SocketAddr) {
    RealEnv::run(|env| async move {
        let any = "127.0.0.1:0".parse().expect("an address");
        let sock = env.net().bind(any).await.expect("a socket");
        let sock = Named::client(env, sock);
        let (order, give_up) = (Order::Init, None);
        let ordered = Ordered { order, give_up }.encode();
        let sent = sock.say(to, Kind::Order, 0, &ordered).await;
        sent.expect("sent");
        sock.next().await.expect("an answer");
    });
}
