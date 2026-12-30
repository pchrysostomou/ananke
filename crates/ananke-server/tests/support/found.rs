//! What makes a node a member for the tests: its directory, as an `init` that has ended leaves it, and the
//! order itself (D-310).

use std::net::SocketAddr;
use std::path::Path;

use ananke_env::{Environment, Network, RealEnv};
use ananke_server::file;
use ananke_shard::identity::head::Kind;
use ananke_shard::identity::{
    Asked as Ordered, Disk, Identity, Named, NodeFile, Order, Peer, Run, Standing, Variant, Wire,
};
use ananke_shard::server::founding;

use crate::support::read;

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
