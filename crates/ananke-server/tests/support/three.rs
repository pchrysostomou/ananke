//! Three nodes of one cluster for the tests, each a process with a directory of its own.

use std::net::SocketAddr;
use std::path::PathBuf;

use ananke_env::{Environment, FileSystem, Lock, RealEnv};

use crate::support::{Running, addresses, read, write};

pub struct Node {
    /// It stands first, so that it is killed before its directory goes.
    pub running: Option<Running>,
    pub dir: PathBuf,
    pub addr: SocketAddr,
}

impl Node {
    pub fn log(&self) -> String {
        read(&self.dir.join("log"))
    }
}

/// What the nodes stand on: their directories, and the lock on their ports.
pub type Ground = (tempfile::TempDir, Lock);

/// Three nodes on empty disks, with `first` at the top of each one's file. None of them runs yet.
pub fn three(first: &str) -> (Vec<Node>, Ground) {
    let dir = tempfile::tempdir().expect("a directory");
    let (ports, lock) = addresses();
    let mut nodes = String::new();
    for (at, addr) in ports.iter().enumerate() {
        nodes += &format!("{} = \"{addr}\"\n", at + 1);
    }
    let node = |(at, addr)| {
        let dir = dir.path().join(format!("node-{}", at + 1));
        let data = dir.join("data");
        let made = data.clone();
        RealEnv::run(|env| async move { env.fs().create_dir_all(&made).await }).expect("made");
        let own = format!("{first}\nballast_mib = 0\nid = {}\ndata = {data:?}", at + 1);
        write(
            &dir.join("node.toml"),
            format!("{own}\n[cluster.nodes]\n{nodes}"),
        );
        let running = None;
        Node { running, dir, addr }
    };
    let nodes = ports.into_iter().enumerate().map(node).collect();
    (nodes, (dir, lock))
}
