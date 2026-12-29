//! A client's write whose answer is lost (D-300): the program's client and three nodes with the program's
//! settings.
//!
//! The writer puts [`OLD`]. From then on nothing from the nodes reaches it. The other client waits until it
//! reads [`OLD`], writes [`NEW`] over it, and then the writer hears the nodes again. Once the writer has ended
//! the other client reads the key a last time. The one put of [`OLD`] took effect before [`NEW`] was written,
//! as that client had read it. So if it reads [`OLD`] once more, the put took effect twice.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use ananke_client::{Client, ClientConfig, Failed, Variant};
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, FileSystem, NodeId, TraceEvent};
use ananke_raft::ServerId;
use ananke_server::settings::{Cluster, Settings};
use bytes::Bytes;

const KEY: Bytes = Bytes::from_static(b"key");
/// What the writer puts.
pub const OLD: Bytes = Bytes::from_static(b"old");
/// What the other client writes over it.
pub const NEW: Bytes = Bytes::from_static(b"new");

/// Longer than an election, the writer's patience and the other client's three operations together.
const BOUND: Duration = Duration::from_secs(60);

/// What the two clients have got so far.
#[derive(Clone, Debug, Default)]
struct State {
    /// How the writer's put ended.
    ended: Option<Result<(), Failed>>,
    /// Whether the other client has written.
    written: bool,
    /// What the other client read last.
    last: Option<Option<Bytes>>,
}

/// What a run has shown.
#[derive(Clone, Debug)]
pub struct Report {
    /// The run's seed.
    pub seed: u64,
    /// How the writer's put ended.
    pub ended: Option<Result<(), Failed>>,
    /// How many times the writer sent its put.
    pub sends: usize,
    /// How many messages to the writer were lost.
    pub lost: usize,
    /// What the other client read once the writer had ended.
    pub last: Option<Option<Bytes>>,
}

/// Runs seed `seed` with a writer of `variant`.
#[must_use]
pub fn run(seed: u64, variant: Variant) -> Report {
    let mut sim = Sim::new(SimConfig::new(seed));
    let nodes: Vec<NodeId> = (0..3).map(|_| sim.add_node()).collect();
    let (writer, other) = (sim.add_node(), sim.add_node());
    let addr = |id: u8| SocketAddr::from(([10, 0, 3, id], 7_000));
    let servers: Vec<_> = (1..=3)
        .map(|id| (ServerId(u64::from(id)), addr(id)))
        .collect();
    let cluster = Cluster {
        nodes: servers.clone(),
        bootstrap: servers.iter().map(|(id, _)| *id).collect(),
    };
    for (node, (id, listen)) in nodes.iter().zip(&servers) {
        let settings = Settings::new(*id, *listen, PathBuf::from("data"), cluster.clone());
        let config = settings.server_config().expect("the settings fit");
        let env = sim.env(*node);
        env.clone().spawn("server", async move {
            let made = env.fs().create_dir_all(&settings.engine_dir()).await;
            made.expect("a directory");
            let _ = ananke_shard::run(env, config).await;
        });
    }
    let state = Arc::new(Mutex::new(State::default()));
    let config = |id, variant| ClientConfig {
        variant,
        ..ClientConfig::new(addr(id), servers.clone())
    };
    let env = sim.env(writer);
    env.clone()
        .spawn("writer", write(env, config(4, variant), state.clone()));
    let env = sim.env(other);
    env.clone().spawn(
        "other",
        overwrite(env, config(5, Variant::Correct), state.clone()),
    );

    let end = sim.now() + BOUND;
    let (mut cut, mut healed, mut seen) = (false, false, 0);
    let (mut sends, mut lost) = (0, 0);
    // An answer takes four milliseconds at least, one for each message on its way, so the writer is cut off
    // before it gets the one to its put.
    while sim.now() < end && lock(&state).last.is_none() {
        sim.run_for(Duration::from_millis(1));
        for record in sim.trace_from(seen) {
            seen += 1;
            match record.event {
                TraceEvent::ClientSend { .. } if record.node == Some(writer) => sends += 1,
                TraceEvent::MessageDropped { to, .. } if to == addr(4) => lost += 1,
                _ => {}
            }
        }
        if sends > 0 && !cut {
            cut = true;
            nodes.iter().for_each(|node| sim.block(*node, writer));
        }
        if lock(&state).written && !healed {
            healed = true;
            sim.heal();
        }
    }
    let State { ended, last, .. } = lock(&state).clone();
    Report {
        seed,
        ended,
        sends,
        lost,
        last,
    }
}

async fn write(env: SimEnv, config: ClientConfig, state: Arc<Mutex<State>>) {
    let mut client = Client::new(env, config).await.expect("a socket");
    let ended = client.put(KEY, OLD).await;
    lock(&state).ended = Some(ended);
}

async fn overwrite(env: SimEnv, config: ClientConfig, state: Arc<Mutex<State>>) {
    let mut client = Client::new(env.clone(), config).await.expect("a socket");
    while client.get(KEY).await != Ok(Some(OLD)) {
        env.clock().sleep(Duration::from_millis(20)).await;
    }
    if client.put(KEY, NEW).await.is_err() {
        return;
    }
    lock(&state).written = true;
    while lock(&state).ended.is_none() {
        env.clock().sleep(Duration::from_millis(20)).await;
    }
    if let Ok(last) = client.get(KEY).await {
        lock(&state).last = Some(last);
    }
}

fn lock(state: &Mutex<State>) -> std::sync::MutexGuard<'_, State> {
    state.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Report {
    /// Whether the put took effect once.
    ///
    /// # Errors
    ///
    /// That it took effect twice, or what the run did not come to.
    pub fn check(&self) -> Result<(), String> {
        let seed = self.seed;
        match &self.last {
            Some(Some(value)) if *value == NEW => Ok(()),
            Some(Some(value)) if *value == OLD => Err(format!(
                "seed {seed}: the put took effect twice: {OLD:?} was read and {NEW:?} written over it, and \
                 {OLD:?} was read again"
            )),
            last => Err(format!("seed {seed}: the last read is {last:?}")),
        }
    }
}
