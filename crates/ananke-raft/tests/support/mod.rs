//! Helpers shared by the Raft integration tests.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimEnv};
use ananke_env::{Environment, NodeId};

/// Runs a task on the simulated node and returns its result.
pub(super) fn on_node<T, F>(sim: &mut Sim, node: NodeId, task: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let result = Arc::new(Mutex::new(None));
    let finished = result.clone();
    let env = sim.env(node);
    let future = task(env.clone());
    env.spawn("test", async move {
        *finished.lock().unwrap() = Some(future.await);
    });
    while result.lock().unwrap().is_none() {
        sim.run_for(Duration::from_millis(1));
    }
    result.lock().unwrap().take().expect("the task finished")
}
