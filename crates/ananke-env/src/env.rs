//! The [`Environment`] trait (SPEC.md §1.1).

use std::future::Future;

use crate::{Clock, Decision, FileSystem, Network, Rng, TaskHandle, TraceEvent};

/// Everything non-deterministic a node can do.
///
/// Every crate is generic over `E: Environment` and never touches the outside world
/// except through it (DECISIONS.md D-003). Implementations are handles: cheap to clone
/// and passed by value into the tasks they spawn, which is why `Clone` is part of the
/// contract.
pub trait Environment: Clone + Send + Sync + 'static {
    /// Monotonic time, wall time and timers.
    type Clock: Clock;
    /// The filesystem.
    type Fs: FileSystem;
    /// Node-to-node transport.
    type Net: Network;
    /// Randomness.
    type Rng: Rng;

    /// This node's clock.
    fn clock(&self) -> &Self::Clock;
    /// This node's filesystem.
    fn fs(&self) -> &Self::Fs;
    /// This node's network.
    fn net(&self) -> &Self::Net;
    /// This node's randomness: the protocol stream (D-017). What protocol code and
    /// `DetHashMap` seeds draw from.
    fn rng(&self) -> &Self::Rng;
    /// This node's scheduling stream (D-017): what [`race`](crate::race) draws its poll
    /// order from. Kept apart from [`rng`](Self::rng) so an executor change never moves a
    /// protocol-visible draw. Under `RealEnv` both are OS entropy.
    fn sched_rng(&self) -> &Self::Rng;
    /// This node's stream for range `range`, `n{id}/r{range}/protocol` (Q13, D-017):
    /// what a range's protocol state is seeded from, so that one range's draws never
    /// move another's. The same range gives the same stream on every call and to every
    /// handle to the node, continuing where the last draw left it, as
    /// [`rng`](Self::rng) does; taking it or drawing from it moves no draw of any other
    /// stream. Under the simulator it is derived from the seed and the name; under
    /// `RealEnv` it is OS entropy.
    // PROPOSED(D-057): a named stream per node and range through the environment.
    fn range_rng(&self, range: u64) -> Self::Rng;
    /// A separately derived source for this range. The simulator starts it at
    /// the first draw of the named stream without advancing any live handle.
    /// An environment backed by OS entropy can use its ordinary range source.
    fn fresh_range_rng(&self, range: u64) -> Self::Rng {
        self.range_rng(range)
    }
    /// Runs `f` as a task named `name`.
    ///
    /// The name appears in traces and need not be unique. Dropping the returned handle
    /// detaches the task. A panic escaping the task propagates to the simulator's
    /// caller. In the real environment it aborts the process, including when
    /// dropping the task during cancellation or runtime shutdown.
    fn spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        name: &'static str,
        f: F,
    ) -> TaskHandle;
    /// Records `event` in the run's trace, decided now: its decision time and its
    /// durability time are the same instant (D-047).
    fn trace(&self, event: TraceEvent);
    /// A stamp of the moment a step takes a decision whose events it will trace
    /// later, once they are durable (D-047). Global virtual time under the
    /// simulator, never a node's skewed and drifting clock; under `RealEnv`, the
    /// monotonic clock `clock()` reads. It reads the time and nothing else, so
    /// taking one moves no schedule.
    // D-047: every trace record carries its decision time and its durability time.
    fn decision(&self) -> Decision;
    /// Records `event` in the run's trace as decided at `decided`: the record's time
    /// is still now, its durability time, and `decided` travels beside it
    /// (D-047). `trace(event)` means `trace_decided(decision(), event)`.
    // D-047: every trace record carries its decision time and its durability time.
    fn trace_decided(&self, decided: Decision, event: TraceEvent);
}
