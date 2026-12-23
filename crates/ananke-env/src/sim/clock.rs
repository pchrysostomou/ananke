//! The virtual clock (SPEC.md §1.2).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use super::state::Shared;
use crate::{Clock, Instant, NodeId, WallTime};

/// A node's clock: global virtual time with an offset and a rate error, counted from the last
/// time at which it started again, if it did.
#[derive(Clone, Debug)]
pub(crate) struct NodeClock {
    pub(crate) skew_nanos: i64,
    pub(crate) drift_ppm: i64,
    /// The global times at which it started again from zero, the last one last
    /// ([`super::Sim::start_clock`]).
    // D-215
    pub(super) starts: Vec<Instant>,
}

impl NodeClock {
    /// What it reads when global virtual time is `global`: a node's own reading during a run,
    /// and [`super::RunHeader::node_time`]'s after it.
    // PROPOSED(D-137): shared with the run's header.
    pub(super) fn reads(&self, global: Instant) -> Instant {
        let since = self.starts.iter().rev().find(|&&start| start <= global);
        let before = since.map_or(0, |&start| self.ran(start).as_nanos());
        Instant::from_nanos(self.ran(global).as_nanos() - before)
    }

    /// What it would read at `global` if it had never started again.
    pub(super) fn ran(&self, global: Instant) -> Instant {
        let g = i128::from(global.as_nanos());
        let t = g
            + (g * i128::from(self.drift_ppm)).div_euclid(1_000_000)
            + i128::from(self.skew_nanos);
        Instant::from_nanos(u64::try_from(t.clamp(0, i128::from(u64::MAX))).unwrap_or(u64::MAX))
    }

    /// The earliest global time at which it reads at least `local`, by its last start.
    pub(super) fn is_read_at(&self, local: Instant) -> Instant {
        let before = self
            .starts
            .last()
            .map_or(0, |&start| self.ran(start).as_nanos());
        let t = i128::from(local.as_nanos()) + i128::from(before) - i128::from(self.skew_nanos);
        if t <= 0 {
            return Instant::ZERO;
        }
        let den = 1_000_000 + i128::from(self.drift_ppm);
        let g = (t * 1_000_000 + den - 1) / den;
        Instant::from_nanos(u64::try_from(g.min(i128::from(u64::MAX))).unwrap_or(u64::MAX))
    }
}

/// One node's view of virtual time: global time transformed by the node's skew and
/// drift. Timers resolve when the scheduler advances time past them.
#[derive(Clone)]
pub struct SimClock {
    pub(super) shared: Arc<Shared>,
    pub(super) node: NodeId,
}

impl std::fmt::Debug for SimClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SimClock")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl Clock for SimClock {
    fn now(&self) -> Instant {
        let st = self.shared.lock();
        st.node_time(self.node, st.now)
    }

    fn wall(&self) -> WallTime {
        let st = self.shared.lock();
        // The wall clock is the machine's, and it does not start again with a process.
        let local = st.nodes[&self.node].clock.ran(st.now);
        st.config
            .wall_epoch
            .checked_add(Duration::from_nanos(local.as_nanos()))
            .expect("simulated wall time overflowed")
    }

    fn sleep_until(&self, deadline: Instant) -> impl Future<Output = ()> + Send {
        let at = self.shared.lock().global_time(self.node, deadline);
        SimSleep::new(self.shared.clone(), at)
    }
}

/// A timer on the virtual clock.
pub struct SimSleep {
    shared: Arc<Shared>,
    at: Instant,
    registered: bool,
}

impl SimSleep {
    /// A timer for global time `at`.
    pub(super) fn new(shared: Arc<Shared>, at: Instant) -> Self {
        Self {
            shared,
            at,
            registered: false,
        }
    }
}

impl Future for SimSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut st = this.shared.lock();
        if st.now >= this.at {
            return Poll::Ready(());
        }
        if !this.registered {
            st.register_timer(this.at, cx.waker().clone());
            this.registered = true;
        }
        Poll::Pending
    }
}
