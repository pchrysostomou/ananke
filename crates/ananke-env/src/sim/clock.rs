//! The virtual clock (SPEC.md §1.2).

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use super::state::{Shared, State};
use crate::{Clock, Instant, NodeId, WallTime};

/// A node's clock: global virtual time with an offset and a rate error, without the time for which
/// it stood still, and counted from the last time at which it started again, if it did.
#[derive(Clone, Debug)]
pub(crate) struct NodeClock {
    pub(crate) skew_nanos: i64,
    pub(crate) drift_ppm: i64,
    /// The global times at which it started again from zero, the last one last
    /// ([`super::Sim::start_clock`]).
    // D-215
    pub(super) starts: Vec<Instant>,
    /// The global times at which it stopped and went on again ([`super::Sim::suspend`]), the last
    /// ones last. The second is `None` while it stands still.
    // D-296
    pub(super) stood: Vec<(Instant, Option<Instant>)>,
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
        let g = i128::from(self.running(global));
        let t = g
            + (g * i128::from(self.drift_ppm)).div_euclid(1_000_000)
            + i128::from(self.skew_nanos);
        Instant::from_nanos(u64::try_from(t.clamp(0, i128::from(u64::MAX))).unwrap_or(u64::MAX))
    }

    /// For how long it has been running when global virtual time is `global`, in nanoseconds: since
    /// zero, but for the times it stood still.
    // D-296
    fn running(&self, global: Instant) -> u64 {
        let still = |&(from, to): &(Instant, Option<Instant>)| {
            let to = to.map_or(global, |to| to.min(global));
            to.as_nanos().saturating_sub(from.as_nanos())
        };
        global.as_nanos() - self.stood.iter().map(still).sum::<u64>()
    }

    /// Stops it at `now`. Whether it ran until now.
    // D-296
    pub(super) fn stop(&mut self, now: Instant) -> bool {
        let runs = self.stood.last().is_none_or(|(_, to)| to.is_some());
        if runs {
            self.stood.push((now, None));
        }
        runs
    }

    /// Lets it go on from what it reads, if it stands still.
    // D-296
    pub(super) fn go_on(&mut self, now: Instant) {
        if let Some((_, to @ None)) = self.stood.last_mut() {
            *to = Some(now);
        }
    }

    /// The earliest global time at which it reads at least `local`, by its last start and by the
    /// times it has stood still until now.
    ///
    /// # Panics
    ///
    /// If it stands still and has yet to read that: nobody can say when. No task of its node runs
    /// then, so none asks.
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
        let mut at = u64::try_from(g.min(i128::from(u64::MAX))).unwrap_or(u64::MAX);
        // D-296: so long it has to run, and the times it stood still on the way come on top.
        for &(from, to) in &self.stood {
            if at <= from.as_nanos() {
                break;
            }
            let to = to.expect("a clock that stands still is asked for no later time");
            at = at.saturating_add(to.as_nanos() - from.as_nanos());
        }
        Instant::from_nanos(at)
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
        SimSleep {
            by: Some((self.node, deadline)),
            ..SimSleep::new(self.shared.clone(), at)
        }
    }
}

/// A timer on the virtual clock.
pub struct SimSleep {
    shared: Arc<Shared>,
    at: Instant,
    registered: bool,
    /// The node by whose clock it was set, and what that clock has to read. `None` if it was set
    /// by global time.
    by: Option<(NodeId, Instant)>,
}

impl SimSleep {
    /// A timer for global time `at`.
    pub(super) fn new(shared: Arc<Shared>, at: Instant) -> Self {
        Self {
            shared,
            at,
            registered: false,
            by: None,
        }
    }

    /// When it is due after all, if its clock stood still since it was set and has yet to read what
    /// it has to.
    // D-296: a timer that was set before a standstill asks the clock again.
    fn put_off(&self, st: &State) -> Option<Instant> {
        let (node, deadline) = self.by?;
        let clock = &st.nodes[&node].clock;
        if clock.stood.is_empty() {
            return None;
        }
        Some(clock.is_read_at(deadline)).filter(|&at| at > st.now)
    }
}

impl Future for SimSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        let mut st = this.shared.lock();
        if st.now >= this.at {
            let Some(at) = this.put_off(&st) else {
                return Poll::Ready(());
            };
            this.at = at;
            this.registered = false;
        }
        if !this.registered {
            st.register_timer(this.at, cx.waker().clone());
            this.registered = true;
        }
        Poll::Pending
    }
}
