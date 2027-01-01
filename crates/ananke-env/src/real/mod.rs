//! [`RealEnv`]: the production environment on tokio.
//!
//! A panic escaping a task spawned by [`Environment::spawn`] aborts the process
//! for either constructor. The transport tasks and blocking filesystem operations
//! run directly on Tokio.
//! For example, the storage engine detaches its flusher. Continuing to accept writes
//! after that task dies leaves the engine without a working flusher (D-200, #112).
//!
//! This module is the one place in the workspace allowed to touch the real clock, disk,
//! sockets and OS entropy; the `allow` below is what grants it (see clippy.toml). Unix
//! only: positional file I/O goes through `std::os::unix::fs::FileExt`.
#![allow(clippy::disallowed_methods, clippy::disallowed_types)]

mod clock;
mod fs;
mod log;
mod net;
mod rng;
mod watch;

use std::future::Future;
use std::io::{self, Write};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use tokio::runtime::Handle;

pub use self::clock::RealClock;
pub use self::fs::{Lock, RealFile, RealFs};
pub use self::log::{say, start_log};
#[cfg(feature = "wire")]
pub use self::net::Wire;
pub use self::net::{RealNet, RealSocket, SEND_QUEUE_BYTES, SEND_QUEUE_LEN};
pub use self::rng::RealRng;
pub use self::watch::Watch;
use self::watch::{Runs, Watcher, measured, watched};
use crate::task::TaskControl;
use crate::{Clock, Decision, Environment, Instant, TaskHandle, TaskId, TraceEvent};

/// `tracing` wants the level of an event when it is compiled.
macro_rules! at_its_level {
    ($level:expr, $($what:tt)*) => {
        match $level {
            tracing::Level::ERROR => tracing::error!($($what)*),
            tracing::Level::WARN => tracing::warn!($($what)*),
            tracing::Level::INFO => tracing::info!($($what)*),
            _ => tracing::debug!($($what)*),
        }
    };
}

/// The production [`Environment`]: a tokio runtime, the real disk, OS entropy and the
/// system clock.
///
/// Cheap to clone; every clone shares the same runtime handle, task-id counter and
/// clock epoch.
#[derive(Clone)]
pub struct RealEnv {
    inner: Arc<Inner>,
}

struct Inner {
    runs: Runs,
    clock: RealClock,
    fs: RealFs,
    net: RealNet,
    rng: RealRng,
    next_task: AtomicU64,
    /// The ranges whose refused reads the log has told of.
    reads_refused: log::ReadsRefused,
}

impl RealEnv {
    /// Builds a multi-threaded tokio runtime, runs `f` on it to completion, then shuts
    /// the runtime down. Tasks still running at that point are cancelled.
    ///
    /// This is how `ananke-server echo` starts. A panic escaping an environment task
    /// aborts the process, including if its destructor panics during shutdown.
    ///
    /// # Panics
    ///
    /// If called from inside a tokio runtime, or if the runtime cannot be built.
    pub fn run<F, Fut>(f: F) -> Fut::Output
    where
        F: FnOnce(RealEnv) -> Fut,
        Fut: Future,
    {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");
        let env = RealEnv::from_handle(runtime.handle().clone());
        runtime.block_on(f(env))
    }

    /// Runs `f` and every task of the environment on the calling thread, and returns when `f` has ended.
    /// This is how a node runs. Its tasks count on an order of events that the simulator can draw, and
    /// the simulator lets one task run at a time (D-110, D-114, D-251, D-261, D-298).
    ///
    /// A second thread watches, and does nothing else. It ends the process, with the exit code of `watch`
    /// and a line on the standard error output, where a call to the disk has not returned in time. A step
    /// that holds the one thread for long is traced ([`TraceEvent::LongStep`]). A third one writes the lines of
    /// the second, which must not stand where the log does.
    ///
    /// Tasks that still run when `f` has ended are cancelled. Calls to the disk that are open then are not
    /// waited for, as they are by [`run`](Self::run): one that hangs would keep the program for good. What
    /// they were to write is written or not, as after a kill.
    ///
    /// # Errors
    ///
    /// The system gives no thread for the watch, or the runtime cannot be built. Nothing of `f` has run then.
    ///
    /// # Panics
    ///
    /// If called from inside a tokio runtime.
    // D-298
    pub fn run_on_one_thread<F, Fut>(watch: Watch, f: F) -> io::Result<Fut::Output>
    where
        F: FnOnce(RealEnv) -> Fut,
        Fut: Future,
    {
        // Before the runtime, so that it is dropped after it: a panic in `f` drops the runtime, which waits
        // for the open calls, and then the watch has to go on.
        let (watcher, _over) = Watcher::start(watch)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let env = RealEnv::on(Runs {
            handle: runtime.handle().clone(),
            watcher: Some(watcher.clone()),
        });
        let output = runtime.block_on(watched(Some(watcher), "main", f(env)));
        runtime.shutdown_background();
        Ok(output)
    }

    /// Wraps an existing runtime handle. The runtime must have its time driver enabled.
    /// The clock's epoch is the moment of this call. A panic escaping a task spawned
    /// through this environment aborts the embedding process as well.
    #[must_use]
    pub fn from_handle(handle: Handle) -> RealEnv {
        RealEnv::on(Runs {
            handle,
            watcher: None,
        })
    }

    fn on(runs: Runs) -> RealEnv {
        RealEnv {
            inner: Arc::new(Inner {
                fs: RealFs::new(runs.clone()),
                net: RealNet::new(runs.clone()),
                runs,
                clock: RealClock::new(),
                rng: RealRng,
                next_task: AtomicU64::new(1),
                reads_refused: log::ReadsRefused::default(),
            }),
        }
    }
}

impl RealEnv {
    /// An event of the trace that comes at `now`, with the lines of the log that are due then.
    // D-295
    fn trace_at(&self, now: Instant, event: TraceEvent) {
        let (level, due) = self.inner.reads_refused.level(now, &event);
        for line in due {
            tracing::info!(target: "ananke::trace", "{line}");
        }
        if let Some(words) = log::words(&event) {
            at_its_level!(level, target: "ananke::trace", "{words}");
        }
        at_its_level!(level, target: "ananke::trace", ?event);
    }
}

impl std::fmt::Debug for RealEnv {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RealEnv").finish_non_exhaustive()
    }
}

impl Environment for RealEnv {
    type Clock = RealClock;
    type Fs = RealFs;
    type Net = RealNet;
    type Rng = RealRng;

    fn clock(&self) -> &RealClock {
        &self.inner.clock
    }

    fn fs(&self) -> &RealFs {
        &self.inner.fs
    }

    fn net(&self) -> &RealNet {
        &self.inner.net
    }

    fn rng(&self) -> &RealRng {
        &self.inner.rng
    }

    fn sched_rng(&self) -> &RealRng {
        &self.inner.rng
    }

    // PROPOSED(D-057): OS entropy, like every other stream under `RealEnv`.
    fn range_rng(&self, _range: u64) -> RealRng {
        RealRng
    }

    fn spawn<F: Future<Output = ()> + Send + 'static>(
        &self,
        name: &'static str,
        f: F,
    ) -> TaskHandle {
        let id = TaskId::new(self.inner.next_task.fetch_add(1, Ordering::Relaxed));
        self.trace(TraceEvent::TaskSpawned { task: id, name });
        let env = self.clone();
        let body = async move {
            f.await;
            env.trace(TraceEvent::TaskCompleted { task: id });
        };
        let join = self.inner.runs.handle.spawn(RealTaskBody {
            id,
            name,
            future: Some(Box::pin(body)),
            watcher: self.inner.runs.watcher.clone(),
        });
        TaskHandle::new(id, name, Box::new(RealTask(join)))
    }

    fn trace(&self, event: TraceEvent) {
        self.trace_at(self.inner.clock.now(), event);
    }

    // D-047: the real monotonic clock, from the environment's epoch.
    fn decision(&self) -> Decision {
        Decision::at(self.inner.clock.now())
    }

    // D-047: the log line carries the decision beside the event.
    fn trace_decided(&self, decided: Decision, event: TraceEvent) {
        let decided_ns = decided.instant().as_nanos();
        at_its_level!(log::level(&event), target: "ananke::trace", decided_ns, ?event);
    }
}

/// Where real-environment trace events go: the `ananke::trace` tracing target, those that an
/// operator needs above the debug level (D-299). The moirae studio path is the simulator's; this is
/// for logs.
pub(super) fn emit(event: TraceEvent) {
    at_its_level!(log::level(&event), target: "ananke::trace", ?event);
}

/// Tokio catches an unwind and stores it in the join handle, which may be
/// detached. Catch it first, including if dropping a cancelled future panics.
struct RealTaskBody<F> {
    id: TaskId,
    name: &'static str,
    future: Option<Pin<Box<F>>>,
    watcher: Option<Arc<Watcher>>,
}

impl<F: Future<Output = ()>> Future for RealTaskBody<F> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let task = &mut *self;
        at_task_boundary(task.id, task.name, || {
            measured(task.watcher.as_deref(), task.name, || {
                task.future.as_mut().expect("a live task").as_mut().poll(cx)
            })
        })
    }
}

impl<F> Drop for RealTaskBody<F> {
    fn drop(&mut self) {
        at_task_boundary(self.id, self.name, || drop(self.future.take()));
    }
}

fn at_task_boundary<T>(id: TaskId, name: &'static str, action: impl FnOnce() -> T) -> T {
    match catch_unwind(AssertUnwindSafe(action)) {
        Ok(value) => value,
        Err(_) => {
            // The panic hook has already reported the panic. A closed stderr
            // must still allow the process to abort.
            let _ = writeln!(
                std::io::stderr().lock(),
                "task#{} ({name}) panicked, aborting",
                id.get()
            );
            std::process::abort();
        }
    }
}

struct RealTask(tokio::task::JoinHandle<()>);

impl TaskControl for RealTask {
    fn abort(&self) {
        self.0.abort();
    }
}
