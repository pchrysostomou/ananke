//! The watch over a program that runs on one thread (D-298).
//!
//! A second thread looks at two things. One is the oldest call to the disk that has not returned. An error of
//! the disk comes back to the task that made the call, but a disk that hangs gives none, and the other tasks
//! go on: a node would lead its ranges for as long and store nothing. So the watch ends the process where a
//! call is open for too long.
//!
//! The other is the step that the one thread is in. While a task runs from one `await` to the next no other
//! one does. The simulator lets a step take no time, so only the real program can show how long one is.
//!
//! **A call's age is counted in time that the watch has seen pass.** It looks every few milliseconds, and
//! what is between two looks counts as two of its pauses at most. So a process that was stopped for a minute,
//! or a machine that slept, does not take a healthy call for one that hangs.
//!
//! **The watch waits for nobody.** The log can stand on the disk that hangs, or go into a pipe that nobody
//! reads, and then whoever writes a line stands too. So a third thread writes what the watch has to say. It
//! is there from the start: at the end the system may have no thread left to give.

use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tokio::runtime::Handle;
use tokio::task::JoinHandle;

use tracing::Level;

use super::{emit, say};
use crate::TraceEvent;

/// How long the watch waits for its last line to be written.
const LAST_LINE: Duration = Duration::from_secs(1);

/// How many lines of the watch can wait for the thread that writes them. One more is lost.
const LINES: usize = 16;

/// Writes a line of the watch.
type Line = Box<dyn FnOnce() + Send>;

/// How many times [`Watch::step`] a step lasts before the watch says so while it goes on. Of a shorter one
/// the thread itself says how long it was, when it has ended.
const STANDS: u32 = 20;

/// What [`RealEnv::run_on_one_thread`](super::RealEnv::run_on_one_thread) watches for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watch {
    /// How long a call to the disk may be open. The process ends once one has been open for longer.
    pub disk_call: Duration,
    /// How long one step of a task may take before the trace says so ([`TraceEvent::LongStep`]).
    pub step: Duration,
    /// The exit code of a process that the watch ends.
    pub exit_code: i32,
}

/// The state that the watch and the watched share.
pub(super) struct Watcher {
    watch: Watch,
    /// How much time the watch has seen pass, in nanoseconds.
    seen: AtomicU64,
    calls: Mutex<Calls>,
    step: Mutex<Option<Step>>,
    over: AtomicBool,
}

/// The calls to the disk that are open, by their number, which is the order in which they came.
#[derive(Default)]
struct Calls {
    next: u64,
    open: BTreeMap<u64, Call>,
}

struct Call {
    what: &'static str,
    path: Arc<Path>,
    /// What [`Watcher::seen`] was when it came.
    since: u64,
}

struct Step {
    name: &'static str,
    began: Instant,
    told: bool,
}

/// Ends the watch when it is dropped.
pub(super) struct Over(Arc<Watcher>);

impl Drop for Over {
    fn drop(&mut self) {
        self.0.over.store(true, Ordering::Relaxed);
    }
}

/// A call to the disk that has not returned. It is over when this is dropped.
pub(super) struct OpenCall {
    watcher: Arc<Watcher>,
    number: u64,
}

impl Drop for OpenCall {
    fn drop(&mut self) {
        lock(&self.watcher.calls).open.remove(&self.number);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

impl Watcher {
    /// Starts the watch's thread and the one that writes its lines. They end soon after the [`Over`] is
    /// dropped.
    ///
    /// # Errors
    ///
    /// The system gives no thread.
    pub(super) fn start(watch: Watch) -> io::Result<(Arc<Self>, Over)> {
        let watcher = Arc::new(Self {
            watch,
            seen: AtomicU64::new(0),
            calls: Mutex::default(),
            step: Mutex::default(),
            over: AtomicBool::new(false),
        });
        let thread = |name: &str| std::thread::Builder::new().name(name.to_owned());
        let (tells, lines) = mpsc::sync_channel::<Line>(LINES);
        thread("watch-lines").spawn(move || lines.iter().for_each(|write| write()))?;
        let looks = watcher.clone();
        thread("watch").spawn(move || looks.run(&tells))?;
        Ok((watcher.clone(), Over(watcher)))
    }

    /// How long the watch waits between two looks.
    fn pause(&self) -> Duration {
        (self.watch.step / 2)
            .min(self.watch.disk_call / 10)
            .max(Duration::from_millis(1))
    }

    fn run(&self, tells: &SyncSender<Line>) {
        let pause = self.pause();
        let mut last = Instant::now();
        while !self.over.load(Ordering::Relaxed) {
            std::thread::sleep(pause);
            let now = Instant::now();
            let passed = nanos((now - last).min(2 * pause));
            last = now;
            let seen = self.seen.fetch_add(passed, Ordering::Relaxed) + passed;
            if let Some((what, path, open)) = self.hangs(seen) {
                self.end(tells, what, &path, open);
            }
            if let Some(event) = self.stands(now) {
                let _ = tells.try_send(Box::new(move || emit(event)));
            }
        }
    }

    /// Notes a call to the disk as open.
    pub(super) fn call(self: &Arc<Self>, what: &'static str, path: &Arc<Path>) -> OpenCall {
        let since = self.seen.load(Ordering::Relaxed);
        let mut calls = lock(&self.calls);
        let number = calls.next;
        calls.next += 1;
        let path = path.clone();
        calls.open.insert(number, Call { what, path, since });
        OpenCall {
            watcher: self.clone(),
            number,
        }
    }

    /// The oldest open call, if it has been open for too long. A look can come right after a call and count
    /// a whole pause for it, so a call has that much more.
    fn hangs(&self, seen: u64) -> Option<(&'static str, Arc<Path>, Duration)> {
        let calls = lock(&self.calls);
        let (_, call) = calls.open.first_key_value()?;
        let open = Duration::from_nanos(seen.saturating_sub(call.since));
        (open > self.watch.disk_call + 2 * self.pause())
            .then(|| (call.what, call.path.clone(), open))
    }

    /// The step that the thread is in, once in its life, if it has stood in it for long.
    fn stands(&self, now: Instant) -> Option<TraceEvent> {
        let mut step = lock(&self.step);
        let step = step.as_mut()?;
        let held = now.saturating_duration_since(step.began);
        if step.told || held <= self.watch.step * STANDS {
            return None;
        }
        step.told = true;
        Some(TraceEvent::LongStep {
            name: step.name,
            nanos: nanos(held),
            ended: false,
        })
    }

    /// Ends the process. No other thread of it runs on, also where the kernel keeps the one that is in the
    /// call until the disk answers.
    fn end(&self, tells: &SyncSender<Line>, what: &'static str, path: &Path, open: Duration) -> ! {
        let (written, waits) = mpsc::channel();
        let path = path.display().to_string();
        let last = move || {
            let ms = open.as_millis();
            say(
                Level::ERROR,
                &format!(
                    "a call to the disk has not returned for {ms} ms: {what} of {path}. This process ends."
                ),
            );
            emit(TraceEvent::DiskCallHangs {
                call: what,
                path,
                nanos: nanos(open),
            });
            let _ = written.send(());
        };
        let _ = tells.try_send(Box::new(last));
        // Where the line is lost, `written` goes with it and nothing is waited for.
        let _ = waits.recv_timeout(LAST_LINE);
        std::process::exit(self.watch.exit_code)
    }
}

/// Runs one step of a task, and traces it if it was long. Without a watch it runs it alone.
pub(super) fn measured<T>(
    watcher: Option<&Watcher>,
    name: &'static str,
    step: impl FnOnce() -> T,
) -> T {
    let Some(watcher) = watcher else {
        return step();
    };
    let began = Instant::now();
    *lock(&watcher.step) = Some(Step {
        name,
        began,
        told: false,
    });
    let value = step();
    *lock(&watcher.step) = None;
    let held = began.elapsed();
    if held > watcher.watch.step {
        emit(TraceEvent::LongStep {
            name,
            nanos: nanos(held),
            ended: true,
        });
    }
    value
}

/// `future`, each step of it measured.
pub(super) async fn watched<F: Future>(
    watcher: Option<Arc<Watcher>>,
    name: &'static str,
    future: F,
) -> F::Output {
    let mut future = std::pin::pin!(future);
    poll_fn(|cx| measured(watcher.as_deref(), name, || future.as_mut().poll(cx))).await
}

/// Where the environment runs its own tasks and its calls to the disk: the runtime, and the watch over them
/// if there is one.
#[derive(Clone)]
pub(super) struct Runs {
    pub(super) handle: Handle,
    pub(super) watcher: Option<Arc<Watcher>>,
}

impl fmt::Debug for Runs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runs").finish_non_exhaustive()
    }
}

impl Runs {
    /// Spawns a task of the transport.
    pub(super) fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle
            .spawn(watched(self.watcher.clone(), "net", future))
    }

    /// Runs `f`, a call to the disk about `path`, on the blocking pool. A panic inside `f` surfaces as an
    /// `io::Error`.
    pub(super) async fn blocking<T, F>(
        &self,
        what: &'static str,
        path: &Arc<Path>,
        f: F,
    ) -> std::io::Result<T>
    where
        T: Send + 'static,
        F: FnOnce() -> std::io::Result<T> + Send + 'static,
    {
        let open = self.watcher.as_ref().map(|w| w.call(what, path));
        let call = move || {
            let _open = open;
            f()
        };
        self.handle
            .spawn_blocking(call)
            .await
            .map_err(std::io::Error::other)?
    }
}
