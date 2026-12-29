//! The program on one thread and the watch over it (D-298). A disk that hangs is played by a named pipe:
//! to open one for reading does not return until somebody opens it for writing.

use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use ananke_env::{Clock, Environment, FileSystem, OpenOptions, RealEnv, Watch, say, start_log};
use tracing::Level;

const CASE: &str = "ANANKE_REAL_WATCH_TEST_CASE";
const PIPE: &str = "ANANKE_REAL_WATCH_TEST_PIPE";
/// How long a call may be open in these tests.
const LIMIT: Duration = Duration::from_secs(4);
const HANGS: i32 = 74;
/// How long a child has before it counts as one that does not end. Nothing is measured by it.
const PATIENCE: Duration = Duration::from_secs(90);

fn watch(disk_call: Duration, step: Duration) -> Watch {
    Watch {
        disk_call,
        step,
        exit_code: HANGS,
    }
}

/// What a child does: it asks the disk for the pipe, says so before and after, and ends.
fn opens_the_pipe() {
    let pipe = PathBuf::from(std::env::var(PIPE).unwrap());
    let limits = watch(LIMIT, Duration::from_millis(50));
    RealEnv::run_on_one_thread(limits, |env| async move {
        println!("opening");
        let read = OpenOptions::new().read(true);
        env.fs().open(&pipe, read).await.unwrap();
        println!("returned");
    })
    .unwrap();
}

/// What a child does whose call hangs while it does something else, until the watch ends it. It says once
/// that the call is open.
fn hangs_beside(what: fn()) {
    let pipe = PathBuf::from(std::env::var(PIPE).unwrap());
    let limits = watch(LIMIT, Duration::from_millis(50));
    RealEnv::run_on_one_thread(limits, |env| async move {
        let inner = env.clone();
        env.spawn("opens", async move {
            let read = OpenOptions::new().read(true);
            let _ = inner.fs().open(&pipe, read).await;
        });
        env.clock().sleep(Duration::from_millis(300)).await;
        println!("open");
        loop {
            what();
            env.clock().sleep(Duration::from_millis(1)).await;
        }
    })
    .unwrap();
}

/// Starts `test` of this file again as a process of its own, with a new pipe. In that process it does
/// `what` instead, and this returns `None`.
fn child(test: &str, dir: &Path, what: fn()) -> Option<(Child, PathBuf)> {
    if std::env::var(CASE).is_ok_and(|case| case == test) {
        what();
        return None;
    }
    let pipe = dir.join("pipe");
    let made = Command::new("mkfifo").arg(&pipe).status().unwrap();
    assert!(made.success(), "mkfifo: {made}");
    let child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(CASE, test)
        .env(PIPE, &pipe)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    Some((child, pipe))
}

/// Waits for the child's end: its exit code, what it printed, and how long that took.
fn ended(mut child: Child) -> (Option<i32>, String, Duration) {
    let took = RealEnv::run(|env| async move {
        let begun = env.clock().now();
        while child.try_wait().unwrap().is_none() {
            let waited = env.clock().now() - begun;
            if waited > PATIENCE {
                child.kill().unwrap();
                panic!("the child has not ended after {waited:?}");
            }
            env.clock().sleep(Duration::from_millis(20)).await;
        }
        (child, env.clock().now() - begun)
    });
    let (mut child, took) = took;
    let mut said = String::new();
    if let Some(mut out) = child.stdout.take() {
        out.read_to_string(&mut said).unwrap();
    }
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    (child.wait().unwrap().code(), said, took)
}

fn sh(line: &str) {
    let done = Command::new("sh").args(["-c", line]).status().unwrap();
    assert!(done.success(), "{line}: {done}");
}

/// The line of a shell that lets the open of the pipe return. It opens it for both ways, which waits for
/// nobody: a child that has ended too early opens nothing any more, and the test has to say so and not wait.
fn answer(pipe: &Path) -> String {
    format!(": <> '{}'", pipe.display())
}

#[test]
fn a_call_that_never_returns_ends_the_process() {
    let dir = tempfile::tempdir().unwrap();
    let test = "a_call_that_never_returns_ends_the_process";
    let Some((child, pipe)) = child(test, dir.path(), opens_the_pipe) else {
        return;
    };
    let (code, said, took) = ended(child);
    assert_eq!(code, Some(HANGS), "{said}");
    assert!(took >= LIMIT, "it ended after {took:?}: {said}");
    let line = format!("open of {}. This process ends.", pipe.display());
    assert!(said.contains(&line), "{said}");
}

/// The child fills the pipe of its log, which nobody reads before it has ended. So its one thread stands in a
/// line, and what the watch has to say of that and of the call cannot be written either.
#[test]
fn a_call_that_never_returns_ends_the_process_where_nobody_reads_its_log() {
    fn fills_the_log() {
        start_log(Level::INFO);
        hangs_beside(|| say(Level::INFO, &"x".repeat(200)));
    }
    let dir = tempfile::tempdir().unwrap();
    let test = "a_call_that_never_returns_ends_the_process_where_nobody_reads_its_log";
    let Some((child, _)) = child(test, dir.path(), fills_the_log) else {
        return;
    };
    let (code, said, took) = ended(child);
    assert_eq!(code, Some(HANGS), "after {took:?}");
    assert!(!said.contains("This process ends"), "the log was not full");
}

/// A disk that hangs can hold as many threads as the system gives. The limit is set once the call is open.
#[cfg(target_os = "linux")]
#[test]
fn a_call_that_never_returns_ends_the_process_where_no_thread_is_left() {
    let dir = tempfile::tempdir().unwrap();
    let test = "a_call_that_never_returns_ends_the_process_where_no_thread_is_left";
    let Some((mut child, _)) = child(test, dir.path(), || hangs_beside(|| ())) else {
        return;
    };
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().contains("open")));
    sh(&format!("prlimit --pid {} --nproc=1:1", child.id()));
    let (code, said, _) = ended(child);
    assert_eq!(code, Some(HANGS), "{said}");
    assert!(said.contains("This process ends"), "{said}");
}

#[test]
fn a_call_that_is_slow_and_returns_does_not_end_the_process() {
    let dir = tempfile::tempdir().unwrap();
    let test = "a_call_that_is_slow_and_returns_does_not_end_the_process";
    let Some((child, pipe)) = child(test, dir.path(), opens_the_pipe) else {
        return;
    };
    sh(&format!("sleep 1; {}", answer(&pipe)));
    let (code, said, _) = ended(child);
    assert_eq!(code, Some(0), "{said}");
    assert!(said.contains("returned"), "{said}");
}

/// A process that was stopped has not waited for its disk meanwhile.
#[test]
fn a_call_that_was_open_while_the_process_was_stopped_does_not_end_it() {
    let dir = tempfile::tempdir().unwrap();
    let test = "a_call_that_was_open_while_the_process_was_stopped_does_not_end_it";
    let Some((mut child, pipe)) = child(test, dir.path(), opens_the_pipe) else {
        return;
    };
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().contains("opening")));
    let (id, stop, answer) = (child.id(), LIMIT.as_secs() + 2, answer(&pipe));
    sh(&format!(
        "sleep 1; kill -STOP {id}; sleep {stop}; kill -CONT {id}; sleep 1; {answer}"
    ));
    let said: Vec<String> = lines.map(Result::unwrap).collect();
    let (code, errors, _) = ended(child);
    assert_eq!(code, Some(0), "{said:?} {errors}");
    assert!(
        said.iter().any(|line| line.contains("returned")),
        "{said:?}"
    );
}

#[test]
fn the_end_of_the_program_does_not_wait_for_a_call_that_hangs() {
    fn ends_with_an_open_call() {
        let pipe = PathBuf::from(std::env::var(PIPE).unwrap());
        let limits = watch(Duration::from_secs(3_600), Duration::from_millis(50));
        RealEnv::run_on_one_thread(limits, |env| async move {
            let inner = env.clone();
            env.spawn("opens", async move {
                let read = OpenOptions::new().read(true);
                let _ = inner.fs().open(&pipe, read).await;
            });
            env.clock().sleep(Duration::from_millis(300)).await;
        })
        .unwrap();
        println!("the program has ended");
    }
    let dir = tempfile::tempdir().unwrap();
    let test = "the_end_of_the_program_does_not_wait_for_a_call_that_hangs";
    let Some((child, _)) = child(test, dir.path(), ends_with_an_open_call) else {
        return;
    };
    let (code, said, _) = ended(child);
    assert_eq!(code, Some(0), "{said}");
    assert!(said.contains("the program has ended"), "{said}");
}

/// Prints the environment's trace on the standard error output.
struct Prints;

impl tracing::Subscriber for Prints {
    fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
        metadata.target() == "ananke::trace"
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Value;
        impl tracing::field::Visit for Value {
            fn record_debug(&mut self, _: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                eprintln!("{value:?}");
            }
        }
        event.record(&mut Value);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// All tasks run on the thread that called, one step at a time, and a step that holds it is in the trace:
/// once while it goes on, and once with its length when it is over.
#[test]
fn one_thread_runs_every_task_and_a_long_step_is_traced() {
    fn stands() {
        tracing::subscriber::set_global_default(Prints).unwrap();
        let caller = std::thread::current().id();
        let limits = watch(LIMIT, Duration::from_millis(20));
        RealEnv::run_on_one_thread(limits, |env| async move {
            for (name, held) in [("short", 0), ("long", 900)] {
                let inner = env.clone();
                let (tell, told) = tokio::sync::oneshot::channel();
                env.spawn(name, async move {
                    assert_eq!(std::thread::current().id(), caller);
                    let until = inner.clock().now() + Duration::from_millis(held);
                    while inner.clock().now() < until {
                        std::hint::spin_loop();
                    }
                    tell.send(()).unwrap();
                });
                told.await.unwrap();
            }
        })
        .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let test = "one_thread_runs_every_task_and_a_long_step_is_traced";
    let Some((child, _)) = child(test, dir.path(), stands) else {
        return;
    };
    let (code, said, _) = ended(child);
    assert_eq!(code, Some(0), "{said}");
    let of = |name: &str, ended: &str| {
        let line = |l: &&str| {
            l.contains("LongStep")
                && l.contains(&format!("name: \"{name}\""))
                && l.contains(&format!("ended: {ended}"))
        };
        said.lines().filter(line).count()
    };
    assert_eq!((of("long", "false"), of("long", "true")), (1, 1), "{said}");
    assert_eq!(of("short", "false"), 0, "{said}");
}
