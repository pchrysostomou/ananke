//! Running a scenario over many seeds at once (D-040).
//!
//! Every seed's `Sim` is independent: it reads no process-wide mutable state, and it
//! draws every stream from its seed by name (D-017), so the trace a seed produces does
//! not depend on which thread ran it or on what ran beside it. [`sweep`] runs seeds
//! `0..count` across rayon's global thread pool and hands back each seed's result in
//! seed order. The pool is one per process, so several sweeps in one test binary share
//! it and no more simulations run at once than the machine has cores, whatever the test
//! harness's own parallelism. `sim/tests/parallel.rs` proves the independence: a seed
//! run alone and the same seed run inside the driver, beside its neighbours, hash to
//! the same trace.
//!
//! A sweep's closure returns something small — a verdict, a count, a summary — and
//! drops the report, since a thousand traces do not fit in memory together; the
//! failing seed's trace is written inside the closure, where the report still is.
//! [`verdict`] then names the first failing seed in seed order and every other one.
//!
//! A closure that panics never gets that far, so [`sweep`] reports it (D-198). It lets
//! the other inputs finish, names every input that panicked, with the panic's text, and
//! writes the traces of the first five. What it prints does not depend on the workers,
//! except the order in which nested sweeps print.
//!
//! This is the one place outside `crates/ananke-env` that puts work on host
//! threads. The scheduler's ban on spawning (clippy.toml) is about the code under
//! test, which must not escape the simulator; the driver only decides which
//! simulator runs next, and `scripts/check-direct-io.sh` allows `rayon` in this
//! file alone.

use std::any::Any;
use std::cell::Cell;
use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::panic::{AssertUnwindSafe, Location, catch_unwind, resume_unwind};
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};

use ananke_env::sim::{PanicTrace, SimulationPanic, catch_sim_panic};
use rayon::prelude::*;

const TRACE_LIMIT: usize = 5;

thread_local! {
    // Includes the outer sweep and its current input when a closure starts another sweep.
    static PARENT: Cell<Option<(u64, u64)>> = const { Cell::new(None) };
}

struct CallSite {
    file: &'static str,
    line: u32,
    column: u32,
    invocation: u64,
}

impl CallSite {
    fn new(location: &'static Location<'static>) -> Self {
        let path = Path::new(location.file());
        let file = if path.is_absolute() {
            path.strip_prefix(env!("CARGO_MANIFEST_DIR"))
                .ok()
                .and_then(Path::to_str)
                .or_else(|| path.file_name().and_then(|name| name.to_str()))
                .unwrap_or("unknown")
        } else {
            location.file()
        };
        let mut id = DefaultHasher::new();
        (file, location.line(), location.column()).hash(&mut id);
        if let Some(parent) = PARENT.get() {
            parent.hash(&mut id);
        } else {
            // libtest names its test threads. Two tests may call the same sweep helper.
            std::thread::current().name().hash(&mut id);
        }
        Self {
            file,
            line: location.line(),
            column: location.column(),
            invocation: id.finish(),
        }
    }

    fn trace_name(&self, input: u64, seed: u64, label: &str) -> String {
        let leaf = self.file.rsplit(['/', '\\']).next().unwrap_or("sweep");
        format!(
            "panic-{leaf}-{}-{}-{:016x}-input-{input}-seed-{seed}-{label}",
            self.line, self.column, self.invocation
        )
    }
}

/// What the line of one panicking input says.
struct Named {
    /// The simulation it reached: its seed, and whether it was still running.
    simulation: Option<(u64, &'static str)>,
    /// What the panic said, from [`payload_text`].
    text: String,
}

/// A panic's own text, escaped so that it stays on one line.
///
/// The panic hook has already printed it, but on a rayon worker, and libtest gives a
/// worker's output to the test that started the pool. If that test passes, the hook's
/// copy is dropped. The line [`Failures::report`] prints goes to the test that failed.
fn payload_text(payload: &(dyn Any + Send)) -> String {
    if let Some(text) = payload.downcast_ref::<String>() {
        format!("{text:?}")
    } else if let Some(text) = payload.downcast_ref::<&'static str>() {
        format!("{text:?}")
    } else {
        "a payload that is neither String nor &'static str".to_owned()
    }
}

#[derive(Default)]
struct Failures {
    by_input: BTreeMap<u64, Named>,
    // Even an input that started no simulator consumes one of the first five slots.
    traces: BTreeMap<u64, Option<Box<PanicTrace>>>,
    first: Option<(u64, Box<dyn Any + Send>)>,
}

impl Failures {
    fn add(&mut self, input: u64, panic: SimulationPanic) {
        let simulation = panic.trace.as_ref().map(|trace| {
            (
                trace.seed(),
                if trace.partial() {
                    "partial"
                } else {
                    "completed"
                },
            )
        });
        let text = payload_text(panic.payload.as_ref());
        self.by_input.insert(input, Named { simulation, text });
        if self.first.as_ref().is_none_or(|(first, _)| input < *first) {
            self.first = Some((input, panic.payload));
        }
        self.traces.insert(input, panic.trace);
        if self.traces.len() > TRACE_LIMIT {
            self.traces.pop_last();
        }
    }

    fn report(mut self, site: &CallSite, payload: Box<dyn Any + Send>) -> ! {
        let mut lines = String::new();
        use std::fmt::Write as _;
        for (input, Named { simulation, text }) in self.by_input {
            let prefix = format!(
                "sweep {}:{}:{} input {input}",
                site.file, site.line, site.column
            );
            let Some((seed, label)) = simulation else {
                writeln!(
                    lines,
                    "{prefix}: no simulator started: panicked with {text}"
                )
                .unwrap();
                continue;
            };
            let detail = match self.traces.remove(&input).flatten() {
                None => "trace omitted (first five panicking inputs only)".to_owned(),
                Some(trace) => {
                    let name = site.trace_name(input, seed, label);
                    match catch_unwind(AssertUnwindSafe(|| {
                        let jsonl = trace.jsonl().map_err(std::io::Error::other)?;
                        crate::write_panic_trace(&name, jsonl)
                    })) {
                        Ok(Ok(path)) => path,
                        Ok(Err(error)) => format!("trace unavailable: {error}"),
                        Err(_) => "trace unavailable: export or I/O panicked".to_owned(),
                    }
                }
            };
            writeln!(
                lines,
                "{prefix}: seed {seed} {label}: {detail}: panicked with {text}"
            )
            .unwrap();
        }
        eprint!("{lines}");
        resume_unwind(payload)
    }
}

/// Runs `run` for every input in `0..count` and returns results in input order.
///
/// The trace that a panic leaves is the last simulation's. A closure that runs several
/// simulations must therefore check each one's report before it starts the next (D-198).
///
/// # Panics
///
/// Finishes the sweep, names every escaping panic and its text in input order, writes up
/// to five traces, and resumes the lowest panicking input's original payload (D-198).
#[track_caller]
pub fn sweep<T: Send>(count: u64, run: impl Fn(u64) -> T + Sync + Send) -> Vec<T> {
    let site = CallSite::new(Location::caller());
    let failures = Mutex::new(Failures::default());
    let results: Vec<_> = (0..count)
        .into_par_iter()
        .filter_map(|input| {
            let parent = PARENT.replace(Some((site.invocation, input)));
            let result = catch_sim_panic(AssertUnwindSafe(|| run(input)));
            PARENT.set(parent);
            match result {
                Ok(value) => Some(value),
                Err(panic) => {
                    tally(&failures).add(input, panic);
                    None
                }
            }
        })
        .collect();
    let mut failures = failures.into_inner().expect("seed panic collection");
    if let Some((_, payload)) = failures.first.take() {
        failures.report(&site, payload);
    }
    results
}

/// Locks a tally that the inputs of one [`sweep`] share. Every lock they share is taken
/// here (D-198).
///
/// An input that panics while it holds the tally poisons it. Taking the poison as an
/// error would fail every input that reaches the tally later. Which ones those are
/// depends on the workers, and [`sweep`] would name them and resume the lowest one's
/// payload in place of the failure's. Nobody reads the half-written tally: [`sweep`]
/// resumes the panic before it returns. The poison stays on the lock, so a test that
/// takes the tally out with `into_inner().unwrap()` still refuses one that a closure
/// left half written when it caught its own panic.
pub fn tally<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The verdict of a positive control over per-seed results in seed order: `Ok`
/// when every seed passed, else the first violation, which must name its seed,
/// followed by the other failing seeds so a run that fails on several says so at
/// once.
///
/// # Errors
///
/// The first failing seed's violation, with the other failing seeds appended.
pub fn verdict(results: &[Result<(), String>]) -> Result<(), String> {
    let mut failing = results
        .iter()
        .enumerate()
        .filter_map(|(seed, result)| result.as_ref().err().map(|v| (seed, v)));
    let Some((_, first)) = failing.next() else {
        return Ok(());
    };
    let others: Vec<String> = failing.map(|(seed, _)| seed.to_string()).collect();
    if others.is_empty() {
        Err(first.clone())
    } else {
        Err(format!("{first} (seeds {} failed too)", others.join(", ")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn results_come_back_in_seed_order() {
        assert_eq!(
            sweep(64, |seed| seed * 3),
            (0..64).map(|s| s * 3).collect::<Vec<_>>()
        );
        assert!(sweep(0, |seed| seed).is_empty());
    }

    #[test]
    fn the_verdict_names_the_first_failing_seed_and_the_rest() {
        assert_eq!(verdict(&[Ok(()), Ok(())]), Ok(()));
        let results = [
            Ok(()),
            Err("seed 1: first".to_owned()),
            Ok(()),
            Err("seed 3: later".to_owned()),
            Err("seed 4: later".to_owned()),
        ];
        assert_eq!(
            verdict(&results),
            Err("seed 1: first (seeds 3, 4 failed too)".to_owned())
        );
        assert_eq!(
            verdict(&[Err("seed 0: alone".to_owned())]),
            Err("seed 0: alone".to_owned())
        );
    }

    const PANIC_CASE: &str = "ANANKE_TEST_SWEEP_PANIC_CASE";

    fn diagnostic_fixture(case: &str) {
        use ananke_env::Environment;
        use ananke_env::sim::{Sim, SimConfig};
        use std::panic::{catch_unwind, panic_any};
        use std::sync::atomic::{AtomicU64, Ordering};
        let finished = AtomicU64::new(0);
        let payload = catch_unwind(|| {
            sweep(9, |input| {
                finished.fetch_add(1, Ordering::Relaxed);
                match input {
                    0 => (),
                    1 => panic_any(12345_u32),
                    2 if case == "nested" => {
                        let marker = catch_unwind(|| {
                            sweep(1, |_| {
                                let _sim = Sim::new(SimConfig::new(777));
                                panic!("nested failure")
                            })
                        });
                        assert!(marker.is_err());
                        panic!("outer failure without its own simulation");
                    }
                    2 => {
                        let mut sim = Sim::new(SimConfig::new(40 + input));
                        let node = sim.add_node();
                        sim.env(node).spawn("task", async move {
                            panic!("failed in task\nof input {input}")
                        });
                        sim.run_for(crate::echo::PING_INTERVAL);
                    }
                    _ => {
                        // Only the most recently completed scenario describes this panic.
                        let _ = crate::echo::run(80 + input, crate::echo::Variant::Correct);
                        let _ = crate::echo::run(40 + input, crate::echo::Variant::Correct);
                        panic!("failed after report");
                    }
                }
            })
        })
        .expect_err("the sweep must re-raise the lowest input's original payload");
        assert_eq!(payload.downcast_ref::<u32>(), Some(&12345));
        assert_eq!(finished.load(Ordering::Relaxed), 9);
    }

    /// The files in `out` under `dir`, by path, with what they hold.
    fn trace_files(dir: &Path) -> Vec<(String, String)> {
        use ananke_env::{Environment, File, FileSystem, OpenOptions, RealEnv};
        RealEnv::run(|env| async move {
            let fs = env.fs();
            let out = dir.join("out");
            let names = fs.read_dir(&out).await.unwrap();
            let mut files = Vec::new();
            for name in names {
                let path = out.join(name);
                let file = fs.open(&path, OpenOptions::new().read(true)).await.unwrap();
                let data = file
                    .read_at(0, usize::try_from(file.size().await.unwrap()).unwrap())
                    .await
                    .unwrap();
                files.push((
                    path.to_string_lossy().into_owned(),
                    String::from_utf8(data.to_vec()).unwrap(),
                ));
            }
            files
        })
    }

    #[test]
    fn panicking_inputs_are_ordered_and_leave_the_original_traces() {
        use ananke_env::{Environment, File, FileSystem, OpenOptions, RealEnv};
        use std::process::Command;

        if let Ok(case) = std::env::var(PANIC_CASE) {
            if case == "unwritable" {
                RealEnv::run(|env| async move {
                    env.fs()
                        .open(
                            Path::new("out"),
                            OpenOptions::new().write(true).create_new(true),
                        )
                        .await
                        .unwrap();
                });
            }
            if case == "collision" {
                // Both outer inputs call the same nested site with the same seed, and the
                // loop then has each call it again. So this process uses two names, each
                // of them twice, and all four traces must stay.
                for _ in 0..2 {
                    sweep(2, |_| {
                        let escaped = catch_unwind(|| {
                            sweep(1, |_| {
                                let _sim =
                                    ananke_env::sim::Sim::new(ananke_env::sim::SimConfig::new(777));
                                panic!("same nested site");
                            })
                        });
                        assert!(escaped.is_err());
                    });
                }
                let files = trace_files(Path::new(""));
                assert_eq!(files.len(), 4);
                assert!(
                    files
                        .iter()
                        .all(|(name, data)| name.contains("-input-0-seed-777-partial")
                            && data == &files[0].1)
                );
                return;
            }
            if case == "tally" {
                // Only input 40 is at fault. The inputs that reach the tally after it, a
                // different set for each worker count, must not be named beside it.
                let shared = Mutex::new(0u64);
                let payload = catch_unwind(|| {
                    sweep(64, |input| {
                        let mut held = tally(&shared);
                        assert!(input != 40, "input 40 failed under the tally");
                        *held += 1;
                    })
                })
                .expect_err("the panic under the tally must reach the test");
                assert_eq!(
                    payload.downcast_ref::<&str>(),
                    Some(&"input 40 failed under the tally")
                );
                assert_eq!(*tally(&shared), 63);
                assert!(shared.is_poisoned(), "the poison must stay on the lock");
                return;
            }
            if case == "two" {
                // With several workers the higher input panics long before the lower one.
                let payload = catch_unwind(|| {
                    sweep(8, |input| match input {
                        1 => {
                            for seed in 0..20 {
                                let _ = crate::echo::run(seed, crate::echo::Variant::Correct);
                            }
                            panic!("the lower input");
                        }
                        7 => panic!("the higher input"),
                        _ => {}
                    })
                })
                .expect_err("the sweep must re-raise the lower input's panic");
                assert_eq!(payload.downcast_ref::<&str>(), Some(&"the lower input"));
                return;
            }
            if case == "decoder" {
                use ananke_env::sim::{Sim, SimConfig};
                use ananke_env::{Network, Socket};
                let payload = catch_unwind(|| {
                    sweep(1, |_| {
                        let mut sim = Sim::with_panic_decoder(SimConfig::new(9), &|_| {
                            panic!("the decoder failed")
                        });
                        let node = sim.add_node();
                        let env = sim.env(node);
                        sim.env(node).spawn("task", async move {
                            let at = std::net::SocketAddr::from(([10, 0, 0, 1], 1));
                            let socket = env.net().bind(at).await.unwrap();
                            socket.send(at, "a message".into()).await.unwrap();
                        });
                        sim.run_steps(1);
                        panic!("after the message");
                    })
                })
                .expect_err("the sweep must re-raise the input's panic");
                assert_eq!(payload.downcast_ref::<&str>(), Some(&"after the message"));
                return;
            }
            diagnostic_fixture(&case);
            if case == "unwritable" || case == "full" {
                return;
            }
            let files = trace_files(Path::new(""));
            // The first panic has no simulator. Only the next four have artifacts.
            assert_eq!(files.len(), 4);
            let expected = crate::echo::run(43, crate::echo::Variant::Correct);
            let (_, actual) = files
                .iter()
                .find(|(path, _)| path.contains("-input-3-seed-43-completed"))
                .unwrap();
            assert_eq!(actual, &expected.jsonl);
            if case == "nested" {
                assert!(
                    files
                        .iter()
                        .any(|(path, _)| path.contains("-input-0-seed-777-partial"))
                );
            } else {
                let (_, actual) = files
                    .iter()
                    .find(|(path, _)| path.contains("-input-2-seed-42-partial"))
                    .unwrap();
                // Independently stop an identical simulator at its first task poll.
                use ananke_env::moirae::{Export, bytes_decoder};
                use ananke_env::sim::{Sim, SimConfig};
                let mut sim = Sim::new(SimConfig::new(42));
                let node = sim.add_node();
                sim.env(node).spawn("task", std::future::pending());
                sim.run_steps(1);
                assert_eq!(
                    actual,
                    &sim.to_moirae(&Export::new(&bytes_decoder)).unwrap()
                );
            }
            return;
        }

        let run_in = |dir: &Path, case: &str, workers| {
            let exe = std::env::current_exe().unwrap();
            let mut command = if case == "full" {
                // No file may grow past one block, so a trace is cut, as on a full disk.
                let mut shell = Command::new("sh");
                shell.args(["-c", r#"trap "" XFSZ; ulimit -f 1; exec "$0" "$@""#]);
                shell.arg(exe);
                shell
            } else {
                Command::new(exe)
            };
            let output = command
                .args([
                    "--exact",
                    "parallel::tests::panicking_inputs_are_ordered_and_leave_the_original_traces",
                    "--nocapture",
                ])
                .current_dir(dir)
                .env(PANIC_CASE, case)
                .env("RAYON_NUM_THREADS", workers)
                .output()
                .unwrap();
            let err = String::from_utf8(output.stderr).unwrap();
            assert!(output.status.success(), "{err}");
            err.lines()
                .filter(|line| line.starts_with("sweep "))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        };
        let run = |case, workers| run_in(tempfile::tempdir().unwrap().path(), case, workers);
        let single = run("basic", "1");
        assert_eq!(single, run("basic", "4"));
        assert_eq!(single.len(), 8);
        for (index, line) in single.iter().enumerate() {
            assert!(line.contains(&format!(" input {}:", index + 1)), "{line}");
        }
        assert!(single[0].ends_with(
            ": no simulator started: panicked with a payload that is neither String nor &'static str"
        ));
        assert!(single[1].contains("seed 42 partial: out/"));
        assert!(single[1].ends_with(r#": panicked with "failed in task\nof input 2""#));
        assert!(single[2].contains("seed 43 completed: out/"));
        // Every panicking input is named with its text, with or without a trace.
        assert!(
            single[2..]
                .iter()
                .all(|line| line.ends_with(r#": panicked with "failed after report""#))
        );
        assert!(
            single[5..]
                .iter()
                .all(|line| line.contains("trace omitted"))
        );
        let tallied = run("tally", "1");
        assert_eq!(tallied, run("tally", "4"));
        assert_eq!(tallied.len(), 1, "{tallied:?}");
        assert!(tallied[0].ends_with(
            r#" input 40: no simulator started: panicked with "input 40 failed under the tally""#
        ));
        let two = run("two", "1");
        assert_eq!(two, run("two", "4"));
        assert_eq!(two.len(), 2, "{two:?}");
        assert!(two[0].contains(" input 1: seed 19 completed: "), "{two:?}");
        assert!(
            two[1].contains(" input 7: no simulator started: "),
            "{two:?}"
        );
        let nested = run("nested", "4");
        assert_eq!(nested.len(), 9);
        // The outer sweep and the nested one are two call sites, and each line names its own.
        let sites: std::collections::BTreeSet<_> = nested
            .iter()
            .map(|line| line.split(" input ").next().unwrap())
            .collect();
        assert_eq!(sites.len(), 2, "{sites:?}");
        assert!(
            nested
                .iter()
                .any(|l| l.contains("input 2: no simulator started"))
        );

        // A name takes a suffix only if the same process has used it before. So a second
        // failing run in one directory prints the paths that the first one printed, and
        // replaces the files behind them. They are made longer in between, so a writer
        // that leaves the end of an old file in place fails here.
        let dir = tempfile::tempdir().unwrap();
        let mut first = run_in(dir.path(), "collision", "4");
        let traces = trace_files(dir.path());
        let written = &traces;
        RealEnv::run(|env| async move {
            for (path, trace) in written {
                let options = OpenOptions::new().write(true);
                let file = env.fs().open(Path::new(path), options).await.unwrap();
                let end = u64::try_from(trace.len()).unwrap();
                file.write_at(end, "stale".into()).await.unwrap();
            }
        });
        let mut second = run_in(dir.path(), "collision", "1");
        first.sort();
        second.sort();
        assert_eq!(first, second);
        assert_eq!(trace_files(dir.path()), traces);
        let paths = |ending: &str| first.iter().filter(|line| line.contains(ending)).count();
        assert_eq!(first.len(), 4, "{first:?}");
        assert_eq!(paths("-partial.jsonl: "), 2, "{first:?}");
        assert_eq!(paths("-partial-1.jsonl: "), 2, "{first:?}");

        let errors = run("unwritable", "2");
        assert!(
            errors
                .iter()
                .any(|l| l.contains("seed 42 partial: trace unavailable:"))
        );
        // A trace that does not fit leaves no file. Half of one would pass for a whole trace.
        let dir = tempfile::tempdir().unwrap();
        let full = run_in(dir.path(), "full", "2");
        assert!(
            full[2..5]
                .iter()
                .all(|line| line.contains(" completed: trace unavailable: ")),
            "{full:?}"
        );
        let left = trace_files(dir.path());
        assert!(
            left.iter().all(|(path, _)| path.contains("-input-2-")),
            "{left:?}"
        );
        // An export that panics costs the trace, but not the line or the original panic.
        let decoder = run("decoder", "1");
        assert_eq!(decoder.len(), 1, "{decoder:?}");
        assert!(
            decoder[0].ends_with(
                r#" input 0: seed 9 partial: trace unavailable: export or I/O panicked: panicked with "after the message""#
            ),
            "{decoder:?}"
        );
    }

    /// Two tests may call one sweep helper at the same time. libtest runs each on a thread with
    /// the test's name, so their traces have different paths, and the same ones on every run.
    #[test]
    fn a_trace_is_named_after_the_test_that_ran_the_sweep() {
        let location = Location::caller();
        let name_on = |thread: &'static str| {
            rayon::ThreadPoolBuilder::new()
                .num_threads(1)
                .thread_name(move |_| thread.to_owned())
                .build()
                .unwrap()
                .install(|| CallSite::new(location).trace_name(0, 1, "partial"))
        };
        assert_eq!(name_on("one test"), name_on("one test"));
        assert_ne!(name_on("one test"), name_on("another test"));
    }

    /// CI does not pass `--nocapture`. libtest then prints a test's output only if the test
    /// fails, and a rayon worker writes into the output of the test that started the pool.
    /// Here that is another test, which passes, so the hook's copy of the text is dropped.
    /// The failing test's own output must still say what went wrong.
    #[test]
    fn the_panic_text_is_in_the_failing_tests_captured_output() {
        const CASE: &str = "ANANKE_TEST_SWEEP_CAPTURED_CASE";
        if std::env::var_os(CASE).is_some() {
            sweep(2, |input| assert!(input != 1, "input {input} went wrong"));
            panic!("the sweep swallowed its input's panic");
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                // libtest runs these in the order of their names, one after the other.
                "--test-threads=1",
                "parallel::tests::results_come_back_in_seed_order",
                "parallel::tests::the_panic_text_is_in_the_failing_tests_captured_output",
            ])
            .env(CASE, "1")
            .env_remove("RUST_TEST_NOCAPTURE")
            .output()
            .unwrap();
        let out = String::from_utf8(output.stdout).unwrap();
        assert!(out.contains("1 passed; 1 failed"), "{out}");
        let line = out
            .lines()
            .find(|line| line.starts_with("sweep "))
            .expect("the failing test's output has the sweep's line");
        assert!(
            line.ends_with(r#" input 1: no simulator started: panicked with "input 1 went wrong""#),
            "{out}"
        );
        // The case is the one described above: the hook's copy is nowhere in the output.
        assert_eq!(out.matches("went wrong").count(), 1, "{out}");
    }
}
