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
//! A closure that has a line to print gives it to [`say`] and does not print it itself
//! (D-204). The workers finish in no fixed order, and libtest gives what a worker prints
//! to the test that started the pool. So [`sweep`] keeps the lines and prints them after
//! its last input, in input order, from the thread that called it.
//!
//! This is the one place outside `crates/ananke-env` that puts work on host
//! threads. The scheduler's ban on spawning (clippy.toml) is about the code under
//! test, which must not escape the simulator; the driver only decides which
//! simulator runs next, and `scripts/check-direct-io.sh` allows `rayon` in this
//! file alone.

use std::any::Any;
use std::cell::{Cell, RefCell};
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
    // The lines of the input that this thread is running. `None` outside a sweep.
    static SAID: RefCell<Option<Vec<String>>> = const { RefCell::new(None) };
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
        say(lines.trim_end());
        resume_unwind(payload)
    }
}

/// Runs `run` for every input in `0..count` and returns results in input order. When the
/// last input has finished, it hands on what the inputs gave to [`say`], in input order.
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
    let said = Mutex::new(BTreeMap::new());
    let most = std::sync::atomic::AtomicU64::new(0);
    let several = std::sync::atomic::AtomicU64::new(0);
    let results: Vec<_> = (0..count)
        .into_par_iter()
        .filter_map(|input| {
            let parent = PARENT.replace(Some((site.invocation, input)));
            // If `run` starts another sweep, this thread can run a second input of ours
            // while the first one waits. So each input gets a list of its own, and the
            // list that was here before it comes back when it ends. An input that says
            // nothing allocates nothing and takes no lock.
            let before = SAID.replace(Some(Vec::new()));
            let already = ananke_env::sim::started_here();
            let result = catch_sim_panic(AssertUnwindSafe(|| run(input)));
            let here = ananke_env::sim::started_here() - already;
            most.fetch_max(here, std::sync::atomic::Ordering::SeqCst);
            several.fetch_add(u64::from(here > 1), std::sync::atomic::Ordering::SeqCst);
            let lines = SAID.replace(before).unwrap_or_default();
            PARENT.set(parent);
            if !lines.is_empty() {
                tally(&said).insert(input, lines);
            }
            match result {
                Ok(value) => Some(value),
                Err(panic) => {
                    tally(&failures).add(input, panic);
                    None
                }
            }
        })
        .collect();
    if site.file.starts_with("sim/tests/") {
        eprintln!(
            "JR-STARTS {}:{} at most {} simulators in one of {count} inputs, several in {}",
            site.file,
            site.line,
            most.into_inner(),
            several.into_inner()
        );
    }
    // Said again by the thread that called the sweep: printed, or, if that thread is
    // running an input of an outer sweep, added to that input's lines.
    let said = said.into_inner().expect("said line collection");
    said.into_values().flatten().for_each(say);
    let mut failures = failures.into_inner().expect("seed panic collection");
    if let Some((_, payload)) = failures.first.take() {
        failures.report(&site, payload);
    }
    results
}

/// Prints a line on stderr for a [`sweep`]'s closure (D-204).
///
/// The sweep keeps the line until its last input has finished. Then the thread that
/// called the sweep prints the lines of every input, the inputs in order, and the panics
/// after them. If the sweep runs inside another sweep's closure, its lines count as lines
/// of the outer sweep's input. Outside a sweep the line is printed at once.
///
/// A sweep that never ends prints none of its lines.
pub fn say(line: impl Into<String>) {
    let line = line.into();
    let unkept = SAID.with_borrow_mut(|said| match said {
        Some(lines) => {
            lines.push(line);
            None
        }
        None => Some(line),
    });
    if let Some(line) = unkept {
        eprintln!("{line}");
    }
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

/// How a seeded scenario ended when measuring a fault variant. An exhausted
/// history check supplies no evidence for either a pass or a violation.
#[derive(Debug, PartialEq, Eq)]
pub enum VariantOutcome {
    /// Every check passed.
    Passed,
    /// A check demonstrated a violation.
    Violation(String),
    /// The history check exhausted its budget. The diagnostic names the seed.
    Undecided(String),
}

impl VariantOutcome {
    /// Classifies a seeded check and reports its diagnostic through [`say`] if the
    /// search could not decide the history.
    #[must_use]
    pub fn reported(result: Result<(), String>) -> Self {
        let Err(message) = result else {
            return Self::Passed;
        };
        if is_undecided(&message) {
            say(message.as_str());
            Self::Undecided(message)
        } else {
            Self::Violation(message)
        }
    }

    /// The demonstrated violation, if any, for a sweep that retains each seed.
    #[must_use]
    pub fn violation(&self) -> Option<&str> {
        match self {
            Self::Violation(why) => Some(why),
            Self::Passed | Self::Undecided(_) => None,
        }
    }
}

/// Splits a scenario's message into the run it names and the check's own words. The run is
/// a seed and sometimes a quorum half, as in `seed 18 Blocked`. Keys and other evidence can
/// contain arbitrary text, so only the first `: ` counts. If the message names no seed,
/// both parts are the whole message.
fn run_and_check(message: &str) -> (&str, &str) {
    match message.split_once(": ") {
        Some((run, check)) if run.starts_with("seed ") => (run, check),
        _ => (message, message),
    }
}

/// Whether a scenario's message says that the history search did not decide the run.
fn is_undecided(message: &str) -> bool {
    run_and_check(message).1.starts_with(crate::lin::UNDECIDED)
}

/// Fails if the history search did not decide one of `outcomes`, and names every such run
/// (D-204).
///
/// A test calls this before it claims that something happened on none of these runs: that a
/// variant is caught on no seed, that nothing but one check catches it, or that the correct
/// node never fails. An undecided run is not a pass, so it cannot support such a claim.
/// What the search said of the run is already printed, by [`VariantOutcome::reported`].
///
/// # Panics
///
/// If one of `outcomes` is [`VariantOutcome::Undecided`].
#[track_caller]
pub fn assert_decided<'a>(outcomes: impl IntoIterator<Item = &'a VariantOutcome>) {
    let mut runs = 0;
    let mut undecided = Vec::new();
    for outcome in outcomes {
        runs += 1;
        if let VariantOutcome::Undecided(message) = outcome {
            undecided.push(run_and_check(message).0);
        }
    }
    assert!(
        undecided.is_empty(),
        "this test rests on every run being decided, and {} of {runs} were not: {}",
        undecided.len(),
        undecided.join(", ")
    );
}

/// The evidence a negative control can count as a catch. Its denominator
/// remains the total scheduled seeds, including any reported undecided runs.
#[must_use]
pub fn variant_violation(result: Result<(), String>) -> Option<String> {
    match VariantOutcome::reported(result) {
        VariantOutcome::Violation(why) => Some(why),
        VariantOutcome::Passed | VariantOutcome::Undecided(_) => None,
    }
}

/// The violations among a sweep's outcomes, in seed order.
#[must_use]
pub fn violations(outcomes: &[VariantOutcome]) -> Vec<String> {
    outcomes
        .iter()
        .filter_map(VariantOutcome::violation)
        .map(str::to_owned)
        .collect()
}

/// The verdict of a positive control over per-seed results in seed order: `Ok`
/// when every seed passed, else the first violation, which must name its seed,
/// followed by the other failing seeds so a run that fails on several says so at
/// once. If the history search did not decide some of those others, what it said of
/// each stands on a line of its own after that (D-204).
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
    let (others, messages): (Vec<String>, Vec<&str>) = failing
        .map(|(seed, message)| (seed.to_string(), message.as_str()))
        .unzip();
    if others.is_empty() {
        return Err(first.clone());
    }
    let mut text = format!("{first} (seeds {} failed too)", others.join(", "));
    for undecided in messages.into_iter().filter(|message| is_undecided(message)) {
        text.push('\n');
        text.push_str(undecided);
    }
    Err(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    #[test]
    fn results_come_back_in_seed_order() {
        assert_eq!(
            sweep(64, |seed| seed * 3),
            (0..64).map(|s| s * 3).collect::<Vec<_>>()
        );
        assert!(sweep(0, |seed| seed).is_empty());
    }

    #[test]
    fn an_exhausted_history_neither_proves_a_catch_nor_passes_a_positive_control() {
        let mut history_error = crate::lin::Violation {
            key: "undecided: key".into(),
            ops: 7,
            deepest: 5,
            stuck: Vec::new(),
            exhausted: true,
        };
        let report = Err(format!("seed 18: {history_error}"));
        let positive = verdict(std::slice::from_ref(&report)).unwrap_err();
        assert!(positive.starts_with("seed 18: undecided: "));
        assert!(positive.contains("5 of 7 operations placed before the search budget ran out"));
        let undecided = VariantOutcome::reported(report);
        assert_eq!(undecided, VariantOutcome::Undecided(positive));

        // A quorum half also precedes the check name. The diagnostic remains
        // visible, but it cannot satisfy a variant's requirement for a catch.
        let quorum = Err(format!("seed 18 Blocked: {history_error}"));
        assert_eq!(variant_violation(quorum), None);

        history_error.exhausted = false;
        let proven = format!("seed 18: {history_error}");
        assert!(proven.starts_with("seed 18: linearizability: "));
        assert_eq!(variant_violation(Err(proven.clone())), Some(proven.clone()));
        let caught = VariantOutcome::reported(Err(proven.clone()));
        let passed = VariantOutcome::reported(Ok(()));
        assert_eq!(passed, VariantOutcome::Passed);

        // Tests also count their catches through these two, so an undecided run is no
        // violation to either (D-204).
        assert_eq!(undecided.violation(), None);
        assert_eq!(passed.violation(), None);
        assert_eq!(caught.violation(), Some(proven.as_str()));
        assert_eq!(violations(&[undecided, passed, caught]), [proven]);
    }

    /// As many seeds as a sweep has at the gate. The driver writes the traces of the first
    /// five panics only (D-198). It has no such limit for undecided runs.
    const MANY: u64 = 20;

    #[test]
    fn a_claim_of_absence_fails_on_undecided_runs_and_names_them() {
        let passed = || VariantOutcome::reported(Ok(()));
        let caught = |message: &str| VariantOutcome::reported(Err(message.to_owned()));
        assert_decided(&[passed(), caught("seed 1: linearizability: key 7")]);
        assert_decided(&[]);

        let runs = [
            passed(),
            caught("seed 1: undecided: key 7: seed 9: x"),
            caught("seed 2: linearizability: key 7"),
            caught("seed 3 Blocked: undecided: key 7"),
        ];
        let claim = |runs: &[VariantOutcome]| {
            let panicked = catch_unwind(|| assert_decided(runs)).unwrap_err();
            panicked.downcast_ref::<String>().unwrap().clone()
        };
        assert_eq!(
            claim(&runs),
            "this test rests on every run being decided, and 2 of 4 were not: seed 1, seed 3 Blocked"
        );

        let seeds: Vec<_> = (0..MANY).map(|seed| format!("seed {seed}")).collect();
        let runs: Vec<_> = seeds
            .iter()
            .map(|seed| caught(&format!("{seed}: undecided: key 7")))
            .collect();
        assert_eq!(
            claim(&runs),
            format!(
                "this test rests on every run being decided, and {MANY} of {MANY} were not: {}",
                seeds.join(", ")
            )
        );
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

    #[test]
    fn the_verdict_gives_the_words_of_the_search_for_every_undecided_run() {
        let undecided = |seed| format!("seed {seed}: {}key {seed}", crate::lin::UNDECIDED);
        // The violations of seeds 1 and 3 quote a key that says "undecided: ". The search
        // decided both runs.
        let proven = "seed 1: linearizability: undecided: in a key".to_owned();
        assert_eq!(
            verdict(&[
                Ok(()),
                Err(proven.clone()),
                Err(undecided(2)),
                Err("seed 3: timers: undecided: in a key".to_owned()),
                Err(undecided(4)),
            ]),
            Err(format!(
                "{proven} (seeds 2, 3, 4 failed too)\n{}\n{}",
                undecided(2),
                undecided(4)
            ))
        );
        // The first failing run is undecided itself. Its words stand once.
        assert_eq!(
            verdict(&[Err(undecided(0)), Ok(()), Err(undecided(2))]),
            Err(format!(
                "{} (seeds 2 failed too)\n{}",
                undecided(0),
                undecided(2)
            ))
        );

        let all: Vec<_> = (0..MANY).map(undecided).collect();
        let text = verdict(&all.iter().cloned().map(Err).collect::<Vec<_>>()).unwrap_err();
        assert!(text.starts_with(&all[0]), "{text}");
        assert_eq!(text.lines().skip(1).collect::<Vec<_>>(), all[1..]);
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

    /// Set in a process that one of the tests below starts to run itself again.
    const SAYING: &str = "ANANKE_TEST_SWEEP_SAYING";

    /// What `test` writes on stderr about seeds and sweeps, line by line, when it runs in a
    /// process of its own with `workers` workers. The place of a sweep is left out, since it
    /// moves with every edit of this file.
    fn said_by(test: &str, workers: &str) -> Vec<String> {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("parallel::tests::{test}"),
                "--nocapture",
            ])
            .env(SAYING, "1")
            .env("RAYON_NUM_THREADS", workers)
            .output()
            .unwrap();
        let err = String::from_utf8(output.stderr).unwrap();
        assert!(output.status.success(), "{err}");
        err.lines()
            .filter_map(|line| match line.split_once(" input ") {
                Some((place, input)) if place.starts_with("sweep ") => {
                    Some(format!("sweep input {input}"))
                }
                _ => line.starts_with("seed ").then(|| line.to_owned()),
            })
            .collect()
    }

    /// Lets other inputs run until `done`. This worker runs them too, in the middle of the
    /// input that waits, and with one worker nobody else does. Rayon gives a worker several
    /// inputs in one piece and runs those one after the other. So the input that sets `done`
    /// must be in another piece. The first and the last input of a sweep always are.
    ///
    /// Nor may the input that sets `done` wait for a sweep of its own before it does. While a
    /// worker waits for a nested sweep it runs any input it can find, the one that waits here
    /// among them. That input would then lie on top of the one that is to set `done`, and
    /// neither would ever end.
    fn wait_for(done: &AtomicBool) {
        while !done.load(Ordering::SeqCst) {
            if rayon::yield_now() != Some(rayon::Yield::Executed) {
                std::thread::yield_now();
            }
        }
    }

    #[test]
    fn undecided_runs_are_printed_in_seed_order() {
        let undecided = |seed| format!("seed {seed}: undecided: key 7");
        if std::env::var_os(SAYING).is_some() {
            // The first seed finishes after the last one.
            let last_is_done = AtomicBool::new(false);
            let caught = sweep(MANY, |seed| {
                if seed == 0 {
                    wait_for(&last_is_done);
                }
                let caught = variant_violation(Err(undecided(seed)));
                if seed == MANY - 1 {
                    last_is_done.store(true, Ordering::SeqCst);
                }
                caught
            });
            assert!(caught.iter().all(Option::is_none), "{caught:?}");
            return;
        }
        let every: Vec<_> = (0..MANY).map(undecided).collect();
        for workers in ["1", "4"] {
            assert_eq!(
                said_by("undecided_runs_are_printed_in_seed_order", workers),
                every,
                "{workers} workers"
            );
        }
    }

    #[test]
    fn what_a_nested_sweep_says_stays_with_the_input_that_started_it() {
        if std::env::var_os(SAYING).is_some() {
            // Seed 0's nested inputs go on only after both of seed 1's. The last of seed 1's sets
            // the flag, and not seed 1 itself, which waits for its nested sweep first.
            let one_is_done = AtomicBool::new(false);
            let ended = AtomicU64::new(0);
            let spoken = Mutex::new(Vec::new());
            let speak = |line: String| {
                tally(&spoken).push(line.clone());
                say(line);
            };
            sweep(2, |seed| {
                speak(format!("seed {seed} begins"));
                sweep(2, |nested| {
                    if seed == 0 {
                        wait_for(&one_is_done);
                    }
                    speak(format!("seed {seed} nested {nested}"));
                    if seed == 1 && ended.fetch_add(1, Ordering::SeqCst) == 1 {
                        one_is_done.store(true, Ordering::SeqCst);
                    }
                });
                speak(format!("seed {seed} ends"));
            });
            // The only worker ran seed 1 while seed 0 waited in its nested sweep.
            if rayon::current_num_threads() == 1 {
                let spoken = tally(&spoken);
                assert_eq!(spoken[0], "seed 0 begins");
                assert!(spoken[1..5].iter().all(|line| line.starts_with("seed 1 ")));
            }
            return;
        }
        for workers in ["1", "4"] {
            assert_eq!(
                said_by(
                    "what_a_nested_sweep_says_stays_with_the_input_that_started_it",
                    workers
                ),
                [
                    "seed 0 begins",
                    "seed 0 nested 0",
                    "seed 0 nested 1",
                    "seed 0 ends",
                    "seed 1 begins",
                    "seed 1 nested 0",
                    "seed 1 nested 1",
                    "seed 1 ends",
                ],
                "{workers} workers"
            );
        }
    }

    #[test]
    fn what_a_panicking_input_said_comes_before_the_report() {
        if std::env::var_os(SAYING).is_some() {
            let panicked = catch_unwind(|| {
                sweep(3, |seed| {
                    say(format!("seed {seed} begins"));
                    sweep(2, |nested| {
                        say(format!("seed {seed} nested {nested}"));
                        assert!((seed, nested) != (1, 0), "it broke");
                    });
                    say(format!("seed {seed} ends"));
                });
            });
            assert!(panicked.is_err());
            return;
        }
        for workers in ["1", "4"] {
            assert_eq!(
                said_by(
                    "what_a_panicking_input_said_comes_before_the_report",
                    workers
                ),
                [
                    "seed 0 begins",
                    "seed 0 nested 0",
                    "seed 0 nested 1",
                    "seed 0 ends",
                    "seed 1 begins",
                    "seed 1 nested 0",
                    "seed 1 nested 1",
                    // The nested sweep's own report is a line of seed 1.
                    r#"sweep input 0: no simulator started: panicked with "it broke""#,
                    "seed 2 begins",
                    "seed 2 nested 0",
                    "seed 2 nested 1",
                    "seed 2 ends",
                    r#"sweep input 1: no simulator started: panicked with "it broke""#,
                ],
                "{workers} workers"
            );
        }
    }

    #[test]
    fn a_line_said_outside_a_sweep_is_printed_at_once() {
        if std::env::var_os(SAYING).is_some() {
            say("seed 0 said before the sweep");
            eprintln!("seed 0 printed");
            sweep(1, |_| say("seed 1 said in the sweep"));
            say("seed 2 said after it");
            eprintln!("seed 2 printed");
            return;
        }
        assert_eq!(
            said_by("a_line_said_outside_a_sweep_is_printed_at_once", "4"),
            [
                "seed 0 said before the sweep",
                "seed 0 printed",
                "seed 1 said in the sweep",
                "seed 2 said after it",
                "seed 2 printed",
            ]
        );
    }

    /// The pool belongs to another test here, as in
    /// `the_panic_text_is_in_the_failing_tests_captured_output`. The test that ran the
    /// sweep must have its lines all the same.
    #[test]
    fn what_a_sweep_says_is_in_the_output_of_the_test_that_ran_it() {
        if std::env::var_os(SAYING).is_some() {
            sweep(2, |seed| {
                variant_violation(Err(format!("seed {seed}: undecided: key 7")))
            });
            panic!("libtest prints the output of a test that fails");
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "--test-threads=1",
                "parallel::tests::results_come_back_in_seed_order",
                "parallel::tests::what_a_sweep_says_is_in_the_output_of_the_test_that_ran_it",
            ])
            .env(SAYING, "1")
            .env_remove("RUST_TEST_NOCAPTURE")
            .output()
            .unwrap();
        let out = String::from_utf8(output.stdout).unwrap();
        assert!(out.contains("1 passed; 1 failed"), "{out}");
        assert!(
            out.contains("seed 0: undecided: key 7\nseed 1: undecided: key 7\n"),
            "{out}"
        );
    }
}
