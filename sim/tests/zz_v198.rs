//! A reviewer's probe of D-198. It is on a trial branch only and never merges.
//!
//! `child` runs one case in a process of its own, chosen by an environment variable. The
//! other tests start it with one, four and eight workers, each time in a new directory, and
//! compare what it printed and what it left behind.
#![allow(clippy::all, clippy::disallowed_methods, clippy::disallowed_types)]

use std::any::Any;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ananke_env::moirae::{Decoder, Export, bytes_decoder};
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, Network, Socket, TraceEvent};
use ananke_raft::core::{Variant as RaftVariant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::Cluster;
use ananke_sim::{
    echo, engine, install, membership, quorum, raft, ranges, reseed, shard, split, sweep, tally,
    wal,
};
use ananke_storage::Variant as WalVariant;
use bytes::Bytes;

const CASE: &str = "V198_CASE";

// ---------------------------------------------------------------- what a child says

fn caught(run: impl FnOnce()) -> Box<dyn Any + Send> {
    catch_unwind(AssertUnwindSafe(run)).expect_err("the sweep must panic")
}

fn payload(p: &(dyn Any + Send)) -> String {
    if let Some(t) = p.downcast_ref::<String>() {
        format!("String {t:?}")
    } else if let Some(t) = p.downcast_ref::<&'static str>() {
        format!("&str {t:?}")
    } else if let Some(n) = p.downcast_ref::<u32>() {
        format!("u32 {n}")
    } else if let Some(t) = p.downcast_ref::<Box<str>>() {
        format!("Box<str> {t:?}")
    } else if let Some(t) = p.downcast_ref::<Odd>() {
        format!("Odd {}", t.0)
    } else {
        "another type".to_owned()
    }
}

fn result(text: impl AsRef<str>) {
    println!("RESULT {}", text.as_ref());
}

struct Odd(u64);

/// Uneven work, so that inputs end in another order than they start in.
fn uneven(input: u64) {
    std::thread::sleep(Duration::from_millis((input * 7919) % 11));
}

// ---------------------------------------------------------------- a small simulation

fn addr(n: u16) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, 1], 7000 + n))
}

/// Records an event when it is dropped, as a task's destructor at the teardown would.
struct Traces(SimEnv);

impl Drop for Traces {
    fn drop(&mut self) {
        let node = self.0.node();
        self.0.trace(TraceEvent::NodeRestarted { node });
    }
}

async fn pinger(env: SimEnv, me: u16, peer: u16, at: Option<Duration>, fail: bool) {
    let sock = env.net().bind(addr(me)).await.unwrap();
    let mut sent = 0u32;
    loop {
        env.clock().sleep(Duration::from_millis(5)).await;
        sent += 1;
        sock.send(addr(peer), Bytes::from(format!("ping {sent}")))
            .await
            .unwrap();
        if at.is_some_and(|at| Duration::from_millis(5) * sent >= at) && me == 1 {
            sock.send(addr(peer), Bytes::from_static(b"the last thing it did"))
                .await
                .unwrap();
            if fail {
                panic!("the pinger failed after {sent} pings");
            }
        }
    }
}

fn config(seed: u64) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.1;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(8);
    config.clock.max_skew = Duration::from_millis(20);
    config.clock.max_drift_ppm = 1_000;
    config
}

/// Two nodes that ping each other. With `fail` a task of the first panics at `at`.
fn pair(seed: u64, at: Duration, fail: bool, decoder: &'static Decoder) -> String {
    let mut sim = Sim::with_panic_decoder(config(seed), decoder);
    let (a, b) = (sim.add_node(), sim.add_node());
    drop(
        sim.env(a)
            .spawn("a", pinger(sim.env(a), 1, 2, Some(at), fail)),
    );
    drop(sim.env(b).spawn("b", pinger(sim.env(b), 2, 1, None, false)));
    let holds = Traces(sim.env(b));
    drop(sim.env(b).spawn("holds", async move {
        let _holds = holds;
        std::future::pending::<()>().await;
    }));
    sim.run_for(at * 3);
    sim.to_moirae(&Export::new(decoder)).unwrap()
}

/// The smallest simulation.
fn tiny(seed: u64) -> Sim {
    let mut sim = Sim::new(SimConfig::new(seed));
    sim.add_node();
    sim
}

fn bad_decoder(_: &[u8]) -> moirae_trace::Json {
    panic!("the decoder failed")
}

// ---------------------------------------------------------------- every scenario

type Scenario = (&'static str, fn(u64) -> Option<String>);

/// Every scenario that a sweep runs, with its own export, or `None` for one without.
fn scenarios() -> Vec<Scenario> {
    fn cores() -> Variants {
        Variants::default()
    }
    fn node() -> NodeVariants {
        NodeVariants::correct()
    }
    fn range() -> RangeVariants {
        RangeVariants::correct()
    }
    vec![
        ("echo", |s| Some(echo::run(s, echo::Variant::NoSyncDir).jsonl)),
        ("wal", |s| Some(wal::run(s, WalVariant::Correct).jsonl)),
        ("engine", |s| {
            Some(engine::run(s, engine::Variant::Correct).jsonl)
        }),
        ("engine with installs", |s| {
            Some(engine::run_with(s, engine::Schedule::install(), engine::Variant::Correct).jsonl)
        }),
        ("raft", |s| Some(raft::run(s, RaftVariant::Correct).jsonl())),
        ("raft on the node", |s| {
            Some(raft::run_on_the_node(s, cores(), node(), range()).jsonl())
        }),
        ("ranges", |s| {
            Some(ranges::run(s, cores(), node()).checked.jsonl())
        }),
        ("membership", |s| {
            Some(membership::run(s, RaftVariant::Correct).jsonl())
        }),
        ("membership on the node", |s| {
            Some(membership::run_on_node(Cluster::Node, s, cores(), node(), range()).jsonl())
        }),
        ("quorum", |s| {
            Some(quorum::run(s, RaftVariant::Correct, quorum::Half::Open).jsonl())
        }),
        ("quorum on the node", |s| {
            Some(quorum::node_run(s, cores(), node()).jsonl())
        }),
        ("split", |s| Some(split::run(s, range()).jsonl())),
        ("split overlap", |s| {
            Some(split::run_overlap(s, range()).jsonl())
        }),
        ("split resplit", |s| {
            Some(split::run_overlap_resplit(s, node()).jsonl())
        }),
        ("split cut", |s| Some(split::run_cut_from_the_start(s).jsonl())),
        ("split late copy", |s| {
            Some(split::run_late_copy(s, range()).jsonl())
        }),
        ("shard", |s| Some(shard::run(s).jsonl())),
        ("install", |s| {
            let _ = install::run(s, cores(), node());
            None
        }),
        ("install joiner", |s| {
            let _ = install::run_joiner_reseed(s);
            None
        }),
        ("reseed", |s| {
            let _ = reseed::run(s, cores(), node());
            None
        }),
        ("reseed after split", |s| {
            let _ = reseed::run_after_split(s);
            None
        }),
        ("reseed split after", |s| {
            let _ = reseed::run_split_after_reseed(s, node());
            None
        }),
        ("reseed unconfirmable", |s| {
            let _ = reseed::run_unconfirmable_reads(s, cores());
            None
        }),
    ]
}

// ---------------------------------------------------------------- the cases

const TEN: [u64; 10] = [3, 8, 15, 20, 21, 33, 40, 47, 55, 60];

fn case_of(case: &str) {
    match case {
        "one" => {
            let ran = AtomicU64::new(0);
            let p = caught(|| {
                sweep(64, |input| {
                    uneven(input);
                    ran.fetch_add(1, Ordering::Relaxed);
                    assert!(input != 17, "a literal text");
                });
            });
            result(payload(&*p));
            result(format!("{} inputs ran", ran.load(Ordering::Relaxed)));
        }
        "two" => {
            let ran = AtomicU64::new(0);
            let p = caught(|| {
                sweep(64, |input| {
                    ran.fetch_add(1, Ordering::Relaxed);
                    match input {
                        9 => {
                            std::thread::sleep(Duration::from_millis(120));
                            panic!("input {input} is late");
                        }
                        50 => panic!("input {input} is early"),
                        _ => {}
                    }
                });
            });
            result(payload(&*p));
            result(format!("{} inputs ran", ran.load(Ordering::Relaxed)));
        }
        "ten" => {
            let p = caught(|| {
                sweep(64, |input| {
                    uneven(input);
                    if TEN.contains(&input) {
                        if input != 8 {
                            let _ = echo::run(100 + input, echo::Variant::Correct);
                        }
                        panic!("input {input} of ten");
                    }
                });
            });
            result(payload(&*p));
        }
        "ten-tasks" => {
            let p = caught(|| {
                sweep(64, |input| {
                    uneven(input);
                    let fail = TEN.contains(&input);
                    pair(100 + input, Duration::from_millis(60), fail, &bytes_decoder);
                });
            });
            result(payload(&*p));
        }
        "every" => {
            let p = caught(|| {
                sweep(400, |input| {
                    let _sim = tiny(1000 + input);
                    panic!("input {input} of all");
                });
            });
            result(payload(&*p));
        }
        "many" => {
            let p = caught(|| {
                sweep(10_000, |input| panic!("input {input} of ten thousand"));
            });
            result(payload(&*p));
        }
        "tallies" => {
            let one = Mutex::new(0u64);
            let two = Mutex::new(Vec::new());
            let p = caught(|| {
                sweep(200, |input| {
                    uneven(input % 5);
                    let mut one = tally(&one);
                    let mut two = tally(&two);
                    *one += 1;
                    assert!(input != 150, "input 150 broke both tallies");
                    two.push(input);
                });
            });
            result(payload(&*p));
            result(format!(
                "{} {} poisoned {} {}",
                *tally(&one),
                tally(&two).len(),
                one.is_poisoned(),
                two.is_poisoned()
            ));
            result(format!("into_inner refuses {}", one.into_inner().is_err()));
        }
        "caught-under-a-tally" => {
            let one = Mutex::new(0u64);
            let results = sweep(64, |input| {
                catch_unwind(AssertUnwindSafe(|| {
                    let mut held = tally(&one);
                    assert!(input != 7, "half way through the tally");
                    *held += 1;
                }))
                .is_err()
            });
            result(format!(
                "{} caught, into_inner refuses {}",
                results.iter().filter(|c| **c).count(),
                one.into_inner().is_err()
            ));
        }
        "where" => {
            // A panic at each place of an input's life, each in a sweep of its own.
            let places: [(&str, fn(u64)); 9] = [
                ("before", |_| panic!("before any simulator")),
                ("config", |s| {
                    let mut config = SimConfig::new(s);
                    config.net.p_drop = 2.0;
                    let _ = Sim::new(config);
                }),
                ("in a task", |s| {
                    pair(s, Duration::from_millis(60), true, &bytes_decoder);
                }),
                ("beside a live simulator", |s| {
                    let _sim = tiny(s);
                    panic!("beside a live simulator");
                }),
                ("after a report", |s| {
                    let _ = echo::run(s, echo::Variant::Correct);
                    panic!("after a report");
                }),
                ("in the second", |s| {
                    let _ = echo::run(s + 1, echo::Variant::Correct);
                    pair(s, Duration::from_millis(60), true, &bytes_decoder);
                }),
                ("after two reports", |s| {
                    let _ = echo::run(s + 1, echo::Variant::Correct);
                    let _ = echo::run(s, echo::Variant::Correct);
                    panic!("after two reports");
                }),
                ("busy loop", |s| {
                    let mut config = SimConfig::new(s);
                    config.poll_budget = 50;
                    let mut sim = Sim::new(config);
                    let node = sim.add_node();
                    drop(sim.env(node).spawn("busy", async {
                        std::future::poll_fn::<(), _>(|cx| {
                            cx.waker().wake_by_ref();
                            std::task::Poll::Pending
                        })
                        .await;
                    }));
                    sim.run_for(Duration::from_millis(1));
                }),
                ("a caught one before", |s| {
                    let inner = catch_unwind(|| {
                        pair(777, Duration::from_millis(60), true, &bytes_decoder);
                    });
                    assert!(inner.is_err());
                    let _ = echo::run(s, echo::Variant::Correct);
                    panic!("after a caught one and a report");
                }),
            ];
            for (name, run) in places {
                let p = caught(|| {
                    sweep(5, |input| {
                        if input == 3 {
                            run(300 + input);
                        }
                    });
                });
                result(format!("{name}: {}", payload(&*p)));
            }
        }
        "pair-prefix" => {
            let at = Duration::from_millis(60);
            let p = caught(|| {
                sweep(8, |input| {
                    pair(300 + input, at, input == 5, &bytes_decoder);
                });
            });
            result(payload(&*p));
            let whole = pair(305, at, false, &bytes_decoder);
            std::fs::write("control.jsonl", whole).unwrap();
        }
        "kinds" => {
            let kinds: [fn(); 12] = [
                || panic_any("a &'static str"),
                || panic_any(String::from("a String")),
                || panic_any(77_u32),
                || panic_any(Box::<str>::from("a Box<str>")),
                || panic_any(Odd(5)),
                || panic!("two\nlines\r\nand a tab\t."),
                || panic!("\u{1b}[31mred\u{1b}[0m"),
                || panic!("quotes \" ' and \\ and \0 and \u{2028} and Ελλάδα"),
                || panic!(),
                || panic!(""),
                || {
                    let none: Option<u8> = None;
                    none.expect("an option");
                },
                || {
                    let empty: Vec<u8> = Vec::new();
                    let at = std::hint::black_box(3);
                    let _ = empty[at];
                },
            ];
            for (at, kind) in kinds.iter().enumerate() {
                let p = caught(|| {
                    sweep(3, |input| {
                        if input == 1 {
                            kind();
                        }
                    });
                });
                result(format!("{at}: {}", payload(&*p)));
            }
            let p = caught(|| {
                sweep(kinds.len() as u64, |input| kinds[input as usize]());
            });
            result(payload(&*p));
        }
        "decoder" => {
            let p = caught(|| {
                sweep(3, |input| {
                    if input == 1 {
                        let sim_text = pair(9, Duration::from_millis(20), true, &bad_decoder);
                        drop(sim_text);
                    }
                });
            });
            result(payload(&*p));
        }
        "caught-inside" => {
            let ok = sweep(6, |input| {
                let run = catch_unwind(|| {
                    pair(input, Duration::from_millis(30), input == 2, &bytes_decoder);
                });
                run.is_err()
            });
            result(format!("{ok:?}, out exists {}", Path::new("out").exists()));
        }
        "moved" => {
            // Simulators that never reach their destructor before the panic.
            static KEPT: Mutex<Vec<Sim>> = Mutex::new(Vec::new());
            let p = caught(|| {
                sweep(3, |input| {
                    let sim = tiny(600 + input);
                    if input == 0 {
                        std::mem::forget(sim);
                    } else {
                        KEPT.lock().unwrap().push(sim);
                    }
                    panic!("input {input} gave its simulator away");
                });
            });
            result(payload(&*p));
        }
        "outer-and-inner" => {
            // An outer simulator is alive while an inner one panics and is caught. Then the
            // outer one's own check fails.
            let p = caught(|| {
                sweep(1, |_| {
                    let _outer = tiny(1);
                    let inner = catch_unwind(|| {
                        let _inner = tiny(2);
                        panic!("the inner one, caught");
                    });
                    assert!(inner.is_err());
                    panic!("the outer one failed");
                });
            });
            result(payload(&*p));
        }
        "two-runs" => {
            // The shape of the sweep in sim/tests/ranges.rs that runs the leaking node, then
            // the correct one, then checks the first report.
            let p = caught(|| {
                sweep(4, |seed| {
                    let leaking = ranges::run(
                        seed,
                        Variants::default(),
                        NodeVariants::of(&[NodeVariant::RefusedReadLeft]),
                    );
                    let correct = ranges::run(seed, Variants::default(), NodeVariants::correct());
                    if seed == 3 {
                        std::fs::write("first.jsonl", leaking.checked.jsonl()).unwrap();
                        std::fs::write("second.jsonl", correct.checked.jsonl()).unwrap();
                        panic!("the check of the leaking node's report");
                    }
                });
            });
            result(payload(&*p));
        }
        "scenarios" => {
            std::fs::create_dir_all("expected").unwrap();
            for (at, (name, run)) in scenarios().into_iter().enumerate() {
                let p = caught(|| {
                    sweep(2, |input| {
                        if input == 1 {
                            if let Some(text) = run(41) {
                                std::fs::write(format!("expected/{at}.jsonl"), text).unwrap();
                            }
                            panic!("after the report of {name}");
                        }
                    });
                });
                result(payload(&*p));
            }
        }
        "nested" => {
            let p = caught(|| {
                sweep(4, |outer| {
                    uneven(outer * 3 + 1);
                    let inner = catch_unwind(AssertUnwindSafe(|| {
                        sweep(6, |inner| {
                            uneven(outer * 5 + inner);
                            let _sim = tiny(500 + outer * 10 + inner);
                            assert!(inner % 3 != 1, "inner {inner} of outer {outer}");
                        });
                    }));
                    let escaped = inner.expect_err("the inner sweep must panic");
                    if outer % 2 == 1 {
                        std::panic::resume_unwind(escaped);
                    }
                });
            });
            result(payload(&*p));
        }
        "after-nested" => {
            // The outer input runs a nested sweep, then a simulation of its own that fails.
            let p = caught(|| {
                sweep(4, |outer| {
                    let sums: u64 = sweep(3, |inner| {
                        let _sim = tiny(900 + inner);
                        inner
                    })
                    .iter()
                    .sum();
                    assert_eq!(sums, 3);
                    if outer == 2 {
                        pair(300 + outer, Duration::from_millis(60), true, &bytes_decoder);
                    }
                });
            });
            result(payload(&*p));
        }
        "caught-then-real" => {
            // The closure catches one simulation's panic. A later simulation's is the real one.
            let p = caught(|| {
                sweep(4, |input| {
                    let handled = catch_unwind(|| {
                        pair(777, Duration::from_millis(20), true, &bytes_decoder);
                    });
                    assert!(handled.is_err());
                    pair(300 + input, Duration::from_millis(60), input == 1, &bytes_decoder);
                });
            });
            result(payload(&*p));
        }
        other => panic!("no case {other}"),
    }
}

#[test]
fn child() {
    let Ok(case) = std::env::var(CASE) else {
        return;
    };
    case_of(&case);
}

/// One call site that two tests share: the same input and the same seed.
fn shared_helper(who: &str) {
    sweep(4, |input| {
        let mut sim = tiny(70 + input);
        // The two tests' traces differ, so a file that took the other's place shows.
        if who == "b" {
            sim.add_node();
        }
        std::thread::sleep(Duration::from_millis(20));
        assert!(input != 2, "input {input} through the helper, by {who}");
    });
}

#[test]
fn conc_a() {
    if std::env::var(CASE).is_ok_and(|case| case == "conc") {
        let p = caught(|| shared_helper("a"));
        result(payload(&*p));
    }
}

#[test]
fn conc_b() {
    if std::env::var(CASE).is_ok_and(|case| case == "conc") {
        let p = caught(|| shared_helper("b"));
        result(payload(&*p));
    }
}

/// Starts the pool for the captured cases, and passes.
#[test]
fn aa_starts_the_pool() {
    assert_eq!(sweep(16, |input| input).len(), 16);
}

/// Fails in a captured run: a sweep whose inputs run a sweep of their own.
#[test]
fn bb_nested_and_captured() {
    if std::env::var(CASE).is_ok_and(|case| case == "captured-nested") {
        sweep(2, |outer| {
            sweep(3, |inner| {
                assert!(inner != 1, "inner {inner} of outer {outer}");
            });
        });
    }
}

// ---------------------------------------------------------------- the parent's side

struct Out {
    ok: bool,
    lines: Vec<String>,
    results: Vec<String>,
    files: BTreeMap<String, String>,
    stdout: String,
    stderr: String,
}

fn files_of(dir: &Path) -> BTreeMap<String, String> {
    let mut files = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir(dir.join("out")) else {
        return files;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_file() {
            let name = format!("out/{}", path.file_name().unwrap().to_str().unwrap());
            files.insert(name, std::fs::read_to_string(&path).unwrap());
        }
    }
    files
}

fn run_in(dir: &Path, case: &str, tests: &[&str], workers: &str, extra: &[&str]) -> Out {
    let output = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .args(tests)
        .args(extra)
        .current_dir(dir)
        .env(CASE, case)
        .env("RAYON_NUM_THREADS", workers)
        .env_remove("RUST_TEST_NOCAPTURE")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let of = |text: &str, start: &str| -> Vec<String> {
        text.lines()
            .filter_map(|line| line.find(start).map(|at| line[at..].to_owned()))
            .collect()
    };
    let lines: Vec<String> = stderr
        .lines()
        .filter(|line| line.starts_with("sweep "))
        .map(str::to_owned)
        .collect();
    let home = dir.to_str().unwrap();
    for line in &lines {
        for bad in [home, "/home/", "/Users/", "/tmp/", "ThreadId", "0x"] {
            assert!(!line.contains(bad), "{bad} in {line}");
        }
    }
    Out {
        ok: output.status.success(),
        lines,
        results: of(&stdout, "RESULT "),
        files: files_of(dir),
        stdout,
        stderr,
    }
}

fn child_in(dir: &Path, case: &str, workers: &str) -> Out {
    let out = run_in(dir, case, &["child"], workers, &["--nocapture"]);
    assert!(out.ok, "{case} at {workers}: {}\n{}", out.stdout, out.stderr);
    out
}

/// Runs a case with one, four and eight workers, some of them again, each in a directory
/// of its own, and demands one outcome.
fn at_every_count(case: &str) -> Out {
    let mut first: Option<Out> = None;
    for workers in ["1", "4", "8", "8", "4", "8", "3"] {
        let dir = tempfile::tempdir().unwrap();
        let out = child_in(dir.path(), case, workers);
        let Some(first) = &first else {
            show(case, &out);
            first = Some(out);
            continue;
        };
        assert_eq!(first.lines, out.lines, "{case} at {workers}");
        assert_eq!(first.results, out.results, "{case} at {workers}");
        assert!(
            first.files == out.files,
            "{case} at {workers}: {:?} and {:?}",
            first.files.keys(),
            out.files.keys()
        );
    }
    println!("SAME {case}: one outcome at 1, 4, 8, 8, 4, 8 and 3 workers");
    first.unwrap()
}

fn show(case: &str, out: &Out) {
    println!("CASE {case}");
    for line in out.lines.iter().take(14) {
        println!("  LINE {}", line.chars().take(420).collect::<String>());
    }
    println!("  {} lines", out.lines.len());
    for line in &out.results {
        println!("  {line}");
    }
    for (name, text) in &out.files {
        println!("  FILE {name}: {} lines", text.lines().count());
    }
}

fn path_in(line: &str) -> Option<&str> {
    let at = line.find("out/")?;
    let end = line[at..].find(".jsonl")? + at + ".jsonl".len();
    Some(&line[at..end])
}

#[test]
fn p01_one_panicking_input() {
    let out = at_every_count("one");
    assert_eq!(out.lines.len(), 1);
    assert!(
        out.lines[0]
            .ends_with(r#" input 17: no simulator started: panicked with "a literal text""#)
    );
    assert_eq!(
        out.results,
        [r#"RESULT &str "a literal text""#, "RESULT 64 inputs ran"]
    );
    assert!(out.files.is_empty());
}

#[test]
fn p02_two_panicking_inputs() {
    let out = at_every_count("two");
    assert_eq!(out.lines.len(), 2);
    assert!(out.lines[0].contains(" input 9: ") && out.lines[0].contains("is late"));
    assert!(out.lines[1].contains(" input 50: ") && out.lines[1].contains("is early"));
    assert_eq!(
        out.results,
        [r#"RESULT String "input 9 is late""#, "RESULT 64 inputs ran"]
    );
}

#[test]
fn p03_ten_panicking_inputs() {
    let out = at_every_count("ten");
    assert_eq!(out.lines.len(), 10);
    for (line, input) in out.lines.iter().zip(TEN) {
        assert!(line.contains(&format!(" input {input}: ")), "{line}");
        assert!(line.ends_with(&format!(r#""input {input} of ten""#)), "{line}");
    }
    assert_eq!(out.results, [r#"RESULT String "input 3 of ten""#]);
    assert_eq!(out.files.len(), 4);
    for (line, input) in out.lines.iter().zip(TEN) {
        if input == 8 {
            assert!(line.contains("no simulator started"));
        } else if input <= 21 {
            assert!(line.contains(&format!("seed {} completed: out/", 100 + input)));
            let whole = echo::run(100 + input, echo::Variant::Correct).jsonl;
            assert_eq!(out.files[path_in(line).unwrap()], whole, "{line}");
        } else {
            assert!(line.contains("trace omitted"), "{line}");
        }
    }
    let out = at_every_count("ten-tasks");
    assert_eq!(out.lines.len(), 10);
    assert_eq!(out.files.len(), 5);
    assert!(out.lines.iter().all(|line| line.contains(" partial: ")));
}

#[test]
fn p04_every_input_panics() {
    let out = at_every_count("every");
    assert_eq!((out.lines.len(), out.files.len()), (400, 5));
    let out = at_every_count("many");
    assert_eq!((out.lines.len(), out.files.len()), (10_000, 0));
    for (input, line) in out.lines.iter().enumerate() {
        assert!(line.contains(&format!(" input {input}: ")), "{line}");
    }
}

#[test]
fn p05_under_the_tallies() {
    let out = at_every_count("tallies");
    assert_eq!(out.lines.len(), 1);
    assert_eq!(
        out.results,
        [
            r#"RESULT &str "input 150 broke both tallies""#,
            "RESULT 200 199 poisoned true true",
            "RESULT into_inner refuses true"
        ]
    );
    let out = at_every_count("caught-under-a-tally");
    assert!(out.lines.is_empty());
    assert_eq!(out.results, ["RESULT 1 caught, into_inner refuses true"]);
}

#[test]
fn p06_where_the_panic_is() {
    let out = at_every_count("where");
    let want = [
        "no simulator started",
        "no simulator started",
        "seed 303 partial",
        "seed 303 partial",
        "seed 303 completed",
        "seed 303 partial",
        "seed 303 completed",
        "seed 303 partial",
        "seed 303 completed",
    ];
    assert_eq!(out.lines.len(), want.len());
    for (line, want) in out.lines.iter().zip(want) {
        assert!(line.contains(want), "{want}: {line}");
    }
    let whole = echo::run(303, echo::Variant::Correct).jsonl;
    for at in [4, 6, 8] {
        assert_eq!(out.files[path_in(&out.lines[at]).unwrap()], whole);
    }
}

#[test]
fn p07_a_partial_trace_is_the_runs_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let out = child_in(dir.path(), "pair-prefix", "4");
    show("pair-prefix", &out);
    let whole = std::fs::read_to_string(dir.path().join("control.jsonl")).unwrap();
    let partial = &out.files[path_in(&out.lines[0]).unwrap()];
    let (whole, partial): (Vec<_>, Vec<_>) = (whole.lines().collect(), partial.lines().collect());
    assert!(partial.len() > 60, "{}", partial.len());
    assert!(partial.len() < whole.len());
    assert_eq!(partial[..], whole[..partial.len()]);
    println!("  LAST {}", partial[partial.len() - 1]);
    println!("  NEXT {}", whole[partial.len()]);
    assert!(partial[partial.len() - 1].contains("\"send\""));
}

#[test]
fn p08_payloads() {
    let out = at_every_count("kinds");
    // Twelve sweeps of one panicking input, then one of twelve.
    assert_eq!(out.lines.len(), 24);
    for at in 0..12 {
        let text = |line: &str| line.split_once("panicked with ").unwrap().1.to_owned();
        assert_eq!(text(&out.lines[at]), text(&out.lines[12 + at]));
    }
    let other = "panicked with a payload that is neither String nor &'static str";
    for at in [2, 3, 4] {
        assert!(out.lines[at].ends_with(other), "{}", out.lines[at]);
    }
    assert!(out.lines[5].ends_with(r#""two\nlines\r\nand a tab\t.""#));
    for (at, want) in ["&str", "String", "u32 77", "Box<str>", "Odd 5"].iter().enumerate() {
        assert!(out.results[at].contains(want), "{}", out.results[at]);
    }
}

#[test]
fn p09_a_decoder_that_panics() {
    let out = at_every_count("decoder");
    assert_eq!(out.lines.len(), 1);
    assert!(out.lines[0].contains("trace unavailable: export or I/O panicked"));
    assert!(out.results[0].contains("the pinger failed"));
    assert!(out.files.is_empty());
}

#[test]
fn p10_a_panic_the_closure_catches() {
    let out = at_every_count("caught-inside");
    assert!(out.lines.is_empty() && out.files.is_empty());
    assert_eq!(
        out.results,
        ["RESULT [false, false, true, false, false, false], out exists false"]
    );
}

#[test]
fn p11_a_simulator_given_away() {
    let out = at_every_count("moved");
    assert_eq!((out.lines.len(), out.files.len()), (3, 3));
    assert!(out.lines.iter().all(|line| line.contains(" partial: ")));
}

#[test]
fn p12_an_unwritable_out() {
    use std::os::unix::fs::PermissionsExt;
    let mode = |path: &Path, bits: u32| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(bits)).unwrap();
    };
    let learned = {
        let dir = tempfile::tempdir().unwrap();
        child_in(dir.path(), "ten", "4").files
    };
    let ways: [(&str, &dyn Fn(&Path)); 5] = [
        ("out is a file", &|dir| {
            std::fs::write(dir.join("out"), "not a directory").unwrap();
        }),
        ("out is read-only", &|dir| {
            std::fs::create_dir(dir.join("out")).unwrap();
            mode(&dir.join("out"), 0o555);
        }),
        ("the directory is read-only", &|dir| mode(dir, 0o555)),
        ("a directory has the trace's name", &|dir| {
            for name in learned.keys() {
                std::fs::create_dir_all(dir.join(name)).unwrap();
            }
        }),
        ("the old file is read-only", &|dir| {
            std::fs::create_dir(dir.join("out")).unwrap();
            for name in learned.keys() {
                std::fs::write(dir.join(name), "old").unwrap();
                mode(&dir.join(name), 0o444);
            }
        }),
    ];
    for (name, prepare) in ways {
        let mut first: Option<Vec<String>> = None;
        for workers in ["1", "4", "8"] {
            let dir = tempfile::tempdir().unwrap();
            prepare(dir.path());
            let out = child_in(dir.path(), "ten", workers);
            mode(dir.path(), 0o755);
            if dir.path().join("out").is_dir() {
                mode(&dir.path().join("out"), 0o755);
            }
            assert_eq!(out.results, [r#"RESULT String "input 3 of ten""#], "{name}");
            assert_eq!(out.lines.len(), 10, "{name}");
            for at in [0, 2, 3, 4] {
                assert!(
                    out.lines[at].contains("trace unavailable: "),
                    "{name}: {}",
                    out.lines[at]
                );
            }
            match &first {
                None => {
                    println!("CASE {name}\n  LINE {}", out.lines[0]);
                    first = Some(out.lines);
                }
                Some(first) => assert_eq!(first, &out.lines, "{name}"),
            }
        }
    }
}

#[test]
fn p13_a_second_run_in_one_checkout() {
    let dir = tempfile::tempdir().unwrap();
    let first = child_in(dir.path(), "where", "4");
    for workers in ["1", "8", "4"] {
        let again = child_in(dir.path(), "where", workers);
        assert_eq!(first.lines, again.lines);
        assert!(first.files == again.files);
    }
    // A longer old file under one of the names, and one that no run writes.
    let name = path_in(&first.lines[2]).unwrap();
    std::fs::write(dir.path().join(name), "x".repeat(4_000_000)).unwrap();
    std::fs::write(dir.path().join("out/another.jsonl"), "kept").unwrap();
    let again = child_in(dir.path(), "where", "4");
    assert_eq!(first.lines, again.lines);
    assert_eq!(first.files[name], again.files[name]);
    assert_eq!(again.files["out/another.jsonl"], "kept");
    assert_eq!(first.files.len() + 1, again.files.len());
}

#[test]
fn p14_every_scenarios_trace_is_its_own_export() {
    let dir = tempfile::tempdir().unwrap();
    let out = child_in(dir.path(), "scenarios", "4");
    let names: Vec<_> = scenarios().into_iter().map(|(name, _)| name).collect();
    assert_eq!(out.lines.len(), names.len());
    let mut wrong = Vec::new();
    for (at, (line, name)) in out.lines.iter().zip(&names).enumerate() {
        assert!(line.contains("seed 41 completed: out/"), "{line}");
        assert!(line.contains(&format!("after the report of {name}")), "{line}");
        let text = &out.files[path_in(line).unwrap()];
        let expected = std::fs::read_to_string(dir.path().join(format!("expected/{at}.jsonl")));
        match expected {
            Ok(expected) => {
                println!(
                    "  {name}: {} lines, the same bytes: {}",
                    text.lines().count(),
                    *text == expected
                );
                // The split scenarios take their header before their last address is bound, so
                // their own export reads the messages from it as unmapped. Nothing else may
                // differ.
                let same = text.lines().count() == expected.lines().count()
                    && text.lines().zip(expected.lines()).skip(1).all(|(a, b)| {
                        a == b || (name.starts_with("split") && b.contains("ananke.net.unmapped"))
                    });
                if !same {
                    wrong.push(*name);
                }
            }
            Err(_) => println!(
                "  {name}: {} lines, no export of its own; a send reads {}",
                text.lines().count(),
                text.lines()
                    .find(|line| line.contains("\"send\"") && line.contains("type"))
                    .map_or("-", |line| &line[..line.len().min(200)])
            ),
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[test]
fn p15_nested_sweeps() {
    let mut first: Option<Out> = None;
    let mut orders = std::collections::BTreeSet::new();
    for workers in ["1", "4", "8", "8", "8", "4", "4", "8", "8"] {
        let dir = tempfile::tempdir().unwrap();
        let mut out = child_in(dir.path(), "nested", workers);
        orders.insert(out.lines.clone());
        out.lines.sort();
        match &first {
            None => {
                show("nested", &out);
                first = Some(out);
            }
            Some(first) => {
                assert_eq!(first.lines, out.lines, "{workers}");
                assert_eq!(first.results, out.results, "{workers}");
                assert!(first.files == out.files, "{workers}");
            }
        }
    }
    let first = first.unwrap();
    // Two inner inputs of each of four, and the two outer inputs that let it out.
    assert_eq!((first.lines.len(), first.files.len()), (10, 8));
    println!(
        "ORDERS the nested lines came in {} orders over nine runs",
        orders.len()
    );
}

#[test]
fn p16_two_tests_through_one_helper() {
    let both = |workers: &str, threads: &str| {
        let dir = tempfile::tempdir().unwrap();
        let mut out = run_in(
            dir.path(),
            "conc",
            &["conc_a", "conc_b"],
            workers,
            &["--nocapture", threads],
        );
        assert!(out.ok, "{}", out.stderr);
        out.lines.sort();
        out.results.sort();
        out
    };
    let first = both("4", "--test-threads=2");
    show("conc", &first);
    assert_eq!((first.lines.len(), first.files.len()), (2, 2));
    for (workers, threads) in [
        ("1", "--test-threads=1"),
        ("8", "--test-threads=2"),
        ("4", "--test-threads=1"),
        ("8", "--test-threads=8"),
    ] {
        let again = both(workers, threads);
        assert_eq!(first.lines, again.lines, "{workers} {threads}");
        assert!(first.files == again.files, "{workers} {threads}");
    }
    // Each alone gives its own line of the two.
    for (at, test) in ["conc_a", "conc_b"].into_iter().enumerate() {
        let dir = tempfile::tempdir().unwrap();
        let out = run_in(dir.path(), "conc", &[test], "4", &["--nocapture"]);
        assert_eq!(out.lines.len(), 1);
        assert!(first.lines.contains(&out.lines[0]), "{at}");
        let name = path_in(&out.lines[0]).unwrap();
        assert_eq!(first.files[name], out.files[name], "{test}");
    }
}

/// Says what happens and demands nothing.
#[test]
fn p17_what_the_odd_cases_do() {
    let out = at_every_count("outer-and-inner");
    println!("ODD outer 1, inner 2 caught: {}", out.lines[0]);

    // stderr closed.
    let dir = tempfile::tempdir().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--nocapture"])
        .current_dir(dir.path())
        .env(CASE, "one")
        .env("RAYON_NUM_THREADS", "2")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    drop(child.stderr.take());
    let output = child.wait_with_output().unwrap();
    println!(
        "ODD stderr closed: {:?}: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|line| line.contains("RESULT"))
            .collect::<Vec<_>>()
            .join(" | ")
    );

    // A nested sweep in a captured test, while another test started the pool.
    for threads in ["1", "4"] {
        let dir = tempfile::tempdir().unwrap();
        let out = run_in(
            dir.path(),
            "captured-nested",
            &["aa_starts_the_pool", "bb_nested_and_captured"],
            "4",
            &["--test-threads=1"],
        );
        let shown: Vec<_> = out
            .stdout
            .lines()
            .filter(|line| line.starts_with("sweep "))
            .collect();
        println!("ODD captured and nested ({threads}): passed {}, {shown:#?}", out.ok);
    }
}

/// The shape of a sweep that runs two simulations and then checks the first.
#[test]
fn p18_a_check_of_the_first_of_two_runs() {
    let dir = tempfile::tempdir().unwrap();
    let out = child_in(dir.path(), "two-runs", "4");
    show("two-runs", &out);
    let read = |name: &str| std::fs::read_to_string(dir.path().join(name)).unwrap();
    let (first, second) = (read("first.jsonl"), read("second.jsonl"));
    let trace = &out.files[path_in(&out.lines[0]).unwrap()];
    println!(
        "TWO the runs differ: {}; the trace is the first run's: {}, the second run's: {}",
        first != second,
        *trace == first,
        *trace == second
    );
}

#[test]
fn p19_a_split_trace_beside_its_export() {
    let dir = tempfile::tempdir().unwrap();
    let out = child_in(dir.path(), "scenarios", "4");
    for (at, (line, (name, _))) in out.lines.iter().zip(scenarios()).enumerate() {
        let text = &out.files[path_in(line).unwrap()];
        let mut types: BTreeMap<String, usize> = BTreeMap::new();
        for line in text.lines().filter(|line| line.contains("\"kind\":\"send\"")) {
            let kind = line
                .split_once("\"type\":\"")
                .map_or("?", |(_, rest)| rest.split('"').next().unwrap());
            *types.entry(kind.to_owned()).or_default() += 1;
        }
        println!("TYPES {name}: {types:?}");
        let Ok(own) = std::fs::read_to_string(dir.path().join(format!("expected/{at}.jsonl")))
        else {
            continue;
        };
        if *text == own {
            continue;
        }
        let differ: Vec<_> = text.lines().zip(own.lines()).filter(|(a, b)| a != b).collect();
        println!(
            "DIFFER {name}: {} and {} lines, {} of them differ, {} after the header",
            text.lines().count(),
            own.lines().count(),
            differ.len(),
            differ.iter().filter(|(_, own)| !own.contains("ananke.net.unmapped")).count()
        );
        for (panic, own) in differ.iter().take(3) {
            let cut = |line: &str| {
                let start = line.find("\"addrs\"").unwrap_or(0);
                line[start..].chars().take(900).collect::<String>()
            };
            println!("  PANIC {}\n  OWN   {}", cut(panic), cut(own));
        }
    }
}

#[test]
fn p20_a_simulator_after_a_nested_sweep() {
    let out = at_every_count("after-nested");
    assert_eq!((out.lines.len(), out.files.len()), (1, 1));
    assert!(out.lines[0].contains(" input 2: seed 302 partial: out/"), "{}", out.lines[0]);
}

#[test]
fn p21_a_real_panic_after_a_caught_one() {
    let out = at_every_count("caught-then-real");
    assert_eq!((out.lines.len(), out.files.len()), (1, 1));
    assert!(out.lines[0].contains(" input 1: seed 301 partial: out/"), "{}", out.lines[0]);
}

/// A trace whose write fails half way: its name leads to a device that is always full.
#[test]
fn p22_a_write_that_fails() {
    let learned = {
        let dir = tempfile::tempdir().unwrap();
        child_in(dir.path(), "ten", "4").files
    };
    let mut first: Option<Vec<String>> = None;
    for workers in ["1", "4", "8"] {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("out")).unwrap();
        for name in learned.keys() {
            std::os::unix::fs::symlink("/dev/full", dir.path().join(name)).unwrap();
        }
        let out = child_in(dir.path(), "ten", workers);
        assert_eq!(out.results, [r#"RESULT String "input 3 of ten""#]);
        for at in [0, 2, 3, 4] {
            assert!(out.lines[at].contains("trace unavailable: "), "{}", out.lines[at]);
        }
        let left: Vec<_> = std::fs::read_dir(dir.path().join("out"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert!(left.is_empty(), "half a trace stayed: {left:?}");
        match &first {
            None => {
                println!("CASE a full device\n  LINE {}", out.lines[0]);
                first = Some(out.lines);
            }
            Some(first) => assert_eq!(first, &out.lines),
        }
    }
}
