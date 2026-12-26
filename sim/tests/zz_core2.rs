//! Temporary, never committed: what a leader's log does while it feeds a server a snapshot.
//! `A name seed ...`: a run of note. `B name ...`: the sums.
use std::collections::BTreeMap;
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_sim::{membership, sweep};

fn percentiles(values: &mut Vec<u64>) -> String {
    values.sort_unstable();
    let at = |s: usize| values.get((values.len().max(1) - 1) * s / 1000).copied().unwrap_or(0);
    format!("n {} p50 {} p90 {} p99 {} p999 {} max {}", values.len(), at(500), at(900), at(990), at(999), at(1000))
}

#[derive(Default)]
struct Seen {
    /// Entries that the leader's log holds past a snapshot when a server has installed it.
    behind: Vec<u64>,
    /// Installs behind which the leader's log began, and the longest row of them at one server.
    outrun: u64,
    /// Those of them where the leader made the cut in the office that it is in.
    in_office: u64,
    row: u64,
    installs: u64,
    /// The longest log that a leader held, and the longest past its last snapshot.
    log: u64,
}

fn seen(records: &[TraceRecord]) -> Seen {
    let mut seen = Seen::default();
    let mut last: BTreeMap<u64, u64> = BTreeMap::new();
    let mut cut: BTreeMap<u64, u64> = BTreeMap::new();
    let mut row: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
    let mut leader = 0;
    let mut cut_in_office = 0;
    for record in records {
        match record.event {
            TraceEvent::RaftLeader { server, .. } => {
                leader = server;
                cut_in_office = 0;
                row.clear();
            }
            TraceEvent::RaftAppend { server, index, .. } => {
                last.insert(server, index);
                if server == leader {
                    let from = cut.get(&server).copied().unwrap_or(0);
                    seen.log = seen.log.max(index.saturating_sub(from));
                }
            }
            TraceEvent::RaftCompacted { server, through, .. } => {
                cut.insert(server, through);
                if server == leader {
                    cut_in_office = through;
                }
            }
            TraceEvent::RaftSnapshot { server, last_index, taken: false, .. } if server != leader => {
                let (at, long) = row.get(&server).copied().unwrap_or((0, 0));
                cut.insert(server, last_index);
                if at == last_index {
                    continue;
                }
                seen.installs += 1;
                seen.behind.push(last.get(&leader).copied().unwrap_or(0).saturating_sub(last_index));
                let past = cut.get(&leader).copied().unwrap_or(0) > last_index;
                seen.outrun += u64::from(past);
                seen.in_office += u64::from(cut_in_office > last_index);
                let long = if past { long + 1 } else { 0 };
                seen.row = seen.row.max(long);
                row.insert(server, (last_index, long));
            }
            _ => {}
        }
    }
    seen
}

fn measure(name: &str, cores: Variants, named: &[u64], from: u64, count: u64) {
    let count = if named.is_empty() { count } else { named.len() as u64 };
    let sums = Mutex::new((Vec::new(), Vec::new(), Vec::new(), Vec::new(), BTreeMap::<u64, u64>::new(), 0u64, 0u64, 0u64));
    sweep(count, |at| {
        let seed = named.get(at as usize).copied().unwrap_or(from + at);
        let report = membership::run(seed, cores);
        let mut one = seen(&report.records);
        let rounds = report.count(|e| matches!(e, TraceEvent::RaftLearnerRound { .. }));
        let grow = report.grow.map_or(0, |(a, b)| b.duration_since(a).as_millis() as u64);
        let verdict = report.check();
        if !named.is_empty() || !report.grow_completed || rounds == 0 || verdict.is_err() || one.row > 2 || (name == "now" && one.in_office > 0) {
            println!(
                "A {name} {seed} grown {} in {grow} ms, rounds {rounds}, installs {}, outrun {}, in office {}, row {}, longest log {}, verdict {:?}",
                report.grow_completed, one.installs, one.outrun, one.in_office, one.row, one.log,
                verdict.err().map(|v| v.to_string().chars().take(160).collect::<String>())
            );
        }
        let mut sums = sums.lock().unwrap();
        sums.0.append(&mut one.behind);
        sums.1.push(one.log);
        sums.2.push(one.installs);
        sums.3.push(grow);
        *sums.4.entry(one.row).or_default() += 1;
        sums.5 += one.outrun;
        sums.6 += u64::from(!report.grow_completed);
        sums.7 += one.in_office;
    });
    let mut sums = sums.into_inner().unwrap();
    println!("B {name} {count} seeds from {from}: outrun installs {}, by a cut in office {}, grows unfinished {}, runs by longest row {:?}", sums.5, sums.7, sums.6, sums.4);
    println!("B {name} entries past a snapshot when it is installed: {}", percentiles(&mut sums.0));
    println!("B {name} a leader's longest log: {}", percentiles(&mut sums.1));
    println!("B {name} installs a run: {}", percentiles(&mut sums.2));
    println!("B {name} grow in ms: {}", percentiles(&mut sums.3));
}

fn before() -> Variants {
    Variants::of(&[Variant::TakesWhileItStreams, Variant::WritesDuringAHandOver])
}

#[test]
fn named() {
    let seeds = [9678, 31111, 36588];
    measure("now", Variants::correct(), &seeds, 0, 0);
    measure("before", before(), &seeds, 0, 0);
}

#[test]
fn first() {
    measure("now", Variants::correct(), &[], 0, 400);
    measure("before", before(), &[], 0, 400);
}

#[test]
fn now_0() {
    measure("now", Variants::correct(), &[], 0, 10_000);
}

#[test]
fn before_0() {
    measure("before", before(), &[], 0, 10_000);
}

#[test]
fn now_1() {
    measure("now", Variants::correct(), &[], 10000, 10_000);
}

#[test]
fn before_1() {
    measure("before", before(), &[], 10000, 10_000);
}

#[test]
fn now_2() {
    measure("now", Variants::correct(), &[], 20000, 10_000);
}

#[test]
fn before_2() {
    measure("before", before(), &[], 20000, 10_000);
}

#[test]
fn now_3() {
    measure("now", Variants::correct(), &[], 30000, 10_000);
}

#[test]
fn before_3() {
    measure("before", before(), &[], 30000, 10_000);
}

#[test]
fn now_4() {
    measure("now", Variants::correct(), &[], 40000, 10_000);
}

#[test]
fn before_4() {
    measure("before", before(), &[], 40000, 10_000);
}

/// Whose install the leader outran in its office, and what that server and the leader did before it.
#[test]
fn story() {
    for seed in [20013, 20033, 20260, 20349] {
        println!("== {seed}");
        ananke_env::STORY.store(true, std::sync::atomic::Ordering::Relaxed);
        let report = membership::run(seed, Variants::correct());
        ananke_env::STORY.store(false, std::sync::atomic::Ordering::Relaxed);
        let (mut leader, mut cut, mut cut_at) = (0, 0, 0);
        let mut done: BTreeMap<u64, u64> = BTreeMap::new();
        let mut before: BTreeMap<u64, Vec<String>> = BTreeMap::new();
        for record in &report.records {
            let at = record.at.duration_since(ananke_env::Instant::ZERO).as_millis();
            let (server, what) = match record.event {
                TraceEvent::RaftLeader { server, .. } => {
                    (leader, cut) = (server, 0);
                    (server, "leads".to_owned())
                }
                TraceEvent::RaftCompacted { server, through, .. } => {
                    if server == leader {
                        (cut, cut_at) = (through, at);
                    }
                    (server, format!("cuts {through}"))
                }
                TraceEvent::RaftRecovered { server, last_index, .. } => (server, format!("starts, log to {last_index}")),
                TraceEvent::RaftSnapshot { server, last_index, taken, .. } => {
                    if !taken && server != leader && cut > last_index && done.insert(server, last_index) != Some(last_index) {
                        let own = before.get(&server).map_or(&[][..], |all| &all[all.len().saturating_sub(5)..]);
                        println!("C {seed} at {at}: server {server} at {last_index}, leader {leader} cut {cut} at {cut_at}; its own before: {own:?}");
                    }
                    (server, format!("{} {last_index}", if taken { "takes" } else { "has" }))
                }
                _ => continue,
            };
            before.entry(server).or_default().push(format!("{at} {what}"));
        }
    }
}
