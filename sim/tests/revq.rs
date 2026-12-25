//! Never committed: MARK-revQ's measurements.
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::trial;
use ananke_sim::quorum::{self, Disk, HOLD, Half};
use ananke_sim::raft::{Cluster, OP_TIMEOUT, WRITE_TIMEOUT};
use ananke_sim::{membership, sweep};

fn ms(at: Instant, from: Instant) -> f64 { (at.as_nanos() as f64 - from.as_nanos() as f64) / 1e6 }

fn kind(verdict: &str) -> String {
    let text = verdict.split_once(": ").map_or(verdict, |(_, rest)| rest);
    let mut out = String::new();
    for c in text.chars() { if c.is_ascii_digit() { if !out.ends_with('#') { out.push('#'); } } else { out.push(c); } }
    out.chars().take(95).collect::<String>().replace('|', "/")
}

#[derive(Default, Clone)]
struct Row { seed: u64, old: bool, new: Option<String>, installs: Vec<(u64, f64)>, commit: Option<f64>, ready: Option<f64>, half: bool, down: bool }

/// The old clause is asked of the same records with the hold ended 1.5 s after the cut: until then the two runs are one.
fn row(seed: u64, disk: Disk) -> Row {
    trial::starts();
    let Ok(mut report) = catch_unwind(AssertUnwindSafe(|| quorum::run_on(seed, Variant::Correct, Half::Open, disk))) else {
        return Row { seed, old: true, new: Some("PANIC".into()), ..Row::default() };
    };
    let new = report.check().err();
    let Some((cut, heal)) = report.cut else { return Row { seed, old: new.is_some(), new: new.map(|w| kind(&w)), ..Row::default() } };
    report.cut = Some((cut, cut + HOLD));
    let hold = report.hold().expect("cast");
    report.cut = Some((cut, heal));
    let down = |hold: &quorum::Hold| hold.quorum_lost.as_ref().is_some_and(|(at, _)| hold.commit_after_install.is_none_or(|c| *at < c));
    let mut old = hold.reseeded.is_none() || down(&hold) || hold.commit_after_install.is_none();
    let half = new.as_ref().is_none_or(|w| ["Open: commit:", "Open: re-seed:", "Open: check quorum:"].iter().any(|p| w.contains(p)));
    old |= !half;
    let hold = report.hold().expect("cast");
    let last = hold.installs.last().map(|i| i.at);
    let ready = last.map(|l| hold.to_commit.map_or(l, |e| e.max(l)));
    Row { seed, old, half, down: down(&hold), new: new.map(|w| kind(&w)), installs: hold.installs.iter().map(|i| (i.last_index, ms(i.at, cut))).collect(),
        commit: hold.commit_after_install.map(|c| ms(c, cut)), ready: hold.commit_after_install.zip(ready).map(|(c, r)| ms(c, r)) }
}

fn open(plant: (u64, u64), disk: Disk, from: u64, count: u64) {
    trial::set(plant.0, plant.1);
    let rows = sweep(count, |step| row(from + step, disk));
    let name = format!("{}:{}|{disk:?}|{from}+{count}", plant.0, plant.1);
    let n = |f: &dyn Fn(&Row) -> bool| rows.iter().filter(|r| f(r)).count();
    let lost: Vec<&Row> = rows.iter().filter(|r| r.old && r.new.is_none()).collect();
    println!("Q|{name}|old {}|new {}|old only {}|new only {}|no step-down: old {} new {}", n(&|r| r.old), n(&|r| r.new.is_some()), lost.len(), n(&|r| !r.old && r.new.is_some()),
        n(&|r| r.old && !r.down), n(&|r| r.new.is_some() && !r.down));
    for i in 1..=4 {
        let mut of: Vec<&Row> = rows.iter().filter(|r| r.commit.is_some() && r.installs.len() == i).collect();
        if of.is_empty() { continue; }
        let old = of.iter().filter(|r| r.old).count(); let new = of.iter().filter(|r| r.new.is_some()).count();
        of.sort_by(|a, b| b.commit.unwrap().total_cmp(&a.commit.unwrap()));
        let cuts: Vec<String> = of.iter().take(4).map(|r| format!("{:.0}@{}", r.commit.unwrap(), r.seed)).collect();
        let middle = of[of.len() / 2].commit.unwrap();
        of.sort_by(|a, b| b.ready.unwrap().total_cmp(&a.ready.unwrap()));
        let ready: Vec<String> = of.iter().take(3).map(|r| format!("{:.1}@{}", r.ready.unwrap(), r.seed)).collect();
        println!("I|{name}|{i} installs|{} runs|old {old}|new {new}|from the cut: median {middle:.0}, largest {}|from ready: {}", of.len(), cuts.join(" "), ready.join(" "));
    }
    let mut by: BTreeMap<&str, u64> = BTreeMap::new();
    for r in &rows { if let Some(w) = &r.new { *by.entry(w).or_default() += 1; } }
    let mut by: Vec<_> = by.into_iter().collect(); by.sort_by_key(|b| std::cmp::Reverse(b.1));
    for (why, count) in by.iter().take(4) { println!("W|{name}|{count} x {why}"); }
    let safety = n(&|r| r.new.is_some() && !r.half); if safety > 0 { println!("S|{name}|{safety} by another check than the half's"); }
    for r in lost.iter().take(3) { println!("L|{name}|seed {}|installs {:.0?}|commit {:.0?}|from ready {:.1?}", r.seed, r.installs, r.commit, r.ready); }
}

/// D-103's rule, before D-222: a range asked for a write after the heal completed none, or nothing that it was asked returned.
fn before(report: &membership::Report, cluster: Cluster, range: u64) -> Option<String> {
    if report.time_to_write_after_heal_of(range).is_some() { return None; }
    let key_range = cluster.key_range();
    let end = report.records.last().expect("records").at;
    let (mut asked, mut returned) = (BTreeMap::new(), 0);
    for r in &report.records {
        match &r.event {
            TraceEvent::ClientInvoke { client, seq, op } if r.at >= report.last_heal && key_range(op.key()) == range => { asked.insert((*client, *seq), (op.is_write(), r.at)); }
            TraceEvent::ClientReturn { client, seq, .. } if asked.contains_key(&(*client, *seq)) => returned += 1,
            _ => {}
        }
    }
    let writes = asked.values().filter(|a| a.0).count();
    let waits = asked.values().filter(|a| a.0 && a.1 + WRITE_TIMEOUT >= end || !a.0 && a.1 + OP_TIMEOUT >= end).count();
    (writes > 0 || !asked.is_empty() && returned == 0).then(|| format!("range {range}: {writes} writes of {} asked, {returned} returned, {waits} wait", asked.len()))
}

fn members(cluster: Cluster, plant: (u64, u64), from: u64, count: u64) {
    trial::set(plant.0, plant.1);
    let rows = sweep(count, |step| {
        trial::starts();
        let report = membership::run_on(cluster, from + step, Variants::correct());
        let new = report.check().err().map(|w| kind(&w));
        let ranged = new.as_ref().is_some_and(|w| w.contains("is gone: at") || (w.starts_with("liveness: no client write of range") || w.starts_with("liveness: range")) && !w.contains("took"));
        let old: Option<String> = if report.uniform() { report.ranges().into_iter().find_map(|r| before(&report, cluster, r)) } else { None };
        let old = if new.is_some() && !ranged { new.clone() } else { old };
        (from + step, report.uniform(), old, new)
    });
    let name = format!("{cluster:?}|{}:{}|{from}+{count}", plant.0, plant.1);
    for even in [true, false] {
        let of: Vec<_> = rows.iter().filter(|r| r.1 == even).collect();
        println!("M|{name}|uniform {even}|{} runs|old {}|new {}|old only {}", of.len(), of.iter().filter(|r| r.2.is_some()).count(), of.iter().filter(|r| r.3.is_some()).count(),
            of.iter().filter(|r| r.2.is_some() && r.3.is_none()).count());
        let mut by: BTreeMap<&str, u64> = BTreeMap::new();
        for r in &of { if let Some(w) = &r.3 { *by.entry(w).or_default() += 1; } }
        for (why, n) in by.iter().take(4) { println!("W|{name}|uniform {even}|{n} x {why}"); }
        for r in of.iter().filter(|r| r.2.is_some() && r.3.is_none()).take(3) { println!("L|{name}|seed {}|{:?}", r.0, r.2); }
        if plant.0 == 0 { for r in of.iter().filter(|r| r.3.is_some()).take(5) { println!("F|{name}|seed {}|{:?}", r.0, r.3); } }
    }
}

const D: Disk = Disk::Instant;
#[test] fn c_instant() { for from in [10_000, 20_000, 30_000] { open((0, 0), D, from, 10_000); } }
#[test] fn c_sweep_and_one() { open((0, 0), Disk::Sweep, 10_000, 10_000); members(Cluster::OneGroup, (0, 0), 10_000, 5_000); members(Cluster::OneGroup, (0, 0), 15_000, 5_000); }
#[test] fn c_node_0() { members(Cluster::Node, (0, 0), 10_000, 5_000); }
#[test] fn c_node_1() { members(Cluster::Node, (0, 0), 15_000, 5_000); }
#[test] fn t_stream() { for a in [200, 300, 400, 500, 600] { open((21, a), D, 0, 1_000); } for a in [50, 80] { open((22, a), D, 0, 1_000); } for a in [5, 10] { open((23, a), D, 0, 1_000); } for a in [1, 2, 3] { open((24, a), D, 0, 1_000); } }
#[test] fn t_count() { for a in [6, 8, 10, 12, 200, 300] { open((12, a), D, 0, 1_000); } for a in [40, 60, 80] { open((25, a), D, 0, 1_000); } for a in [40, 60, 80, 120] { open((26, a), D, 0, 1_000); } }
#[test] fn t_index() { for a in [1, 5, 20, 60] { open((27, a), D, 0, 1_000); } for a in [1, 5, 20] { open((28, a), D, 0, 1_000); } for k in [29, 30] { for a in [1, 3, 99] { open((k, a), D, 0, 1_000); } } for a in [10, 30, 50] { open((31, a), D, 0, 1_000); } }
#[test] fn t_members() { for plant in [(41, 30_300), (41, 30_020), (41, 50_300), (42, 1), (42, 0)] { members(Cluster::Node, plant, 0, 2_000); } }
fn _unused() -> Duration { Duration::ZERO }
#[test] fn t_late_entry() { for a in [100, 300, 600, 900] { open((32, a), D, 0, 1_000); } }
#[test] fn t_no_writes() { for a in [1, 3, 10] { open((33, a), D, 0, 1_000); } for a in [2, 10] { open((35, a), D, 0, 1_000); } }
#[test] fn t_late_writes() { for a in [5, 9, 11, 20, 50] { open((34, a), D, 0, 1_000); } }
