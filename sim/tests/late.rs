//! Never committed: MARK-revQ2's measurements.
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::Instant;
use ananke_raft::core::Variant;
use ananke_sim::quorum::{self, Disk, HOLD, Half};
use ananke_sim::sweep;

fn ms(at: Instant, from: Instant) -> f64 { (at.as_nanos() as f64 - from.as_nanos() as f64) / 1e6 }

#[derive(Default, Clone)]
struct Row { seed: u64, old: bool, new: Option<String>, late: bool, installs: usize, commit: f64, ready: f64, gaps: [f64; 3], writes: usize, waited: usize }

fn row(seed: u64) -> Row {
    let Ok(mut report) = catch_unwind(AssertUnwindSafe(|| quorum::run_on(seed, Variant::Correct, Half::Open, Disk::Instant))) else {
        return Row { seed, old: true, new: Some("PANIC".into()), ..Row::default() };
    };
    let new = report.check().err();
    let Some((cut, heal)) = report.cut else { return Row { seed, old: true, new, ..Row::default() } };
    report.cut = Some((cut, cut + HOLD));
    let short = report.hold().expect("cast");
    report.cut = Some((cut, heal));
    let down = short.quorum_lost.as_ref().is_some_and(|(at, _)| short.commit_after_install.is_none_or(|c| *at < c));
    let other = new.as_ref().is_some_and(|w| !["Open: commit:", "Open: re-seed:", "Open: check quorum:"].iter().any(|p| w.contains(p)));
    let old = short.reseeded.is_none() || down || short.commit_after_install.is_none() || other;
    let hold = report.hold().expect("cast");
    let mut out = Row { seed, old, new, installs: hold.installs.len(), ..Row::default() };
    let (Some(commit), Some(last)) = (hold.commit_after_install, hold.installs.last()) else { return out };
    out.late = commit.duration_since(cut) > HOLD;
    out.commit = ms(commit, cut);
    out.ready = ms(commit, hold.to_commit.map_or(last.at, |e| e.max(last.at)));
    let mut before = (cut, 0);
    for step in hold.steps.iter().filter(|s| s.at <= last.at) {
        let class = if before.0 == cut { 0 } else if before.1 == step.last_index { 1 } else { 2 };
        out.gaps[class] = out.gaps[class].max(ms(step.at, before.0));
        before = (step.at, step.last_index);
    }
    for (heard, taken) in hold.writes.values().filter(|w| w.0 <= commit) {
        out.writes += 1;
        out.waited += usize::from(*taken != Some(*heard));
    }
    out
}

fn top(rows: &[Row], f: impl Fn(&Row) -> f64) -> String {
    let mut v: Vec<(f64, u64)> = rows.iter().map(|r| (f(r), r.seed)).collect();
    v.sort_by(|a, b| b.0.total_cmp(&a.0));
    v.iter().take(3).map(|(x, s)| format!("{x:.1}@{s}")).collect::<Vec<_>>().join(" ")
}

fn open(plant: (u64, u64), from: u64, count: u64) {
    let rows = sweep(count, |step| row(from + step));
    let name = format!("{}:{}|{from}+{count}", plant.0, plant.1);
    let n = |f: &dyn Fn(&Row) -> bool| rows.iter().filter(|r| f(r)).count();
    let red = |size: usize| {
        let blocks: Vec<&[Row]> = rows.chunks(size).collect();
        let most = 2 + size / 500;
        let new = |b: &[Row]| b.iter().any(|r| r.new.is_some()) || b.iter().filter(|r| r.late).count() > most;
        let old = |b: &[Row]| b.iter().any(|r| r.old);
        format!("{size} seeds: {} old {} new {} old only {}", blocks.len(), blocks.iter().filter(|b| old(b)).count(), blocks.iter().filter(|b| new(b)).count(), blocks.iter().filter(|b| old(b) && !new(b)).count())
    };
    println!("Q|{name}|old {}|new {}|old only {}|late {}|installs 1/2/3/more {}/{}/{}/{}", n(&|r| r.old), n(&|r| r.new.is_some()), n(&|r| r.old && r.new.is_none()), n(&|r| r.late),
        n(&|r| r.installs == 1), n(&|r| r.installs == 2), n(&|r| r.installs == 3), n(&|r| r.installs > 3));
    println!("B|{name}|{}|{}|{}", red(20), red(100), red(1_000));
    println!("G|{name}|from cut {}|within {}|between {}|ready {}|commit {}", top(&rows, |r| r.gaps[0]), top(&rows, |r| r.gaps[1]), top(&rows, |r| r.gaps[2]), top(&rows, |r| r.ready), top(&rows, |r| r.commit));
    println!("E|{name}|{} writes, {} not at once", rows.iter().map(|r| r.writes).sum::<usize>(), rows.iter().map(|r| r.waited).sum::<usize>());
    if plant.0 == 0 {
        for i in 1..=3 { let of: Vec<Row> = rows.iter().filter(|r| r.installs == i).cloned().collect(); println!("I|{name}|{i} installs|{}|commit {}", of.len(), top(&of, |r| r.commit)); }
        for (i, b) in rows.chunks(10_000).enumerate() { println!("T|{name}|ten thousand {i}: {} late: {:?}", b.iter().filter(|r| r.late).count(), b.iter().filter(|r| r.late).map(|r| r.seed).collect::<Vec<_>>()); }
        for r in rows.iter().filter(|r| r.new.is_some()).take(4) { println!("F|{name}|{:?}", r.new); }
    }
    let mut by: BTreeMap<String, u64> = BTreeMap::new();
    for r in &rows { if let Some(w) = &r.new { let w: String = w.split_once("Open: ").map_or(w.as_str(), |x| x.1).chars().filter(|c| !c.is_ascii_digit()).take(60).collect(); *by.entry(w).or_default() += 1; } }
    let mut by: Vec<_> = by.into_iter().collect(); by.sort_by_key(|b| std::cmp::Reverse(b.1));
    for (why, count) in by.iter().take(3) { println!("W|{name}|{count} x {why}"); }
}
#[test] fn c0() { open((0, 0), 60_000, 20_000); }
#[test] fn c1() { open((0, 0), 80_000, 20_000); }
#[test] fn c2() { open((0, 0), 100_000, 20_000); }
#[test] fn c3() { open((0, 0), 120_000, 20_000); }
#[test] fn c4() { open((0, 0), 0, 20_000); }
#[test] fn c5() { open((0, 0), 20_000, 20_000); }
#[test] fn c6() { open((0, 0), 40_000, 20_000); }
#[test] fn r_chunk() { for a in [90, 80, 70] { open((51, a), 0, 1_000); } for a in [80, 60, 50] { open((57, a), 0, 1_000); } }
#[test] fn r_older() { for a in [1, 2, 99] { open((52, a), 0, 1_000); } for a in [10, 5, 3] { open((53, a), 0, 1_000); } for a in [100, 500] { open((55, a), 0, 1_000); } }
