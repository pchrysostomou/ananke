//! Never committed: how long the re-seed goes without a step in the correct server's runs.
use std::time::Duration;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variant;
use ananke_raft::message::Frame;
use ananke_raft::trial;
use ananke_sim::quorum::{self, Disk, HOLD, Half, Install};
use ananke_sim::raft::server_of;
use ananke_sim::sweep;

fn ms(d: Duration) -> f64 { d.as_secs_f64() * 1e3 }

#[derive(Clone)]
struct Row { seed: u64, gaps: Vec<(usize, f64, Instant, Instant)>, installs: usize, last: f64, commit: f64, idle: f64, fails: Option<String>, text: Vec<String> }

fn row(seed: u64) -> Row {
    trial::starts();
    let report = quorum::run_on(seed, Variant::Correct, Half::Open, Disk::Instant);
    let fails = report.check().err();
    let (cut, _) = report.cut.expect("cut");
    let hold = report.hold().expect("hold");
    let last = hold.installs.last().expect("an install").at;
    let commit = hold.commit_after_install.expect("a commit");
    let mut before = Install { at: cut, last_index: 0 };
    let mut gaps = Vec::new();
    for step in hold.steps.iter().filter(|s| s.at <= last) {
        let class = if before.at == cut { 0 } else if before.last_index == step.last_index { 1 } else { 2 };
        gaps.push((class, ms(step.at.duration_since(before.at)), before.at, step.at));
        before = *step;
    }
    let idle = hold.to_commit.map_or(0.0, |e| if e > last { ms(e.duration_since(last)) } else { 0.0 });
    let mut text = Vec::new();
    if let Some(gap) = gaps.iter().filter(|g| g.0 == 2).max_by(|a, b| a.1.total_cmp(&b.1)) && gap.1 > 40.0 {
        let cast = report.cast.expect("cast");
        let mut sent = std::collections::BTreeMap::new();
        for r in &report.records {
            let near = r.at + Duration::from_millis(12) >= gap.2 && r.at <= gap.3;
            match &r.event {
                TraceEvent::MessageSent { id, from, to, payload } => {
                    let ends = (server_of(*from), server_of(*to));
                    if (ends == (Some(cast.leader), Some(cast.refused)) || ends == (Some(cast.refused), Some(cast.leader)))
                        && let Ok(frame) = Frame::decode(payload.clone()) {
                        let mut said = format!("{:?}", frame.message); said.truncate(150);
                        sent.insert(*id, format!("{} {said}", if ends.0 == Some(cast.leader) { "L>F" } else { "F>L" }));
                        if near { text.push(format!("{:.2} sent {}", ms(r.at.duration_since(cut)), sent[id])); }
                    }
                }
                TraceEvent::MessageDelivered { id, .. } if near => if let Some(said) = sent.get(id) { text.push(format!("{:.2} heard {said}", ms(r.at.duration_since(cut)))); },
                TraceEvent::RaftSnapshotStreams { .. } | TraceEvent::RaftReseeded { .. } | TraceEvent::RaftSnapshot { .. } if near => text.push(format!("{:.2} {:?}", ms(r.at.duration_since(cut)), r.event)),
                _ => {}
            }
        }
    }
    Row { seed, gaps, installs: hold.installs.len(), last: ms(last.duration_since(cut)), commit: ms(commit.duration_since(cut)), idle, fails, text }
}

fn steps(from: u64, count: u64) {
    let rows = sweep(count, |n| row(from + n));
    let name = format!("{from}+{count}");
    println!("T|{name}|fail now {}", rows.iter().filter(|r| r.fails.is_some()).count());
    for r in rows.iter().filter(|r| r.fails.is_some()).take(5) { println!("F|{name}|{:?}", r.fails); }
    let past: Vec<_> = rows.iter().filter(|r| r.commit > ms(HOLD)).map(|r| format!("{:.0}@{}/{}", r.commit, r.seed, r.installs)).collect();
    println!("P|{name}|commit past the old hold: {} {past:?}", past.len());
    for class in 0..3 {
        let mut of: Vec<(f64, u64)> = rows.iter().flat_map(|r| r.gaps.iter().filter(|g| g.0 == class).map(|g| (g.1, r.seed))).collect();
        of.sort_by(|a, b| b.0.total_cmp(&a.0));
        if of.is_empty() { continue; }
        let top: Vec<String> = of.iter().take(8).map(|(g, s)| format!("{g:.2}@{s}")).collect();
        println!("G|{name}|{}|{} gaps|median {:.2}|99 % {:.2}|99.99 % {:.2}|largest {}", ["from the cut", "within a snapshot", "to the next"][class], of.len(), of[of.len() / 2].0, of[of.len() / 100].0, of[of.len() / 10_000].0, top.join(" "));
    }
    for n in 1..=3 {
        let of: Vec<&Row> = rows.iter().filter(|r| r.installs == n).collect();
        if of.is_empty() { continue; }
        for (what, f) in [("last start", (|r: &Row| r.last) as fn(&Row) -> f64), ("commit", |r| r.commit), ("no entry for", |r| r.idle)] {
            let mut v: Vec<(f64, u64)> = of.iter().map(|r| (f(r), r.seed)).collect();
            v.sort_by(|a, b| b.0.total_cmp(&a.0));
            println!("C|{name}|{n} installs|{} runs|{what}|median {:.0}|largest {}", of.len(), v[v.len() / 2].0, v.iter().take(5).map(|(x, s)| format!("{x:.0}@{s}")).collect::<Vec<_>>().join(" "));
        }
    }
    let mut long: Vec<&Row> = rows.iter().filter(|r| !r.text.is_empty()).collect();
    long.sort_by(|a, b| { let top = |r: &Row| r.gaps.iter().filter(|g| g.0 == 2).map(|g| g.1).fold(0.0, f64::max); top(b).total_cmp(&top(a)) });
    for r in long.iter().take(2) { for line in &r.text { println!("X|{}|{line}", r.seed); } }
}
#[test] fn s0() { steps(0, 10_000); }
#[test] fn s1() { steps(10_000, 10_000); }
#[test] fn s2() { steps(20_000, 10_000); }
#[test] fn s3() { steps(30_000, 10_000); }
#[test] fn s4() { steps(40_000, 10_000); }
#[test] fn s5() { steps(50_000, 10_000); }
