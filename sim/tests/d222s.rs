//! Never committed: what the repair of D-222 measures. One line a run, so that any bound can be
//! tried on the figures afterwards.
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::{DropReason, Instant, MessageId, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::message::{Frame, Message, SnapshotStatus};
mod trial { pub fn set(_: u64, _: u64) {} pub fn starts() {} pub fn storm() -> (u64, u64) { (0, 0) } }
use ananke_sim::quorum::{self, Disk, Half};
use ananke_sim::raft::{Cluster, OP_TIMEOUT, WRITE_TIMEOUT, server_of};
use ananke_sim::{membership, sweep};

fn ms(at: Instant, from: Instant) -> f64 {
    (at.as_nanos() as f64 - from.as_nanos() as f64) / 1e6
}

fn show(value: Option<f64>) -> String {
    value.map_or("-".to_owned(), |v| format!("{v:.3}"))
}

/// A verdict without its numbers.
fn kind(verdict: &str) -> String {
    let text = verdict.split_once(": ").map_or(verdict, |(_, rest)| rest);
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_digit() {
            if !out.ends_with('#') {
                out.push('#');
            }
        } else {
            out.push(c);
        }
    }
    out.chars().take(110).collect::<String>().replace('|', "/")
}

fn open_row(plant: (u64, u64), disk: Disk, seed: u64) -> String {
    trial::starts();
    let head = format!("R|{}:{}|{disk:?}|{seed}", plant.0, plant.1);
    let ran = catch_unwind(AssertUnwindSafe(|| quorum::run_on(seed, Variant::Correct, Half::Open, disk)));
    let report = match ran {
        Ok(report) => report,
        Err(why) => {
            let text = why.downcast_ref::<String>().cloned().or_else(|| why.downcast_ref::<&str>().map(|s| (*s).to_owned()));
            return format!("{head}|PANIC|{:.200}", text.unwrap_or_default().replace('\n', " "));
        }
    };
    let (Some(cast), Some((cut, heal)), Some(hold)) = (report.cast, report.cut, report.hold()) else {
        return format!("{head}|NOSETUP");
    };
    let (leader, refused, at_cut) = (cast.leader, cast.refused, hold.commit_at_cut);
    let mut installed = 0;
    let mut installs: Vec<(u64, Instant)> = Vec::new();
    let (mut commit, mut entry) = (None, None);
    for r in &report.records {
        match &r.event {
            TraceEvent::RaftSnapshot { server, last_index, taken: false, .. } if *server == refused => installed = *last_index,
            TraceEvent::RaftReseeded { server, .. } if *server == refused && cut < r.at && r.at <= heal && commit.is_none() => installs.push((installed, r.at)),
            TraceEvent::RaftAppend { server, index, .. } if *server == leader && *index > at_cut && entry.is_none() => entry = Some(r.at),
            TraceEvent::RaftCommit { server, term, index, .. }
                if *server == leader && *term == hold.term && *index > at_cut && cut < r.decided && r.decided <= heal
                    && installs.first().is_some_and(|i| r.decided > i.1) && commit.is_none() => commit = Some(r.decided),
            _ => {}
        }
    }
    // After the last install: its answer at the leader, the entry that is to be committed sent,
    // delivered, and its acknowledgement at the leader.
    let mut steps: [Option<Instant>; 4] = [None; 4];
    if let Some(&(_, last)) = installs.last() {
        let end = commit.unwrap_or(heal);
        let mut sent: BTreeMap<MessageId, usize> = BTreeMap::new();
        for r in report.records.iter().filter(|r| r.at >= last && r.at <= end) {
            match &r.event {
                TraceEvent::MessageSent { id, from, to, payload } => {
                    let (from, to) = (server_of(*from), server_of(*to));
                    let up = from == Some(refused) && to == Some(leader);
                    let down = from == Some(leader) && to == Some(refused);
                    if !(up || down) { continue; }
                    let Ok(frame) = Frame::decode(payload.clone()) else { continue };
                    let step = match frame.message {
                        Message::InstallSnapshotResponse { status: SnapshotStatus::Installed, .. } if up => 0,
                        Message::AppendEntries { ref entries, .. } if down && entries.last().is_some_and(|e| e.index > at_cut) => {
                            steps[1].get_or_insert(r.at);
                            2
                        }
                        Message::AppendEntriesResponse { success: true, match_index, .. } if up && match_index > at_cut => 3,
                        _ => continue,
                    };
                    sent.insert(*id, step);
                }
                TraceEvent::MessageDelivered { id, .. } => {
                    if let Some(&step) = sent.get(id) { steps[step].get_or_insert(r.at); }
                }
                _ => {}
            }
        }
    }
    let last = installs.last().map(|i| i.1);
    let indexes: Vec<u64> = installs.iter().map(|i| i.0).collect();
    let differs = if indexes == hold.installs.iter().map(|i| i.last_index).collect::<Vec<_>>() && entry == hold.to_commit && commit == hold.commit_after_install { "" } else { "|DIFFERS" };
    let steps: Vec<String> = steps.iter().map(|s| show(s.zip(last).map(|(s, l)| ms(s, l)))).collect();
    let times: Vec<String> = installs.iter().map(|(i, at)| format!("{i}@{:.1}", ms(*at, cut))).collect();
    format!(
        "{head}|{}|{}|{}|{}|{}|{at_cut}|{}|lost {}|{}{differs}",
        installs.len(),
        show(commit.map(|c| ms(c, cut))),
        show(commit.zip(last).map(|(c, l)| ms(c, l))),
        show(entry.map(|e| ms(e, cut))),
        steps.join(","),
        times.join(","),
        show(hold.quorum_lost.as_ref().map(|q| ms(q.0, cut))),
        report.check().err().map_or("pass".to_owned(), |why| kind(&why)) + &match trial::storm() {
            (_, 0) => String::new(),
            (n, at) => format!("|off at {:.1} of {n} chunks", (at as f64 - cut.as_nanos() as f64) / 1e6),
        },
    )
}

fn open(plant: (u64, u64), disk: Disk, from: u64, count: u64) {
    trial::set(plant.0, plant.1);
    for line in sweep(count, |step| open_row(plant, disk, from + step)) {
        println!("{line}");
    }
    println!("DONE|open|{plant:?}|{disk:?}|{from}|{count}");
}

/// Whether the rule before D-222 (D-103's) fails a range, and how each write of it that was
/// asked after the heal ended: D delivered, U no server there, I lost, W its client still waits.
fn before(report: &membership::Report, cluster: Cluster, range: u64) -> Option<String> {
    if report.time_to_write_after_heal_of(range).is_some() { return None; }
    let key_range = cluster.key_range();
    let end = report.records.last().expect("records").at;
    let mut asked: BTreeMap<(u64, u64), (bool, Instant, char)> = BTreeMap::new();
    let mut returned = 0;
    let (mut sending, mut sent) = (None, BTreeMap::new());
    for r in &report.records {
        match &r.event {
            TraceEvent::ClientInvoke { client, seq, op } if r.at >= report.last_heal && key_range(op.key()) == range => {
                asked.insert((*client, *seq), (op.is_write(), r.at, 'N'));
            }
            TraceEvent::ClientSend { client, invoked, .. } => sending = asked.contains_key(&(*client, *invoked)).then_some((*client, *invoked)),
            TraceEvent::MessageSent { id, .. } => if let Some(key) = sending.take() { sent.insert(*id, key); },
            TraceEvent::MessageDelivered { id, .. } => if let Some(key) = sent.get(id) { asked.get_mut(key).expect("asked").2 = 'D'; },
            TraceEvent::MessageDropped { id, reason, .. } => if let Some(key) = sent.get(id) {
                let fate = &mut asked.get_mut(key).expect("asked").2;
                if *fate != 'D' { *fate = match reason { DropReason::Unreachable => 'U', DropReason::Injected => 'I', _ => 'X' }; }
            },
            TraceEvent::ClientReturn { client, seq, .. } if asked.contains_key(&(*client, *seq)) => returned += 1,
            _ => {}
        }
    }
    let writes: String = asked.values().filter(|a| a.0).map(|a| if a.1 + WRITE_TIMEOUT < end { a.2.to_string() } else { format!("{}w", a.2) }).collect();
    let reads: String = asked.values().filter(|a| !a.0).map(|a| if a.1 + OP_TIMEOUT < end { a.2.to_string() } else { format!("{}w", a.2) }).collect();
    let fails = !writes.is_empty() || (!asked.is_empty() && returned == 0);
    fails.then(|| format!("range {range} writes [{writes}] reads [{reads}] returned {returned}"))
}

/// Three verdicts of each run: the rule before D-222, D-222 as it was first written (d8bef22a,
/// where a request that finds no server is one that the network lost), and the head's.
fn members(cluster: Cluster, plant: (u64, u64), from: u64, count: u64) {
    trial::set(plant.0, plant.1);
    let start = Instant::from_nanos(0);
    let rows = sweep(count, |step| {
        let seed = from + step;
        trial::starts();
        let mut report = membership::run_on(cluster, seed, Variants::correct());
        let now = report.check().err().map(|why| kind(&why));
        let (heal, uniform) = (report.last_heal, report.uniform());
        let (mut after, mut last_before) = (0u64, 0f64);
        for r in &mut report.records {
            if let TraceEvent::MessageDropped { to, reason, .. } = &mut r.event
                && *reason == DropReason::Unreachable && server_of(*to).is_some() {
                if r.at >= heal { after += 1; *reason = DropReason::Injected; } else { last_before = last_before.max(ms(r.at, start)); }
            }
        }
        let first = report.check().err().map(|why| kind(&why));
        let of_a_range = |why: &str| (why.starts_with("liveness: no client write of range") || why.starts_with("liveness: range")) && !why.contains("took");
        let old = first.as_ref().is_some_and(|why| !of_a_range(why))
            || uniform && report.ranges().into_iter().any(|r| before(&report, cluster, r).is_some());
        (seed, uniform, now, first, old, (after, last_before, ms(heal, start)))
    });
    let name = format!("{cluster:?}|{}:{}|from {from}", plant.0, plant.1);
    for even in [true, false] {
        let of: Vec<_> = rows.iter().filter(|r| r.1 == even).collect();
        let count = |f: &dyn Fn(&(u64, bool, Option<String>, Option<String>, bool, (u64, f64, f64))) -> bool| of.iter().filter(|r| f(r)).count();
        println!("T|{name}|uniform {even}|{} runs|old {}|first {}|now {}|old and not now {}|now and not first {}", of.len(),
            count(&|r| r.4), count(&|r| r.3.is_some()), count(&|r| r.2.is_some()), count(&|r| r.4 && r.2.is_none()), count(&|r| r.2.is_some() && r.3.is_none()));
        let mut by: BTreeMap<&str, u64> = BTreeMap::new();
        for r in &of { if let Some(why) = &r.2 { *by.entry(why).or_default() += 1; } }
        for (why, n) in by { println!("T|{name}|uniform {even}|BY|{n} x {why}"); }
        for r in &of { if r.4 && r.2.is_none() { println!("T|{name}|LOST|{}|{:?}", r.0, r.3); } }
        let gone = count(&|r| r.5.0 > 0);
        let latest = of.iter().max_by(|a, b| a.5.1.total_cmp(&b.5.1));
        println!("T|{name}|uniform {even}|NO SERVER|{gone} runs after the last heal|before it, the latest {:?}", latest.map(|r| (r.0, r.5.1, r.5.2)));
        if plant.0 == 0 { for r in &of { if r.2.is_some() || r.5.0 > 0 { println!("T|{name}|FAILS|{}|{:?}|{}", r.0, r.2, r.5.0); } } }
    }
}

#[test]
fn s_correct_instant() { open((0, 0), Disk::Instant, 0, 10_000); }
#[test]
fn s_correct_sweeps_disk() { open((0, 0), Disk::Sweep, 0, 10_000); }
#[test]
fn s_node_0() { members(Cluster::Node, (0, 0), 0, 5_000); }
#[test]
fn s_node_1() { members(Cluster::Node, (0, 0), 5_000, 5_000); }
#[test]
fn s_one_group() { for from in [0, 5_000] { members(Cluster::OneGroup, (0, 0), from, 5_000); } }
#[test]
fn s_late() { for plant in [(12, 20), (12, 40), (12, 60), (12, 100), (12, 150), (11, 1), (11, 99)] { open(plant, Disk::Instant, 0, 1_000); } }
#[test]
fn s_slow() { for plant in [(14, 5), (14, 10), (14, 20)] { open(plant, Disk::Instant, 0, 1_000); } }
#[test]
fn s_again() { for from in (0..1_000).step_by(100) { for plant in [(13, 1), (13, 2), (13, 99)] { open(plant, Disk::Instant, from, 100); } } }
#[test]
fn s_members_a() { for plant in [(1, 300), (3, 3_000), (0, 0)] { members(Cluster::Node, plant, 0, 2_000); } }
#[test]
fn s_members_gone() { for plant in [(4, 0), (4, 150), (4, 500)] { members(Cluster::Node, plant, 0, 2_000); } }
#[test]
fn s_members_one_gone() { for plant in [(5, 3_000), (5, 5_000)] { members(Cluster::Node, plant, 0, 2_000); } }
#[test]
fn s_deaf_0() { for from in (0..700).step_by(100) { members(Cluster::Node, (2, 3_000), from, 100); } }
#[test]
fn s_deaf_1() { for from in (700..1_400).step_by(100) { members(Cluster::Node, (2, 3_000), from, 100); } }
#[test]
fn s_deaf_2() { for from in (1_400..2_000).step_by(100) { members(Cluster::Node, (2, 3_000), from, 100); } }
#[test]
fn s_storms() { for seed in [102, 248, 269, 327, 376, 410, 417, 511, 571, 581, 601, 671, 772, 784, 806, 860, 893, 958] { for plant in [(13, 1), (13, 2), (13, 99)] { open(plant, Disk::Instant, seed, 1); } } }
