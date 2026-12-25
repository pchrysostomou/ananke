//! Never committed: what the reviewer measures on the head alone.
use std::collections::BTreeMap;

use ananke_env::{DropReason, Instant, MessageId, TraceEvent};
use ananke_raft::client::Reply;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::RangedResponse;
use ananke_sim::quorum::{self, Disk, Half};
use ananke_sim::raft::{Cluster, OP_TIMEOUT, WRITE_TIMEOUT, server_of};
use ananke_sim::{membership, sweep};

fn ms(at: Instant) -> f64 {
    at.as_nanos() as f64 / 1e6
}

/// The open half held to one second and half a second for each snapshot, each snapshot later
/// than the one before it, and the third at the commit index at the cut.
fn bounds(from: u64, count: u64) {
    let rows = sweep(count, |step| {
        let seed = from + step;
        let report = quorum::run(seed, Variant::Correct, Half::Open);
        let verdict = report.check().err();
        let Some(hold) = report.hold() else { return (seed, verdict, None, None, None, vec![]) };
        let (cut, _) = report.cut.expect("a cut");
        let took = hold.commit_after_install.map(|at| at.duration_since(cut).as_secs_f64() * 1e3);
        let n = hold.installs.len();
        let late = took.is_none_or(|t| t > 1000.0 + 500.0 * n as f64);
        let again = hold.installs.windows(2).any(|w| w[1] <= w[0]);
        let past = hold.installs.last().is_some_and(|&last| last > hold.commit_at_cut)
            || hold.installs.get(2).is_some_and(|&third| third != hold.commit_at_cut);
        (seed, verdict, took, Some(n), Some((late, again, past)), hold.installs)
    });
    let count_of = |f: &dyn Fn(&(bool, bool, bool)) -> bool| rows.iter().filter(|r| r.4.as_ref().is_some_and(f)).count();
    println!(
        "N|bounds|plant {:?}|from {from}|{} runs|the check fails {}|over 1 s and half a second each {}|a snapshot not later than the one before {}|past or not at the commit {}|old hold of 1.5 s {}",
        ananke_raft::trial::plant(), rows.len(),
        rows.iter().filter(|r| r.1.is_some()).count(),
        count_of(&|v| v.0), count_of(&|v| v.1), count_of(&|v| v.2),
        rows.iter().filter(|r| r.2.is_none_or(|t| t > 1500.0)).count(),
    );
    let mut by: BTreeMap<usize, Vec<f64>> = BTreeMap::new();
    for r in &rows {
        if let (Some(t), Some(n)) = (r.2, r.3) { by.entry(n).or_default().push(t); }
    }
    for (n, mut all) in by {
        all.sort_by(f64::total_cmp);
        let last: Vec<String> = all.iter().rev().take(4).map(|t| format!("{t:.0}")).collect();
        println!("N|bounds|{n} snapshots|{} runs|median {:.0}|the slowest {}", all.len(), all[all.len() / 2], last.join(" "));
    }
    for r in rows.iter().filter(|r| r.5.len() > 2).take(8) {
        println!("N|bounds|seed {}|{:?}|{:?}", r.0, r.5, r.2);
    }
}

#[test]
fn n_bounds_0() { bounds(0, 2_500); }
#[test]
fn n_bounds_1() { bounds(2_500, 2_500); }
#[test]
fn n_bounds_2() { bounds(5_000, 2_500); }
#[test]
fn n_bounds_3() { bounds(7_500, 2_500); }
#[test]
fn n_planted_bounds() { bounds(0, 1_000); }

/// The hold of the seeds that failed, event by event.
#[test]
fn n_trace() {
    for seed in [7_693, 2_462, 2_306, 5_538] {
        let report = quorum::run(seed, Variant::Correct, Half::Open);
        let (cast, hold) = (report.cast.expect("a cast"), report.hold().expect("a hold"));
        let (cut, _) = report.cut.expect("a cut");
        let end = hold.commit_after_install.map_or(f64::MAX, |at| ms(at) - ms(cut));
        println!("N|{seed}|{cast:?}|commit at the cut {}|installs {:?}|first commit {end:.0}", hold.commit_at_cut, hold.installs);
        let mut last_append = 0;
        for r in &report.records {
            let since = ms(r.at) - ms(cut);
            if let TraceEvent::RaftAppend { server, index, .. } = &r.event && *server == cast.leader { last_append = *index; }
            if !(-60.0..=end + 1.0).contains(&since) { continue; }
            let text = format!("{:?}", r.event);
            let wanted = match &r.event {
                TraceEvent::RaftSnapshot { .. } | TraceEvent::RaftSnapshotStreams { .. } | TraceEvent::RaftCompacted { .. }
                | TraceEvent::RaftReseeded { .. } | TraceEvent::RaftQuorumLost { .. } | TraceEvent::RaftLeader { .. }
                | TraceEvent::RaftFenced { .. } | TraceEvent::RaftProgressReset { .. } => true,
                TraceEvent::RaftCommit { server, .. } => *server == cast.leader && since > 0.0,
                _ => false,
            };
            if wanted { println!("N|{seed}|{since:.0}|last {last_append}|{text:.110}"); }
        }
    }
}

/// The open half on the sweep's disk, by what it fails and how many snapshots.
#[test]
fn n_sweep_disk() {
    for variant in [Variant::RefusedCountsForQuorum, Variant::Correct] {
        let rows = sweep(1_000, |seed| {
            let report = quorum::run_on(seed, variant, Half::Open, Disk::Sweep);
            let installs = report.hold().map(|h| h.installs.len());
            (seed, report.check().err(), installs)
        });
        let mut by: BTreeMap<(String, Option<usize>), Vec<u64>> = BTreeMap::new();
        for (seed, verdict, installs) in rows {
            let what = verdict.map_or("passes".to_owned(), |v| v.split(": ").nth(1).unwrap_or("?").to_owned());
            by.entry((what, installs)).or_default().push(seed);
        }
        for ((what, installs), seeds) in by {
            println!("N|disk|{variant:?}|{what}|snapshots {installs:?}|{} runs|{:?}", seeds.len(), &seeds[..seeds.len().min(6)]);
        }
    }
}

#[derive(Default)]
struct Asked {
    range: u64,
    at: Option<Instant>,
    requests: Vec<Option<bool>>,
    outcomes: Vec<(Option<bool>, Instant)>,
    others: Vec<Option<bool>>,
    returned: bool,
}

/// What became of each write that was asked after the heal.
fn causes(from: u64, count: u64) {
    let rows = sweep(count, |step| {
        let seed = from + step;
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        let key_range = Cluster::Node.key_range();
        let end = report.records.last().map_or(report.last_heal, |r| r.at);
        let mut writes: BTreeMap<(u64, u64), Asked> = BTreeMap::new();
        let mut seqs: BTreeMap<(u64, u64), u64> = BTreeMap::new();
        let mut requests: BTreeMap<MessageId, ((u64, u64), usize)> = BTreeMap::new();
        let mut answers: BTreeMap<MessageId, ((u64, u64), bool, usize)> = BTreeMap::new();
        let mut armed = None;
        for r in report.records.iter().filter(|r| r.at >= report.last_heal) {
            match &r.event {
                TraceEvent::ClientInvoke { client, seq, op } if op.is_write() => {
                    writes.insert((*client, *seq), Asked { range: key_range(op.key()), at: Some(r.at), ..Asked::default() });
                }
                TraceEvent::ClientSend { client, seq, invoked, .. } => {
                    seqs.insert((*client, *seq), *invoked);
                    armed = writes.contains_key(&(*client, *invoked)).then_some((*client, *invoked));
                }
                TraceEvent::MessageSent { id, from, payload, .. } => {
                    if server_of(*from).is_none() {
                        if let Some(key) = armed.take() && let Some(w) = writes.get_mut(&key) {
                            requests.insert(*id, (key, w.requests.len()));
                            w.requests.push(None);
                        }
                    } else if let Ok(answer) = RangedResponse::decode(payload.clone()) {
                        let (client, seq) = (answer.response.client, answer.response.seq);
                        if let Some(invoked) = seqs.get(&(client, seq)) && let Some(w) = writes.get_mut(&(client, *invoked)) {
                            let outcome = matches!(answer.response.reply, Reply::Outcome(_));
                            if outcome {
                                answers.insert(*id, ((client, *invoked), true, w.outcomes.len()));
                                w.outcomes.push((None, r.at));
                            } else {
                                answers.insert(*id, ((client, *invoked), false, w.others.len()));
                                w.others.push(None);
                            }
                        }
                    }
                }
                TraceEvent::MessageDelivered { id, .. } | TraceEvent::MessageDropped { id, .. } => {
                    let fate = Some(matches!(r.event, TraceEvent::MessageDelivered { .. }));
                    if let Some((key, n)) = requests.get(id) {
                        let slot = &mut writes.get_mut(key).expect("asked").requests[*n];
                        if *slot != Some(true) { *slot = fate; }
                    }
                    if let Some((key, outcome, n)) = answers.get(id) {
                        let w = writes.get_mut(key).expect("asked");
                        let slot = if *outcome { &mut w.outcomes[*n].0 } else { &mut w.others[*n] };
                        if *slot != Some(true) { *slot = fate; }
                    }
                }
                TraceEvent::ClientReturn { client, seq, .. } => {
                    if let Some(w) = writes.get_mut(&(*client, *seq)) { w.returned = true; }
                }
                _ => {}
            }
        }
        let mut by_cause: BTreeMap<&'static str, u64> = BTreeMap::new();
        let mut per_range: BTreeMap<u64, (u64, u64)> = report.ranges().into_iter().map(|r| (r, (0, 0))).collect();
        for w in writes.values().filter(|w| w.returned || w.at.expect("asked") + WRITE_TIMEOUT < end) {
            let cause = if w.returned { "0 returned" }
                else if w.requests.iter().all(|f| *f != Some(true)) { "1 no server heard it" }
                else if w.outcomes.iter().any(|(f, _)| *f == Some(false)) && w.outcomes.iter().all(|(f, _)| *f != Some(true)) { "2 done, and the network lost the answer" }
                else if !w.outcomes.is_empty() { "3 done, and answered too late" }
                else if w.requests.last() == Some(&Some(false)) { "4 sent on, and the network lost that request" }
                else if w.others.last() == Some(&Some(false)) { "5 the answer with the leader's name lost" }
                else { "6 no outcome sent" };
            *by_cause.entry(cause).or_default() += 1;
            let row = per_range.entry(w.range).or_default();
            row.0 += 1;
            row.1 += u64::from(w.returned);
        }
        (seed, report.uniform(), by_cause, per_range, report.check().err())
    });
    for uniform in [true, false] {
        let mut total: BTreeMap<&str, u64> = BTreeMap::new();
        let mut asked: BTreeMap<u64, u64> = BTreeMap::new();
        let mut done: BTreeMap<u64, u64> = BTreeMap::new();
        let mut none = Vec::new();
        let mut runs = 0;
        for (seed, u, by_cause, per_range, _) in rows.iter().filter(|r| r.1 == uniform) {
            runs += u64::from(*u == uniform);
            for (cause, n) in by_cause { *total.entry(*cause).or_default() += n; }
            for (range, (a, d)) in per_range {
                *asked.entry((*a).min(9)).or_default() += 1;
                *done.entry((*d).min(9)).or_default() += 1;
                if *d == 0 { none.push((*seed, *range, *a)); }
            }
        }
        println!("N|causes|{from}|uniform {uniform}|{runs} runs|{total:?}");
        println!("N|causes|{from}|uniform {uniform}|ranges by writes asked (9 = more) {asked:?}|by writes done {done:?}");
        println!("N|causes|{from}|uniform {uniform}|ranges with no write done (seed, range, asked): {} {:?}", none.len(), &none[..none.len().min(12)]);
    }
    println!("N|causes|{from}|fail {}|{:?} {OP_TIMEOUT:?}", rows.iter().filter(|r| r.4.is_some()).count(), DropReason::Injected);
}

#[test]
fn n_causes_0() { causes(0, 2_500); }
#[test]
fn n_causes_1() { causes(2_500, 2_500); }
#[test]
fn n_causes_2() { causes(5_000, 2_500); }
#[test]
fn n_causes_3() { causes(7_500, 2_500); }

/// Who led range 2 of seed 4088, and what each of its servers answered after the heal.
#[test]
fn n_4088() {
    let report = membership::run_on(Cluster::Node, 4_088, Variants::correct());
    let heal = ms(report.last_heal);
    let mut said: BTreeMap<(u64, String), u64> = BTreeMap::new();
    for r in &report.records {
        let since = ms(r.at) - heal;
        let text = format!("{:?}", r.event);
        match &r.event {
            TraceEvent::RaftLeader { range: 2, .. } | TraceEvent::RaftQuorumLost { range: 2, .. } | TraceEvent::RaftConfig { range: 2, .. } if since > -1500.0 => {
                println!("N|4088|{since:.0}|{text:.150}");
            }
            TraceEvent::MessageSent { from, payload, .. } if since >= 0.0 => {
                if let (Some(server), Ok(answer)) = (server_of(*from), RangedResponse::decode(payload.clone())) && answer.range.get() == 2 {
                    let reply: String = format!("{:?}", answer.response.reply).chars().take(22).collect();
                    *said.entry((server, reply)).or_default() += 1;
                }
            }
            _ => {}
        }
    }
    println!("N|4088|answers of range 2 after the heal {said:?}");
}
