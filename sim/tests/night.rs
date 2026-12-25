//! Never committed: the two failures of the run at 10,000 seeds on 7d20cba4.
use std::collections::BTreeMap;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::message::{Frame, Message};
use ananke_sim::quorum::{self, Half};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep};

fn ms(at: Instant) -> f64 {
    at.as_nanos() as f64 / 1e6
}

/// One run of the open half with a hold of four seconds: when the server was re-seeded and when
/// the leader committed, from the cut on, and what it took until then.
struct Row {
    seed: u64,
    window: f64,
    cut_at: u64,
    reseeded: Option<f64>,
    commit: Option<f64>,
    lost: Option<f64>,
    streams: usize,
    installs: usize,
    compacted: usize,
    taken: usize,
}

fn open(seed: u64) -> Row {
    quorum::LONGER.with(|it| it.set(2_500));
    let report = quorum::run(seed, Variant::Correct, Half::Open);
    quorum::LONGER.with(|it| it.set(0));
    let hold = report.hold().expect("a hold");
    let cast = report.cast.expect("a cast");
    let (cut, _) = report.cut.expect("a cut");
    let since = |at: Instant| at.duration_since(cut).as_secs_f64() * 1e3;
    let until = hold.commit_after_install.unwrap_or(report.cut.unwrap().1);
    let mut row = Row {
        seed,
        window: report.global(cast.leader, ananke_sim::raft::ELECTION_MIN).as_secs_f64() * 1e3,
        cut_at: hold.commit_at_cut,
        reseeded: hold.reseeded.map(since),
        commit: hold.commit_after_install.map(since),
        lost: hold.quorum_lost.as_ref().map(|(at, _)| since(*at)),
        streams: 0,
        installs: 0,
        compacted: 0,
        taken: 0,
    };
    for record in report.records.iter().filter(|r| r.at > cut && r.at <= until) {
        match &record.event {
            TraceEvent::RaftSnapshotStreams { to, .. } if *to == cast.refused => row.streams += 1,
            TraceEvent::RaftSnapshot { server, taken: false, .. } if *server == cast.refused => row.installs += 1,
            TraceEvent::RaftSnapshot { server, taken: true, .. } if *server == cast.leader => row.taken += 1,
            TraceEvent::RaftCompacted { server, .. } if *server == cast.leader => row.compacted += 1,
            _ => {}
        }
    }
    row
}

fn spread(from: u64, count: u64) {
    let rows = sweep(count, |step| open(from + step));
    let mut commits: Vec<f64> = rows.iter().filter_map(|r| r.commit).collect();
    commits.sort_by(f64::total_cmp);
    let at = |share: f64| commits[((commits.len() - 1) as f64 * share) as usize];
    println!(
        "OPEN|{from}..{}|commits {}|median {:.0}|99% {:.0}|99.9% {:.0}|last {:.0}|never {}|lost {}",
        from + count,
        commits.len(),
        at(0.5),
        at(0.99),
        at(0.999),
        at(1.0),
        rows.iter().filter(|r| r.commit.is_none()).count(),
        rows.iter().filter(|r| r.lost.is_some()).count(),
    );
    let mut by: BTreeMap<(usize, usize, usize), Vec<f64>> = BTreeMap::new();
    for r in &rows {
        by.entry((r.installs, r.streams, r.taken)).or_default().push(r.commit.unwrap_or(f64::NAN));
    }
    for ((installs, streams, taken), mut all) in by {
        all.sort_by(f64::total_cmp);
        println!("BY|{from}|installs {installs}|streams {streams}|taken {taken}|{} runs|median {:.0}|last {:.0}", all.len(), all[all.len() / 2], all[all.len() - 1]);
    }
    for r in rows.iter().filter(|r| r.commit.is_none_or(|at| at > 1_350.0) || r.lost.is_some()) {
        println!(
            "LATE|seed {}|window {:.1}|commit at the cut {}|re-seeded {:?}|commit {:?}|lost {:?}|streams {}|installs {}|taken {}|compacted {}",
            r.seed, r.window, r.cut_at, r.reseeded, r.commit, r.lost, r.streams, r.installs, r.taken, r.compacted
        );
    }
}

#[test]
fn n_open_0() {
    spread(0, 2_500);
}

#[test]
fn n_open_1() {
    spread(2_500, 2_500);
}

#[test]
fn n_open_2() {
    spread(5_000, 2_500);
}

#[test]
fn n_open_3() {
    spread(7_500, 2_500);
}

fn name(message: &Message) -> String {
    let text = format!("{message:?}");
    let short: String = text.chars().take_while(|c| c.is_alphanumeric()).collect();
    match message {
        Message::AppendEntriesResponse { .. } => {
            let find = |key: &str| {
                text.find(key).map(|i| text[i..].chars().take_while(|c| *c != ',' && *c != '}').collect::<String>()).unwrap_or_default()
            };
            format!("{short}[{} {}]", find("success"), find("refused"))
        }
        Message::InstallSnapshotResponse { .. } => {
            let status = text.find("status").map(|i| text[i..].chars().take_while(|c| *c != ',' && *c != '}').collect::<String>()).unwrap_or_default();
            format!("{short}[{status}]")
        }
        _ => short,
    }
}

/// What went on between the leader and the refused server, by event and by twenty milliseconds.
#[test]
fn n_story_2306() {
    for seed in [2_306] {
        quorum::LONGER.with(|it| it.set(2_500));
        let report = quorum::run(seed, Variant::Correct, Half::Open);
        quorum::LONGER.with(|it| it.set(0));
        let hold = report.hold().expect("a hold");
        let cast = report.cast.expect("a cast");
        let (cut, heal) = report.cut.expect("a cut");
        println!("STORY|{seed}|cast {cast:?}|cut {:.1}|heal {:.1}|commit at the cut {}|re-seeded {:?}|commit {:?}|lost {:?}", ms(cut), ms(heal), hold.commit_at_cut, hold.reseeded.map(ms), hold.commit_after_install.map(ms), hold.quorum_lost.as_ref().map(|(at, _)| ms(*at)));
        let start = cut.as_nanos() - 150_000_000;
        let stop = hold.commit_after_install.unwrap_or(heal).as_nanos() + 30_000_000;
        let mut payloads = BTreeMap::new();
        let mut buckets: BTreeMap<u64, BTreeMap<String, usize>> = BTreeMap::new();
        for record in &report.records {
            let now = record.at.as_nanos();
            match &record.event {
                TraceEvent::MessageSent { id, payload, .. } => {
                    payloads.insert(*id, payload.clone());
                }
                TraceEvent::MessageDelivered { id, .. } if now >= start && now <= stop => {
                    if let Some(frame) = payloads.get(id).and_then(|p| Frame::decode(p.clone()).ok()) {
                        let key = format!("s{} {}", frame.from.0, name(&frame.message));
                        *buckets.entry((now - start) / 20_000_000).or_default().entry(key).or_default() += 1;
                    }
                }
                TraceEvent::RaftCommit { .. } | TraceEvent::RaftAppend { .. } | TraceEvent::RaftApply { .. } | TraceEvent::MessageDropped { .. } => {}
                other if now >= start && now <= stop => {
                    let text = format!("{other:?}");
                    if text.starts_with("Raft") {
                        println!("EVENT|{seed}|{:.1}|{:.170}", ms(record.at), text);
                    }
                }
                _ => {}
            }
        }
        for (bucket, all) in buckets {
            println!("FRAMES|{seed}|{:.0}|{all:?}", start as f64 / 1e6 + bucket as f64 * 20.0);
        }
    }
}

/// Range 2 of the membership scenario on the node, seed 4088, from just before the last heal on.
#[test]
fn n_story_4088() {
    let report = membership::run_on(Cluster::Node, 4_088, Variants::correct());
    let heal = report.last_heal;
    println!("M4088|{:?}|heal {:.1}|end {:.1}|policy {:?}", report.check().err(), ms(heal), report.records.last().map_or(0.0, |r| ms(r.at)), report.policy);
    println!("M4088|partitions {:?}", report.partitions);
    let key_range = Cluster::Node.key_range();
    let mut open: BTreeMap<(u64, u64), (f64, String)> = BTreeMap::new();
    for record in &report.records {
        let since = ms(record.at) - ms(heal);
        match &record.event {
            TraceEvent::ClientInvoke { client, seq, op } if key_range(op.key()) == 2 && since > -300.0 => {
                open.insert((*client, *seq), (since, format!("{op:?}")));
            }
            TraceEvent::ClientReturn { client, seq, result } => {
                if let Some((called, op)) = open.remove(&(*client, *seq)) {
                    println!("CLIENT|{client} {seq}|{called:.1}..{since:.1}|{op:.80}|{:.60}", format!("{result:?}"));
                }
            }
            _ => {}
        }
    }
    for ((client, seq), (called, op)) in &open {
        println!("CLIENT|{client} {seq}|{called:.1}..never|{op:.80}");
    }
    for record in &report.records {
        let since = ms(record.at) - ms(heal);
        if since < -300.0 {
            continue;
        }
        if matches!(record.event, TraceEvent::RaftAppend { .. } | TraceEvent::RaftApply { .. } | TraceEvent::MessageSent { .. } | TraceEvent::MessageDelivered { .. } | TraceEvent::MessageDropped { .. }) {
            continue;
        }
        let text = format!("{:?}", record.event);
        if text.contains("range: 2,") || text.contains("range: 2 }") || text.starts_with("Partition") || text.starts_with("Heal") {
            println!("EVENT|{since:.1}|{text:.190}");
        }
    }
}
