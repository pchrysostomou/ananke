//! Never committed (issue #372): who has the stream slots of the first follower, on the new node
//! and on the old one, and how long a re-seed of two replicas takes.
use std::sync::atomic::Ordering;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_shard::variant::NodeVariants;
use ananke_sim::reseed::{self, F372_OLD};
use ananke_sim::reseed_cut_short::{self, Crash};
use ananke_sim::sweep;

fn streams(kind: &str, seeds: u64) {
    let lines = sweep(seeds, |seed| {
        let r = reseed::run_unconfirmable_reads(seed, ananke_raft::core::Variants::default());
        let one = r.lost[0];
        let ms = |at: ananke_env::Instant| at.as_nanos() as f64 / 1e6;
        let refused = r.records.iter().position(|x| matches!(x.event, TraceEvent::RaftRefused { server, .. } if server == one)).unwrap_or(0);
        let t0 = ms(r.records[refused].at);
        let (mut installs, mut waits, mut matched, mut commit, mut lost, mut crash) = (Vec::new(), 0, None, None, None, None);
        for x in &r.records[refused..] {
            let at = ms(x.at) - t0;
            match &x.event {
                TraceEvent::RaftSnapshot { server, range, last_index, taken: false, .. } if *server == one => installs.push(format!("{range}:{at:.0}@{last_index}")),
                TraceEvent::RaftSnapshotStartOver { server, range, .. } if *server == one && *range == reseed::READS_RANGE => waits += 1,
                TraceEvent::RaftMatchStarted { range, follower, .. } if *range == reseed::READS_RANGE && *follower == one && matched.is_none() => matched = Some(at),
                TraceEvent::RaftCommit { server, range, .. } if *server == one && *range == reseed::READS_RANGE && commit.is_none() => commit = Some(at),
                TraceEvent::RaftQuorumLost { range, .. } if *range == reseed::READS_RANGE && lost.is_none() => lost = Some(at),
                TraceEvent::NodeCrashed { .. } if crash.is_none() => crash = Some(at),
                _ => {}
            }
        }
        let show = |t: Option<f64>| t.map_or("-".to_owned(), |t| format!("{t:.0}"));
        format!("STREAMS {kind} {seed} match {} commit {} crash {} lost {} waits {waits} installs {} built {:?}", show(matched), show(commit), show(crash), show(lost), installs.join(" "), r.unbuilt)
    });
    for line in lines {
        println!("{line}");
    }
}

#[test]
fn f372_streams() {
    streams("new", 40);
    F372_OLD.store(true, Ordering::SeqCst);
    streams("old", 40);
    F372_OLD.store(false, Ordering::SeqCst);
}

#[test]
fn f372_lengths() {
    let lines = sweep(100, |seed| {
        let (mut whole, mut other) = (Vec::new(), Vec::new());
        for after in 20..=64 {
            let crash = Crash { after: Duration::from_millis(after), cleared: true };
            let run = reseed_cut_short::run(seed, crash, NodeVariants::correct());
            if run.whole {
                whole.push(after);
            }
            if let Err(why) = run.check() {
                other.push(format!("{after}:{}", why.chars().rev().take(60).collect::<String>().chars().rev().collect::<String>()));
            }
        }
        format!("LENGTH {seed} whole from {:?} holes {} red {other:?}", whole.first(), whole.first().map_or(0, |f| 65 - f - whole.len() as u64))
    });
    for line in lines {
        println!("{line}");
    }
}
