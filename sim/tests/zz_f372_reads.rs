//! What range 2's replicas say while its leader is brought to the state in which it can
//! confirm no read (issue #372). Never committed.

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_raft::message::Message;
use ananke_sim::reseed::{self, READS_RANGE, UnconfirmableReads};
use ananke_sim::sweep;

fn ms(at: Instant) -> f64 {
    at.duration_since(Instant::default()).as_secs_f64() * 1000.0
}

/// The messages of the range that a record sends, as text, with what the reader needs of each.
fn said(record: &TraceRecord) -> Vec<String> {
    let TraceEvent::MessageSent { payload, from, to, .. } = &record.event else {
        return Vec::new();
    };
    if ananke_shard::is_ranged(payload) {
        return Vec::new();
    }
    let Ok(decoded) = ananke_shard::decode(payload) else {
        return Vec::new();
    };
    decoded
        .messages
        .into_iter()
        .filter(|tagged| tagged.range.get() == READS_RANGE)
        .map(|tagged| {
            let text = match tagged.frame.message {
                Message::AppendEntries { prev_index, entries, commit, settled, term, .. } => format!(
                    "append t{term} prev {prev_index} +{} commit {commit} settled {settled}",
                    entries.len()
                ),
                Message::AppendEntriesResponse {
                    success, prev_index, match_index, hint, echo, incarnation, refused, reseeded, term, ..
                } => format!(
                    "answer t{term} ok {success} prev {prev_index} match {match_index} hint {hint} echo {} inc {incarnation:x} refused {refused} reseeded {reseeded}",
                    if echo == 0 { "0" } else { "yes" }
                ),
                Message::InstallSnapshot { last_index, offset, total, done, .. } => {
                    format!("chunk of {last_index} at {offset} of {total} done {done}")
                }
                Message::InstallSnapshotResponse { last_index, offset, .. } => {
                    format!("chunk answer {last_index} at {offset}")
                }
                other => format!("{other:?}").chars().take(100).collect(),
            };
            format!("{from}->{to} {text}")
        })
        .collect()
}

fn of_the_range(event: &TraceEvent) -> bool {
    let text = format!("{event:?}");
    let named = text.contains(&format!("range: {READS_RANGE},")) || text.contains(&format!("range: {READS_RANGE} }}"));
    let whole_node = matches!(
        event,
        TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. } | TraceEvent::RaftRefused { .. }
    );
    let flood = matches!(
        event,
        TraceEvent::RaftApply { .. }
            | TraceEvent::RaftRead { .. }
            | TraceEvent::RaftReadRefused { .. }
            | TraceEvent::RaftReadsOutstanding { .. }
            | TraceEvent::RaftAppend { .. }
    );
    (named || whole_node) && !flood
}

fn first(report: &UnconfirmableReads, from: usize, seen: impl Fn(&TraceEvent) -> bool) -> Option<usize> {
    report.records[from.min(report.records.len())..]
        .iter()
        .position(|record| seen(&record.event))
        .map(|at| at + from)
}

fn summary(report: &UnconfirmableReads) -> String {
    let (one, two) = (report.lost[0], report.lost[1]);
    let show = |at: Option<usize>| at.map_or("-".to_owned(), |at| format!("{:.1}", ms(report.records[at].at)));
    let refused = first(report, 0, |e| matches!(e, TraceEvent::RaftRefused { server, .. } if *server == one));
    let from = refused.unwrap_or(usize::MAX);
    let fenced = first(report, from, |e| matches!(e, TraceEvent::RaftFenced { range, follower, .. } if *range == READS_RANGE && *follower == one));
    let created = first(report, from, |e| matches!(e, TraceEvent::RaftReseeded { server, range } if *range == READS_RANGE && *server == one));
    let matched = first(report, from, |e| matches!(e, TraceEvent::RaftMatchStarted { range, follower, .. } if *range == READS_RANGE && *follower == one));
    let settled = first(report, from, |e| matches!(e, TraceEvent::RaftReseedSettled { range, server, .. } if *range == READS_RANGE && *server == one));
    let crash = matched.and_then(|from| first(report, from, |e| matches!(e, TraceEvent::NodeCrashed { .. })));
    let restart = crash.and_then(|from| first(report, from, |e| matches!(e, TraceEvent::NodeRestarted { .. })));
    let second = first(report, from, |e| matches!(e, TraceEvent::RaftRefused { server, .. } if *server == two));
    let lost = first(report, from, |e| matches!(e, TraceEvent::RaftQuorumLost { range, .. } if *range == READS_RANGE));
    let how = lost.map_or(String::new(), |at| format!("{:?}", report.records[at].event));
    format!(
        "SUMMARY seed {} leader {} lost {:?} built {:?} | first: refused {} fenced {} made {} match {} settled {} | second: crash {} restart {} refused {} | quorum lost {} {how}",
        report.seed, report.leader, report.lost, report.unbuilt, show(refused), show(fenced), show(created), show(matched),
        show(settled), show(crash), show(restart), show(second), show(lost)
    )
}

fn timeline(report: &UnconfirmableReads) -> Vec<String> {
    let one = report.lost[0];
    let from = first(report, 0, |e| matches!(e, TraceEvent::RaftRefused { server, .. } if *server == one)).unwrap_or(0);
    let made = first(report, from, |e| matches!(e, TraceEvent::RaftReseeded { server, range } if *range == READS_RANGE && *server == one)).unwrap_or(from);
    let start = report.records[made].at;
    let end = start + Duration::from_millis(1500);
    let mut out = Vec::new();
    for record in &report.records[from..] {
        if record.at > end {
            break;
        }
        let node = record.node.map_or(-1, |node| i64::from(node.get()));
        // Before the install only the events; from 60 ms before it on the messages too.
        if record.at + Duration::from_millis(60) >= start {
            for text in said(record) {
                out.push(format!("LINE {} {:.2} node {node} {text}", report.seed, ms(record.at)));
            }
        }
        if of_the_range(&record.event) {
            let text: String = format!("{:?}", record.event).chars().take(260).collect();
            out.push(format!("LINE {} {:.2} node {node} EVENT {text}", report.seed, ms(record.at)));
        }
    }
    out
}

#[test]
fn f372_reads() {
    let seeds: u64 = std::env::var("ANANKE_SEEDS").unwrap().parse().unwrap();
    let lines = sweep(seeds, |seed| {
        let report = reseed::run_unconfirmable_reads(seed, Variants::default());
        let mut lines = vec![summary(&report)];
        if [0, 4, 1].contains(&seed) {
            lines.extend(timeline(&report));
        }
        lines
    });
    for line in lines.iter().flatten() {
        println!("{line}");
    }
}
