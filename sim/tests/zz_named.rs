//! Temporary, never committed: the runs on the sweep's disk in which the leader as built names a
//! follower that it did not count, with the rule and before it, and what led to it.
use ananke_env::TraceEvent;
use ananke_raft::core::{Variant, Variants};
use ananke_sim::quorum::{self, Disk, Half};
use ananke_sim::sweep;

#[test]
fn named() {
    for (name, variants) in [
        ("now", Variants::of(&[Variant::RefusedCountsForQuorum])),
        (
            "was",
            Variants::of(&[Variant::RefusedCountsForQuorum, Variant::AnswersEveryCopy]),
        ),
    ] {
        let lines = sweep(10_000, |seed| {
            let report = quorum::run_on(seed, variants, Half::Open, Disk::Sweep);
            let Some((at, uncounted)) = report.hold().and_then(|hold| hold.quorum_lost) else {
                return String::new();
            };
            if uncounted.is_empty() {
                return String::new();
            }
            let mut out = format!(
                "NAMED {name} seed {seed} lost {at:?} uncounted {uncounted:?} cast {:?} cut {:?}",
                report.cast, report.cut
            );
            let kept = [
                "RaftFenced",
                "RaftReseeded",
                "RaftReseedSettled",
                "RaftRefused",
                "RaftQuorumLost",
                "RaftLeader",
                "RaftTerm",
                "RaftCommit ",
                "RaftSnapshot ",
                "RaftSnapshotGaveUp",
                "RaftSnapshotStartOver",
                "PartitionStarted",
                "NodeRestarted",
            ];
            for record in &report.records {
                let text = format!("{:?}", record.event);
                let near = record.at <= at || matches!(record.event, TraceEvent::RaftQuorumLost { .. });
                if near && kept.iter().any(|k| text.starts_with(k)) {
                    out.push_str(&format!("\nNAMED {name} {seed} {:?} {text:.170}", record.at));
                }
            }
            out
        });
        let found = lines.iter().filter(|l| !l.is_empty()).count();
        println!("\nNAMED {name}: {found} of {} seeds", lines.len());
        for line in lines.iter().filter(|l| !l.is_empty()) {
            println!("{line}");
        }
    }
}
