//! Temporary, never committed: the mark of a loss told from a marker that cannot be read, and why
//! no write completes on seed 2605 under the variant.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::store::LOST_STATE;
use ananke_sim::raft::{self, Report};
use ananke_sim::sweep;

const MARK: &str = "the RAFT-STORE marker says this store lost state";

fn of_a_loss(reason: &str) -> bool {
    reason
        .split_once("the RAFT-STORE marker says this store lost state, recorded at the refusal: ")
        .is_some_and(|(_, r)| r.starts_with(LOST_STATE))
}

fn shape(report: &Report, server: u64, strict: bool) -> Option<Instant> {
    let records = &report.records;
    let refused = |r: &TraceRecord, f: &dyn Fn(&str) -> bool| matches!(&r.event, TraceEvent::RaftRefused { server: s, reason } if *s == server && f(reason));
    let on = |r: &TraceRecord| r.node.map(|n| u64::from(n.get())) == Some(server);
    let lost = records
        .iter()
        .position(|r| refused(r, &|why| why.contains(LOST_STATE)))?;
    records[..lost]
        .iter()
        .any(|r| on(r) && matches!(r.event, TraceEvent::EngineQuiesced { .. }))
        .then_some(())?;
    let restarted = lost + records[lost..].iter().position(|r| matches!(r.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == server))?;
    let again = restarted
        + records[restarted..].iter().position(|r| {
            refused(r, &|why| {
                if strict {
                    of_a_loss(why)
                } else {
                    why.contains(MARK)
                }
            })
        })?;
    (!records[lost..again].iter().any(|r| {
        on(r)
            && matches!(
                r.event,
                TraceEvent::ManifestWritten { .. }
                    | TraceEvent::CurrentSwitched { .. }
                    | TraceEvent::WalSegmentDeleted { .. }
                    | TraceEvent::RaftRecovered { .. }
                    | TraceEvent::RaftReseeded { .. }
            )
    }))
    .then_some(records[again].at)
}

#[test]
fn a_marks() {
    println!();
    for (seed, server) in [(102u64, 1u64), (158, 3), (687, 3), (10, 2)] {
        let report = raft::run(seed, Variant::Correct);
        for r in &report.records {
            if let TraceEvent::RaftRefused { server: s, reason } = &r.event
                && *s == server
            {
                println!("M {seed} {:?} {reason}", r.at);
            }
        }
    }
    for (arm, set) in [
        ("now", Variants::default()),
        (
            "before",
            Variants::from(Variant::ConfirmedReadWaitsForSuccess),
        ),
    ] {
        let found = sweep(1000, |seed| {
            let report = raft::run(seed, set);
            let any = |strict| (1..=3).any(|s| shape(&report, s, strict).is_some());
            (seed, any(true), any(false))
        });
        let strict: Vec<u64> = found.iter().filter(|f| f.1).map(|f| f.0).collect();
        let loose = found.iter().filter(|f| f.2).count();
        println!(
            "M {arm}: the mark of a loss on {} of 1000, any words of the marker on {loose}: {:?}",
            strict.len(),
            &strict[..strict.len().min(12)]
        );
    }
}

#[test]
fn b_records() {
    println!();
    let report = raft::run(687, Variant::RefusalNotDurable);
    for r in report.records.iter().filter(|r| {
        r.at >= Instant::from_nanos(17_250_000_000) && r.node.map(|n| n.get()) == Some(3)
    }) {
        let text = format!("{:?}", r.event);
        if [
            "RaftRefused",
            "RaftRecovered",
            "RaftReseeded",
            "RaftAdopted",
            "NodeCrashed",
            "NodeRestarted",
            "SstDropped",
            "EngineQuiesced",
        ]
        .iter()
        .any(|w| text.starts_with(w))
        {
            println!(
                "B 687 {:?} {}",
                r.at,
                text.chars().take(170).collect::<String>()
            );
        }
    }
    let report = raft::run(2605, Variant::ResetTimerOnAnyRpc);
    println!(
        "B 2605 leader at the last heal {:?} uncounted {:?} impaired {:?} isolations {:?}",
        report.leader_at_last_heal(),
        report.uncounted_after_heal(),
        report.impaired_voters(),
        report.isolations.last()
    );
    let mut kinds: BTreeMap<(Option<u64>, String), usize> = BTreeMap::new();
    let mut shown = 0;
    for r in report
        .records
        .iter()
        .filter(|r| r.at >= Instant::from_nanos(44_900_000_000))
    {
        let text = format!("{:?}", r.event);
        let kind = text.split([' ', '{', '(']).next().unwrap_or("").to_owned();
        if r.at >= report.last_heal {
            *kinds
                .entry((r.node.map(|n| u64::from(n.get())), kind.clone()))
                .or_default() += 1;
        }
        if shown < 46
            && ([
                "RaftTerm",
                "RaftVote",
                "RaftLeader",
                "RaftQuorumLost",
                "RaftRefused",
                "RaftRecovered",
                "NodeCrashed",
                "NodeRestarted",
                "RaftReseeded",
                "RaftProgressReset",
                "RaftAdopted",
                "RaftStepped",
                "RaftPreVote",
                "RaftCampaign",
            ]
            .iter()
            .any(|w| kind.starts_with(w)))
        {
            println!(
                "B 2605 {:?} on {:?} {}",
                r.at,
                r.node.map(|n| n.get()),
                text.chars().take(150).collect::<String>()
            );
            shown += 1;
        }
    }
    let raft: Vec<String> = kinds
        .iter()
        .filter(|((_, k), _)| k.starts_with("Raft") || k.starts_with("Client"))
        .map(|((n, k), c)| format!("{n:?} {k} {c}"))
        .collect();
    println!("B 2605 after the heal: {}", raft.join(", "));
}
