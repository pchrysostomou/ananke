//! Probes of the pin audit, group A. Never merged.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::store::LOST_STATE;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::{self, RecordTime, TimerResets};
use ananke_sim::sweep;

type Removed = (u64, Variant, &'static str);
const REMOVED: [Removed; 28] = [
        (
            1885,
            Variant::Correct,
            "pre-vote: server 1 raised its term from 8 to 10 while isolated from Instant(15.203s) to Instant(17.112s)",
        ),
        (
            2023,
            Variant::Correct,
            "pre-vote: server 1 raised its term from 13 to 14 while isolated from Instant(19.22s) to Instant(20.822s)",
        ),
        (
            1252,
            Variant::IgnoreIncarnation,
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(20.16625s) to Instant(22.33725s)",
        ),
        (
            2509,
            Variant::IgnoreIncarnation,
            "pre-vote: server 1 raised its term from 12 to 13 while isolated from Instant(14.859s) to Instant(16.412s)",
        ),
        (
            3087,
            Variant::IgnoreIncarnation,
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(17.701s) to Instant(20.034s)",
        ),
        (
            5990,
            Variant::IgnoreIncarnation,
            "pre-vote: server 1 raised its term from 11 to 12 while isolated from Instant(14.448s) to Instant(16.741s)",
        ),
        (
            1176,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 14 to 15 while isolated from Instant(18.29s) to Instant(20.536s)",
        ),
        (
            2407,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 10 to 11 while isolated from Instant(15.314s) to Instant(17.394s)",
        ),
        (
            3863,
            Variant::SharedSnapshotDir,
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(18.222s) to Instant(20.706s)",
        ),
        (
            4713,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 13 to 14 while isolated from Instant(18.797s) to Instant(20.433s)",
        ),
        (
            5203,
            Variant::SharedSnapshotDir,
            "pre-vote: server 2 raised its term from 11 to 12 while isolated from Instant(12.369s) to Instant(13.319s)",
        ),
        (
            6691,
            Variant::SharedSnapshotDir,
            "pre-vote: server 1 raised its term from 13 to 14 while isolated from Instant(17.298s) to Instant(18.322s)",
        ),
        (
            9670,
            Variant::SharedSnapshotDir,
            "pre-vote: server 3 raised its term from 12 to 13 while isolated from Instant(26.809s) to Instant(29.254s)",
        ),
        (
            2627,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 7 to 8 while isolated from Instant(14.425s) to Instant(16.654s)",
        ),
        (
            4426,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 1 raised its term from 11 to 12 while isolated from Instant(23.3235s) to Instant(25.1915s)",
        ),
        (
            4814,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 11 to 15 while isolated from Instant(12.111s) to Instant(13.177s)",
        ),
        (
            5051,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 5 to 6 while isolated from Instant(9.058s) to Instant(10.103s)",
        ),
        (
            5153,
            Variant::ResetTimerOnAnyRpc,
            "timers: server 2 heard from no leader of its term and granted no vote since Instant(7.864918384s) and had not campaigned by Instant(8.265321611s)",
        ),
        (
            5879,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 2 raised its term from 11 to 12 while isolated from Instant(13.358s) to Instant(14.312s)",
        ),
        (
            5918,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 7 to 8 while isolated from Instant(9.532s) to Instant(10.475s)",
        ),
        (
            6717,
            Variant::ResetTimerOnAnyRpc,
            "pre-vote: server 3 raised its term from 7 to 9 while isolated from Instant(9.057s) to Instant(10.127s)",
        ),
        (
            1929,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 1 raised its term from 12 to 13 while isolated from Instant(17.879s) to Instant(20.093s)",
        ),
        (
            2578,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(8.024s) to Instant(9.106s)",
        ),
        (
            2698,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 2 raised its term from 8 to 9 while isolated from Instant(13.667s) to Instant(15.228s)",
        ),
        (
            5859,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 2 raised its term from 10 to 11 while isolated from Instant(16.983s) to Instant(19.363s)",
        ),
        (
            9557,
            Variant::AdoptionAsBuilt,
            "pre-vote: server 3 raised its term from 9 to 10 while isolated from Instant(15.0055s) to Instant(17.3035s)",
        ),
        (
            2305,
            Variant::SnapshotWithoutCurrentLast,
            "pre-vote: server 2 raised its term from 7 to 8 while isolated from Instant(19.377s) to Instant(21.605s)",
        ),
        (
            6366,
            Variant::ApplyBeforeCommit,
            "pre-vote: server 2 raised its term from 11 to 13 while isolated from Instant(9.677s) to Instant(10.784s)",
        ),
];

const RULES: [(&str, &[Variant]); 4] = [
    ("212", &[Variant::ReseededCountsAtOnce]),
    ("213", &[Variant::LeftOutNeverStands, Variant::SilentServerKeepsItsLeader]),
    (
        "215",
        &[
            Variant::LeaseOutlivesHandOver,
            Variant::HandOverMarkKept,
            Variant::PromiseForgottenAtStart,
            Variant::PromiseForgottenAtAnswer,
        ],
    ),
    ("219", &[Variant::DeposedLeaderStandsAtOnce]),
];

/// The rules that are out in each set, by name.
fn sets() -> Vec<(String, Vec<&'static str>)> {
    let all: Vec<&str> = RULES.iter().map(|(n, _)| *n).collect();
    let mut sets = vec![("found".to_owned(), all.clone()), ("now".to_owned(), vec![])];
    for rule in &all {
        let others = all.iter().copied().filter(|r| r != rule).collect();
        sets.push((format!("only{rule}"), others));
    }
    for rule in &all {
        sets.push((format!("but{rule}"), vec![*rule]));
    }
    sets
}

fn with(base: Variants, out: &[&str]) -> Variants {
    RULES
        .iter()
        .filter(|(name, _)| out.contains(name))
        .flat_map(|(_, variants)| variants.iter())
        .fold(base, |set, v| set.with(*v))
}

fn cut(text: &str, most: usize) -> String {
    text.chars().take(most).collect::<String>().replace('\n', " ").replace('|', "/")
}

fn secs(at: Instant) -> String {
    format!("{:.6}", at.as_nanos() as f64 / 1e9)
}

fn most_open(ops: &[&ananke_sim::lin::Op]) -> usize {
    let last = ops.iter().filter_map(|op| op.ret).max();
    let mut edges: Vec<(Instant, i64)> = Vec::new();
    for op in ops {
        edges.push((op.call, 1));
        edges.push((op.ret.or(last).unwrap_or(op.call), -1));
    }
    edges.sort();
    let (mut open, mut most) = (0i64, 0i64);
    for (_, step) in edges {
        open += step;
        most = most.max(open);
    }
    usize::try_from(most).unwrap()
}

/// key -> (operations, gets, most open at once)
fn keys(report: &raft::Report) -> BTreeMap<String, (usize, usize, usize)> {
    let mut of: BTreeMap<String, Vec<&ananke_sim::lin::Op>> = BTreeMap::new();
    for op in &report.history.ops {
        let key = String::from_utf8_lossy(op.op.key().as_ref()).into_owned();
        of.entry(key).or_default().push(op);
    }
    of.into_iter()
        .map(|(key, ops)| {
            let gets = ops.iter().filter(|op| matches!(op.op, ClientOp::Get { .. })).count();
            let open = most_open(&ops);
            (key, (ops.len(), gets, open))
        })
        .collect()
}

fn refusals(report: &raft::Report) -> Vec<String> {
    report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::RaftRefused { server, reason } => {
                Some(format!("{server}@{} {}", secs(r.at), cut(reason, 58)))
            }
            _ => None,
        })
        .collect()
}

fn crashes_while_refused(report: &raft::Report) -> usize {
    let mut refused: BTreeSet<u64> = BTreeSet::new();
    let mut crashes = 0;
    for event in report.events() {
        match event {
            TraceEvent::RaftRefused { server, .. } => {
                refused.insert(server);
            }
            TraceEvent::RaftRecovered { server, .. } => {
                refused.remove(&server);
            }
            TraceEvent::NodeCrashed { node } if refused.contains(&u64::from(node.get())) => {
                crashes += 1;
            }
            _ => {}
        }
    }
    crashes
}

fn first_difference(base: &[TraceRecord], now: &[TraceRecord]) -> String {
    match base.iter().zip(now).position(|(a, b)| a != b) {
        None if base.len() == now.len() => "same".to_owned(),
        None => format!("length {} {}", base.len(), now.len()),
        Some(at) => format!(
            "#{at} {} n{} was {} IS {} n{} {}",
            secs(base[at].at),
            base[at].node.map_or(0, |n| u64::from(n.get())),
            cut(&format!("{:?}", base[at].event), 90),
            secs(now[at].at),
            now[at].node.map_or(0, |n| u64::from(n.get())),
            cut(&format!("{:?}", now[at].event), 90),
        ),
    }
}

fn facts(report: &raft::Report, was: &str) -> String {
    let verdict = report.check();
    let body = report.jsonl();
    let body = body.split_once('\n').map_or("", |(_, rest)| rest);
    let takes = report.snapshot_takes();
    let twice = takes.iter().enumerate().any(|(n, take)| {
        takes[..n].iter().any(|e| e.server == take.server && e.index == take.index)
    });
    let retakes = report.retakes_under_streams();
    let stale: Vec<u64> =
        (1..=raft::SERVERS).filter(|&s| report.stale_progress(s).is_some()).collect();
    let healed: Vec<String> = (1..=raft::SERVERS)
        .filter_map(|s| {
            report
                .refusal_reset_reseed(s)
                .map(|(a, b, c)| format!("{s}:{}/{}/{}", secs(a), secs(b), secs(c)))
        })
        .collect();
    let decided = report.isolation_term_straddles();
    let received = report.isolation_received_straddles();
    let quorum_lost = report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::RaftQuorumLost { server, term, uncounted, .. } if !uncounted.is_empty() => {
                Some(format!("{server}t{term}@{}{uncounted:?}", secs(r.at)))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let kept = report.isolations.iter().any(|(s, f, u)| {
        was.contains(&format!("server {s} raised"))
            && was.contains(&format!("isolated from {f:?} to {u:?}"))
    });
    let dropped: Vec<String> = report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::SstDropped { number, .. } => Some(format!(
                "n{}t{number}@{}",
                r.node.map_or(0, |n| u64::from(n.get())),
                secs(r.at)
            )),
            _ => None,
        })
        .collect();
    let gaps = report.timer_gaps_by(TimerResets::ALL, RecordTime::Durable);
    let wide: Vec<String> = keys(report)
        .iter()
        .filter(|(_, (ops, _, open))| *ops >= 250 && *open >= 8)
        .map(|(k, (a, b, c))| format!("{k}:{a}/{b}/{c}"))
        .collect();
    format!(
        "hash={}|n={}|verdict={}|refused={:?}|stale={stale:?}|unc={:?}|takes={}|twice={twice}|\
         retakes={}/{}|healed={healed:?}|flog={:?}|dstr={}{}|rstr={}{}|qlost={quorum_lost:?}|\
         kept={kept}|dropped={dropped:?}|gaps={}/{}|asked={}|moved={}|fold={}|cwr={}|wide={wide:?}",
        moirae_trace::trace_hash(body),
        report.records.len(),
        verdict.as_ref().err().map_or_else(|| "pass".to_owned(), |v| cut(v, 230)),
        refusals(report),
        report.uncounted_after_heal(),
        takes.len(),
        retakes.len(),
        retakes.iter().filter(|r| !r.installed_after).count(),
        report.largest_follower_log(),
        decided.len(),
        decided.first().map_or(String::new(), |s| cut(&format!(" {s:?}"), 330)),
        received.len(),
        received.first().map_or(String::new(), |s| cut(&format!(" {s:?}"), 330)),
        gaps.len(),
        gaps.iter().any(|gap| gap.violation() == was),
        report.uniform() && report.majority_up(),
        cut(&format!("{:?}", report.moved_by_decision_time(&verdict)), 200),
        raft::match_starts_are_first_rises(&report.records)
            .err()
            .map_or_else(|| "ok".to_owned(), |v| cut(&v, 200)),
        crashes_while_refused(report),
    )
}

fn timeline(report: &raft::Report) -> Vec<String> {
    report
        .records
        .iter()
        .filter(|r| {
            matches!(
                r.event,
                TraceEvent::SstDropped { .. }
                    | TraceEvent::EngineQuiesced { .. }
                    | TraceEvent::RaftRefused { .. }
                    | TraceEvent::NodeCrashed { .. }
                    | TraceEvent::NodeRestarted { .. }
                    | TraceEvent::RaftReseeded { .. }
                    | TraceEvent::RaftProgressReset { .. }
                    | TraceEvent::RaftRecovered { .. }
            )
        })
        .map(|r| {
            format!(
                "{} n{} {}",
                secs(r.at),
                r.node.map_or(0, |n| u64::from(n.get())),
                cut(&format!("{:?}", r.event), 200)
            )
        })
        .collect()
}

/// Every case of the group on one group, under each rule set, against its run as found.
#[test]
fn table() {
    use Variant as V;
    let one = |v: V| Variants::from(v);
    let both = Variants::of(&[V::IgnoreIncarnation, V::SharedSnapshotDir]);
    let mut cases: Vec<(String, u64, bool, Variants, &str)> = vec![
        ("s42".into(), 42, false, one(V::Correct), ""),
        ("s687c".into(), 687, false, one(V::Correct), ""),
        ("s687r".into(), 687, false, one(V::RefusalNotDurable), ""),
        ("t1".into(), 1, true, one(V::Correct), ""),
        ("t4".into(), 4, true, one(V::Correct), ""),
        ("s514".into(), 514, false, one(V::Correct), ""),
        ("s7124".into(), 7124, false, one(V::Correct), ""),
        ("s512f".into(), 512, false, one(V::FollowerNeverCompacts), ""),
        ("s512c".into(), 512, false, one(V::Correct), ""),
        ("s21r".into(), 21, false, one(V::RefusalNotDurable), ""),
        ("s3085".into(), 3085, false, one(V::Correct), ""),
        ("s4065".into(), 4065, false, one(V::Correct), ""),
    ];
    for (seed, correct) in [(5909u64, false), (132, true), (680, true)] {
        cases.push((format!("s{seed}both"), seed, false, both, ""));
        cases.push((format!("s{seed}ign"), seed, false, one(V::IgnoreIncarnation), ""));
        cases.push((format!("s{seed}dir"), seed, false, one(V::SharedSnapshotDir), ""));
        if correct {
            cases.push((format!("s{seed}cor"), seed, false, one(V::Correct), ""));
        }
    }
    for (seed, variant, was) in REMOVED {
        cases.push((format!("n{seed}"), seed, false, one(variant), was));
    }
    let lines = sweep(cases.len() as u64, |i| {
        let (name, seed, term, base, was) = &cases[usize::try_from(i).unwrap()];
        let run = |variants: Variants| {
            if *term {
                raft::run_with(*seed, raft::Schedule::term_raise_behind_a_step(8), variants)
            } else {
                raft::run(*seed, variants)
            }
        };
        let mut lines = Vec::new();
        let mut found: Vec<TraceRecord> = Vec::new();
        for (set, out) in sets() {
            let report = run(with(*base, &out));
            if set == "found" {
                found.clone_from(&report.records);
            }
            lines.push(format!(
                "A|{name}|{set}|first={}|{}",
                first_difference(&found, &report.records),
                facts(&report, was)
            ));
            if set == "now" || set == "found" {
                for line in timeline(&report) {
                    lines.push(format!("T|{name}|{set}|{line}"));
                }
            }
        }
        lines
    });
    for line in lines.into_iter().flatten() {
        eprintln!("{line}");
    }
}

const SEARCH: u64 = 1000;

#[test]
fn search_follower_log() {
    let lines = sweep(SEARCH, |seed| {
        let report = raft::run(seed, Variant::FollowerNeverCompacts);
        (report.largest_follower_log(), seed, report.check().err())
    });
    let mut lines = lines;
    lines.sort_by(|a, b| b.0.cmp(&a.0));
    let bound = raft::FOLLOWER_LOG_BOUND;
    eprintln!("F|bound {bound}|over {}", lines.iter().filter(|l| l.0.0 > bound).count());
    for (log, seed, why) in lines.iter().take(16) {
        let correct = raft::run(*seed, Variant::Correct);
        eprintln!(
            "F|{seed}|{log:?}|{}|correct {:?} {}",
            cut(why.as_deref().unwrap_or("pass"), 200),
            correct.largest_follower_log(),
            cut(correct.check().err().as_deref().unwrap_or("pass"), 120)
        );
    }
    for (_, seed, why) in lines.iter().filter(|l| l.2.is_some()) {
        eprintln!("FC|{seed}|{}", cut(why.as_deref().unwrap(), 200));
    }
}

/// What seed 21's pin asserts, asked of any run whose fold trips.
fn refused_zero(records: &[TraceRecord], why: &str) -> String {
    let word = |after: &str| -> Option<u64> {
        let rest = why.split(after).nth(1)?;
        rest.split(|c: char| !c.is_ascii_digit()).next()?.parse().ok()
    };
    let (Some(leader), Some(follower), Some(incarnation)) =
        (word("leader "), word("first rise of "), word("under incarnation "))
    else {
        return "unread".to_owned();
    };
    let on = |r: &TraceRecord, node: u64| r.node.map(|at| u64::from(at.get())) == Some(node);
    let rises: Vec<usize> = records
        .iter()
        .enumerate()
        .filter(|(_, r)| {
            on(r, leader)
                && matches!(r.event, TraceEvent::RaftMatchStarted { follower: f, incarnation: of, .. }
                    if f == follower && of == incarnation)
        })
        .map(|(at, _)| at)
        .collect();
    let mut told = Vec::new();
    for pair in rises.windows(2) {
        let between = &records[pair[0]..pair[1]];
        let refused = between.iter().position(|r| {
            matches!(&r.event, TraceEvent::RaftRefused { server, .. } if *server == follower)
        });
        let zero = refused.and_then(|from| {
            between[from..].iter().position(|r| {
                on(r, leader)
                    && matches!(r.event, TraceEvent::RaftProgressReset { follower: f, incarnation: 0, .. } if f == follower)
            }).map(|at| at + from)
        });
        let again = zero.and_then(|from| {
            between[from..].iter().position(|r| {
                matches!(r.event, TraceEvent::RaftRecovered { server, incarnation: of, .. }
                    if server == follower && of == incarnation)
            })
        });
        told.push(format!(
            "{}-{} refused={} zero={} again={}",
            secs(records[pair[0]].at),
            secs(records[pair[1]].at),
            refused.is_some(),
            zero.is_some(),
            again.is_some()
        ));
    }
    let without: Vec<TraceRecord> = records
        .iter()
        .filter(|r| !matches!(r.event, TraceEvent::RaftRefused { .. }))
        .cloned()
        .collect();
    format!(
        "f{follower} i{incarnation} {told:?} without={}",
        raft::match_starts_are_first_rises(&without).err().map_or("ok".to_owned(), |v| cut(&v, 80))
    )
}

#[test]
fn search_refusal() {
    let lines = sweep(SEARCH, |seed| {
        let report = raft::run(seed, Variant::RefusalNotDurable);
        let verdict = report.check().err();
        let fold = raft::match_starts_are_first_rises(&report.records).err();
        let fired = crashes_while_refused(&report);
        let shape = fold.as_deref().map(|why| refused_zero(&report.records, why));
        (seed, verdict, fold, fired, shape)
    });
    eprintln!(
        "R|caught {}|fold {}|fired {}",
        lines.iter().filter(|l| l.1.is_some()).count(),
        lines.iter().filter(|l| l.2.is_some()).count(),
        lines.iter().filter(|l| l.3 > 0).count()
    );
    for (seed, verdict, fold, fired, shape) in lines.iter().filter(|l| l.1.is_some() || l.2.is_some()) {
        eprintln!(
            "R|{seed}|{}|{}|fired {fired}|{}",
            cut(verdict.as_deref().unwrap_or("pass"), 110),
            cut(fold.as_deref().unwrap_or("ok"), 130),
            shape.as_deref().unwrap_or("")
        );
    }
}

#[test]
fn search_correct() {
    let lines = sweep(SEARCH, |seed| {
        let report = raft::run(seed, Variant::Correct);
        let wide: Vec<String> = keys(&report)
            .iter()
            .filter(|(_, (ops, gets, open))| *ops >= 300 && *gets >= 150 && *open >= 12)
            .map(|(k, (a, b, c))| format!("{k}:{a}/{b}/{c}"))
            .collect();
        // D-044's fix: a server refused for lost state, started again before any install,
        // and refused again, with no work between.
        let mut twice = Vec::new();
        for server in 1..=raft::SERVERS {
            let mut lost: Option<usize> = None;
            let mut restarted = false;
            for (at, r) in report.records.iter().enumerate() {
                match &r.event {
                    TraceEvent::RaftRefused { server: s, reason } if *s == server => {
                        if let (Some(from), true) = (lost, restarted) {
                            let worked = report.records[from..at].iter().any(|r| {
                                r.node.map(|n| u64::from(n.get())) == Some(server)
                                    && matches!(
                                        r.event,
                                        TraceEvent::ManifestWritten { .. }
                                            | TraceEvent::CurrentSwitched { .. }
                                            | TraceEvent::WalSegmentDeleted { .. }
                                    )
                            });
                            twice.push(format!(
                                "s{server} {}->{} {} worked={worked}",
                                secs(report.records[from].at),
                                secs(r.at),
                                if reason.contains("says this store lost state") {
                                    "MARK".to_owned()
                                } else {
                                    cut(reason, 40)
                                }
                            ));
                        }
                        if reason.starts_with(LOST_STATE) {
                            lost = Some(at);
                            restarted = false;
                        }
                    }
                    TraceEvent::NodeRestarted { node } if u64::from(node.get()) == server => {
                        restarted = true;
                    }
                    TraceEvent::RaftReseeded { server: s, .. }
                    | TraceEvent::RaftRecovered { server: s, .. }
                        if *s == server =>
                    {
                        lost = None;
                    }
                    _ => {}
                }
            }
        }
        (seed, wide, report.largest_follower_log().0, twice, report.check().err())
    });
    for (seed, .., why) in lines.iter().filter(|l| l.4.is_some()) {
        eprintln!("C|{seed}|FAILS|{}", why.as_deref().unwrap());
    }
    for (seed, wide, ..) in lines.iter().filter(|l| !l.1.is_empty()) {
        eprintln!("CW|{seed}|{wide:?}");
    }
    for (seed, _, _, twice, _) in lines.iter().filter(|l| !l.3.is_empty()) {
        eprintln!("CL|{seed}|{twice:?}");
    }
    let mut logs: Vec<(u64, u64)> = lines.iter().map(|l| (l.2, l.0)).collect();
    logs.sort_unstable_by(|a, b| b.cmp(a));
    eprintln!("CF|{:?}", &logs[..24]);
}

#[test]
fn search_term_raise() {
    let lines = sweep(SEARCH, |seed| {
        let report = raft::run_with(
            seed,
            raft::Schedule::term_raise_behind_a_step(8),
            Variant::Correct,
        );
        let received = report.isolation_received_straddles();
        let decided = report.isolation_term_straddles();
        (seed, received.len(), decided.len(), received.first().map(|s| cut(&format!("{s:?}"), 300)))
    });
    eprintln!(
        "TR|received on {}|exactly one on {}|decided on {}",
        lines.iter().filter(|l| l.1 > 0).count(),
        lines.iter().filter(|l| l.1 == 1).count(),
        lines.iter().filter(|l| l.2 > 0).count()
    );
    for (seed, received, decided, first) in lines.iter().take(12) {
        eprintln!("TR|{seed}|received {received}|decided {decided}|{}", first.as_deref().unwrap_or(""));
    }
}

#[test]
fn search_pair() {
    use Variant as V;
    let both = Variants::of(&[V::IgnoreIncarnation, V::SharedSnapshotDir]);
    let lines = sweep(SEARCH, |seed| {
        let pair = raft::run(seed, both);
        let ignore = raft::run(seed, V::IgnoreIncarnation);
        let stale: Vec<u64> =
            (1..=raft::SERVERS).filter(|&s| ignore.stale_progress(s).is_some()).collect();
        let uncounted = ignore.uncounted_after_heal();
        let own = ignore.check().err();
        let why = pair.check().err();
        let half = why.as_ref().map(|_| raft::run(seed, V::SharedSnapshotDir).check().err());
        (seed, why, half, own, stale, uncounted, pair.uncounted_after_heal())
    });
    eprintln!(
        "P|pair caught {}|ignore caught {}|ignore stale {}|ignore uncounted {}|pair uncounted {}|pair two uncounted {}",
        lines.iter().filter(|l| l.1.is_some()).count(),
        lines.iter().filter(|l| l.3.is_some()).count(),
        lines.iter().filter(|l| !l.4.is_empty()).count(),
        lines.iter().filter(|l| !l.5.is_empty()).count(),
        lines.iter().filter(|l| !l.6.is_empty()).count(),
        lines.iter().filter(|l| l.6.len() > 1).count(),
    );
    for (seed, why, half, own, ..) in lines.iter().filter(|l| l.1.is_some() || l.3.is_some()) {
        eprintln!(
            "P|{seed}|pair {}|dir {}|ignore {}",
            cut(why.as_deref().unwrap_or("pass"), 130),
            cut(half.as_ref().and_then(|h| h.as_deref()).unwrap_or("pass"), 100),
            cut(own.as_deref().unwrap_or("pass"), 100)
        );
    }
}

const NODE_RULES: [(&str, &[Variant], &[NodeVariant], &[RangeVariant]); 10] = [
    ("209", &[], &[], &[RangeVariant::MetaHintOutlivesItsLeader, RangeVariant::RefillTurnMovesTwice]),
    ("210", &[], &[], &[RangeVariant::AppliedCopyDropped]),
    ("211", &[], &[], &[RangeVariant::LeaseAnswersACollector, RangeVariant::ReturnsBelowRemoval, RangeVariant::ReturnsInTheStreamsTerm]),
    ("214", &[], &[], &[RangeVariant::SplitIgnoresHeldRightHalf]),
    ("212", &[Variant::ReseededCountsAtOnce], &[NodeVariant::UnfinishedReseedOpened], &[]),
    ("213", &[Variant::LeftOutNeverStands, Variant::SilentServerKeepsItsLeader], &[], &[]),
    ("215", &[Variant::LeaseOutlivesHandOver, Variant::HandOverMarkKept, Variant::PromiseForgottenAtStart, Variant::PromiseForgottenAtAnswer], &[], &[]),
    ("219", &[Variant::DeposedLeaderStandsAtOnce], &[], &[]),
    ("217", &[], &[NodeVariant::SweepReadsTheRecordFirst], &[]),
    ("220", &[], &[NodeVariant::JobsRunInsideTheSwitch], &[]),
];

fn node_sets() -> Vec<(String, Vec<&'static str>)> {
    let all: Vec<&str> = NODE_RULES.iter().map(|r| r.0).collect();
    let mut sets = vec![("found".to_owned(), all.clone()), ("now".to_owned(), vec![])];
    for rule in &all {
        sets.push((format!("only{rule}"), all.iter().copied().filter(|r| r != rule).collect()));
    }
    for rule in &all {
        sets.push((format!("but{rule}"), vec![*rule]));
    }
    sets
}

fn node_with(out: &[&str]) -> (Variants, NodeVariants, RangeVariants) {
    let mut sets = (Variants::default(), NodeVariants::correct(), RangeVariants::correct());
    for (_, cores, nodes, ranges) in NODE_RULES.iter().filter(|r| out.contains(&r.0)) {
        sets.0 = cores.iter().fold(sets.0, |s, v| s.with(*v));
        sets.1 = nodes.iter().fold(sets.1, |s, v| s.with(*v));
        sets.2 = ranges.iter().fold(sets.2, |s, v| s.with(*v));
    }
    sets
}

/// The most registered reads of one replica, on the node.
#[test]
fn peaks() {
    let sets = node_sets();
    let lines = sweep(sets.len() as u64 * 2, |i| {
        let (set, out) = &sets[usize::try_from(i / 2).unwrap()];
        let seed = 2 + i % 2;
        let (cores, node, range) = node_with(out);
        let report = raft::run_on_the_node(seed, cores, node, range);
        format!("K|{seed}|{set}|{:?}", report.reads_outstanding_worst())
    });
    for line in lines {
        eprintln!("{line}");
    }
    for (name, out) in [("now", vec![]), ("found", NODE_RULES.iter().map(|r| r.0).collect())] {
        let worst = sweep(40, |seed| {
            let (cores, node, range) = node_with(&out);
            let report = raft::run_on_the_node(seed, cores, node, range);
            (seed, report.reads_outstanding_worst().map(|w| (w.0, w.1, w.2)))
        });
        eprintln!("KS|{name}|{worst:?}");
    }
}
