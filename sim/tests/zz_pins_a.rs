//! Temporary, never committed: what the pinned seeds of one group of servers do on the tree as it
//! stands ("now") and with the first rule of D-231 off ("before"), and which seeds show the
//! situations that they were pinned for.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::store::LOST_STATE;
use ananke_sim::raft::{self, RecordTime, Report, TimerResets};
use ananke_sim::{membership, sweep};
use moirae_trace::trace_hash;

const ARMS: [(&str, bool); 2] = [("now", false), ("before", true)];
const MARK: &str = "the RAFT-STORE marker says this store lost state";
const MOST: u64 = 20_000;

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

fn arm(variants: Variants, before: bool) -> Variants {
    if before {
        variants.with(Variant::ConfirmedReadWaitsForSuccess)
    } else {
        variants
    }
}

fn cut(text: String, most: usize) -> String {
    text.chars().take(most).collect()
}

fn on(record: &TraceRecord, server: u64) -> bool {
    record.node.map(|at| u64::from(at.get())) == Some(server)
}

fn refused(record: &TraceRecord, server: u64, why: &str) -> bool {
    matches!(&record.event, TraceEvent::RaftRefused { server: s, reason } if *s == server && reason.contains(why))
}

fn works(record: &TraceRecord, server: u64) -> bool {
    on(record, server)
        && matches!(
            record.event,
            TraceEvent::ManifestWritten { .. }
                | TraceEvent::CurrentSwitched { .. }
                | TraceEvent::WalSegmentDeleted { .. }
                | TraceEvent::RaftRecovered { .. }
                | TraceEvent::RaftReseeded { .. }
        )
}

/// Seed 5's shape on `server`, found as its test finds it, with `why` of the second refusal.
fn refused_twice(report: &Report, server: u64, why: &str) -> Option<(Instant, Instant, Instant)> {
    let records = &report.records;
    let lost = records
        .iter()
        .position(|r| refused(r, server, LOST_STATE))?;
    records[..lost]
        .iter()
        .any(|r| on(r, server) && matches!(r.event, TraceEvent::EngineQuiesced { .. }))
        .then_some(())?;
    let restarted = lost
        + records[lost..].iter().position(
            |r| matches!(r.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == server),
        )?;
    let again = restarted
        + records[restarted..]
            .iter()
            .position(|r| refused(r, server, why))?;
    (!records[lost..again].iter().any(|r| works(r, server))).then_some((
        records[lost].at,
        records[restarted].at,
        records[again].at,
    ))
}

fn crashes_while_refused(report: &Report) -> usize {
    let mut refused = std::collections::BTreeSet::new();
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

/// For each key: its operations, its gets, and the most windows open at one instant.
fn windows(report: &Report) -> Vec<(String, usize, usize, i64)> {
    let mut keys: BTreeMap<Vec<u8>, Vec<&ananke_sim::lin::Op>> = BTreeMap::new();
    for op in &report.history.ops {
        keys.entry(op.op.key().to_vec()).or_default().push(op);
    }
    keys.into_iter()
        .map(|(key, ops)| {
            let last = ops.iter().filter_map(|op| op.ret).max();
            let mut edges: Vec<(Instant, i64)> = Vec::new();
            for op in &ops {
                edges.push((op.call, 1));
                edges.push((op.ret.or(last).unwrap_or(op.call), -1));
            }
            edges.sort();
            let (mut open, mut most) = (0i64, 0i64);
            for (_, step) in edges {
                open += step;
                most = most.max(open);
            }
            let gets = ops
                .iter()
                .filter(|op| matches!(op.op, ClientOp::Get { .. }))
                .count();
            (
                String::from_utf8_lossy(&key).into_owned(),
                ops.len(),
                gets,
                most,
            )
        })
        .collect()
}

fn twice(takes: &[raft::SnapshotTake]) -> Vec<(u64, u64, Instant)> {
    takes
        .iter()
        .enumerate()
        .filter(|(n, t)| {
            takes[..*n]
                .iter()
                .any(|e| e.server == t.server && e.index == t.index)
        })
        .map(|(_, t)| (t.server, t.index, t.at))
        .collect()
}

fn facts(tag: &str, report: &Report) {
    let p = |what: &str, text: String| println!("F {tag} | {what} | {}", cut(text, 900));
    p("check", format!("{:?}", report.check().err()));
    p(
        "ends",
        format!(
            "uniform {} majority up {} last heal {:?} last record {:?}",
            report.uniform(),
            report.majority_up(),
            report.last_heal,
            report.records.last().map(|r| r.at)
        ),
    );
    let takes = report.snapshot_takes();
    let again = twice(&takes);
    p(
        "takes",
        format!(
            "{} twice {} first {:?}",
            takes.len(),
            again.len(),
            again.first()
        ),
    );
    let under = report.retakes_under_streams();
    let never: Vec<_> = under.iter().filter(|r| !r.installed_after).collect();
    p(
        "under streams",
        format!(
            "{} never installed after {} first {:?}",
            under.len(),
            never.len(),
            never.first().copied().or(under.first())
        ),
    );
    for server in 1..=raft::SERVERS {
        if let Some(stale) = report.stale_progress(server) {
            p("stale", format!("{server}: {stale:?}"));
        }
        if let Some(path) = report.refusal_reset_reseed(server) {
            p("reset and reseed", format!("{server}: {path:?}"));
        }
        for (name, why) in [("mark", MARK), ("loss", LOST_STATE)] {
            if let Some(at) = refused_twice(report, server, why) {
                p("refused twice", format!("{server} on the {name}: {at:?}"));
            }
        }
    }
    p(
        "uncounted",
        format!(
            "{:?} leader at the last heal {:?}",
            report.uncounted_after_heal(),
            report.leader_at_last_heal()
        ),
    );
    let refusals: Vec<String> = report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::RaftRefused { server, reason } => Some(format!(
                "({server}, {:?}, {})",
                r.at,
                cut(reason.clone(), 70)
            )),
            _ => None,
        })
        .collect();
    p(
        "refusals",
        format!("{} {}", refusals.len(), refusals.join(" ")),
    );
    let lost: Vec<String> = report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::SstDropped { number, .. } => {
                Some(format!("({:?}, {:?}, dropped {number})", r.node, r.at))
            }
            TraceEvent::EngineQuiesced { .. } => {
                Some(format!("({:?}, {:?}, quiesced)", r.node, r.at))
            }
            _ => None,
        })
        .collect();
    p("lost", format!("{} {}", lost.len(), lost.join(" ")));
    p(
        "refused crashes",
        format!(
            "{} restarts after a loss {:?}",
            crashes_while_refused(report),
            report.restarts_after_lost_state_refusal()
        ),
    );
    let adoptions = report.adoption_windows();
    p(
        "adoptions",
        format!(
            "{} crashed in {:?}",
            adoptions.len(),
            adoptions
                .iter()
                .filter(|w| w.crashed.is_some())
                .collect::<Vec<_>>()
        ),
    );
    let gaps = report.timer_gaps(TimerResets::ALL);
    let without = report.timer_gaps(TimerResets::WITHOUT_ADOPTION);
    p(
        "timer gaps",
        format!(
            "{} without the adoption's arm {} rescued by it {:?} with an adoption {} first {:?}",
            gaps.len(),
            without.len(),
            report.timer_gaps_rescued_by_adoption(),
            gaps.iter().filter(|g| g.adoptions > 0).count(),
            gaps.first().map(|g| g.violation())
        ),
    );
    p(
        "durable gaps",
        format!(
            "{}",
            report
                .timer_gaps_by(TimerResets::ALL, RecordTime::Durable)
                .len()
        ),
    );
    p("log", format!("{:?}", report.largest_follower_log()));
    p("windows", format!("{:?}", windows(report)));
    let lost: Vec<String> = report
        .records
        .iter()
        .filter(|r| matches!(&r.event, TraceEvent::RaftQuorumLost { uncounted, .. } if !uncounted.is_empty()))
        .map(|r| format!("{:?} {:?}", r.at, r.event))
        .collect();
    p(
        "quorum lost with one uncounted",
        format!("{} {}", lost.len(), lost.join(" ")),
    );
    p("isolations", format!("{:?}", report.isolations));
    let straddles = report.isolation_term_straddles();
    p(
        "straddles",
        format!("{} first {:?}", straddles.len(), straddles.first()),
    );
    let received = report.isolation_received_straddles();
    p(
        "received",
        format!("{} first {:?}", received.len(), received.first()),
    );
    p(
        "durable pre-vote",
        format!(
            "{:?}",
            report
                .isolation_keeps_the_term_by(RecordTime::Durable)
                .err()
        ),
    );
    p(
        "match starts",
        format!(
            "{:?}",
            raft::match_starts_are_first_rises(&report.records).err()
        ),
    );
}

/// Where the two arms' runs part.
fn parts(tag: &str, now: &Report, before: &Report) {
    let at = now
        .records
        .iter()
        .zip(&before.records)
        .position(|(a, b)| a != b);
    let Some(at) = at else {
        println!(
            "P {tag} | the records are the same, {} and {}",
            now.records.len(),
            before.records.len()
        );
        return;
    };
    for back in (0..3).rev() {
        let i = at.saturating_sub(back);
        println!(
            "P {tag} | record {i} now {}",
            cut(format!("{:?}", now.records[i]), 420)
        );
        if back == 0 {
            println!(
                "P {tag} | record {i} before {}",
                cut(format!("{:?}", before.records[i]), 420)
            );
        }
    }
}

fn both(name: &str, seed: u64, variants: Variants, directed: bool) {
    let runs = ARMS.map(|(tag, before)| {
        let set = arm(variants, before);
        let report = if directed {
            raft::run_with(seed, raft::Schedule::term_raise_behind_a_step(8), set)
        } else {
            raft::run(seed, set)
        };
        facts(&format!("{seed} {name} {tag}"), &report);
        report
    });
    parts(&format!("{seed} {name}"), &runs[0], &runs[1]);
}

#[test]
fn a_facts() {
    let pair = Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]);
    let one = |v: Variant| Variants::from(v);
    let (correct, ignore, shared) = (
        Variants::default(),
        one(Variant::IgnoreIncarnation),
        one(Variant::SharedSnapshotDir),
    );
    for seed in [5909, 132, 680] {
        for (name, set) in [
            ("correct", correct),
            ("ignore", ignore),
            ("shared", shared),
            ("pair", pair),
        ] {
            both(name, seed, set, false);
        }
    }
    for seed in [687, 102, 158, 119, 21, 59] {
        both("refusal", seed, one(Variant::RefusalNotDurable), false);
        both("correct", seed, correct, false);
    }
    for seed in [5, 2605, 6325, 324, 512, 3085, 4065, 954, 747] {
        both("correct", seed, correct, false);
    }
    both("timer", 2605, one(Variant::ResetTimerOnAnyRpc), false);
    both("as-built", 6325, one(Variant::AdoptionAsBuilt), false);
    both("never", 324, one(Variant::FollowerNeverCompacts), false);
    both("never", 512, one(Variant::FollowerNeverCompacts), false);
    for seed in [1, 2, 4] {
        both("directed", seed, correct, true);
    }
}

#[test]
fn b_trace_42() {
    let runs = ARMS.map(|(tag, before)| {
        let report = raft::run(42, arm(Variants::default(), before));
        let jsonl = report.jsonl();
        let body = jsonl.split_once('\n').map_or("", |(_, rest)| rest);
        println!(
            "T 42 {tag} body {} records {}",
            trace_hash(body),
            report.records.len()
        );
        report
    });
    parts("42 trace", &runs[0], &runs[1]);
}

#[test]
fn c_removed() {
    let rows = sweep(REMOVED.len() as u64 * 2, |i| {
        let (seed, variant, was) = REMOVED[usize::try_from(i / 2).unwrap()];
        let (tag, before) = ARMS[usize::try_from(i % 2).unwrap()];
        let report = raft::run(seed, arm(Variants::from(variant), before));
        let named: Option<(u64, String)> = was.starts_with("pre-vote").then(|| {
            let server = was
                .split("server ")
                .nth(1)
                .unwrap()
                .split(' ')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            (
                server,
                was.split("from Instant(")
                    .nth(1)
                    .unwrap()
                    .split(')')
                    .next()
                    .unwrap()
                    .to_owned(),
            )
        });
        let kept = named.as_ref().is_some_and(|(server, from)| {
            report
                .isolations
                .iter()
                .any(|(s, f, _)| s == server && format!("{f:?}") == format!("Instant({from})"))
        });
        let uncounted: Vec<String> = report
            .records
            .iter()
            .filter(|r| matches!(&r.event, TraceEvent::RaftQuorumLost { uncounted, .. } if !uncounted.is_empty()))
            .map(|r| cut(format!("{:?} {:?}", r.at, r.event), 160))
            .collect();
        format!(
            "R {seed} {variant:?} {tag} | kept {kept} | straddles {} received {} | durable {:?} | uncounted step-downs {} {:?} | durable gaps {} | check {:?}",
            report.isolation_term_straddles().len(),
            report.isolation_received_straddles().len(),
            report
                .isolation_keeps_the_term_by(RecordTime::Durable)
                .err(),
            uncounted.len(),
            uncounted.first(),
            report
                .timer_gaps_by(TimerResets::ALL, RecordTime::Durable)
                .len(),
            report.check().err()
        )
    });
    for row in rows {
        println!("{row}");
    }
}

type Hits = Vec<(&'static str, String)>;

/// Counts each label over seeds `from`.. of both arms, a thousand of each, and goes on with the
/// tree as it stands until each of `wanted` was seen on three seeds, to `MOST` seeds at most.
fn search(
    family: &str,
    from: u64,
    wanted: &[&'static str],
    look: impl Fn(u64, bool) -> Hits + Sync + Send,
) {
    for (tag, before) in ARMS {
        let mut seen: BTreeMap<&'static str, Vec<(u64, String)>> = BTreeMap::new();
        let mut done = 0;
        let clock = std::time::Instant::now();
        loop {
            for (seed, hits) in sweep(1000, |i| (from + done + i, look(from + done + i, before))) {
                for (label, detail) in hits {
                    seen.entry(label).or_default().push((seed, detail));
                }
            }
            done += 1000;
            if done == 1000 {
                for (label, seeds) in &seen {
                    let first: Vec<u64> = seeds.iter().map(|(seed, _)| *seed).take(70).collect();
                    println!(
                        "C {family} {tag} of 1000 from {from} | {label} | {} | {first:?}",
                        seeds.len()
                    );
                }
            }
            let missing = wanted
                .iter()
                .any(|label| seen.get(label).map_or(0, Vec::len) < 3);
            if before || !missing || done >= MOST || clock.elapsed().as_secs() > 900 {
                break;
            }
        }
        for (label, seeds) in &seen {
            println!(
                "N {family} {tag} of {done} from {from} | {label} | {}",
                seeds.len()
            );
            for (seed, detail) in seeds.iter().take(8) {
                println!(
                    "D {family} {tag} | {label} | seed {seed}: {}",
                    cut(detail.clone(), 420)
                );
            }
        }
        println!(
            "E {family} {tag} | {done} seeds in {} s | wanted {wanted:?}",
            clock.elapsed().as_secs()
        );
    }
}

fn kind(violation: &str) -> &'static str {
    for (word, label) in [
        ("state machine safety", "caught: state machine safety"),
        ("match starts", "caught: match starts"),
        ("second first rise", "caught: match starts"),
        ("follower log:", "caught: follower log"),
        ("timers:", "caught: timers"),
        ("liveness", "caught: liveness"),
        ("lineariz", "caught: linearizability"),
        ("committed", "caught: committed entries stay"),
        ("pre-vote", "caught: pre-vote"),
    ] {
        if violation.contains(word) {
            return label;
        }
    }
    "caught: another check"
}

fn caught(report: &Report, hits: &mut Hits) -> Option<String> {
    let violation = report.check().err()?;
    hits.push((kind(&violation), violation.clone()));
    Some(violation)
}

#[test]
fn d_correct() {
    search(
        "correct",
        0,
        &[
            "window",
            "refused on the mark",
            "gap rescued by an adoption",
        ],
        |seed, before| {
            let report = raft::run(seed, arm(Variants::default(), before));
            let mut hits = Hits::new();
            caught(&report, &mut hits);
            let rescued = report.timer_gaps_rescued_by_adoption();
            if !rescued.is_empty() {
                hits.push(("gap rescued by an adoption", format!("{rescued:?}")));
            }
            for (key, ops, gets, open) in windows(&report) {
                if ops >= 300 && gets >= 150 && open >= 12 {
                    hits.push((
                        "window",
                        format!("{key}: {ops} operations, {gets} gets, {open} open"),
                    ));
                } else if ops >= 300 && gets >= 150 && open >= 8 {
                    hits.push((
                        "window of 8 to 11",
                        format!("{key}: {ops} operations, {gets} gets, {open} open"),
                    ));
                }
            }
            for server in 1..=raft::SERVERS {
                if let Some(at) = refused_twice(&report, server, MARK) {
                    hits.push(("refused on the mark", format!("server {server}: {at:?}")));
                }
                if let Some(at) = refused_twice(&report, server, LOST_STATE) {
                    hits.push(("loss found twice", format!("server {server}: {at:?}")));
                }
            }
            if report.records.iter().any(|r| matches!(&r.event, TraceEvent::RaftRefused { reason, .. } if reason.starts_with(LOST_STATE))) {
            hits.push(("lost state", String::new()));
        }
            let crashed: Vec<_> = report
                .adoption_windows()
                .into_iter()
                .filter(|w| w.crashed.is_some())
                .collect();
            if !crashed.is_empty() {
                hits.push(("crash in an adoption", format!("{crashed:?}")));
            }
            if let Some(server) =
                (1..=raft::SERVERS).find(|s| report.refusal_reset_reseed(*s).is_some())
            {
                hits.push((
                    "reset and reseed",
                    format!("server {server}: {:?}", report.refusal_reset_reseed(server)),
                ));
            }
            hits
        },
    );
}

#[test]
fn e_refusal() {
    search(
        "refusal",
        0,
        &["the three facts of D-044", "the fold rests on the refusal"],
        |seed, before| {
            let report = raft::run(
                seed,
                arm(Variants::from(Variant::RefusalNotDurable), before),
            );
            let mut hits = Hits::new();
            let violation = caught(&report, &mut hits);
            let lost = report.records.iter().any(|r| matches!(&r.event, TraceEvent::RaftRefused { reason, .. } if reason.starts_with(LOST_STATE)));
            let restarts = report.restarts_after_lost_state_refusal();
            let crashes = crashes_while_refused(&report);
            if lost {
                hits.push(("lost state", String::new()));
            }
            if crashes > 0 {
                hits.push(("crash on a refused server", format!("{crashes}")));
            }
            if !restarts.is_empty() {
                hits.push(("restart after a loss", format!("{restarts:?}")));
            }
            if crashes > 0
                && !restarts.is_empty()
                && violation
                    .as_ref()
                    .is_some_and(|v| v.contains("state machine safety"))
            {
                hits.push((
                    "the three facts of D-044",
                    violation.clone().unwrap_or_default(),
                ));
            }
            if let Err(why) = raft::match_starts_are_first_rises(&report.records) {
                let without: Vec<TraceRecord> = report
                    .records
                    .iter()
                    .filter(|r| !matches!(r.event, TraceEvent::RaftRefused { .. }))
                    .cloned()
                    .collect();
                if raft::match_starts_are_first_rises(&without).is_ok() {
                    hits.push(("the fold rests on the refusal", why));
                }
            }
            hits
        },
    );
}

#[test]
fn f_adoption() {
    search(
        "adoption",
        0,
        &["caught, crashed in an adoption"],
        |seed, before| {
            let report = raft::run(seed, arm(Variants::from(Variant::AdoptionAsBuilt), before));
            let mut hits = Hits::new();
            let violation = caught(&report, &mut hits);
            let crashed: Vec<_> = report
                .adoption_windows()
                .into_iter()
                .filter(|w| w.crashed.is_some())
                .collect();
            if !crashed.is_empty() {
                hits.push(("crash in an adoption", format!("{crashed:?}")));
                if let Some(violation) = violation {
                    hits.push((
                        "caught, crashed in an adoption",
                        format!("{violation} {crashed:?}"),
                    ));
                }
            }
            hits
        },
    );
}

#[test]
fn g_log() {
    search("log", 0, &["caught: follower log"], |seed, before| {
        let report = raft::run(
            seed,
            arm(Variants::from(Variant::FollowerNeverCompacts), before),
        );
        let mut hits = Hits::new();
        caught(&report, &mut hits);
        let (longest, server) = report.largest_follower_log();
        if longest > raft::FOLLOWER_LOG_BOUND {
            hits.push((
                "log past the bound",
                format!("{longest} on server {server}"),
            ));
        }
        hits
    });
}

#[test]
fn h_timers() {
    search("timers", 0, &["caught: timers"], |seed, before| {
        let report = raft::run(
            seed,
            arm(Variants::from(Variant::ResetTimerOnAnyRpc), before),
        );
        let mut hits = Hits::new();
        caught(&report, &mut hits);
        let gaps = report.timer_gaps(TimerResets::ALL);
        if !gaps.is_empty() {
            hits.push((
                "timer gaps",
                format!("{} first {}", gaps.len(), gaps[0].violation()),
            ));
        }
        hits
    });
}

fn wedge(family: &str, variants: Variants) {
    search(
        family,
        0,
        &["stale and uncounted", "index taken twice"],
        |seed, before| {
            let report = raft::run(seed, arm(variants, before));
            let mut hits = Hits::new();
            caught(&report, &mut hits);
            let stale: Vec<u64> = (1..=raft::SERVERS)
                .filter(|s| report.stale_progress(*s).is_some())
                .collect();
            let uncounted = report.uncounted_after_heal();
            let detail = format!("stale {stale:?} uncounted {uncounted:?}");
            if !stale.is_empty() {
                hits.push(("stale", detail.clone()));
            }
            if !uncounted.is_empty() {
                hits.push(("uncounted", detail.clone()));
            }
            if stale.iter().any(|s| uncounted.contains(s)) {
                hits.push(("stale and uncounted", detail.clone()));
            }
            if uncounted.len() > 1 {
                hits.push(("two uncounted", detail));
            }
            let again = twice(&report.snapshot_takes());
            if !again.is_empty() {
                hits.push((
                    "index taken twice",
                    format!("{} first {:?}", again.len(), again[0]),
                ));
            }
            let under = report.retakes_under_streams();
            if !under.is_empty() {
                hits.push(("taken again under a stream", format!("{}", under.len())));
            }
            if under.iter().any(|r| !r.installed_after) {
                hits.push((
                    "under a stream that never ends",
                    format!("{}", under.iter().filter(|r| !r.installed_after).count()),
                ));
            }
            hits
        },
    );
}

#[test]
fn i_ignore() {
    wedge("ignore", Variants::from(Variant::IgnoreIncarnation));
}

#[test]
fn j_shared() {
    wedge("shared", Variants::from(Variant::SharedSnapshotDir));
}

#[test]
fn k_pair() {
    wedge(
        "pair",
        Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]),
    );
}

#[test]
fn l_directed() {
    search(
        "directed",
        0,
        &["one received", "straddles and none received"],
        |seed, before| {
            let report = raft::run_with(
                seed,
                raft::Schedule::term_raise_behind_a_step(8),
                arm(Variants::default(), before),
            );
            let mut hits = Hits::new();
            caught(&report, &mut hits);
            let received = report.isolation_received_straddles();
            let straddles = report.isolation_term_straddles();
            if !received.is_empty() {
                hits.push(("received", format!("{}", received.len())));
            }
            if let [only] = received.as_slice() {
                hits.push(("one received", format!("{only:?}")));
            }
            if !straddles.is_empty() {
                hits.push(("straddles", format!("{}", straddles.len())));
                if received.is_empty() {
                    hits.push((
                        "straddles and none received",
                        format!("{} first {:?}", straddles.len(), straddles[0]),
                    ));
                }
            }
            hits
        },
    );
}

/// The shape that the test of D-103 builds its cases from, found as that test finds it.
fn shape(seed: u64, before: bool) -> Hits {
    let cluster = raft::Cluster::Node;
    let report = membership::run_on(cluster, seed, arm(Variants::default(), before));
    let mut hits = Hits::new();
    if let Err(violation) = report.check() {
        hits.push(("caught", violation));
    }
    if !report.uniform() {
        return hits;
    }
    hits.push(("uniform", String::new()));
    let (ran, heal, key_range) = (&report.records, report.last_heal, cluster.key_range());
    let answered = |client: u64, seq: u64| {
        ran.iter().any(|r| matches!(r.event, TraceEvent::ClientReturn { client: c, seq: s, .. } if c == client && s == seq))
    };
    let found = report
        .ranges()
        .into_iter()
        .filter_map(|range| {
            let mut reads = Vec::new();
            for (i, record) in ran.iter().enumerate() {
                if let TraceEvent::ClientInvoke { client, seq, op } = &record.event
                    && record.at >= heal
                    && key_range(op.key()) == range
                {
                    if op.is_write() {
                        let all = reads.iter().all(|&(c, s)| answered(c, s));
                        return (!reads.is_empty() && all).then_some((
                            range,
                            i,
                            reads.len(),
                            record.at,
                        ));
                    }
                    reads.push((*client, *seq));
                }
            }
            None
        })
        .max_by_key(|&(_, cut, ..)| cut);
    if let Some((range, _, reads, at)) = found {
        hits.push((
            "shape",
            format!("range {range}, {reads} reads, its first write at {at:?}, healed at {heal:?}"),
        ));
    }
    hits
}

#[test]
fn m_shape() {
    search("shape", 1969, &["shape"], shape);
    search("shape", 0, &["shape"], shape);
}
