//! Temporary, never committed: what the pinned seeds of one group of servers do on the tree as it
//! stands ("now"), on main ("before") and with one rule alone, and which seeds show the
//! situations that they were pinned for.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_raft::store::LOST_STATE;
use ananke_sim::raft::{self, RecordTime, Report, TimerResets};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;
use ananke_sim::{membership, sweep};
use moirae_trace::trace_hash;

/// The tree as it stands, the runs before D-249 and D-250, and those with one rule alone.
const ARMS: [&str; 5] = ["now", "before", "client", "takes", "handover"];
/// The two arms of a search.
const TWO: [&str; 2] = ["now", "before"];
const MARK: &str = "the RAFT-STORE marker says this store lost state";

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

/// The cores' set of an arm, with every rule of D-250 off that is not on in it.
fn arm(variants: Variants, arm: &str) -> Variants {
    let mut set = variants;
    if matches!(arm, "before" | "client" | "handover") {
        set = set.with(Variant::TakesWhileItStreams);
    }
    if matches!(arm, "before" | "client" | "takes") {
        set = set.with(Variant::WritesDuringAHandOver);
    }
    set
}

fn client(arm: &str) -> RangeVariants {
    if matches!(arm, "now" | "client") {
        return RangeVariants::correct();
    }
    RangeVariants::correct()
        .with(RangeVariant::ClientTakesAnyRefusal)
        .with(RangeVariant::SpanBeforeRecord)
}

fn go_with(seed: u64, schedule: raft::Schedule, variants: Variants, which: &str) -> Report {
    raft::run_on(
        raft::Cluster::OneGroup,
        seed,
        schedule,
        arm(variants, which),
        NodeVariants::correct(),
        client(which),
    )
}

fn go(seed: u64, variants: Variants, which: &str) -> Report {
    go_with(seed, raft::Schedule::draw(seed), variants, which)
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
    let lost = records.iter().position(|r| refused(r, server, LOST_STATE))?;
    records[..lost]
        .iter()
        .any(|r| on(r, server) && matches!(r.event, TraceEvent::EngineQuiesced { .. }))
        .then_some(())?;
    let restarted = lost
        + records[lost..].iter().position(
            |r| matches!(r.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == server),
        )?;
    let again = restarted + records[restarted..].iter().position(|r| refused(r, server, why))?;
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
            let gets = ops.iter().filter(|op| matches!(op.op, ClientOp::Get { .. })).count();
            (String::from_utf8_lossy(&key).into_owned(), ops.len(), gets, most)
        })
        .collect()
}

fn twice(takes: &[raft::SnapshotTake]) -> Vec<(u64, u64, Instant)> {
    takes
        .iter()
        .enumerate()
        .filter(|(n, t)| takes[..*n].iter().any(|e| e.server == t.server && e.index == t.index))
        .map(|(_, t)| (t.server, t.index, t.at))
        .collect()
}

fn facts(tag: &str, report: &Report) {
    let p = |what: &str, text: String| println!("F {tag} | {what} | {}", cut(text, 900));
    p("check", format!("{:?}", report.check().err()));
    p("ends", format!("uniform {} majority up {} last heal {:?} last record {:?}", report.uniform(), report.majority_up(), report.last_heal, report.records.last().map(|r| r.at)));
    let takes = report.snapshot_takes();
    let again = twice(&takes);
    p("takes", format!("{} twice {} first {:?}", takes.len(), again.len(), again.first()));
    let under = report.retakes_under_streams();
    let never: Vec<_> = under.iter().filter(|r| !r.installed_after).collect();
    p("under streams", format!("{} never installed after {} first {:?}", under.len(), never.len(), never.first().copied().or(under.first())));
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
    p("uncounted", format!("{:?} leader at the last heal {:?}", report.uncounted_after_heal(), report.leader_at_last_heal()));
    let refusals: Vec<String> = report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::RaftRefused { server, reason } => Some(format!("({server}, {:?}, {})", r.at, cut(reason.clone(), 70))),
            _ => None,
        })
        .collect();
    p("refusals", format!("{} {}", refusals.len(), refusals.join(" ")));
    let lost: Vec<String> = report
        .records
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::SstDropped { number, .. } => Some(format!("({:?}, {:?}, dropped {number})", r.node, r.at)),
            TraceEvent::EngineQuiesced { .. } => Some(format!("({:?}, {:?}, quiesced)", r.node, r.at)),
            _ => None,
        })
        .collect();
    p("lost", format!("{} {}", lost.len(), lost.join(" ")));
    p("refused crashes", format!("{} restarts after a loss {:?}", crashes_while_refused(report), report.restarts_after_lost_state_refusal()));
    let adoptions = report.adoption_windows();
    p("adoptions", format!("{} crashed in {:?}", adoptions.len(), adoptions.iter().filter(|w| w.crashed.is_some()).collect::<Vec<_>>()));
    let gaps = report.timer_gaps(TimerResets::ALL);
    let without = report.timer_gaps(TimerResets::WITHOUT_ADOPTION);
    p("timer gaps", format!("{} without the adoption's arm {} rescued by it {:?} with an adoption {} first {:?}", gaps.len(), without.len(), report.timer_gaps_rescued_by_adoption(), gaps.iter().filter(|g| g.adoptions > 0).count(), gaps.first().map(|g| g.violation())));
    p("durable gaps", format!("{}", report.timer_gaps_by(TimerResets::ALL, RecordTime::Durable).len()));
    p("log", format!("{:?}", report.largest_follower_log()));
    p("windows", format!("{:?}", windows(report)));
    let lost: Vec<String> = report
        .records
        .iter()
        .filter(|r| matches!(&r.event, TraceEvent::RaftQuorumLost { uncounted, .. } if !uncounted.is_empty()))
        .map(|r| format!("{:?} {:?}", r.at, r.event))
        .collect();
    p("quorum lost with one uncounted", format!("{} {}", lost.len(), lost.join(" ")));
    p("isolations", format!("{:?}", report.isolations));
    let straddles = report.isolation_term_straddles();
    p("straddles", format!("{} first {:?}", straddles.len(), straddles.first()));
    let received = report.isolation_received_straddles();
    p("received", format!("{} first {:?}", received.len(), received.first()));
    p("durable pre-vote", format!("{:?}", report.isolation_keeps_the_term_by(RecordTime::Durable).err()));
    p("match starts", format!("{:?}", raft::match_starts_are_first_rises(&report.records).err()));
}

/// Where the two arms' runs part.
fn parts(tag: &str, now: &Report, before: &Report) {
    let at = now.records.iter().zip(&before.records).position(|(a, b)| a != b);
    let Some(at) = at else {
        println!("P {tag} | the records are the same, {} and {}", now.records.len(), before.records.len());
        return;
    };
    for back in (0..3).rev() {
        let i = at.saturating_sub(back);
        println!("P {tag} | record {i} now {}", cut(format!("{:?}", now.records[i]), 420));
        if back == 0 {
            println!("P {tag} | record {i} before {}", cut(format!("{:?}", before.records[i]), 420));
        }
    }
}

fn both(name: &str, seed: u64, variants: Variants, directed: bool) {
    let runs = ARMS.map(|which| {
        let report = if directed {
            go_with(seed, raft::Schedule::term_raise_behind_a_step(8), variants, which)
        } else {
            go(seed, variants, which)
        };
        facts(&format!("{seed} {name} {which}"), &report);
        report
    });
    for (which, run) in ARMS.iter().zip(&runs) {
        if *which != "before" {
            parts(&format!("{seed} {name} {which}"), run, &runs[1]);
        }
    }
}
/// The takes and streams of seed 680 around index 117, beside what the core prints of them.
fn six_eighty(name: &str, set: Variants) {
    println!("G {name} begins");
    let report = go(680, set, "now");
    println!("G {name} retakes {:?}", report.retakes_under_streams());
    for take in report.snapshot_takes() {
        if (100..=130).contains(&take.index) {
            println!("G {name} take {take:?}");
        }
    }
    let (from, until) = (Instant::from_nanos(5_300_000_000), Instant::from_nanos(6_300_000_000));
    for r in report.records.iter().filter(|r| r.at >= from && r.at <= until) {
        let text = format!("{:?}", r.event);
        if ["RaftSnapshotStreams", "RaftSnapshotResumed", "RaftSnapshotTak", "RaftLeader", "NodeRestarted", "NodeCrashed", "RaftInstall", "RaftRefused"].iter().any(|k| text.starts_with(k)) {
            println!("G {name} {:?} {:?} {}", r.at, r.node, cut(text, 200));
        }
    }
}

#[test]
fn a_680() {
    six_eighty("shared", Variants::from(Variant::SharedSnapshotDir));
    six_eighty("pair", Variants::of(&[Variant::IgnoreIncarnation, Variant::SharedSnapshotDir]));
}

/// D-050's situation on the directed schedule, with each rule alone switched off, and each alone on.
#[test]
fn b_rates() {
    use Variant::{TakesWhileItStreams as T, WritesDuringAHandOver as H};
    let (none, client_off) = (RangeVariants::correct(), client("before"));
    let arms: [(&str, Variants, RangeVariants); 6] = [
        ("client-off", Variants::default(), client_off),
        ("takes-off", Variants::from(T), none),
        ("handover-off", Variants::from(H), none),
        ("client-alone", Variants::of(&[T, H]), none),
        ("takes-alone", Variants::from(H), client_off),
        ("handover-alone", Variants::from(T), client_off),
    ];
    for (name, set, rules) in arms {
        let runs = sweep(1000, |seed| {
            let report = raft::run_on(raft::Cluster::OneGroup, seed, raft::Schedule::term_raise_behind_a_step(8), set, NodeVariants::correct(), rules);
            let received = report.isolation_received_straddles();
            let asked = report.records.iter().filter(|r| format!("{:?}", r.event).starts_with("RaftHandOver ")).count();
            (seed, received.len(), report.isolation_term_straddles().len(), asked, report.check().err())
        });
        let hits: Vec<u64> = runs.iter().filter(|r| r.1 > 0).map(|r| r.0).collect();
        let straddles = runs.iter().filter(|r| r.2 > 0).count();
        let rises: usize = runs.iter().map(|r| r.2).sum();
        let asked: usize = runs.iter().map(|r| r.3).sum();
        println!("B {name}: received {} straddles {straddles} rises {rises} hand-overs {asked} first {:?}", hits.len(), &hits[..hits.len().min(12)]);
        for run in runs.iter().filter(|r| r.4.is_some()).take(5) {
            println!("B {name}: caught {run:?}");
        }
    }
}

#[test]
fn c_details() {
    let report = go(2605, Variants::from(Variant::ResetTimerOnAnyRpc), "now");
    for gap in report.timer_gaps(TimerResets::ALL) {
        println!("T gap server {} since {:?} at {:?} adoptions {} | {}", gap.server, gap.since, gap.at, gap.adoptions, gap.violation());
    }
    println!("T impaired {:?} majority up {} check {:?}", report.impaired_voters(), report.majority_up(), report.check().err());
    for (name, set) in [("refusal", Variants::from(Variant::RefusalNotDurable)), ("correct", Variants::default())] {
        facts(&format!("574 {name} now"), &go(574, set, "now"));
    }
    for seed in [320, 480, 808, 818] {
        facts(&format!("{seed} never now"), &go(seed, Variants::from(Variant::FollowerNeverCompacts), "now"));
        facts(&format!("{seed} correct now"), &go(seed, Variants::default(), "now"));
    }
    for seed in [1, 4, 24, 29] {
        facts(&format!("{seed} correct now"), &go(seed, Variants::default(), "now"));
    }
}
