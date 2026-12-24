//! Temporary, never committed: what the review of the repair asks of the timer check.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::time::Duration;

use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{Instant, NodeId, RangeRemovedCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_sim::raft::{self, Cluster, TimerResets};
use ananke_sim::{membership, seeds, shard, sweep};
use moirae_sched::Policy;

const R: u64 = 2;

fn ms(millis: u64) -> Instant {
    Instant::from_nanos(millis * 1_000_000)
}

fn header(ppm: i64) -> RunHeader {
    let mut config = SimConfig::new(0);
    config.policy = Some(Policy::Uniform);
    let mut sim = Sim::new(config);
    for _ in 0..3 {
        sim.add_node_with_clock(0, ppm);
    }
    sim.run_header()
}

fn rec(decided: u64, at: u64, node: Option<u32>, event: TraceEvent) -> TraceRecord {
    TraceRecord {
        at: ms(at),
        decided: ms(decided),
        node: node.map(NodeId::new),
        event,
    }
}

fn on(at: u64, event: TraceEvent) -> TraceRecord {
    rec(at, at, Some(1), event)
}

fn quiet(at: u64) -> TraceRecord {
    rec(at, at, None, TraceEvent::TimeAdvanced { to: ms(at) })
}

fn role(role: &'static str) -> TraceEvent {
    TraceEvent::RaftTerm {
        server: 1,
        range: R,
        term: 1,
        role,
        received: None,
    }
}

fn held() -> TraceEvent {
    TraceEvent::RangeCollectionHeld {
        server: 1,
        range: R,
    }
}

fn let_go() -> TraceEvent {
    TraceEvent::RangeCollectionReleased {
        server: 1,
        range: R,
    }
}

fn removed() -> TraceEvent {
    TraceEvent::RangeRemoved {
        range: R,
        generation: 1,
        incarnation: 1,
        cause: RangeRemovedCause::Collected,
        kept: None,
    }
}

/// The gaps, as (since, at, held) in ms.
fn gaps(ppm: i64, records: &[TraceRecord], resets: TimerResets) -> Vec<(u128, u128, bool)> {
    let of = |at: Instant| at.duration_since(Instant::ZERO).as_millis();
    raft::Report::over_the_trace(0, header(ppm), records.to_vec())
        .timer_gaps(resets)
        .iter()
        .map(|gap| (of(gap.since), of(gap.at), gap.held))
        .collect()
}

#[test]
fn zz_hand() {
    let all = |ppm, records: Vec<TraceRecord>| gaps(ppm, &records, TimerResets::ALL);
    let start = || on(0, role("follower"));
    // An install's hold: decided at 300 ms, its switch traced at 520 ms. Nothing gives the core
    // back after that.
    let read_back = TraceEvent::RaftSnapshotState {
        server: 1,
        range: R,
        last_index: 9,
        last_term: 1,
        applied: 9,
        user_keys: 0,
        user_digest: 0,
        log_keys: 0,
    };
    let completed = TraceEvent::RaftSnapshot {
        server: 1,
        range: R,
        last_index: 9,
        last_term: 1,
        taken: false,
    };
    let switched = vec![
        start(),
        rec(520, 520, Some(1), read_back),
        rec(300, 520, Some(1), completed),
        quiet(970),
        quiet(5_000),
        quiet(60_000),
    ];
    println!(
        "HAND install switched at 520 ms, the core never given back, to 60 s: {:?}",
        all(0, switched.clone())
    );
    println!(
        "HAND the same without D-091's arm: {:?}",
        gaps(0, &switched, TimerResets::WITHOUT_LIVE_INSTALL)
    );
    println!(
        "HAND the same install with no record at all: {:?}",
        all(0, vec![start(), quiet(970), quiet(60_000)])
    );
    // Two holds of a collection.
    println!(
        "HAND let go at 310, held again at 700 and never ended: {:?}",
        all(
            0,
            vec![
                start(),
                on(300, held()),
                on(310, let_go()),
                on(700, held()),
                quiet(1_050),
                quiet(1_110),
                quiet(60_000)
            ]
        )
    );
    println!(
        "HAND let go and held again at 310, never ended: {:?}",
        all(
            0,
            vec![
                start(),
                on(300, held()),
                on(310, let_go()),
                on(310, held()),
                quiet(700),
                quiet(711)
            ]
        )
    );
    println!(
        "HAND held at 300, no end, held again at 50000 and deleted at 50010: {:?}",
        all(
            0,
            vec![
                start(),
                on(300, held()),
                quiet(720),
                quiet(40_000),
                on(50_000, held()),
                on(50_010, removed()),
                quiet(60_000)
            ]
        )
    );
    // The clocks.
    for (ppm, bound) in [(250_000, 320), (-200_000, 500), (0, 400)] {
        println!(
            "HAND {ppm} ppm, the bound is {bound}: at the bound {:?}, 1 ms past it {:?}, ended 1 ms past it {:?}",
            all(ppm, vec![start(), on(100, held()), quiet(100 + bound)]),
            all(ppm, vec![start(), on(100, held()), quiet(101 + bound)]),
            all(
                ppm,
                vec![
                    start(),
                    on(100, held()),
                    quiet(101 + bound),
                    on(101 + bound, removed()),
                    quiet(5_000)
                ]
            )
        );
    }
    // Who holds the replica's core.
    let reseeded = TraceEvent::RaftReseeded {
        server: 1,
        range: R,
    };
    println!(
        "HAND a re-seeded replica in a hold without end: {:?}",
        all(
            0,
            vec![start(), on(0, reseeded), on(300, held()), quiet(710)]
        )
    );
    println!(
        "HAND a leader in a hold without end: {:?}",
        all(0, vec![on(0, role("leader")), on(300, held()), quiet(710)])
    );
    println!(
        "HAND no term of the replica was traced: {:?}",
        all(0, vec![on(300, held()), quiet(710)])
    );
    // A crash inside.
    let crash = |at| {
        rec(
            at,
            at,
            None,
            TraceEvent::NodeCrashed {
                node: NodeId::new(1),
            },
        )
    };
    println!(
        "HAND a crash 401 ms into a hold: {:?}",
        all(
            0,
            vec![start(), on(300, held()), quiet(701), crash(701), quiet(900)]
        )
    );
}

struct Hold {
    server: u64,
    range: u64,
    since: Instant,
    until: Instant,
    ended: bool,
}

fn collections(records: &[TraceRecord]) -> Vec<Hold> {
    let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut holds = Vec::new();
    let mut end = Instant::ZERO;
    for record in records {
        end = record.at;
        let key = match &record.event {
            TraceEvent::RangeCollectionHeld { server, range } => {
                assert!(
                    open.insert((*server, *range), record.at).is_none(),
                    "held twice"
                );
                continue;
            }
            TraceEvent::RangeCollectionReleased { server, range } => (*server, *range),
            TraceEvent::RangeRemoved { range, .. } => {
                (u64::from(record.node.expect("a node").get()), *range)
            }
            _ => continue,
        };
        if let Some(since) = open.remove(&key) {
            holds.push(Hold {
                server: key.0,
                range: key.1,
                since,
                until: record.at,
                ended: true,
            });
        }
    }
    holds.extend(open.into_iter().map(|((server, range), since)| Hold {
        server,
        range,
        since,
        until: end,
        ended: false,
    }));
    holds
}

/// The lengths of the holds of the live installs that ended, by the switch or the release.
fn installs(records: &[TraceRecord]) -> Vec<Duration> {
    let mut lengths = Vec::new();
    for (index, record) in records.iter().enumerate() {
        let ends = match &record.event {
            TraceEvent::RaftSnapshotReleased { .. } => true,
            TraceEvent::RaftSnapshot {
                taken: false,
                server,
                range,
                ..
            } => {
                index > 0
                    && records[index - 1].at == record.at
                    && matches!(&records[index - 1].event, TraceEvent::RaftSnapshotState { server: s, range: g, .. } if (s, g) == (server, range))
            }
            _ => false,
        };
        if ends {
            lengths.push(record.at.duration_since(record.decided));
        }
    }
    lengths
}

fn say(what: &str, mut lengths: Vec<(Duration, u64)>) {
    lengths.sort();
    let over = |millis: u64| {
        lengths
            .iter()
            .filter(|(l, _)| *l > Duration::from_millis(millis))
            .count()
    };
    let top: Vec<_> = lengths.iter().rev().take(4).collect();
    println!(
        "LENGTHS {what}: {} holds, past 100 ms {}, past 200 ms {}, past 314 ms {}, past 400 ms {}, the longest with their seeds {top:?}",
        lengths.len(),
        over(100),
        over(200),
        over(314),
        over(400)
    );
}

#[test]
fn zz_install_holds() {
    let sharded = sweep(seeds(), |seed| {
        let lengths = installs(&shard::run(seed).checked.records);
        lengths.into_iter().map(|l| (l, seed)).collect::<Vec<_>>()
    });
    say("installs of the sharded sweep", sharded.concat());
    let member = sweep(seeds(), |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::default());
        let held = |l: Duration| (l, seed);
        let mine: Vec<_> = installs(&report.records).into_iter().map(held).collect();
        let gone = collections(&report.records);
        let open = gone.iter().filter(|h| !h.ended).count();
        let theirs: Vec<_> = gone
            .iter()
            .map(|h| held(h.until.duration_since(h.since)))
            .collect();
        (mine, theirs, open)
    });
    say(
        "installs of membership on the node",
        member.iter().flat_map(|m| m.0.clone()).collect(),
    );
    say(
        "collections of membership on the node",
        member.iter().flat_map(|m| m.1.clone()).collect(),
    );
    println!(
        "LENGTHS open at the end of a membership run: {}",
        member.iter().map(|m| m.2).sum::<usize>()
    );
}

/// The correct node on a slower disk: what the check says of the whole run, and of the same run
/// where it ends, or the node crashes, two milliseconds past the bound inside a hold.
#[test]
fn zz_slow_disk() {
    for latency in [2, 5, 10, 20] {
        membership::ZZ_LATENCY_MS.store(latency, Ordering::Relaxed);
        let rows = sweep(seeds(), |seed| {
            let report = membership::run_on(Cluster::Node, seed, Variants::default());
            let holds = collections(&report.records);
            let longest = holds.iter().map(|h| h.until.duration_since(h.since)).max();
            let whole = report.judged().err();
            let mut cut = Vec::new();
            if report.uniform() {
                for hold in &holds {
                    let stop = hold
                        .since
                        .checked_add(Duration::from_millis(402))
                        .expect("a time");
                    if !hold.ended || hold.until <= stop {
                        continue;
                    }
                    let before: Vec<_> = report
                        .records
                        .iter()
                        .take_while(|r| r.at <= stop)
                        .cloned()
                        .collect();
                    let mut crashed = before.clone();
                    crashed.push(TraceRecord {
                        at: stop,
                        decided: stop,
                        node: None,
                        event: TraceEvent::NodeCrashed {
                            node: NodeId::new(u32::try_from(hold.server).expect("small")),
                        },
                    });
                    let blames = |records: Vec<TraceRecord>| {
                        raft::Report::over_the_trace(seed, report.run.clone(), records)
                            .timer_gaps(TimerResets::ALL)
                            .iter()
                            .any(|gap| {
                                gap.held && (gap.server, gap.range) == (hold.server, hold.range)
                            })
                    };
                    let verdict =
                        raft::Report::over_the_trace(seed, report.run.clone(), before.clone())
                            .judged(&BTreeSet::new())
                            .err();
                    cut.push((blames(before), blames(crashed), verdict));
                }
            }
            (holds.len(), longest, whole, cut)
        });
        let cut: Vec<_> = rows.iter().flat_map(|r| r.3.iter()).collect();
        let words = cut
            .iter()
            .find_map(|c| c.2.clone().filter(|v| v.contains("has held the core")));
        println!(
            "SLOW up to {latency} ms: {} runs, {} holds, the longest {:?}; the whole runs that the check fails {} ({:?}); holds of uniform runs past 402 ms that end {}, of them blamed where the run ends inside {}, where the node crashes inside {}; {words:?}",
            rows.len(),
            rows.iter().map(|r| r.0).sum::<usize>(),
            rows.iter().filter_map(|r| r.1).max(),
            rows.iter().filter(|r| r.2.is_some()).count(),
            rows.iter().find_map(|r| r.2.clone()),
            cut.len(),
            cut.iter().filter(|c| c.0).count(),
            cut.iter().filter(|c| c.1).count(),
        );
    }
}

/// With the plant that never gives an installed core back: which replicas have a switch and no
/// restatement after it, and what says so.
#[test]
fn zz_switched_lost() {
    let rows = sweep(seeds(), |seed| {
        let report = shard::run(seed);
        let records = &report.checked.records;
        let end = records.last().expect("a trace").at;
        let mut stuck: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let mut longest = Duration::ZERO;
        for (index, record) in records.iter().enumerate() {
            match &record.event {
                TraceEvent::RaftSnapshot {
                    taken: false,
                    server,
                    range,
                    ..
                } if index > 0
                    && records[index - 1].at == record.at
                    && matches!(
                        records[index - 1].event,
                        TraceEvent::RaftSnapshotState { .. }
                    )
                    && record.decided < record.at =>
                {
                    stuck.insert((*server, *range), record.decided);
                }
                TraceEvent::RaftRecovered { server, range, .. } => {
                    if let Some(since) = stuck.remove(&(*server, *range)) {
                        longest = longest.max(record.at.duration_since(since));
                    }
                }
                TraceEvent::NodeCrashed { node } => {
                    let server = u64::from(node.get());
                    stuck.retain(|&(s, _), since| {
                        if s == server {
                            longest = longest.max(record.at.duration_since(*since));
                        }
                        s != server
                    });
                }
                _ => {}
            }
        }
        for since in stuck.values() {
            longest = longest.max(end.duration_since(*since));
        }
        let first = report
            .check()
            .err()
            .map(|e| e.chars().take(70).collect::<String>());
        let gaps = report.checked.timer_gaps(TimerResets::ALL);
        let named = gaps
            .iter()
            .filter(|g| stuck.contains_key(&(g.server, g.range)))
            .count();
        (stuck.len(), longest, first, named, report.checked.uniform())
    });
    let with: Vec<_> = rows.iter().filter(|r| r.0 > 0).collect();
    let mut words: BTreeMap<String, usize> = BTreeMap::new();
    for row in &with {
        let said = row.2.clone().unwrap_or_else(|| "nothing".to_owned());
        let said: String = said
            .split(": ")
            .take(2)
            .collect::<Vec<_>>()
            .join(": ")
            .chars()
            .filter(|c| !c.is_ascii_digit())
            .collect();
        *words.entry(said).or_default() += 1;
    }
    println!(
        "SWITCHED {} runs, {} with a replica whose switch is traced and whose core is not back at the end; the longest such hold {:?}; the timer check names it on {}; the first violation there: {words:?}",
        rows.len(),
        with.len(),
        rows.iter().map(|r| r.1).max(),
        with.iter().filter(|r| r.3 > 0).count(),
    );
}

/// The whole runs of the correct node that the check fails on a slower disk: what cut the hold.
#[test]
fn zz_slow_whole() {
    for latency in [3, 4, 5, 10, 20] {
        membership::ZZ_LATENCY_MS.store(latency, Ordering::Relaxed);
        let rows = sweep(seeds(), |seed| {
            let report = membership::run_on(Cluster::Node, seed, Variants::default());
            let holds = collections(&report.records);
            let longest = holds.iter().map(|h| h.until.duration_since(h.since)).max();
            let past = holds
                .iter()
                .filter(|h| h.until.duration_since(h.since) > Duration::from_millis(400))
                .count();
            let open = holds.iter().filter(|h| !h.ended).count();
            let mut said = Vec::new();
            if let Err(violation) = report.judged() {
                let end = report.records.last().expect("a trace").at;
                for hold in holds.iter().filter(|h| !h.ended) {
                    let mine = |r: &&TraceRecord| {
                        r.at >= hold.since
                            && r.node.is_some_and(|n| u64::from(n.get()) == hold.server)
                    };
                    let stops: Vec<String> = report
                        .records
                        .iter()
                        .filter(|r| r.at >= hold.since)
                        .filter(|r| match &r.event {
                            TraceEvent::RaftServerFailed { server, .. } => *server == hold.server,
                            TraceEvent::NodeCrashed { node } => {
                                u64::from(node.get()) == hold.server
                            }
                            _ => false,
                        })
                        .map(|r| {
                            format!("{:?} {:?}", r.at, r.event)
                                .chars()
                                .take(160)
                                .collect()
                        })
                        .collect();
                    let last = report.records.iter().filter(mine).last().map(|r| r.at);
                    let spans = report
                        .records
                        .iter()
                        .filter(mine)
                        .filter(|r| matches!(r.event, TraceEvent::SpanInstalled { .. }))
                        .count();
                    said.push(format!(
                        "seed {seed}: server {} range {} held at {:?}, the run ends at {end:?}, the node's last record {last:?}, switches inside {spans}, stops {stops:?}; the scenario's own check {:?}",
                        hold.server, hold.range, hold.since,
                        report.check().err().map(|e| e.chars().take(110).collect::<String>())
                    ));
                }
                said.push(violation.chars().take(140).collect());
            }
            (holds.len(), longest, past, open, said)
        });
        println!(
            "WHOLE up to {latency} ms: {} runs, {} holds, the longest {:?}, past 400 ms {}, open at the end {}, runs that the check fails {}",
            rows.len(),
            rows.iter().map(|r| r.0).sum::<usize>(),
            rows.iter().filter_map(|r| r.1).max(),
            rows.iter().map(|r| r.2).sum::<usize>(),
            rows.iter().map(|r| r.3).sum::<usize>(),
            rows.iter().filter(|r| !r.4.is_empty()).count()
        );
        for line in rows.iter().flat_map(|r| &r.4).take(12) {
            println!("WHOLE   {line}");
        }
    }
}
