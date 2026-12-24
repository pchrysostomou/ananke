//! Temporary, never committed: what the third review asks of the timer check.
use std::time::Duration;

use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use bytes::Bytes;
use ananke_env::{Instant, NodeId, RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::core::Variants;
use ananke_sim::raft::{self, Cluster, RecordTime, TimerResets};
use ananke_sim::{membership, seeds, sweep};
use moirae_sched::Policy;

type Gap = (u64, u64, u128, u128, bool);

fn ms(millis: u64) -> Instant {
    Instant::from_nanos(millis * 1_000_000)
}

fn header(clocks: [i64; 3]) -> RunHeader {
    let mut config = SimConfig::new(0);
    config.policy = Some(Policy::Uniform);
    let mut sim = Sim::new(config);
    for ppm in clocks {
        sim.add_node_with_clock(0, ppm);
    }
    sim.run_header()
}

fn rec(decided: u64, at: u64, node: Option<u64>, event: TraceEvent) -> TraceRecord {
    TraceRecord {
        at: ms(at),
        decided: ms(decided),
        node: node.map(|n| NodeId::new(n as u32)),
        event,
    }
}

fn q(at: u64) -> TraceRecord {
    rec(at, at, None, TraceEvent::TimeAdvanced { to: ms(at) })
}

fn t(at: u64, server: u64, range: u64) -> TraceRecord {
    let event = TraceEvent::RaftTerm { server, range, term: 1, role: "follower", received: None };
    rec(at, at, Some(server), event)
}

fn h(at: u64, server: u64, range: u64) -> TraceRecord {
    rec(at, at, Some(server), TraceEvent::RangeCollectionHeld { server, range })
}

fn l(at: u64, server: u64, range: u64) -> TraceRecord {
    rec(at, at, Some(server), TraceEvent::RangeCollectionReleased { server, range })
}

fn d(at: u64, server: u64, range: u64) -> TraceRecord {
    let event = TraceEvent::RangeRemoved {
        range,
        generation: 1,
        incarnation: 1,
        cause: RangeRemovedCause::Collected,
        kept: None,
    };
    rec(at, at, Some(server), event)
}

fn c(at: u64, server: u64) -> TraceRecord {
    rec(at, at, None, TraceEvent::NodeCrashed { node: NodeId::new(server as u32) })
}

fn made(at: u64, server: u64, range: u64) -> TraceRecord {
    let event = TraceEvent::RangeCreated {
        range,
        cause: RangeCause::Snapshot,
        parent: None,
        start: Bytes::new(),
        end: Bytes::new(),
        generation: 2,
        voters: vec![1, 2, 3],
        floor_index: 1,
        floor_term: 1,
        incarnation: 2,
    };
    rec(at, at, Some(server), event)
}

/// An install's hold: taken at `decided`, switched at `at`, the core back at the same instant.
fn installed(decided: u64, at: u64, server: u64, range: u64) -> Vec<TraceRecord> {
    let state = TraceEvent::RaftSnapshotState {
        server,
        range,
        last_index: 9,
        last_term: 1,
        applied: 9,
        user_keys: 0,
        user_digest: 0,
        log_keys: 0,
    };
    let done = TraceEvent::RaftSnapshot { server, range, last_index: 9, last_term: 1, taken: false };
    let back = TraceEvent::RaftRecovered {
        server,
        range,
        term: 1,
        applied: 9,
        last_index: 9,
        incarnation: 1,
        state: RecoveredAs::Neither,
    };
    vec![
        rec(at, at, Some(server), state),
        rec(decided, at, Some(server), done),
        rec(at, at, Some(server), back),
    ]
}

/// An install's hold that ends with no switch.
fn install_let_go(decided: u64, at: u64, server: u64, range: u64) -> TraceRecord {
    rec(decided, at, Some(server), TraceEvent::RaftSnapshotReleased { server, range })
}

fn gaps(run: &RunHeader, records: &[TraceRecord], time: RecordTime) -> Vec<Gap> {
    let of = |at: Instant| at.duration_since(Instant::ZERO).as_micros();
    raft::Report::over_the_trace(0, run.clone(), records.to_vec())
        .timer_gaps_by(TimerResets::ALL, time)
        .iter()
        .map(|gap| (gap.server, gap.range, of(gap.since), of(gap.at), gap.held))
        .collect()
}

/// Traces by hand, each with what I expect of it, by both times of a record.
#[test]
fn zz_orders() {
    const A: u64 = 2;
    const B: u64 = 3;
    let gap = |server: u64, range: u64, since: u64, at: u64, held: bool| -> Gap {
        (server, range, u128::from(since) * 1000, u128::from(at) * 1000, held)
    };
    let of = |parts: Vec<Vec<TraceRecord>>| parts.concat();
    let even = [0, 0, 0];
    let cases: Vec<(&str, [i64; 3], Vec<TraceRecord>, Vec<Gap>)> = vec![
        ("crash within the bound between two holds, the second ends", even,
            vec![t(0, 1, A), h(300, 1, A), q(500), c(500, 1), t(600, 1, A), h(700, 1, A), d(710, 1, A), q(1500)], vec![]),
        ("crash past the bound between two holds, the second ends", even,
            vec![t(0, 1, A), h(300, 1, A), q(701), c(710, 1), t(800, 1, A), h(900, 1, A), d(910, 1, A), q(2000)],
            vec![gap(1, A, 300, 701, true)]),
        ("crash between two holds, the second never ends", even,
            vec![t(0, 1, A), h(300, 1, A), c(500, 1), t(600, 1, A), h(700, 1, A), q(1100), q(1101)],
            vec![gap(1, A, 700, 1101, true)]),
        ("crash at the instant of the bound and the next hold there", even,
            vec![t(0, 1, A), h(300, 1, A), q(700), c(700, 1), t(700, 1, A), h(700, 1, A), q(1100), q(1101)],
            vec![gap(1, A, 700, 1101, true)]),
        ("crash of another node between two holds", even,
            vec![t(0, 1, A), h(300, 1, A), c(350, 2), h(600, 1, A), d(610, 1, A), q(1000)], vec![]),
        ("crash of another node in a hold that ends late", even,
            vec![t(0, 1, A), h(300, 1, A), c(350, 2), q(710), d(800, 1, A), q(900)], vec![]),
        ("crash of another node in a hold that nothing ends", even,
            vec![t(0, 1, A), h(300, 1, A), c(350, 2), q(700), q(701)], vec![gap(1, A, 300, 701, true)]),
        ("an install between two holds, within the bound", even,
            of(vec![vec![t(0, 1, A), h(300, 1, A)], installed(400, 500, 1, A), vec![h(650, 1, A), d(660, 1, A), q(1100)]]), vec![]),
        ("an install between two holds, past the bound", even,
            of(vec![vec![t(0, 1, A), h(300, 1, A)], installed(400, 500, 1, A),
                vec![q(701), h(900, 1, A), l(910, 1, A), q(1310), q(1311)]]),
            vec![gap(1, A, 300, 701, true), gap(1, A, 910, 1311, false)]),
        ("an install let go between two holds", even,
            vec![t(0, 1, A), h(300, 1, A), install_let_go(400, 500, 1, A), h(650, 1, A), d(660, 1, A), q(1100)], vec![]),
        ("an install, then a hold let go and one that deletes", even,
            of(vec![vec![t(0, 1, A)], installed(100, 200, 1, A), vec![h(300, 1, A), l(310, 1, A), h(400, 1, A), d(410, 1, A), q(900)]]), vec![]),
        ("two holds that end, an install between them", even,
            of(vec![vec![t(0, 1, A), h(300, 1, A), l(310, 1, A)], installed(350, 500, 1, A), vec![h(600, 1, A), d(610, 1, A), q(1100)]]), vec![]),
        ("a hold at the instant at which an install lets the core go", even,
            vec![t(0, 1, A), install_let_go(100, 300, 1, A), h(300, 1, A), q(700), q(701)], vec![gap(1, A, 300, 701, true)]),
        ("a release that comes late", even,
            vec![t(0, 1, A), h(300, 1, A), q(710), l(5000, 1, A), q(5400), q(5401)], vec![gap(1, A, 5000, 5401, false)]),
        ("two holds, then two releases", even,
            vec![t(0, 1, A), h(300, 1, A), h(600, 1, A), l(610, 1, A), l(620, 1, A), q(1010), q(1011)],
            vec![gap(1, A, 610, 1011, false)]),
        ("the release of the first hold after the second began", even,
            vec![t(0, 1, A), h(300, 1, A), q(710), h(900, 1, A), l(910, 1, A), q(1310), q(1311)],
            vec![gap(1, A, 300, 710, true), gap(1, A, 910, 1311, false)]),
        ("two ranges, the first ends", even,
            vec![t(0, 1, A), t(0, 1, B), h(300, 1, A), h(350, 1, B), d(360, 1, A), q(750), q(751)],
            vec![gap(1, B, 350, 751, true)]),
        ("two ranges, the second ends", even,
            vec![t(0, 1, A), t(0, 1, B), h(300, 1, A), h(350, 1, B), l(360, 1, B), q(700), q(701), q(760), q(761)],
            vec![gap(1, A, 300, 701, true), gap(1, B, 360, 761, false)]),
        ("two ranges, each held twice, in turn", even,
            vec![t(0, 1, A), t(0, 1, B), h(300, 1, A), h(310, 1, B), h(500, 1, A), h(510, 1, B), d(520, 1, A), d(530, 1, B), q(905), q(915)], vec![]),
        ("two servers, a fast clock and a slow one", [250_000, -200_000, 0],
            vec![t(0, 1, A), t(0, 2, A), h(300, 1, A), h(300, 2, A), q(620), q(621), q(800), q(801)],
            vec![gap(1, A, 300, 621, true), gap(2, A, 300, 801, true)]),
        ("made again after a collection, and collected again", even,
            vec![t(0, 1, A), h(300, 1, A), d(310, 1, A), made(5000, 1, A), t(5000, 1, A), h(5100, 1, A), d(5110, 1, A), q(9000)], vec![]),
        ("made again after a collection, then held for good", even,
            vec![t(0, 1, A), h(300, 1, A), d(310, 1, A), made(5000, 1, A), t(5000, 1, A), h(5100, 1, A), q(5500), q(5501)],
            vec![gap(1, A, 5100, 5501, true)]),
        ("a crash cuts the removal's record, made again, collected again", even,
            vec![t(0, 1, A), h(300, 1, A), c(310, 1), made(5000, 1, A), t(5000, 1, A), h(5100, 1, A), d(5110, 1, A), q(9000)], vec![]),
        ("made again, let go once, then held for good", even,
            vec![t(0, 1, A), h(300, 1, A), d(310, 1, A), c(320, 1), made(5000, 1, A), t(5000, 1, A), h(5100, 1, A), l(5110, 1, A), h(5200, 1, A), q(5600), q(5601)],
            vec![gap(1, A, 5200, 5601, true)]),
        ("made again with the removal untraced and no crash", even,
            vec![t(0, 1, A), h(300, 1, A), made(500, 1, A), t(500, 1, A), q(700), q(701)], vec![gap(1, A, 300, 701, true)]),
        ("the next hold is the first record past the bound", even,
            vec![t(0, 1, A), h(300, 1, A), h(800, 1, A), d(810, 1, A), q(900)], vec![]),
        ("the same with the clock's own record at that instant", even,
            vec![t(0, 1, A), h(300, 1, A), q(800), h(800, 1, A), d(810, 1, A), q(900)], vec![gap(1, A, 300, 800, true)]),
        ("the next hold where the bound ends", even,
            vec![t(0, 1, A), h(300, 1, A), q(700), h(700, 1, A), d(710, 1, A), q(900)], vec![]),
        ("a chain of holds, each within the bound of the one before", even,
            vec![t(0, 1, A), h(300, 1, A), q(690), h(690, 1, A), q(1080), h(1080, 1, A), q(1470), h(1470, 1, A), q(1860), d(1870, 1, A), q(2500)], vec![]),
        ("two holds and their end at one instant", even,
            vec![t(0, 1, A), h(300, 1, A), h(300, 1, A), d(300, 1, A), q(900)], vec![]),
        ("held, let go and held for good at one instant", even,
            vec![t(0, 1, A), h(300, 1, A), l(300, 1, A), h(300, 1, A), q(700), q(701)], vec![gap(1, A, 300, 701, true)]),
    ];
    let mut wrong = 0;
    for (what, clocks, records, expected) in &cases {
        for time in [RecordTime::Decided, RecordTime::Durable] {
            let found = gaps(&header(*clocks), records, time);
            let as_expected = found == *expected;
            wrong += usize::from(!as_expected);
            println!("ORDER {} {what} [{time:?}]: {found:?}", if as_expected { "ok" } else { "OTHER" });
        }
    }
    println!("ORDER {} traces by two times, {wrong} not as expected", cases.len());
    assert_eq!(wrong, 0);
}

fn server_of(record: &TraceRecord) -> Option<u64> {
    record.node.map(|n| u64::from(n.get()))
}

/// What comes first after `index` for this replica: its end, its next hold or its node's crash.
fn next_word(records: &[TraceRecord], index: usize, key: (u64, u64)) -> (&'static str, usize) {
    for (i, r) in records.iter().enumerate().skip(index + 1) {
        match &r.event {
            TraceEvent::RangeRemoved { range, .. } if server_of(r) == Some(key.0) && *range == key.1 => return ("removed", i),
            TraceEvent::RangeCollectionReleased { server, range } if (*server, *range) == key => return ("let go", i),
            TraceEvent::RangeCollectionHeld { server, range } if (*server, *range) == key => return ("held", i),
            TraceEvent::NodeCrashed { node } if u64::from(node.get()) == key.0 => return ("crash", i),
            _ => {}
        }
    }
    ("nothing", records.len())
}

/// Whole runs of the correct node, and the same traces with a word taken out or a hold put in.
/// The rule is written again here, by itself, and says what the check has to find in each.
#[test]
fn zz_surgery() {
    const FULL: Duration = Duration::from_millis(400);
    let rows = sweep(seeds(), |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::default());
        let (run, records) = (&report.run, &report.records);
        let bound = |server: u64| {
            let (_, ppm) = run.clock_of(NodeId::new(server as u32)).expect("a node");
            FULL.div_f64((1_000_000 + ppm) as f64 / 1e6)
        };
        let find = |records: &[TraceRecord]| {
            let found = raft::Report::over_the_trace(seed, run.clone(), records.to_vec()).timer_gaps(TimerResets::ALL);
            found.iter().filter(|g| g.held).map(|g| (g.server, g.range, g.since, g.at, g.held)).collect::<Vec<_>>()
        };
        let mut said = Vec::new();
        // holds, holds twice with no word, first records of an instant that are no TimeAdvanced,
        // surgeries by kind and those the check names, surgeries judged otherwise than by the rule
        let mut n = [0usize; 10];
        if !find(records).is_empty() {
            n[9] += 1;
            said.push(format!("seed {seed}: the correct node is blamed"));
        }
        let holds: Vec<(usize, (u64, u64))> = records
            .iter()
            .enumerate()
            .filter_map(|(i, r)| match &r.event {
                TraceEvent::RangeCollectionHeld { server, range } => Some((i, (*server, *range))),
                _ => None,
            })
            .collect();
        n[0] = holds.len();
        for r in records.iter().enumerate().filter(|(_, r)| {
            matches!(r.event, TraceEvent::RangeCollectionHeld { .. } | TraceEvent::NodeCrashed { .. })
        }) {
            let first = records[..=r.0].iter().rposition(|x| x.at != r.1.at).map_or(0, |i| i + 1);
            n[2] += usize::from(!matches!(records[first].event, TraceEvent::TimeAdvanced { .. }));
        }
        // What the rule says of a hold that starts at `from` in these records.
        let rule = |records: &[TraceRecord], from: usize, key: (u64, u64)| {
            let (word, until) = next_word(records, from, key);
            if word == "removed" || word == "let go" {
                return None;
            }
            let since = records[from].at;
            let end = records.get(until).map_or(records.last().expect("a trace").at, |r| r.at);
            records[from..]
                .iter()
                .take_while(|r| r.at <= end)
                .find(|r| r.at.duration_since(since) > bound(key.0))
                .map(|r| (key.0, key.1, since, r.at, true))
        };
        for (place, &(i, key)) in holds.iter().enumerate() {
            let (word, end) = next_word(records, i, key);
            n[1] += usize::from(word == "held");
            // 1. The end's record taken out, where another hold of the replica follows.
            if word == "removed" || word == "let go" {
                let mut cut = records.clone();
                cut.remove(end);
                let (then, next) = next_word(&cut, i, key);
                if then == "held" && n[3] < 3 || word == "let go" {
                    n[3] += 1;
                    let expected: Vec<_> = rule(&cut, i, key).into_iter().collect();
                    let found = find(&cut);
                    n[4] += usize::from(!found.is_empty());
                    if found != expected || word == "let go" {
                        let when = cut.get(next).map(|r| r.at);
                        said.push(format!("seed {seed}: server {} range {} held at {:?}, its '{word}' at {:?} taken out, then '{then}' at {when:?}: found {found:?}, by the rule {expected:?}", key.0, key.1, records[i].at, records[end].at));
                    }
                    n[9] += usize::from(found != expected);
                }
            }
            // 2. A hold put in before a real one, a millisecond within the bound and one past it.
            if place == 0 || place + 1 == holds.len() {
                for (kind, before) in [(5, bound(key.0) - Duration::from_millis(1)), (7, bound(key.0) + Duration::from_millis(1))] {
                    let since = records[i].at.duration_since(Instant::ZERO);
                    let Some(at) = since.checked_sub(before) else { continue };
                    let at = Instant::from_nanos(u64::try_from(at.as_nanos()).expect("small"));
                    let place = records.partition_point(|r| r.at <= at);
                    let mut more = records.clone();
                    let event = TraceEvent::RangeCollectionHeld { server: key.0, range: key.1 };
                    more.insert(place, TraceRecord { at, decided: at, node: Some(NodeId::new(key.0 as u32)), event });
                    let expected: Vec<_> = rule(&more, place, key).into_iter().collect();
                    let found = find(&more);
                    n[kind] += 1;
                    n[kind + 1] += usize::from(!found.is_empty());
                    if found != expected {
                        n[9] += 1;
                        said.push(format!("seed {seed}: a hold of server {} range {} put in at {at:?} before the one at {:?}: found {found:?}, by the rule {expected:?}", key.0, key.1, records[i].at));
                    }
                }
            }
        }
        (n, said)
    });
    let sum = |i: usize| rows.iter().map(|r| r.0[i]).sum::<usize>();
    println!(
        "SURGERY {} runs: {} holds, {} held twice with no word between, {} instants with a hold or a crash that no TimeAdvanced opens",
        rows.len(), sum(0), sum(1), sum(2)
    );
    println!("SURGERY the end taken out before the replica's next hold: {}, named {}", sum(3), sum(4));
    println!("SURGERY a hold put in 1 ms within the bound: {}, named {}; 1 ms past it: {}, named {}", sum(5), sum(6), sum(7), sum(8));
    println!("SURGERY judged otherwise than by the rule: {}", sum(9));
    for line in rows.iter().flat_map(|r| &r.1).take(30) {
        println!("SURGERY   {line}");
    }
    assert_eq!(sum(9), 0);
}
