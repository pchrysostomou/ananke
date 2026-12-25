//! Temporary, never committed: records behind three statements of the pins.
use ananke_env::Instant;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_sim::raft::{self, TimerResets};

fn show(
    tag: &str,
    records: &[TraceRecord],
    from: u64,
    until: u64,
    server: u64,
    words: &[&str],
    most: usize,
) {
    let (from, until) = (
        Instant::from_nanos(from * 1_000_000),
        Instant::from_nanos(until * 1_000_000),
    );
    let mut shown = 0;
    for r in records.iter().filter(|r| r.at >= from && r.at <= until) {
        let text = format!("{:?}", r.event);
        let mine = r.node.map(|n| u64::from(n.get())) == Some(server);
        if words.iter().any(|w| text.starts_with(w))
            && (mine
                || text.contains(&format!("follower: {server},"))
                || text.starts_with("RaftQuorumLost")
                || text.contains(&format!("NodeId({server})")))
        {
            println!(
                "K {tag} {:?} on {:?} {}",
                r.at,
                r.node.map(|n| n.get()),
                text.chars().take(230).collect::<String>()
            );
            shown += 1;
            if shown == most {
                break;
            }
        }
    }
}

#[test]
fn a_records() {
    let store = [
        "RaftRefused",
        "RaftRecovered",
        "RaftReseeded",
        "RaftAdopted",
        "NodeCrashed",
        "NodeRestarted",
        "SstDropped",
        "EngineQuiesced",
        "BitRot",
        "Disk",
        "RaftProgressReset",
        "RaftStore",
        "WalDamaged",
    ];
    for (name, set) in [
        ("built", Variants::from(Variant::RefusalNotDurable)),
        ("correct", Variants::default()),
    ] {
        let report = raft::run(158, set);
        show(
            &format!("158 {name}"),
            &report.records,
            0,
            11_900,
            3,
            &store,
            40,
        );
    }
    let report = raft::run(5203, Variant::SharedSnapshotDir);
    let mut words = store.to_vec();
    words.extend([
        "RaftQuorumLost",
        "RaftLossSettled",
        "RaftSettled",
        "RaftMatchStarted",
    ]);
    show("5203", &report.records, 6_000, 9_380, 3, &words, 60);
    let report = raft::run(2605, Variant::ResetTimerOnAnyRpc);
    for gap in report.timer_gaps(TimerResets::ALL) {
        println!(
            "K 2605 heal {:?} gap server {} since {:?} at {:?}",
            report.last_heal, gap.server, gap.since, gap.at
        );
    }
    for (seed, set) in [
        (1596, Variants::from(Variant::FollowerNeverCompacts)),
        (1596, Variants::default()),
    ] {
        println!(
            "K {seed} {set:?} log {:?}",
            raft::run(seed, set).largest_follower_log()
        );
    }
}
