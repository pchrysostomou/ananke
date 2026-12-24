//! Never committed: the sweeps with servers that stand still and disks that are slow at random.
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_env::sim::chaos;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{lease, membership, raft, seeds, shard, sweep};

/// What one run told.
struct Told {
    seed: u64,
    checked: Result<(), String>,
    promises: Result<(), String>,
    made: usize,
    pauses: usize,
    offices: usize,
    leaders: usize,
    commits: u64,
}

fn told(seed: u64, records: &[TraceRecord], drifts: &[i64], checked: Result<(), String>) -> Told {
    let count = |is: fn(&TraceEvent) -> bool| records.iter().filter(|one| is(&one.event)).count();
    let (promises, made) = match lease::promises(records, drifts) {
        Ok(told) => (Ok(()), told.made),
        Err(why) => (Err(why), 0),
    };
    let mut commits: BTreeMap<u64, u64> = BTreeMap::new();
    for record in records {
        if let TraceEvent::RaftCommit { range, index, .. } = record.event {
            let most = commits.entry(range).or_default();
            *most = (*most).max(index);
        }
    }
    Told {
        seed,
        checked,
        promises,
        made,
        pauses: count(|event| matches!(event, TraceEvent::NodePaused { .. })),
        offices: count(|event| matches!(event, TraceEvent::RaftQuorumLost { .. })),
        leaders: count(|event| matches!(event, TraceEvent::RaftLeader { .. })),
        commits: commits.values().sum(),
    }
}

/// A failure without its figures.
fn kind(why: &str) -> String {
    let mut text = String::new();
    for one in why.chars() {
        if one.is_ascii_digit() {
            if !text.ends_with('#') {
                text.push('#');
            }
        } else {
            text.push(one);
        }
    }
    text.chars().take(110).collect()
}

fn say(name: &str, runs: &[Told]) {
    let sum = |of: fn(&Told) -> usize| runs.iter().map(of).sum::<usize>();
    let commits: u64 = runs.iter().map(|run| run.commits).sum();
    println!(
        "CHAOS {name}: {} runs, {} pauses, {} promises, {} quorums lost, {} leaders, {commits} commits, \
         {} fail a check, {} break a promise",
        runs.len(),
        sum(|run| run.pauses),
        sum(|run| run.made),
        sum(|run| run.offices),
        sum(|run| run.leaders),
        runs.iter().filter(|run| run.checked.is_err()).count(),
        runs.iter().filter(|run| run.promises.is_err()).count(),
    );
    let mut kinds: BTreeMap<String, Vec<(u64, String)>> = BTreeMap::new();
    for run in runs {
        for (what, result) in [("check", &run.checked), ("promise", &run.promises)] {
            if let Err(why) = result {
                let of = format!("{what}: {}", kind(why));
                kinds.entry(of).or_default().push((run.seed, why.clone()));
            }
        }
    }
    for (kind, seeds) in kinds {
        let (first, why) = &seeds[0];
        let some: Vec<u64> = seeds.iter().take(6).map(|(seed, _)| *seed).collect();
        println!(
            "CHAOS {name} | {} | {kind} | seeds {some:?} | seed {first}: {}",
            seeds.len(),
            why.chars().take(300).collect::<String>().replace('\n', " ")
        );
    }
}

fn variants() -> Vec<(&'static str, Variants)> {
    let all = [
        ("correct", Variants::correct()),
        ("late", Variants::from(Variant::LateTicksAfterMessages)),
    ];
    match std::env::var("ANANKE_ONLY") {
        Ok(only) => all.into_iter().filter(|(name, _)| *name == only).collect(),
        Err(_) => all.into_iter().collect(),
    }
}

fn late(servers: u64, longest: u64, gap: u64) {
    chaos::SERVERS.store(servers, Ordering::Relaxed);
    chaos::LONGEST.store(longest, Ordering::Relaxed);
    chaos::GAP.store(gap, Ordering::Relaxed);
}

fn one_group(name: &str, count: u64) {
    for (variant, variants) in variants() {
        let runs = sweep(count, |seed| {
            let run = raft::run(seed, variants);
            told(seed, &run.records, &run.schedule.drifts, run.check())
        });
        say(&format!("{name} one group {variant}"), &runs);
    }
}

fn node(name: &str, count: u64) {
    for (variant, variants) in variants() {
        let runs = sweep(count, |seed| {
            let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
            let run = raft::run_on_the_node(seed, variants, node, range);
            told(seed, &run.records, &run.schedule.drifts, run.check())
        });
        say(&format!("{name} node {variant}"), &runs);
    }
}

fn sharded(name: &str, count: u64) {
    for (variant, variants) in variants() {
        let runs = sweep(count, |seed| {
            let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
            let run = shard::run_of(seed, variants, node, range);
            let drifts = run.checked.schedule.drifts.clone();
            told(seed, run.records(), &drifts, run.check())
        });
        say(&format!("{name} sharded {variant}"), &runs);
    }
}

fn members(name: &str, cluster: Cluster, count: u64) {
    for (variant, variants) in variants() {
        let runs = sweep(count, |seed| {
            let run = membership::run_on(cluster, seed, variants);
            told(seed, &run.records, &run.schedule.drifts, run.check())
        });
        say(&format!("{name} members {cluster:?} {variant}"), &runs);
    }
}

#[test]
fn chaos_one_group() {
    late(0, 130, 700);
    one_group("still", seeds() / 5);
    late(3, 130, 700);
    one_group("late", seeds());
    late(3, 60, 200);
    one_group("often", seeds() / 2);
    late(3, 400, 1500);
    one_group("long", seeds() / 2);
}

#[test]
fn chaos_node() {
    late(0, 130, 700);
    node("still", seeds() / 5);
    late(3, 130, 700);
    node("late", seeds());
    late(3, 60, 200);
    node("often", seeds() / 2);
    late(3, 400, 1500);
    node("long", seeds() / 2);
}

#[test]
fn chaos_sharded() {
    late(0, 130, 700);
    sharded("still", seeds() / 5);
    late(3, 130, 700);
    sharded("late", seeds());
    late(3, 60, 200);
    sharded("often", seeds() / 2);
}

#[test]
fn chaos_members() {
    late(0, 130, 700);
    members("still", Cluster::OneGroup, seeds() / 5);
    members("still", Cluster::Node, seeds() / 5);
    late(5, 130, 500);
    members("late", Cluster::OneGroup, seeds());
    members("late", Cluster::Node, seeds());
}

/// Many seeds of one kind, to count the runs in which something does not come to its end.
fn far(name: &str, count: u64, run: impl Fn(u64, Variants) -> Told + Sync + Send) {
    for (variant, variants) in variants() {
        if variant == "answer" {
            continue;
        }
        let runs = sweep(count, |seed| run(seed, variants));
        say(&format!("far {name} {variant}"), &runs);
    }
}

#[test]
fn far_members() {
    late(5, 130, 500);
    far("members one group", seeds() * 12, |seed, variants| {
        let run = membership::run_on(Cluster::OneGroup, seed, variants);
        told(seed, &run.records, &run.schedule.drifts, run.check())
    });
}

#[test]
fn far_sharded() {
    late(3, 130, 700);
    far("sharded", seeds() * 5, |seed, variants| {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = shard::run_of(seed, variants, node, range);
        let drifts = run.checked.schedule.drifts.clone();
        told(seed, run.records(), &drifts, run.check())
    });
}

#[test]
fn far_one_group() {
    late(3, 130, 700);
    far("one group", seeds() * 12, |seed, variants| {
        let run = raft::run(seed, variants);
        told(seed, &run.records, &run.schedule.drifts, run.check())
    });
}

/// The last of what matters in a run, and where every range ends.
fn story(name: &str, records: &[TraceRecord], lines: usize) {
    let mut ends: BTreeMap<u64, (String, String, usize)> = BTreeMap::new();
    let mut kept = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                let of = ends.entry(*range).or_default();
                of.0 = format!("{server} leads {term} from {:?}", record.at);
                of.2 += 1;
            }
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                ends.entry(*range).or_default().1 =
                    format!("server {server} commits {index} at {:?}", record.at);
            }
            _ => {}
        }
        if matches!(
            record.event,
            TraceEvent::RaftLeader { .. }
                | TraceEvent::RaftQuorumLost { .. }
                | TraceEvent::RaftTransfer { .. }
                | TraceEvent::RaftConfig { .. }
                | TraceEvent::RaftChangeAccepted { .. }
                | TraceEvent::RaftRefused { .. }
                | TraceEvent::RaftReplicaRefused { .. }
                | TraceEvent::RaftServerFailed { .. }
                | TraceEvent::RaftReseeded { .. }
                | TraceEvent::RaftProgressReset { .. }
                | TraceEvent::PartitionStarted { .. }
                | TraceEvent::PartitionHealed { .. }
                | TraceEvent::NodeCrashed { .. }
                | TraceEvent::NodeRestarted { .. }
        ) {
            kept.push(format!("{:?} {:?}", record.at, record.event));
        }
    }
    println!(
        "STORY {name}: ends at {:?}",
        records.last().map(|last| last.at)
    );
    for (range, (leader, commit, terms)) in ends {
        println!("STORY {name} range {range}: {terms} leaders, {leader}, {commit}");
    }
    for line in kept.iter().skip(kept.len().saturating_sub(lines)) {
        println!(
            "STORY {name} | {}",
            line.chars().take(210).collect::<String>()
        );
    }
}

#[test]
fn stories() {
    late(5, 130, 500);
    for seed in [481, 957] {
        for (variant, variants) in variants().into_iter().take(2) {
            let run = membership::run_on(Cluster::OneGroup, seed, variants);
            println!("STORY members {seed} {variant}: {:?}", run.check());
            story(&format!("members {seed} {variant}"), &run.records, 45);
        }
    }
    late(3, 130, 700);
    for (variant, variants) in variants().into_iter().take(2) {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = shard::run_of(621, variants, node, range);
        println!("STORY sharded 621 {variant}: {:?}", run.check());
        story(&format!("sharded 621 {variant}"), run.records(), 60);
    }
}

/// As `far`, from a later seed on, so that several runners share the count.
fn from_seed(name: &str, from: u64, count: u64, run: impl Fn(u64, Variants) -> Told + Sync + Send) {
    for (variant, variants) in variants() {
        if variant == "answer" {
            continue;
        }
        let runs = sweep(count, |seed| run(from + seed, variants));
        say(&format!("from {from} {name} {variant}"), &runs);
    }
}

fn sharded_from(part: u64) {
    late(3, 130, 700);
    let count = seeds() * 5;
    from_seed("sharded", 5_000 + part * count, count, |seed, variants| {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = shard::run_of(seed, variants, node, range);
        let drifts = run.checked.schedule.drifts.clone();
        told(seed, run.records(), &drifts, run.check())
    });
}

#[test]
fn part_sharded_0() {
    sharded_from(0);
}

#[test]
fn part_sharded_1() {
    sharded_from(1);
}

#[test]
fn part_sharded_2() {
    sharded_from(2);
}

#[test]
fn part_sharded_3() {
    sharded_from(3);
}

fn node_from(part: u64) {
    late(3, 60, 200);
    let count = seeds() * 3 / 2;
    from_seed("often node", 500 + part * count, count, |seed, variants| {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = raft::run_on_the_node(seed, variants, node, range);
        told(seed, &run.records, &run.schedule.drifts, run.check())
    });
}

#[test]
fn part_node_0() {
    node_from(0);
}

#[test]
fn part_node_1() {
    node_from(1);
}

#[test]
fn part_node_2() {
    node_from(2);
}

#[test]
fn part_node_3() {
    node_from(3);
}

/// The run in which a server refuses an entry that an install has put behind it (#225, route 3).
#[test]
fn story_4146() {
    late(3, 60, 200);
    for (variant, variants) in variants().into_iter().take(2) {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = raft::run_on_the_node(4146, variants, node, range);
        println!("STORY node 4146 {variant}: {:?}", run.check());
        let failed = run
            .records
            .iter()
            .position(|record| matches!(record.event, TraceEvent::RaftServerFailed { .. }));
        let Some(failed) = failed else {
            continue;
        };
        let at = run.records[failed].at;
        let lines: Vec<String> = run.records[..=failed]
            .iter()
            .filter(|record| at.duration_since(record.at) < std::time::Duration::from_millis(400))
            .map(|record| format!("{:?} {:?}", record.at, record.event))
            .filter(|line| {
                [
                    "RaftServerFailed",
                    "NodePaused",
                    "NodeResumed",
                    "DiskDelaySet",
                ]
                .iter()
                .any(|kind| line.contains(kind))
                    || ([
                        "RaftApply ",
                        "Installed",
                        "RaftSnapshot",
                        "Install",
                        "RaftReseeded",
                    ]
                    .iter()
                    .any(|kind| line.contains(kind))
                        && line.contains("server: 2"))
            })
            .collect();
        for line in lines.iter().skip(lines.len().saturating_sub(70)) {
            println!(
                "STORY node 4146 | {}",
                line.chars().take(230).collect::<String>()
            );
        }
    }
}

/// Three runs of the sharded sweep: two in which no client writes after the last heal, by the
/// rule, and one by the lot in which a server refuses a key as out of its span.
#[test]
fn story_sharded() {
    late(3, 130, 700);
    let (correct, lot) = (variants().remove(0), variants().remove(1));
    let of = |seed: u64, variants| {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        shard::run_of(seed, variants, node, range)
    };
    for seed in [14_628, 10_205] {
        let run = of(seed, correct.1);
        println!("STORY {seed}: {:?}", run.check());
        let lines: Vec<String> = run
            .records()
            .iter()
            .filter(|record| record.at >= ananke_env::Instant::from_nanos(7_500_000_000))
            .map(|record| format!("{:?} {:?}", record.at, record.event))
            .filter(|line| {
                [
                    "NodePaused",
                    "NodeResumed",
                    "RaftLeader ",
                    "RaftQuorumLost",
                    "NodeCrashed",
                    "NodeRestarted",
                    "Partition",
                    "RaftReseeded",
                    "RaftServerFailed",
                    "RaftRefused",
                ]
                .iter()
                .any(|kind| line.contains(kind))
            })
            .collect();
        for line in lines.iter().take(110) {
            println!(
                "STORY {seed} | {}",
                line.chars().take(150).collect::<String>()
            );
        }
    }
    let run = of(14_975, lot.1);
    println!("STORY 14975: {:?}", run.check());
    let refused = run
        .records()
        .iter()
        .position(|record| {
            matches!(
                record.event,
                TraceEvent::RaftApply {
                    server: 3,
                    range: 27,
                    index: 159,
                    ..
                }
            )
        })
        .unwrap_or(0);
    let lines: Vec<String> = run.records()[..run.records().len().min(refused + 4000)]
        .iter()
        .map(|record| format!("{:?} {:?}", record.at, record.event))
        .filter(|line| {
            let kind = |of: &[&str]| of.iter().any(|kind| line.contains(kind));
            kind(&[
                "NodeCrashed",
                "NodeRestarted",
                "RaftServerFailed",
                "RangesRestated",
            ]) || line.contains("range: 27,")
                && kind(&[
                    "RangeDescriptor ",
                    "RangeSplit",
                    "RaftSnapshot ",
                    "RangeMerged",
                    "RangeCreated",
                    "RangeSubsumed",
                    "RaftReseeded",
                    "RaftRefused",
                ])
                || line.contains("range: 27,")
                    && line.contains("RaftApply ")
                    && (153..=161).any(|index| line.contains(&format!("index: {index},")))
        })
        .collect();
    for line in lines.iter().skip(lines.len().saturating_sub(60)) {
        println!(
            "STORY 14975 | {}",
            line.chars().take(300).collect::<String>()
        );
    }
}

/// What the clients do and what commits after the last heal of a run without a write.
#[test]
fn story_clients() {
    late(3, 130, 700);
    let (correct, lot) = (variants().remove(0), variants().remove(1));
    for (seed, (name, variants)) in [
        (621, correct),
        (14_628, correct),
        (10_205, correct),
        (21_417, lot),
    ] {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = shard::run_of(seed, variants, node, range);
        let why = run.check().err().unwrap_or_default();
        println!("STORY {seed} {name}: {why}");
        let heal: f64 = why
            .rsplit("Instant(")
            .next()
            .and_then(|rest| rest.split('s').next())
            .and_then(|secs| secs.parse().ok())
            .unwrap_or(7.7);
        let from = ananke_env::Instant::from_nanos((heal * 1e9) as u64 - 250_000_000);
        let mut commits: BTreeMap<(u64, u64), (u64, u64)> = BTreeMap::new();
        for record in run.records().iter().filter(|record| record.at >= from) {
            if let TraceEvent::RaftCommit { range, index, .. } = &record.event {
                let slot = (record.at.as_nanos() - from.as_nanos()) / 500_000_000;
                let entry = commits.entry((*range, slot)).or_insert((*index, *index));
                entry.0 = entry.0.min(*index);
                entry.1 = entry.1.max(*index);
            }
            if matches!(
                record.event,
                TraceEvent::ClientInvoke { .. }
                    | TraceEvent::ClientReturn { .. }
                    | TraceEvent::ClientSend { .. }
                    | TraceEvent::ClientMismatch { .. }
                    | TraceEvent::RaftProposed { .. }
            ) {
                let line = format!("{:?} {:?}", record.at, record.event);
                println!(
                    "STORY {seed} | {}",
                    line.chars().take(170).collect::<String>()
                );
            }
        }
        for ((range, slot), (first, last)) in commits {
            println!(
                "STORY {seed} commits of range {range} in half second {slot}: {first} to {last}"
            );
        }
    }
}

/// A run in which no range commits any more, by the rule and by the lot, told whole.
#[test]
fn story_still() {
    late(3, 130, 700);
    for (name, variants) in variants().into_iter().take(2) {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = shard::run_of(14_628, variants, node, range);
        println!("STORY {name}: {:?}", run.check());
        let mut last: BTreeMap<String, String> = BTreeMap::new();
        for record in run.records() {
            let line = format!("{:?} {:?}", record.at, record.event);
            let on = record.node.map_or(0, |node| u64::from(node.get()));
            let kind = format!("{:?}", record.event)
                .split([' ', '('])
                .next()
                .unwrap_or_default()
                .to_owned();
            last.insert(format!("{kind} on {on}"), format!("{:?}", record.at));
            let quiet = [
                "Message",
                "Fs",
                "Client",
                "RaftAppend",
                "RaftCommit",
                "RaftApply",
                "RaftRead",
                "Timer",
                "RaftTerm",
                "RaftVote",
                "RaftProposed",
                "Decision",
                "Task",
                "Stream",
                "Wal",
                "Flush",
                "Compaction",
                "Manifest",
                "Table",
                "Memtable",
                "RaftMatchStarted",
                "RaftSnapshotSt",
                "RaftProgress",
                "RaftConfig",
                "RaftCompacted",
                "Rng",
                "File",
                "Disk",
                "Sync",
                "RaftTruncate",
                "Log",
                "Version",
                "Wrote",
                "Open",
                "MetaApplied",
                "RangeIds",
                "RaftLearner",
                "Frames",
            ];
            if quiet.iter().any(|kind| {
                line.split(' ')
                    .nth(1)
                    .is_some_and(|of| of.starts_with(kind))
            }) {
                continue;
            }
            println!(
                "STORY {name} | on {on} {}",
                line.chars().take(230).collect::<String>()
            );
        }
        for (kind, at) in last {
            println!("STORY {name} last {kind}: {at}");
        }
    }
}

/// The rule alone, on a thousand seeds that the sweeps above do not have.
fn alone(name: &str, from: u64, run: impl Fn(u64) -> Told + Sync + Send) {
    let runs = sweep(seeds(), |seed| run(from + seed));
    say(&format!("alone from {from} {name} correct"), &runs);
}

fn sharded_alone(part: u64) {
    late(3, 130, 700);
    alone("sharded", 5_000 + part * seeds(), |seed| {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = shard::run_of(seed, Variants::correct(), node, range);
        let drifts = run.checked.schedule.drifts.clone();
        told(seed, run.records(), &drifts, run.check())
    });
}

fn node_alone(part: u64) {
    late(3, 60, 200);
    alone("often node", 500 + part * seeds(), |seed| {
        let (node, range) = (NodeVariants::correct(), RangeVariants::correct());
        let run = raft::run_on_the_node(seed, Variants::correct(), node, range);
        told(seed, &run.records, &run.schedule.drifts, run.check())
    });
}

fn members_alone(part: u64) {
    late(5, 130, 500);
    alone("members Node", 1_000 + part * seeds(), |seed| {
        let run = membership::run_on(Cluster::Node, seed, Variants::correct());
        told(seed, &run.records, &run.schedule.drifts, run.check())
    });
}

#[test]
fn sharded_alone_0() {
    sharded_alone(0);
}

#[test]
fn sharded_alone_1() {
    sharded_alone(1);
}

#[test]
fn sharded_alone_2() {
    sharded_alone(2);
}

#[test]
fn sharded_alone_3() {
    sharded_alone(3);
}

#[test]
fn node_alone_0() {
    node_alone(0);
}

#[test]
fn node_alone_1() {
    node_alone(1);
}

#[test]
fn members_alone_0() {
    members_alone(0);
}

#[test]
fn members_alone_1() {
    members_alone(1);
}
