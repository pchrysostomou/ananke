//! A split that is durable on its leader before any replica has traced it (SHARD.md §8, check 9;
//! #319).
//!
//! A node traces an apply once the batch is durable (D-026). A crash inside the sync can keep the
//! batch and lose the trace. The node then states the range again at the split's generation, and
//! refuses a write for the right half that its log holds behind the split. No replica has traced
//! the split by then, so check 7's map still has the span from before it, which holds the key.
//!
//! The run puts the crash there. Every disk operation takes [`DISK`]. A first run of a seed finds
//! the sync that covers the split's batch, and a second one crashes the leader just before that
//! sync ends. The crash model keeps the batch on about half of the seeds.
// D-NNN

use std::time::Duration;

use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_env::{ApplyEffect, TraceEvent};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::invariants::{self, Fold};
use bytes::Bytes;

use super::fixture::{Cluster, config, start};
use super::{FIRST_RANGE, NODES};
use crate::raft::{self, server_addr};

/// How long every disk operation takes, so that a crash can be put inside one sync.
const DISK: Duration = Duration::from_millis(2);
/// The same on the voter that comes back first, so that the leader applies before it does.
const SLOW: Duration = Duration::from_millis(10);
/// The leader that crashes.
const LEADER: u64 = 3;
/// How many seeds the test runs, at every tier.
const SEEDS: u64 = 20;

/// Runs until `found` answers of a record from place `from` on, in steps of a tenth of a
/// millisecond.
fn until(
    cluster: &mut Cluster,
    mut from: usize,
    what: &str,
    found: impl Fn(&TraceEvent) -> Option<u64>,
) -> u64 {
    let deadline = cluster.sim.now() + Duration::from_secs(2);
    loop {
        let fresh = cluster.sim.trace_from(from);
        from += fresh.len();
        if let Some(answer) = fresh.iter().find_map(|record| found(&record.event)) {
            return answer;
        }
        let seed = cluster.sim.seed();
        assert!(cluster.sim.now() < deadline, "seed {seed}: {what}");
        cluster.sim.run_for(Duration::from_micros(100));
    }
}

/// A cluster whose leader has committed a split at `k1` and holds a put of `k1` behind it, and the
/// split's index. The put was sent while the split was on its way to the other two voters. They
/// hold the split, and they are down before they hear that it is committed.
fn committed(seed: u64) -> (Cluster, u64) {
    let mut sim = SimConfig::new(seed);
    (sim.fs.latency_min, sim.fs.latency_max) = (DISK, DISK);
    let mut cluster = Cluster::with_sim(sim, (1..=NODES).map(config), start);
    if raft::leader_of_range(&cluster.sim, FIRST_RANGE) != LEADER {
        let handed = cluster.call(FIRST_RANGE, Command::Transfer { to: LEADER });
        assert_eq!(handed, Reply::Outcome(Outcome::Done), "seed {seed}");
        cluster.sim.run_for(Duration::from_secs(1));
    }
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    assert_eq!(leader, LEADER, "seed {seed}");
    let key = Bytes::from_static(b"k1");
    cluster.write_first_range(&key, 1);

    let from = cluster.sim.trace_len();
    let ask = Command::Split {
        key: key.clone(),
        right: 0,
    };
    let (asked, _) = cluster.send_at(FIRST_RANGE, ask, server_addr(LEADER));
    let split = until(&mut cluster, from, "no split", |event| match event {
        TraceEvent::RaftProposed {
            server: LEADER,
            range: FIRST_RANGE,
            seq,
            index,
            ..
        } if *seq == asked => Some(*index),
        _ => None,
    });
    let late = Command::Put {
        key,
        value: Bytes::from_static(b"late"),
    };
    cluster.send_at(FIRST_RANGE, late, server_addr(LEADER));
    let reached = until(&mut cluster, from, "no commit", |event| match event {
        TraceEvent::RaftCommit {
            server: LEADER,
            range: FIRST_RANGE,
            index,
            ..
        } if *index >= split => Some(*index),
        _ => None,
    });
    assert_eq!(reached, split, "seed {seed}: the put is committed too");
    for id in [1, 2] {
        let voter = cluster.node(id).0;
        cluster.sim.crash(voter);
    }
    (cluster, split)
}

/// Starts server `id` again on what its disk holds.
fn restart(cluster: &mut Cluster, id: u64) {
    let (node, config) = cluster.node(id);
    cluster.sim.restart(node);
    start(&cluster.sim, node, config);
}

/// The run of `seed`, and the split's index.
fn run(seed: u64) -> (u64, Vec<TraceRecord>) {
    let (mut reference, split) = committed(seed);
    let leader = reference.node(LEADER).0;
    reference.sim.run_for(Duration::from_millis(100));
    let trace = reference.sim.trace();
    let traced = trace
        .iter()
        .position(|record| record.node == Some(leader) && splits(&record.event, split))
        .unwrap_or_else(|| panic!("seed {seed}: the leader did not apply its split"));
    let synced = trace[..traced]
        .iter()
        .rev()
        .find(|record| {
            record.node == Some(leader) && matches!(record.event, TraceEvent::WalSynced { .. })
        })
        .unwrap_or_else(|| panic!("seed {seed}: the split's batch was not synced"));
    let inside = synced
        .at
        .checked_sub(Duration::from_micros(1))
        .expect("after the first start");

    let (mut cluster, again) = committed(seed);
    assert_eq!(again, split, "seed {seed}: another run");
    assert!(cluster.sim.now() < inside, "seed {seed}: too late");
    cluster.sim.run_until(inside);
    cluster.sim.crash(leader);
    restart(&mut cluster, LEADER);
    // Its log has the put and the voter's has not, so it leads again with the voter's vote. It
    // applies the put as soon as that is committed. The voter hears of the commit later, and its
    // disk is slow.
    let voter = cluster.node(1).0;
    cluster.sim.set_disk_delay(voter, SLOW, SLOW);
    restart(&mut cluster, 1);
    cluster.sim.run_for(Duration::from_secs(2));
    restart(&mut cluster, 2);
    cluster.sim.run_for(Duration::from_secs(1));
    (split, cluster.sim.trace())
}

/// Whether `event` is the apply of the split at `split`.
fn splits(event: &TraceEvent, split: u64) -> bool {
    matches!(event, TraceEvent::RangeSplit { range: FIRST_RANGE, index, .. } if *index == split)
}

/// The restarted leader refuses the put by the split that it alone states, and check 9 waits for
/// the split's first trace and passes the refusal. Where the crash took the split's batch with it,
/// the leader applies the split again and traces it, and nothing waits.
// D-NNN
#[test]
fn a_write_refused_by_a_split_that_no_replica_has_traced_is_right() {
    let mut kept = Vec::new();
    for seed in 0..SEEDS {
        let (split, records) = run(seed);
        let place = |from: usize, what: &str, found: &dyn Fn(&TraceRecord) -> bool| {
            let place = records[from..].iter().position(found);
            from + place.unwrap_or_else(|| panic!("seed {seed}: {what}"))
        };
        let down = place(
            0,
            "the leader did not restart",
            &|record| matches!(record.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == LEADER),
        );
        let stated = place(down, "the leader stated nothing", &|record| {
            record
                .node
                .is_some_and(|node| u64::from(node.get()) == LEADER)
                && matches!(
                    record.event,
                    TraceEvent::RangeDescriptor {
                        range: FIRST_RANGE,
                        ..
                    }
                )
        });
        let refused = place(down, "the leader did not refuse the put", &|record| {
            matches!(
                record.event,
                TraceEvent::RaftApply {
                    server: LEADER,
                    range: FIRST_RANGE,
                    index,
                    effect: ApplyEffect::OutOfSpan,
                    ..
                } if index == split + 1
            )
        });
        let traced = place(0, "nobody traced the split", &|record| {
            splits(&record.event, split)
        });
        let durable = matches!(
            records[stated].event,
            TraceEvent::RangeDescriptor { index, .. } if index == split
        );
        if durable {
            assert!(
                stated < refused && refused < traced,
                "seed {seed}: stated at {stated}, refused at {refused}, traced at {traced}"
            );
            kept.push(seed);
        }
        invariants::all(&records).unwrap_or_else(|why| panic!("seed {seed}: {why}"));
        let waited = invariants::folded(&records).waited();
        assert_eq!(
            waited[0],
            (Fold::ServingWithinSpan, usize::from(durable)),
            "seed {seed}"
        );
    }
    println!("a split that only its leader states: {kept:?} of {SEEDS} seeds");
    assert!(!kept.is_empty(), "no crash kept the split's batch");
}

fn committed_two(seed: u64) -> (Cluster, u64) {
    let mut sim = SimConfig::new(seed);
    (sim.fs.latency_min, sim.fs.latency_max) = (DISK, DISK);
    let mut cluster = Cluster::with_sim(sim, (1..=NODES).map(config), start);
    if raft::leader_of_range(&cluster.sim, FIRST_RANGE) != LEADER {
        let handed = cluster.call(FIRST_RANGE, Command::Transfer { to: LEADER });
        assert_eq!(handed, Reply::Outcome(Outcome::Done), "seed {seed}");
        cluster.sim.run_for(Duration::from_secs(1));
    }
    let leader = raft::leader_of_range(&cluster.sim, FIRST_RANGE);
    assert_eq!(leader, LEADER, "seed {seed}");
    let key = Bytes::from_static(b"k1");
    cluster.write_first_range(&key, 1);

    let from = cluster.sim.trace_len();
    let ask = Command::Split {
        key: key.clone(),
        right: 0,
    };
    let (asked, _) = cluster.send_at(FIRST_RANGE, ask, server_addr(LEADER));
    let split = until(&mut cluster, from, "no split", |event| match event {
        TraceEvent::RaftProposed {
            server: LEADER,
            range: FIRST_RANGE,
            seq,
            index,
            ..
        } if *seq == asked => Some(*index),
        _ => None,
    });
    let late = Command::Put {
        key,
        value: Bytes::from_static(b"late"),
    };
    cluster.send_at(FIRST_RANGE, late, server_addr(LEADER));
    let other = Command::Put {
        key: Bytes::from_static(b"k05"),
        value: Bytes::from_static(b"later"),
    };
    cluster.send_at(FIRST_RANGE, other, server_addr(LEADER));
    let reached = until(&mut cluster, from, "no commit", |event| match event {
        TraceEvent::RaftCommit {
            server: LEADER,
            range: FIRST_RANGE,
            index,
            ..
        } if *index >= split => Some(*index),
        _ => None,
    });
    assert_eq!(reached, split, "seed {seed}: the put is committed too");
    for id in [1, 2] {
        let voter = cluster.node(id).0;
        cluster.sim.crash(voter);
    }
    (cluster, split)
}
fn run_twice(seed: u64, second: u64) -> (u64, Vec<TraceRecord>) {
    let (mut reference, split) = committed_two(seed);
    let leader = reference.node(LEADER).0;
    reference.sim.run_for(Duration::from_millis(100));
    let trace = reference.sim.trace();
    let traced = trace
        .iter()
        .position(|record| record.node == Some(leader) && splits(&record.event, split))
        .unwrap_or_else(|| panic!("seed {seed}: the leader did not apply its split"));
    let synced = trace[..traced]
        .iter()
        .rev()
        .find(|record| {
            record.node == Some(leader) && matches!(record.event, TraceEvent::WalSynced { .. })
        })
        .unwrap_or_else(|| panic!("seed {seed}: the split's batch was not synced"));
    let inside = synced
        .at
        .checked_sub(Duration::from_micros(1))
        .expect("after the first start");

    let (mut cluster, again) = committed_two(seed);
    assert_eq!(again, split, "seed {seed}: another run");
    assert!(cluster.sim.now() < inside, "seed {seed}: too late");
    cluster.sim.run_until(inside);
    cluster.sim.crash(leader);
    restart(&mut cluster, LEADER);
    // Its log has the put and the voter's has not, so it leads again with the voter's vote. It
    // applies the put as soon as that is committed. The voter hears of the commit later, and its
    // disk is slow.
    let voter = cluster.node(1).0;
    cluster.sim.set_disk_delay(voter, SLOW, SLOW);
    restart(&mut cluster, 1);
    // The second crash: of the leader, of the voter, or of each.
    let after = |of: u64| Duration::from_micros(3_000 + (seed * 7_919 + of * 104_729) % 90_000);
    let mut downs = Vec::new();
    if second & 1 != 0 { downs.push((after(1), LEADER)); }
    if second & 2 != 0 { downs.push((after(2) + after(3), 1)); }
    downs.sort();
    let begun = cluster.sim.now();
    for (at, id) in downs {
        cluster.sim.run_until(begun + at);
        let node = cluster.node(id).0;
        cluster.sim.crash(node);
        restart(&mut cluster, id);
    }
    cluster.sim.run_for(Duration::from_secs(2));
    restart(&mut cluster, 2);
    cluster.sim.run_for(Duration::from_secs(1));
    (split, cluster.sim.trace())
}

#[test]
fn rev319c_real_node() {
    use ananke_shard::invariants_old as main;
    use std::collections::BTreeMap;
    let seeds = std::env::var("ANANKE_SEEDS").ok().and_then(|n| n.parse().ok()).unwrap_or(40u64);
    let first = |v: &Result<(), String>| v.as_ref().err().map(|w| w.split(':').next().unwrap_or("").to_owned() + if w.contains("where the run ends") { " (end)" } else { "" });
    for fault in 0..=3u8 {
        for second in 0..=3u64 {
            let (mut kept, mut n) = (0, [0usize; 6]);
            let mut words = BTreeMap::<String, usize>::new();
            let mut waited = [0usize; 4];
            for seed in 0..seeds {
                ananke_shard::REV319.store(fault, std::sync::atomic::Ordering::SeqCst);
                let (split, records) = run_twice(seed, second);
                ananke_shard::REV319.store(0, std::sync::atomic::Ordering::SeqCst);
                let down = records.iter().position(|r| matches!(r.event, TraceEvent::NodeRestarted { node } if u64::from(node.get()) == LEADER)).expect("a restart");
                let durable = records[down..].iter().find_map(|r| match r.event {
                    TraceEvent::RangeDescriptor { range: FIRST_RANGE, index, .. } if r.node.is_some_and(|n| u64::from(n.get()) == LEADER) => Some(index == split),
                    _ => None,
                });
                if durable != Some(true) { continue; }
                kept += 1;
                let end = records.iter().position(|r| splits(&r.event, split)).unwrap_or(records.len());
                let (a, b) = (main::all(&records), invariants::all(&records));
                let (c, d) = (main::all(&records[..end]), invariants::all(&records[..end]));
                for (place, v) in [&a, &b, &c, &d].into_iter().enumerate() { n[place] += usize::from(v.is_err()); }
                n[4] += usize::from(a.is_err() && b.is_ok());
                n[5] += usize::from(c.is_err() && d.is_ok());
                for (place, (_, w)) in invariants::folded(&records).waited().iter().enumerate() { waited[place] += usize::from(*w > 0); }
                *words.entry(format!("{:?}", first(&b))).or_default() += 1;
                if fault == 0 && b.is_err() || fault != 0 && b.is_ok() {
                    println!("  LOOK fault {fault} second {second} seed {seed}: main {:.200} | new {:.260}", format!("{a:?}"), format!("{b:?}"));
                }
            }
            println!("node fault {fault}, second crash {second}: {kept} of {seeds} kept; whole: main fails {}, new {}, main alone {}; cut before the first trace: main {}, new {}, main alone {}; waited {waited:?}; new says {words:?}", n[0], n[1], n[4], n[2], n[3], n[5]);
        }
    }
}
