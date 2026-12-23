//! Temporary, never committed: what the checks of D-107, D-162, D-168, D-174, D-186 and D-187
//! say of runs in which a node collects a replica.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::collection::{self, Abandoned, Dropped, Shape, SplitBorn};
use ananke_sim::lin::History;
use ananke_sim::raft::{self, ClientStats, Cluster, TimerResets};
use ananke_sim::{membership, seeds, sweep};
use moirae_sched::Policy;

fn over(
    seed: u64,
    policy: Policy,
    header: ananke_env::sim::RunHeader,
    records: Vec<TraceRecord>,
    drifts: Vec<i64>,
) -> raft::Report {
    let ended = records.last().map_or(Instant::from_nanos(0), |r| r.at);
    let mut report = raft::Report::over_a_run(raft::Run {
        seed,
        variants: Variants::correct(),
        policy,
        header,
        records,
        last_heal: ended,
        ended,
        isolations: Vec::new(),
        history: History::default(),
        clients: ClientStats::default(),
        ranges: Cluster::Node.hosted(),
        key_range: Cluster::Node.key_range(),
        stopped: None,
    });
    report.schedule.drifts = drifts;
    report
}

/// What one run showed.
#[derive(Default)]
struct Seen {
    uniform: bool,
    collections: usize,
    removal: Option<String>,
    durability: Option<String>,
    right_half: Option<String>,
    moves: Option<String>,
    /// The timer check's gaps, as words, of ranges with a majority up and of the others.
    gaps: Vec<String>,
    gaps_not_live: usize,
    /// The gaps the same replay finds once the removals are left out of the trace.
    gaps_without: Vec<String>,
    skipped_removed: usize,
    skipped_non_voters: usize,
    /// Collections whose replica was a voter of its own configuration in force.
    by_a_voter: usize,
    not_live: BTreeSet<u64>,
    impaired: BTreeMap<u64, BTreeSet<u64>>,
    impaired_without: BTreeMap<u64, BTreeSet<u64>>,
    dead_ends: BTreeSet<u64>,
    /// Crashes of a node between the switch of a collection and its `RangeRemoved`.
    crashed_inside: usize,
    /// The longest time from the switch to the `RangeRemoved`.
    longest_gap: Duration,
}

fn look(
    seed: u64,
    policy: Policy,
    header: &ananke_env::sim::RunHeader,
    records: Vec<TraceRecord>,
    drifts: Vec<i64>,
) -> Seen {
    let folded = invariants::folded(&records);
    let err = |fold: Fold| folded.verdict_of(fold).err();
    let mut seen = Seen {
        uniform: policy == Policy::Uniform,
        removal: err(Fold::RemovalProof),
        durability: err(Fold::RemovalDurability),
        right_half: err(Fold::RightHalf),
        moves: invariants::all_for_moves(&records).err(),
        ..Seen::default()
    };
    // What each replica's own configuration in force says of it, at its removal.
    let mut votes: BTreeMap<(u64, u64), bool> = BTreeMap::new();
    let mut switch: BTreeMap<u64, Instant> = BTreeMap::new();
    for record in &records {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                joint,
                ..
            } => {
                votes.insert(
                    (*range, *server),
                    old.contains(server) || (*joint && new.contains(server)),
                );
            }
            TraceEvent::RangeCreated { range, voters, .. } => {
                if let Some(node) = node {
                    votes.insert((*range, node), voters.contains(&node));
                }
            }
            // A switch that installs nothing and repairs nothing: a collection's delete.
            TraceEvent::SpanInstalled { added, repair, .. }
                if added.is_empty() && repair.is_none() =>
            {
                if let Some(node) = node {
                    switch.insert(node, record.at);
                }
            }
            TraceEvent::NodeCrashed { node } => {
                if switch.remove(&u64::from(node.get())).is_some() {
                    seen.crashed_inside += 1;
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                let node = node.expect("a removal has a node");
                seen.collections += 1;
                if votes.get(&(*range, node)).copied().unwrap_or(false) {
                    seen.by_a_voter += 1;
                }
                if let Some(at) = switch.remove(&node) {
                    seen.longest_gap = seen.longest_gap.max(record.at.duration_since(at));
                }
            }
            _ => {}
        }
    }
    let without: Vec<TraceRecord> = records
        .iter()
        .filter(|r| !matches!(r.event, TraceEvent::RangeRemoved { .. }))
        .cloned()
        .collect();
    let report = over(seed, policy, header.clone(), records, drifts.clone());
    let live = report.ranges_with_a_majority_up();
    for gap in report.timer_gaps(TimerResets::ALL) {
        if live.contains(&gap.range) {
            seen.gaps.push(gap.violation());
        } else {
            seen.gaps_not_live += 1;
        }
    }
    // Asked of PCT runs too here, by hand: the check itself is not.
    let skips = report.timer_skips();
    seen.skipped_removed = skips.removed.len();
    seen.skipped_non_voters = skips.non_voters.len();
    seen.not_live = report
        .ranges()
        .into_iter()
        .filter(|range| !live.contains(range))
        .collect();
    seen.impaired = report.impaired_voters();
    seen.impaired.retain(|_, voters| !voters.is_empty());
    seen.dead_ends = report.dead_ends();
    let blind = over(seed, policy, header.clone(), without, drifts);
    let live = blind.ranges_with_a_majority_up();
    seen.gaps_without = blind
        .timer_gaps(TimerResets::ALL)
        .into_iter()
        .filter(|gap| live.contains(&gap.range))
        .map(|gap| gap.violation())
        .collect();
    seen.impaired_without = blind.impaired_voters();
    seen.impaired_without.retain(|_, voters| !voters.is_empty());
    seen
}

fn print(name: &str, all: &[Seen]) {
    let count = |of: &dyn Fn(&Seen) -> bool| all.iter().filter(|seen| of(seen)).count();
    let first = |of: &dyn Fn(&Seen) -> Option<String>| {
        all.iter()
            .enumerate()
            .find_map(|(seed, seen)| of(seen).map(|why| format!("seed {seed}: {why}")))
            .unwrap_or_else(|| "none".to_owned())
    };
    println!("== {name}: {} seeds", all.len());
    println!(
        "   collections {} on {} seeds, {} of a replica that was a voter of its own configuration",
        all.iter().map(|seen| seen.collections).sum::<usize>(),
        count(&|seen| seen.collections > 0),
        all.iter().map(|seen| seen.by_a_voter).sum::<usize>()
    );
    println!(
        "   check 14: {} fail, first {}",
        count(&|seen| seen.removal.is_some()),
        first(&|seen| seen.removal.clone())
    );
    println!(
        "   check 21: {} fail, first {}",
        count(&|seen| seen.durability.is_some()),
        first(&|seen| seen.durability.clone())
    );
    println!(
        "   check 8, the right half: {} fail, first {}",
        count(&|seen| seen.right_half.is_some()),
        first(&|seen| seen.right_half.clone())
    );
    println!(
        "   every range check with check 15: {} fail, first {}",
        count(&|seen| seen.moves.is_some()),
        first(&|seen| seen.moves.clone())
    );
    for uniform in [true, false] {
        println!(
            "   timers, {} runs: gaps on {} of {}, first {}; without the removals on {}, first {}; \
             gaps of a range not live {}",
            if uniform { "uniform" } else { "PCT" },
            count(&|seen| seen.uniform == uniform && !seen.gaps.is_empty()),
            count(&|seen| seen.uniform == uniform),
            first(&|seen| {
                (seen.uniform == uniform)
                    .then(|| seen.gaps.first().cloned())
                    .flatten()
            }),
            count(&|seen| seen.uniform == uniform && !seen.gaps_without.is_empty()),
            first(&|seen| {
                (seen.uniform == uniform)
                    .then(|| seen.gaps_without.first().cloned())
                    .flatten()
            }),
            all.iter()
                .filter(|seen| seen.uniform == uniform)
                .map(|seen| seen.gaps_not_live)
                .sum::<usize>()
        );
    }
    println!(
        "   timer skips: removed {} on {} seeds, non-voters {} on {} seeds",
        all.iter().map(|seen| seen.skipped_removed).sum::<usize>(),
        count(&|seen| seen.skipped_removed > 0),
        all.iter()
            .map(|seen| seen.skipped_non_voters)
            .sum::<usize>(),
        count(&|seen| seen.skipped_non_voters > 0)
    );
    println!(
        "   majority: not live on {} seeds, first {}; impaired on {} seeds, first {}; without the \
         removals impaired on {} seeds, first {}; dead ends on {} seeds, first {}",
        count(&|seen| !seen.not_live.is_empty()),
        first(&|seen| (!seen.not_live.is_empty()).then(|| format!("{:?}", seen.not_live))),
        count(&|seen| !seen.impaired.is_empty()),
        first(&|seen| (!seen.impaired.is_empty()).then(|| format!("{:?}", seen.impaired))),
        count(&|seen| !seen.impaired_without.is_empty()),
        first(&|seen| {
            (!seen.impaired_without.is_empty()).then(|| format!("{:?}", seen.impaired_without))
        }),
        count(&|seen| !seen.dead_ends.is_empty()),
        first(&|seen| (!seen.dead_ends.is_empty()).then(|| format!("{:?}", seen.dead_ends)))
    );
    println!(
        "   from the switch to its removal's record: at most {:?}; crashes in between {}",
        all.iter().map(|seen| seen.longest_gap).max(),
        all.iter().map(|seen| seen.crashed_inside).sum::<usize>()
    );
}

fn shape(shape: Shape) {
    let all = sweep(seeds(), |seed| {
        let report = collection::run(seed, shape, RangeVariants::correct());
        report.built().expect("built");
        look(seed, report.policy, &report.run, report.records, vec![0; 4])
    });
    print(shape.name(), &all);
}

#[test]
fn shapes_dropped() {
    for how in [
        Dropped::Leader,
        Dropped::LeaderRestarted,
        Dropped::LeaderUnapplied,
        Dropped::FedPast,
    ] {
        shape(Shape::Dropped(how));
    }
}

#[test]
fn shapes_added() {
    for one in [
        Shape::Blocked,
        Shape::Replayed,
        Shape::Restarted,
        Shape::Installed,
        Shape::Voided,
    ] {
        shape(one);
    }
}

#[test]
fn shapes_abandoned() {
    for how in [
        Abandoned::NewLeader,
        Abandoned::JointSurvives,
        Abandoned::SameLeader,
        Abandoned::OldLeaderAgain,
    ] {
        shape(Shape::Abandoned(how));
    }
}

#[test]
fn shapes_split_unheld_held() {
    for one in [
        Shape::SplitBorn(SplitBorn::LedOut),
        Shape::SplitBorn(SplitBorn::CreatedLate),
        Shape::Unheld,
        Shape::HeldSuccess,
    ] {
        shape(one);
    }
}

#[test]
fn membership_on_the_node() {
    let all = sweep(seeds(), |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        look(
            seed,
            report.policy,
            &report.run,
            report.records,
            report.schedule.drifts.clone(),
        )
    });
    print("membership on the node", &all);
}

/// Shape (a) of `sim/move.rs`: whether and when node 3 collects its replica of X.
#[test]
fn shape_a_of_the_move() {
    use ananke_env::sim::{Sim, SimConfig};
    use ananke_sim::r#move;
    use ananke_sim::ranges::FIRST_RANGE;

    let all = sweep(seeds(), |seed| {
        let run = r#move::crash_stayer(seed, RangeVariants::correct());
        let checked = run.check();
        let left = run.records.iter().find_map(|record| match &record.event {
            TraceEvent::RaftConfig {
                server,
                range: FIRST_RANGE,
                old,
                joint: false,
                ..
            } if *server == run.leader && !old.contains(&3) => Some(record.at),
            _ => None,
        });
        let left = left.expect("node 3 left the configuration in force");
        let removed: Vec<(u64, u64, Duration)> = run
            .records
            .iter()
            .filter_map(|record| match record.event {
                TraceEvent::RangeRemoved { range, .. } => Some((
                    u64::from(record.node.expect("a node").get()),
                    range,
                    record.at.duration_since(left),
                )),
                _ => None,
            })
            .collect();
        let end = run.records.last().expect("records").at.duration_since(left);
        let sim = Sim::new(SimConfig::new(seed));
        let seen = look(
            seed,
            sim.policy(),
            &sim.run_header(),
            run.records,
            vec![0; 4],
        );
        (checked, removed, end, seen)
    });
    let mut took: Vec<Duration> = Vec::new();
    for (seed, (checked, removed, end, _)) in all.iter().enumerate() {
        if let Err(why) = checked {
            println!("move (a), seed {seed}: {why}");
        }
        match removed[..] {
            [(3, FIRST_RANGE, after)] => took.push(after),
            _ => println!("move (a), seed {seed}: removed {removed:?}, the run ends {end:?} after"),
        }
    }
    took.sort_unstable();
    println!(
        "move (a): node 3 collected X once on {} of {} seeds, {:?} to {:?} after it left, the \
         median {:?}; the runs end {:?} to {:?} after it left",
        took.len(),
        all.len(),
        took.first(),
        took.last(),
        took.get(took.len() / 2),
        all.iter().map(|(_, _, end, _)| *end).min(),
        all.iter().map(|(_, _, end, _)| *end).max()
    );
    let seen: Vec<Seen> = all.into_iter().map(|(.., seen)| seen).collect();
    print("shape (a) of the move", &seen);
}

/// How long a start could find a replica whose creation the trace lacks: from the switch of an
/// install of a range a node removed (`SpanInstalled`) to its `RangeCreated`, and how many
/// crashes fell in there.
#[test]
fn install_windows_on_the_node() {
    #[derive(Default)]
    struct Window {
        installs: usize,
        open: Duration,
        longest: Duration,
        cut: usize,
        readded: usize,
        readded_open: Duration,
        readded_longest: Duration,
        readded_cut: usize,
        crashes: usize,
        crashes_after_a_removal: usize,
        run: Duration,
        verdict: Option<String>,
    }
    fn group(key: &[u8]) -> Option<u64> {
        let (tenant, rest) = key.split_first_chunk::<8>()?;
        if u64::from_be_bytes(*tenant) != ananke_raft::store::RAFT_TENANT {
            return None;
        }
        let (group, _) = rest.split_first_chunk::<8>()?;
        Some(u64::from_be_bytes(*group))
    }
    let all = sweep(seeds(), |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        let mut seen = Window::default();
        let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let mut removed: BTreeSet<(u64, u64)> = BTreeSet::new();
        for record in &report.records {
            let node = record.node.map(|node| u64::from(node.get()));
            match &record.event {
                TraceEvent::SpanInstalled { added, spans, .. } if !added.is_empty() => {
                    let node = node.expect("a node");
                    for range in spans.iter().filter_map(|(start, _)| group(start)) {
                        open.insert((node, range), record.at);
                    }
                }
                TraceEvent::RangeCreated { range, .. } => {
                    let node = node.expect("a node");
                    if let Some(at) = open.remove(&(node, *range)) {
                        let took = record.at.duration_since(at);
                        seen.installs += 1;
                        seen.open += took;
                        seen.longest = seen.longest.max(took);
                        if removed.remove(&(node, *range)) {
                            seen.readded += 1;
                            seen.readded_open += took;
                            seen.readded_longest = seen.readded_longest.max(took);
                        }
                    }
                }
                TraceEvent::RaftSnapshot {
                    range,
                    taken: false,
                    ..
                } => {
                    // An install over a replica that is there makes none.
                    if let Some(node) = node {
                        open.remove(&(node, *range));
                    }
                }
                TraceEvent::RangeRemoved { range, .. } => {
                    removed.insert((node.expect("a node"), *range));
                }
                TraceEvent::NodeCrashed { node } => {
                    let node = u64::from(node.get());
                    seen.crashes += 1;
                    if removed.iter().any(|(of, _)| *of == node) {
                        seen.crashes_after_a_removal += 1;
                    }
                    let cut: Vec<(u64, u64)> =
                        open.keys().filter(|(of, _)| *of == node).copied().collect();
                    for key in cut {
                        open.remove(&key);
                        seen.cut += 1;
                        if removed.contains(&key) {
                            seen.readded_cut += 1;
                        }
                    }
                }
                _ => {}
            }
        }
        seen.run = report.records.last().map_or(Duration::ZERO, |r| {
            r.at.duration_since(Instant::from_nanos(0))
        });
        seen.verdict = report.check().err();
        seen
    });
    let sum = |of: &dyn Fn(&Window) -> usize| all.iter().map(of).sum::<usize>();
    println!(
        "WINDOW {} seeds, {} failed; {} crashes, {} of a node that had removed a range; the runs \
         last {:?} in all",
        all.len(),
        all.iter().filter(|seen| seen.verdict.is_some()).count(),
        sum(&|seen| seen.crashes),
        sum(&|seen| seen.crashes_after_a_removal),
        all.iter().map(|seen| seen.run).sum::<Duration>()
    );
    println!(
        "WINDOW installs that create: {}, open {:?} in all, at most {:?}, cut by a crash {}",
        sum(&|seen| seen.installs),
        all.iter().map(|seen| seen.open).sum::<Duration>(),
        all.iter().map(|seen| seen.longest).max(),
        sum(&|seen| seen.cut)
    );
    println!(
        "WINDOW of a range the node had removed: {}, open {:?} in all, at most {:?}, cut by a \
         crash {}",
        sum(&|seen| seen.readded),
        all.iter().map(|seen| seen.readded_open).sum::<Duration>(),
        all.iter().map(|seen| seen.readded_longest).max(),
        sum(&|seen| seen.readded_cut)
    );
}
