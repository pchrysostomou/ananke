//! Review evidence only, never merged. Check 15's fold as it is, as it was before, and a
//! reader written from SHARD.md §8's words, over the event orders of real runs: first as they
//! are, and then with every configuration's voters drawn at random.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::invariants::rev168_folds;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::NodeVariants;

use crate::{install, membership, r#move, raft, reseed, rev168, seeds, shard, split, sweep};

/// How many times a run's voters are drawn anew.
const DRAWS: u64 = 60;

struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

/// The records that say who leads what, with which voters.
fn told(records: &[TraceRecord]) -> Vec<TraceRecord> {
    let told = |event: &TraceEvent| {
        matches!(
            event,
            TraceEvent::RangeCreated { .. }
                | TraceEvent::RaftConfig { .. }
                | TraceEvent::RaftLeader { .. }
                | TraceEvent::RaftTerm { .. }
                | TraceEvent::RaftRecovered { .. }
                | TraceEvent::RangeRemoved { .. }
                | TraceEvent::NodeCrashed { .. }
                | TraceEvent::RaftRefused { .. }
        )
    };
    records.iter().filter(|r| told(&r.event)).cloned().collect()
}

/// What one record says of one replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Word {
    Elected,
    OutOfOffice,
    Gone,
    Holds,
}

fn word(record: &TraceRecord, range: u64, server: u64) -> Option<Word> {
    let here = record.node.map(|node| u64::from(node.get())) == Some(server);
    match &record.event {
        TraceEvent::RaftLeader {
            range: r,
            server: s,
            ..
        } if (*r, *s) == (range, server) => Some(Word::Elected),
        TraceEvent::RaftTerm {
            range: r,
            server: s,
            role,
            ..
        } if (*r, *s) == (range, server) && *role != "leader" => Some(Word::OutOfOffice),
        TraceEvent::RaftRecovered {
            range: r,
            server: s,
            ..
        } if (*r, *s) == (range, server) => Some(Word::OutOfOffice),
        TraceEvent::RangeRemoved { range: r, .. } if *r == range && here => Some(Word::Gone),
        TraceEvent::NodeCrashed { node } if u64::from(node.get()) == server => Some(Word::Gone),
        TraceEvent::RaftRefused { server: s, .. } if *s == server => Some(Word::Gone),
        TraceEvent::RaftConfig {
            range: r,
            server: s,
            ..
        } if (*r, *s) == (range, server) => Some(Word::Holds),
        TraceEvent::RangeCreated { range: r, .. } if *r == range && here => Some(Word::Holds),
        _ => None,
    }
}

type Sides = (usize, Option<usize>);

fn distinct(voters: &[u64]) -> usize {
    let mut voters = voters.to_vec();
    voters.sort_unstable();
    voters.dedup();
    voters.len()
}

fn sides(record: &TraceRecord) -> Option<Sides> {
    match &record.event {
        TraceEvent::RaftConfig {
            old, new, joint, ..
        } => Some((distinct(old), joint.then(|| distinct(new)))),
        TraceEvent::RangeCreated { voters, .. } => Some((distinct(voters), None)),
        _ => None,
    }
}

/// Whether `server` leads `range` just before record `at`, by the last word on its office.
fn leads(records: &[TraceRecord], at: usize, range: u64, server: u64) -> bool {
    let last = records[..at]
        .iter()
        .rev()
        .find_map(|record| word(record, range, server).filter(|word| *word != Word::Holds));
    last == Some(Word::Elected)
}

/// The configuration a replica holds just before record `at`, by its last word on one.
fn holds(records: &[TraceRecord], at: usize, range: u64, server: u64) -> Option<Sides> {
    records[..at]
        .iter()
        .rev()
        .find_map(|record| match word(record, range, server)? {
            Word::Holds => Some(sides(record)),
            Word::Gone => Some(None),
            _ => None,
        })?
}

/// SHARD.md §8, check 15: the first record at which a leader of a range has a configuration
/// in force with a side of fewer than three voters, where the range's one before it had
/// three. A joint entry follows its own old side. The record, the leader and the range.
fn read(records: &[TraceRecord]) -> Option<(usize, u64, u64)> {
    let mut before: BTreeMap<u64, bool> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        let (range, server, in_force) = match &record.event {
            TraceEvent::RaftConfig { range, server, .. } if leads(records, at, *range, *server) => {
                (*range, *server, sides(record))
            }
            TraceEvent::RaftLeader { range, server, .. } => {
                (*range, *server, holds(records, at, *range, *server))
            }
            _ => continue,
        };
        let Some((old, new)) = in_force else { continue };
        let short = old < 3 || new.is_some_and(|new| new < 3);
        let had_three = before.insert(range, !short) == Some(true) || (new.is_some() && old >= 3);
        if short && had_three {
            return Some((at, server, range));
        }
    }
    None
}

/// `records` with the voters of `odds` in a hundred of the configurations drawn anew, joint or
/// plain, and three voters in the others.
fn drawn(records: &[TraceRecord], dice: &mut Dice, odds: u64) -> Vec<TraceRecord> {
    const SETS: [&[u64]; 6] = [
        &[1],
        &[1, 2],
        &[1, 1, 2],
        &[1, 2, 3],
        &[1, 2, 4],
        &[1, 2, 3, 4],
    ];
    let mut records = records.to_vec();
    for record in &mut records {
        let any = dice.below(100) < odds;
        let mut set = || {
            let set = SETS[usize::try_from(dice.below(6)).expect("small")];
            if any { set.to_vec() } else { vec![1, 2, 3] }
        };
        match &mut record.event {
            TraceEvent::RangeCreated { voters, .. } => *voters = set(),
            TraceEvent::RaftConfig {
                old, new, joint, ..
            } => {
                *old = set();
                let other = set();
                *joint = other.len() != 3 || other[2] == 4;
                *new = if *joint { other } else { Vec::new() };
            }
            _ => {}
        }
    }
    records
}

/// What one run gave.
#[derive(Default)]
struct Found {
    /// Creations of a replica in office, and of one that already held a configuration.
    created_in_office: usize,
    created_over: usize,
    creations: usize,
    elections: usize,
    crashes: usize,
    refusals: usize,
    /// Draws in violation: at an appended configuration, and at an election.
    at_append: usize,
    at_election: usize,
    /// The run itself, with its own voters, in violation.
    itself: usize,
}

fn agree(name: &str, seed: u64, records: &[TraceRecord]) -> Result<Option<usize>, String> {
    let [now, before] = rev168_folds(records);
    if now != before {
        return Err(format!(
            "{name}, seed {seed}: now {now:?}, before {before:?}"
        ));
    }
    let read = read(records);
    let said = read.map(|(at, server, range)| (at, format!("leader {server} of range {range} ")));
    let same = match (&now, &said) {
        (None, None) => true,
        (Some((at, why)), Some((place, words))) => at == place && why.contains(words.as_str()),
        _ => false,
    };
    if !same {
        return Err(format!(
            "{name}, seed {seed}: the fold {now:?}, the reader {said:?}"
        ));
    }
    Ok(read.map(|(at, _, _)| at))
}

fn asked(name: &str, seed: u64, records: &[TraceRecord]) -> Result<Found, String> {
    let records = told(records);
    let mut found = Found::default();
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::RangeCreated { range, .. } => {
                let server = u64::from(record.node.expect("a creation's node").get());
                found.creations += 1;
                found.created_in_office += usize::from(leads(&records, at, *range, server));
                found.created_over += usize::from(holds(&records, at, *range, server).is_some());
            }
            TraceEvent::RaftLeader { .. } => found.elections += 1,
            TraceEvent::NodeCrashed { .. } => found.crashes += 1,
            TraceEvent::RaftRefused { .. } => found.refusals += 1,
            _ => {}
        }
    }
    found.itself = usize::from(agree(name, seed, &records)?.is_some());
    let mut dice = Dice(seed ^ 0x0168_0015);
    for draw in 0..DRAWS {
        let odds = [3, 15, 60][usize::try_from(draw % 3).expect("small")];
        let records = drawn(&records, &mut dice, odds);
        if let Some(at) = agree(name, seed, &records)? {
            match records[at].event {
                TraceEvent::RaftLeader { .. } => found.at_election += 1,
                _ => found.at_append += 1,
            }
        }
    }
    Ok(found)
}

/// Every seed of the tier of one scenario. How many failed, with the first ones' words.
fn over(name: &str, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) -> usize {
    let outcomes = sweep(seeds(), |seed| asked(name, seed, &run(seed)));
    let failed: Vec<&String> = outcomes.iter().filter_map(|o| o.as_ref().err()).collect();
    let found: Vec<&Found> = outcomes.iter().filter_map(|o| o.as_ref().ok()).collect();
    let sum = |of: fn(&Found) -> usize| found.iter().map(|f| of(f)).sum::<usize>();
    println!(
        "{name}: {} runs, {} parted; {} creations, {} in office, {} over a held configuration; \
         {} elections, {} crashes, {} refused stores; the runs themselves in violation {}; of \
         {} draws {} in violation at an append and {} at an election",
        seeds(),
        failed.len(),
        sum(|f| f.creations),
        sum(|f| f.created_in_office),
        sum(|f| f.created_over),
        sum(|f| f.elections),
        sum(|f| f.crashes),
        sum(|f| f.refusals),
        sum(|f| f.itself),
        found.len() as u64 * DRAWS,
        sum(|f| f.at_append),
        sum(|f| f.at_election),
    );
    for why in failed.iter().take(3) {
        println!("PARTED {why}");
    }
    assert_eq!(
        sum(|f| f.created_in_office),
        0,
        "{name}: a replica created in office"
    );
    failed.len()
}

fn correct() -> (Variants, NodeVariants, RangeVariants) {
    (
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    )
}

#[test]
fn moves() {
    let mut parted = 0;
    for (name, variants) in [
        ("the correct move", RangeVariants::correct()),
        (
            "RemoveBeforeCaughtUp",
            RangeVariants::of(&[RangeVariant::RemoveBeforeCaughtUp]),
        ),
        (
            "JointBeforeCaughtUp",
            RangeVariants::of(&[RangeVariant::JointBeforeCaughtUp]),
        ),
        (
            "PlaceholderAcknowledges",
            RangeVariants::of(&[RangeVariant::PlaceholderAcknowledges]),
        ),
    ] {
        parted += over(name, |seed| r#move::crash_stayer(seed, variants).records);
    }
    parted += over("changes to 2 to 5 voters under faults", |seed| {
        rev168::run(seed, RangeVariants::correct(), 2)
    });
    assert_eq!(parted, 0);
}

#[test]
fn sweeps() {
    let (cores, node, range) = correct();
    let mut parted = over("the sharded sweep", |seed| {
        shard::run(seed).records().to_vec()
    });
    parted += over("the node sweep", |seed| {
        raft::run_on_the_node(seed, cores, node, range).records
    });
    parted += over("membership on the node", |seed| {
        membership::run_on_node(raft::Cluster::Node, seed, cores, node, range).records
    });
    assert_eq!(parted, 0);
}

#[test]
fn directed() {
    let (cores, node, range) = correct();
    let mut parted = over("install", |seed| install::run(seed, cores, node).records);
    parted += over("install, the joiner re-seeded", |seed| {
        install::run_joiner_reseed(seed).records
    });
    parted += over("re-seed", |seed| reseed::run(seed, cores, node).records);
    parted += over("re-seed, restarted again", |seed| {
        reseed::run_restarted_again(seed, cores, node).records
    });
    parted += over("re-seed after a split", |seed| {
        reseed::run_after_split(seed).records
    });
    parted += over("split after a re-seed", |seed| {
        reseed::run_split_after_reseed(seed, node).records
    });
    parted += over("split of a replayed range", |seed| {
        reseed::run_split_of_a_replayed_range(seed, node).records
    });
    parted += over("split's votes", |seed| split::run(seed, range).records);
    parted += over("split's overlap", |seed| {
        split::run_overlap(seed, range).records
    });
    parted += over("split, cut from the start", |seed| {
        split::run_cut_from_the_start(seed).records
    });
    parted += over("split's late copy", |seed| {
        split::run_late_copy(seed, range).records
    });
    assert_eq!(parted, 0);
}
