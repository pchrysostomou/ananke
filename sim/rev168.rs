//! Review: random changes of X's voters under faults, and what checks 3, 13 and 15 say.

use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::{SimConfig, TraceRecord};
use ananke_raft::apply::Command;
use ananke_raft::core::RaftConfig;
use ananke_raft::invariants::Checker;
use ananke_raft::message::Message;
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use bytes::Bytes;

use crate::raft::{leader_of_range, messages_of, server_addr};
use crate::ranges::fixture::{Cluster, add, config, start};
use crate::ranges::{FIRST_RANGE, ROOT_RANGE};
use crate::{seeds, sweep, traced};

struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn ms(&mut self, n: u64) -> Duration {
        Duration::from_millis(self.below(n))
    }
}

/// `size` of the five nodes.
fn subset(dice: &mut Dice, size: u64) -> Vec<u64> {
    let mut all: Vec<u64> = (1..=5).collect();
    while all.len() as u64 > size {
        let at = dice.below(all.len() as u64) as usize;
        all.remove(at);
    }
    all
}

/// Six steps of a run: writes, then a change of X's voters to `least` to five of the five
/// nodes or a transfer, then a fault inside it, then a heal.
pub(crate) fn run(seed: u64, variants: RangeVariants, least: u64) -> Vec<TraceRecord> {
    let mut dice = Dice(seed ^ 0x5eed_0168);
    let mut simulation = SimConfig::new(seed);
    simulation.fs.latency_min = Duration::from_micros(100);
    simulation.fs.latency_max = Duration::from_millis(2);
    let mut cluster = Cluster::with_sim(
        simulation,
        (1..=5).map(|id| {
            let mut config = config(id);
            config.raft.snapshot_threshold = 4;
            config.range_variants = variants;
            config
        }),
    );
    for node in [4, 5] {
        let _ = cluster.call(ROOT_RANGE, add(node, server_addr(node)));
    }
    let nodes = cluster.nodes.clone();
    for _ in 0..6 {
        let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
        for value in 0..dice.below(7) {
            let put = Command::Put {
                key: Bytes::from_static(b"k0"),
                value: Bytes::from(vec![u8::try_from(value).unwrap()]),
            };
            let at = server_addr(leader);
            let _ = cluster.soft_call(FIRST_RANGE, put, at, Duration::from_millis(40));
        }
        let command = if dice.below(5) == 0 {
            Command::Transfer {
                to: 1 + dice.below(5),
            }
        } else {
            let size = least + dice.below(6 - least);
            Command::Change {
                voters: subset(&mut dice, size),
            }
        };
        let wait = dice.ms(120);
        let _ = cluster.soft_call(FIRST_RANGE, command, server_addr(leader), wait);
        let victim = if dice.below(2) == 0 {
            leader
        } else {
            1 + dice.below(5)
        };
        let at = nodes[victim as usize - 1].0;
        let others: Vec<_> = nodes.iter().map(|(n, _)| *n).filter(|n| *n != at).collect();
        let kind = dice.below(5);
        match kind {
            0 | 1 => cluster.sim.crash(at),
            2 => cluster.sim.partition(&[at], &others),
            3 => {
                for other in &others {
                    cluster.sim.limit_frames(*other, at, 1024);
                }
            }
            _ => {}
        }
        cluster.sim.run_for(dice.ms(900));
        cluster.sim.heal();
        if kind < 2 {
            cluster.sim.restart(at);
            start(&cluster.sim, at, nodes[victim as usize - 1].1.clone());
        }
        cluster.sim.run_for(dice.ms(1200));
    }
    cluster.sim.run_for(Duration::from_secs(5));
    cluster.sim.trace()
}

/// What a run held, read off the trace without the checks.
#[derive(Default)]
struct Held {
    changes: usize,
    /// Joint entries that a leader appended with a voter its old set does not have.
    incoming: usize,
    /// Leaders of X on nodes 4 and 5.
    far_leads: usize,
    /// Configurations of under three voters on a server in office, after a full one of X.
    short: usize,
    /// The same on any server.
    short_anywhere: usize,
    /// Successes past index zero from a node without a replica of X.
    empty_words: usize,
    rounds: usize,
    installs: usize,
}

fn held(records: &[TraceRecord]) -> Held {
    let mut held = Held::default();
    let mut leaders = BTreeSet::new();
    let mut replicas = BTreeSet::new();
    let mut full = false;
    for record in records {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftChangeAccepted {
                range: FIRST_RANGE, ..
            } => held.changes += 1,
            TraceEvent::RaftLearnerRound {
                range: FIRST_RANGE,
                caught_up: true,
                ..
            } => held.rounds += 1,
            TraceEvent::RaftSnapshot {
                range: FIRST_RANGE,
                taken: false,
                ..
            } => held.installs += 1,
            TraceEvent::RangeCreated {
                range: FIRST_RANGE, ..
            } => {
                replicas.insert(node.unwrap());
            }
            TraceEvent::RangeRemoved {
                range: FIRST_RANGE, ..
            } => {
                replicas.remove(&node.unwrap());
                leaders.remove(&node.unwrap());
            }
            TraceEvent::NodeCrashed { node } => {
                leaders.remove(&u64::from(node.get()));
            }
            TraceEvent::RaftTerm {
                range: FIRST_RANGE,
                server,
                role,
                ..
            } if *role != "leader" => {
                leaders.remove(server);
            }
            TraceEvent::RaftLeader {
                range: FIRST_RANGE,
                server,
                ..
            } => {
                leaders.insert(*server);
                held.far_leads += usize::from(*server > 3);
            }
            TraceEvent::RaftConfig {
                range: FIRST_RANGE,
                server,
                old,
                new,
                joint,
                ..
            } => {
                let small = old.len() < 3 || (*joint && new.len() < 3);
                held.short_anywhere += usize::from(small);
                if leaders.contains(server) {
                    held.short += usize::from(small && (full || (*joint && old.len() >= 3)));
                    full = !small;
                    if *joint && new.iter().any(|voter| !old.contains(voter)) {
                        held.incoming += 1;
                    }
                }
            }
            TraceEvent::MessageSent { payload, .. } if !replicas.contains(&node.unwrap_or(0)) => {
                for (range, message) in messages_of(payload) {
                    if let Message::AppendEntriesResponse {
                        success: true,
                        match_index,
                        ..
                    } = message
                        && range == FIRST_RANGE
                        && match_index > 0
                    {
                        held.empty_words += 1;
                    }
                }
            }
            _ => {}
        }
    }
    held
}

/// One seed: what it held, and what each check said.
struct Said {
    held: Held,
    range_layer: Vec<(Fold, String)>,
    ended: Result<(), String>,
    raft: Result<(), String>,
    incoming: Result<(), String>,
}

fn asked(seed: u64, variants: RangeVariants, least: u64) -> Result<Said, String> {
    let records = catch_unwind(AssertUnwindSafe(|| run(seed, variants, least)));
    let records = records.map_err(|why| {
        why.downcast_ref::<String>()
            .cloned()
            .or_else(|| why.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_else(|| "a panic of another type".to_owned())
    })?;
    let folded = invariants::folded_for_moves(&records);
    assert!(folded.asks(Fold::ReplicationFactor));
    let range_layer = folded
        .verdicts()
        .into_iter()
        .filter_map(|(fold, said)| said.err().map(|why| (fold, why)))
        .collect();
    let mut raft = Checker::for_membership(3, RaftConfig::default().election_ticks.0);
    raft.extend(traced(&records));
    Ok(Said {
        held: held(&records),
        range_layer,
        ended: invariants::all_for_moves(&records),
        raft: raft.verdict(),
        incoming: raft.incoming_voters(),
    })
}

fn all(name: &str, variants: RangeVariants, least: u64) -> Vec<(u64, Said)> {
    let outcomes = sweep(seeds(), |seed| asked(seed, variants, least));
    let mut said = Vec::new();
    let mut stopped = BTreeMap::new();
    for (seed, outcome) in outcomes.into_iter().enumerate() {
        match outcome {
            Ok(one) => said.push((seed as u64, one)),
            Err(why) => {
                let words = why.split_once(": ").map_or(why.as_str(), |(_, rest)| rest);
                let words: String = words.chars().filter(|c| !c.is_ascii_digit()).collect();
                let entry = stopped.entry(words).or_insert((0, seed));
                entry.0 += 1;
            }
        }
    }
    let sum = |of: fn(&Held) -> usize| said.iter().map(|(_, s)| of(&s.held)).sum::<usize>();
    println!(
        "{name}: {} runs of {}; changes {}, joint entries with a new voter {}, rounds {}, \
         installs {}, leads of 4 or 5 {}, short on a leader {}, short anywhere {}, words of \
         a node without X {}",
        said.len(),
        seeds(),
        sum(|h| h.changes),
        sum(|h| h.incoming),
        sum(|h| h.rounds),
        sum(|h| h.installs),
        sum(|h| h.far_leads),
        sum(|h| h.short),
        sum(|h| h.short_anywhere),
        sum(|h| h.empty_words),
    );
    for (words, (count, seed)) in stopped {
        println!("{name}: {count} runs stopped, first seed {seed}: {words}");
    }
    let mut found: BTreeMap<String, (usize, u64, String)> = BTreeMap::new();
    for (seed, one) in &said {
        let mut note = |what: String, why: &str| {
            let entry = found.entry(what).or_insert((0, *seed, why.to_owned()));
            entry.0 += 1;
        };
        for (fold, why) in &one.range_layer {
            note(format!("fold {fold:?}"), why);
        }
        if one.range_layer.is_empty()
            && let Err(why) = &one.ended
        {
            note("the run's end".to_owned(), why);
        }
        if let Err(why) = &one.raft {
            let what = why.split(':').next().unwrap_or("");
            note(format!("raft: {what}"), why);
        }
        if let Err(why) = &one.incoming {
            note("check 13 alone".to_owned(), why);
        }
    }
    for (what, (count, seed, why)) in found {
        println!("{name}: {what}: {count} runs, first seed {seed}: {why}");
    }
    said
}

/// Neither check fails a correct node, whatever changes to three or more voters it makes.
#[test]
fn checks_13_and_15_pass_the_correct_node() {
    let said = all("correct, 3 to 5 voters", RangeVariants::correct(), 3);
    assert!(said.iter().any(|(_, one)| one.held.far_leads > 0));
    for (seed, one) in &said {
        assert_eq!(one.incoming, Ok(()), "seed {seed}");
        let factor = one
            .range_layer
            .iter()
            .find(|(fold, _)| *fold == Fold::ReplicationFactor);
        assert_eq!(factor, None, "seed {seed}");
        assert_eq!(one.held.short, 0, "seed {seed}");
    }
}

/// Every other check on the same runs.
#[test]
fn every_check_passes_the_correct_node() {
    let said = all("correct, every check", RangeVariants::correct(), 3);
    for (seed, one) in &said {
        assert_eq!((&one.ended, &one.raft), (&Ok(()), &Ok(())), "seed {seed}");
    }
}

/// Check 15 fails a run if and only if a leader held a configuration short of the factor
/// after a full one.
#[test]
fn check_15_sees_every_short_configuration_of_a_leader() {
    let said = all("correct, 2 to 5 voters", RangeVariants::correct(), 2);
    let mut both = 0;
    for (seed, one) in &said {
        let tripped = one
            .range_layer
            .iter()
            .any(|(fold, _)| *fold == Fold::ReplicationFactor);
        assert_eq!(tripped, one.held.short > 0, "seed {seed}");
        both += usize::from(tripped);
    }
    println!(
        "check 15 and the reader agree on {} runs, {both} short",
        said.len()
    );
    assert!(both > 0);
}

/// Check 13 fails a run if and only if a leader took a voter on early.
#[test]
fn check_13_sees_every_early_joint_entry() {
    let variants = RangeVariants::of(&[RangeVariant::JointBeforeCaughtUp]);
    let said = all("JointBeforeCaughtUp", variants, 3);
    let mut both = 0;
    for (seed, one) in &said {
        assert_eq!(one.incoming.is_err(), one.held.incoming > 0, "seed {seed}");
        both += usize::from(one.incoming.is_err());
    }
    println!(
        "check 13 and the reader agree on {} runs, {both} early",
        said.len()
    );
    assert!(both > 0);
}

/// What the checks say of a node that acknowledges what it does not hold.
#[test]
fn what_the_checks_say_of_an_acknowledging_placeholder() {
    let variants = RangeVariants::of(&[RangeVariant::PlaceholderAcknowledges]);
    let said = all("PlaceholderAcknowledges", variants, 3);
    let quiet: Vec<u64> = said
        .iter()
        .filter(|(_, one)| {
            one.held.empty_words > 0
                && one.held.incoming > 0
                && one.incoming.is_ok()
                && one.raft.is_ok()
        })
        .map(|(seed, _)| *seed)
        .collect();
    let told = said
        .iter()
        .filter(|(_, one)| one.held.empty_words > 0)
        .count();
    println!(
        "PlaceholderAcknowledges: a node without X spoke on {told} runs; of those with a \
         joint entry too, no Raft check failed on {}: {quiet:?}",
        quiet.len()
    );
    assert!(told > 0);
}
