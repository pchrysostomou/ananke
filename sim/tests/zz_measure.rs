//! Temporary, never committed: what stood behind each collection of the membership sweep on the
//! node, what the leaders refused and what they answered, read off the trace.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::core::Variants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, seeds, sweep};

#[derive(Clone, Debug)]
struct Own {
    generation: u64,
    names_it: bool,
    was_voter: bool,
    led: bool,
}

#[derive(Clone, Copy, Debug, Default)]
struct Seen {
    /// On a later generation, the replica's own naming its node, or leaving it out.
    later_named: u64,
    later_out: u64,
    /// On its own generation: never a voter, applied its removal leading, or following.
    equal_learner: u64,
    equal_led: u64,
    equal_followed: u64,
    named: u64,
    in_change: u64,
    voided: u64,
    mismatch: u64,
    answers: u64,
    answers_naming: u64,
    again: u64,
    /// Replicas at the run's end whose own descriptor leaves their node out.
    left: u64,
}

fn seen(records: &[TraceRecord]) -> Seen {
    let mut seen = Seen::default();
    let mut own: BTreeMap<(u64, u64), Own> = BTreeMap::new();
    let mut leads: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut gone: BTreeSet<(u64, u64)> = BTreeSet::new();
    for record in records {
        let node = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } => {
                if *role == "leader" {
                    leads.insert((*server, *range));
                } else {
                    leads.remove(&(*server, *range));
                }
            }
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            } => {
                let key = (node.expect("a node"), *range);
                seen.again += u64::from(gone.remove(&key));
                let names_it = voters.contains(&key.0);
                own.insert(
                    key,
                    Own {
                        generation: *generation,
                        names_it,
                        was_voter: names_it,
                        led: false,
                    },
                );
            }
            TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                let key = (node.expect("a node"), *range);
                let names_it = voters.contains(&key.0);
                let before = own.get(&key).cloned();
                own.insert(
                    key,
                    Own {
                        generation: *generation,
                        names_it,
                        was_voter: names_it || before.as_ref().is_some_and(|own| own.was_voter),
                        led: match &before {
                            Some(own) if own.generation == *generation => own.led,
                            _ => leads.contains(&key),
                        },
                    },
                );
            }
            TraceEvent::RangeCollectionRefused { cause, .. } => match cause.as_str() {
                "named" => seen.named += 1,
                "in-change" => seen.in_change += 1,
                "voided" => seen.voided += 1,
                _ => seen.mismatch += 1,
            },
            TraceEvent::RangeCollectionAnswered { asker, voters, .. } => {
                seen.answers += 1;
                seen.answers_naming += u64::from(voters.contains(asker));
            }
            TraceEvent::RangeRemoved {
                range,
                generation,
                cause: RangeRemovedCause::Collected,
                kept: Some(kept),
                ..
            } => {
                let key = (node.expect("a node"), *range);
                let own = own.remove(&key).expect("it had one");
                assert_eq!(own.generation, *generation);
                gone.insert(key);
                *match (kept.excluded_at == *generation, own.names_it, own.was_voter, own.led) {
                    (false, true, _, _) => &mut seen.later_named,
                    (false, false, _, _) => &mut seen.later_out,
                    (true, _, false, _) => &mut seen.equal_learner,
                    (true, _, true, true) => &mut seen.equal_led,
                    (true, _, true, false) => &mut seen.equal_followed,
                } += 1;
            }
            _ => {}
        }
    }
    seen.left = own.values().filter(|own| !own.names_it).count() as u64;
    seen
}

#[test]
fn zz_measure_membership() {
    let all = sweep(seeds(), |seed| {
        seen(&membership::run_on(Cluster::Node, seed, Variants::default()).records)
    });
    let sum = |of: fn(&Seen) -> u64| all.iter().map(of).sum::<u64>();
    println!(
        "MEASURE {} runs: later, its own naming it {}; later, its own leaving it out {}; equal, \
         never a voter {}; equal, applied its removal leading {}; equal, applied it following {}; \
         refused named {} in-change {} voided {} mismatch {}; answers {}, naming the asker {}; \
         created again {}; left at the end {}",
        all.len(),
        sum(|s| s.later_named),
        sum(|s| s.later_out),
        sum(|s| s.equal_learner),
        sum(|s| s.equal_led),
        sum(|s| s.equal_followed),
        sum(|s| s.named),
        sum(|s| s.in_change),
        sum(|s| s.voided),
        sum(|s| s.mismatch),
        sum(|s| s.answers),
        sum(|s| s.answers_naming),
        sum(|s| s.again),
        sum(|s| s.left),
    );
}
