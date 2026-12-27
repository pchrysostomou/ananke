//! With which voters the rebalancers began their moves, beside the ones that each range's leader had.
//!
//! The event of a move names its two ends. The request that leaves the rebalancer's node with it names
//! the generation of the descriptor that the move was planned with too, and the trace has the voters of
//! each generation.
// PROPOSED(D-NNN)

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{RebalancePhase, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::client::RangedRequest;

use super::five::ALL;

/// Whether each move of a rebalancer began with the voters that the range's leader had at that moment.
///
/// The leader's voters are those of the latest configuration in its log. Where that one is joint, a
/// change is under way, and no move should begin.
///
/// The moves of an operator, whose node comes after the cluster's, are not asked about. Its driver
/// reads the descriptor from the range's leader right before, and records the move once the request has
/// left.
///
/// # Errors
///
/// The first move that began with other voters, or for which no request left though the
/// rebalancer's node was up.
pub(super) fn planned(records: &[TraceRecord]) -> Result<(), String> {
    let mut leaders = BTreeMap::new();
    // By range and server: the voters of the latest configuration, or `None` where it is joint.
    let mut configs: BTreeMap<(u64, u64), Option<BTreeSet<u64>>> = BTreeMap::new();
    // By range and generation.
    let mut described: BTreeMap<(u64, u64), BTreeSet<u64>> = BTreeMap::new();
    // By node and range: the moves that have begun and whose request has not left.
    let mut begun: BTreeSet<(u64, u64)> = BTreeSet::new();
    for record in records {
        super::lead(&mut leaders, record);
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            continue;
        };
        match &record.event {
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                joint,
                ..
            } => {
                let voters = (!joint).then(|| old.iter().copied().collect());
                configs.insert((*range, *server), voters);
            }
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                described.insert((*range, *generation), voters.iter().copied().collect());
            }
            TraceEvent::RebalanceMove {
                range,
                phase: RebalancePhase::Began,
                ..
            } if node <= ALL => {
                begun.insert((node, *range));
            }
            TraceEvent::NodeCrashed { .. } => begun.retain(|(by, _)| *by != node),
            TraceEvent::MessageSent { payload, .. } if begun.iter().any(|(by, _)| *by == node) => {
                let Ok(asked) = RangedRequest::decode(payload.bytes().clone()) else {
                    continue;
                };
                let (range, generation) = (asked.range.get(), asked.generation);
                let moves_it = matches!(asked.request.command, Command::MoveReplica { .. });
                if !moves_it || !begun.remove(&(node, range)) {
                    continue;
                }
                let with = described.get(&(range, generation));
                let leader = leaders.get(&range).map(|(leader, _)| *leader);
                let has = leader.and_then(|leader| configs.get(&(range, leader)));
                if with.is_none() || has.and_then(Option::as_ref) != with {
                    return Err(format!(
                        "a move of range {range} began at {:?} with the voters {with:?} of \
                         generation {generation}, and its leader {leader:?} has {has:?}",
                        record.at
                    ));
                }
            }
            _ => {}
        }
    }
    match begun.first() {
        Some((by, range)) => Err(format!(
            "node {by} began a move of range {range} and asked nobody for it"
        )),
        None => Ok(()),
    }
}
