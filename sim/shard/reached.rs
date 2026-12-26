//! How often a run of the sharded sweep reaches the four harder situations that SHARD.md §12,
//! Stage D, asks of it beside the plain move (D-239), read off the trace:
//!
//! - a node that is no voter of a range applies the range's split. It deletes the right half's keys
//!   and makes no replica of it, which check 8 holds it to (D-228);
//! - the leader of a range crashes while the node that a change brings is still catching up. The
//!   change goes with it (D-032), and the move's operator has to begin it again (D-234);
//! - a split is asked for while the range's voters change. Its leader refuses it (Q23), and no
//!   replica ever finds a joint configuration in force where it applies a split;
//! - a node is given a range again whose replica it had removed (Q26, D-211).

use ananke_env::{ApplyEffect, RangeRemovedCause, RebalancePhase};

use super::*;

/// A change whose leader crashed before the joint entry was in its log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderLost {
    /// The range.
    pub range: u64,
    /// The node that led it.
    pub leader: u64,
    /// How long before the crash it had accepted the change.
    pub after: Duration,
    /// How the move's operator said that the move ended, the first time after the crash.
    pub then: Option<RebalancePhase>,
    /// Whether a move of the range was begun after that.
    pub again: bool,
}

/// How a change of a range's voters stood when somebody asked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    /// Accepted, and its joint entry is not in the leader's log yet.
    CatchingUp,
    /// The leader's configuration in force is joint.
    Joint,
    /// The leader has the new configuration's entry in its log.
    Left,
    /// None that the trace has.
    Unknown,
}

/// What one run reached.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Reached {
    /// Splits that took effect on a node that was no voter of the range there, each as the range,
    /// the split's index and the node.
    pub on_non_voters: Vec<(u64, u64, u64)>,
    /// The changes whose leader crashed while the node that they bring was catching up.
    pub leaders_lost: Vec<LeaderLost>,
    /// Splits that applied as nothing on a replica whose configuration in force at the split was
    /// joint, each as the range, the split's index and the node.
    pub refused_under_joint: Vec<(u64, u64, u64)>,
    /// The replicas that a node was given after it had removed one of the same range, each as the
    /// range and the node.
    pub readds: Vec<(u64, u64)>,
    /// How long each catch-up took that ended with the joint entry.
    pub catch_ups: Vec<Duration>,
    /// How long each leader's configuration was joint.
    pub joints: Vec<Duration>,
    /// When a leader's change went from one phase to the next, by the range and the node.
    phases: BTreeMap<(u64, u64), Vec<(Instant, Phase)>>,
}

/// The configurations that one replica has stated, by the index of the entry that brought each:
/// its voters, and the voters to come while it is joint.
type Stated = BTreeMap<u64, (Vec<u64>, Vec<u64>)>;

impl Reached {
    /// What the run whose trace is `records` reached.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Self {
        let mut reached = Self::default();
        let mut stated: BTreeMap<(u64, u64), Stated> = BTreeMap::new();
        let mut accepted: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let mut joint: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let mut removed: BTreeSet<(u64, u64)> = BTreeSet::new();
        for record in records {
            let on = record.node.map_or(0, |node| u64::from(node.get()));
            match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    voters,
                    cause,
                    floor_index,
                    ..
                } => {
                    let first = BTreeMap::from([(*floor_index, (voters.clone(), Vec::new()))]);
                    stated.insert((*range, on), first);
                    if *cause == RangeCause::Snapshot && removed.contains(&(*range, on)) {
                        reached.readds.push((*range, on));
                    }
                }
                TraceEvent::RangeRemoved { range, cause, .. } => {
                    stated.remove(&(*range, on));
                    if *cause == RangeRemovedCause::Collected {
                        removed.insert((*range, on));
                    }
                }
                TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old,
                    new,
                    joint: is_joint,
                    ..
                } => {
                    let which = (*range, *server);
                    let own = stated.entry(which).or_default();
                    // An entry of a later index is not in the log that this one is the last of.
                    own.retain(|at, _| at < index);
                    own.insert(*index, (old.clone(), new.clone()));
                    let phase = if *is_joint { Phase::Joint } else { Phase::Left };
                    if let Some(began) = accepted.remove(&which) {
                        reached.catch_ups.push(record.at.duration_since(began));
                    }
                    if *is_joint {
                        joint.insert(which, record.at);
                    } else if let Some(began) = joint.remove(&which) {
                        reached.joints.push(record.at.duration_since(began));
                    }
                    let phases = reached.phases.entry(which).or_default();
                    phases.push((record.at, phase));
                }
                TraceEvent::RaftChangeAccepted { range, voters, .. } => {
                    let which = (*range, on);
                    let asked: BTreeSet<u64> = voters.iter().copied().collect();
                    let has = stated.get(&which).and_then(|own| own.last_key_value());
                    if has.is_some_and(|(_, (old, new))| {
                        new.is_empty() && old.iter().copied().collect::<BTreeSet<u64>>() != asked
                    }) {
                        accepted.insert(which, record.at);
                        let phases = reached.phases.entry(which).or_default();
                        phases.push((record.at, Phase::CatchingUp));
                    }
                }
                TraceEvent::RaftTerm { server, range, .. } => {
                    accepted.remove(&(*range, *server));
                }
                TraceEvent::NodeCrashed { node } => {
                    let node = u64::from(node.get());
                    let lost: Vec<(u64, u64)> = (accepted.keys())
                        .filter(|(_, leader)| *leader == node)
                        .copied()
                        .collect();
                    for which in lost {
                        let Some(began) = accepted.remove(&which) else {
                            continue;
                        };
                        reached.leaders_lost.push(LeaderLost {
                            range: which.0,
                            leader: node,
                            after: record.at.duration_since(began),
                            then: None,
                            again: false,
                        });
                    }
                    joint.retain(|(_, server), _| *server != node);
                }
                TraceEvent::RebalanceMove { range, phase, .. } => {
                    for lost in &mut reached.leaders_lost {
                        if lost.range != *range {
                            continue;
                        }
                        match (phase, lost.then) {
                            (RebalancePhase::Began, Some(_)) => lost.again = true,
                            (RebalancePhase::Began, None) | (_, Some(_)) => {}
                            (_, None) => lost.then = Some(*phase),
                        }
                    }
                }
                TraceEvent::RangeSplit { range, index, .. } => {
                    let voter = in_force(&stated, (*range, on), *index)
                        .is_none_or(|(old, new)| old.contains(&on) || new.contains(&on));
                    if !voter {
                        reached.on_non_voters.push((*range, *index, on));
                    }
                }
                TraceEvent::RaftApply {
                    server,
                    range,
                    index,
                    effect: ApplyEffect::Refused,
                    ..
                } => {
                    let is_joint = in_force(&stated, (*range, *server), *index)
                        .is_some_and(|(_, new)| !new.is_empty());
                    if is_joint {
                        reached.refused_under_joint.push((*range, *index, *server));
                    }
                }
                _ => {}
            }
        }
        reached
    }

    /// How a change of `range`'s voters stood at its leader `node` as a refusal of a split came to
    /// its asker, which was at `at` on the asker's clock. `clock` reads a time of the trace there.
    fn phase_at(
        &self,
        range: u64,
        node: u64,
        at: Instant,
        clock: impl Fn(Instant) -> Instant,
    ) -> Phase {
        (self.phases.get(&(range, node)).into_iter().flatten())
            .take_while(|(began, _)| clock(*began) <= at)
            .last()
            .map_or(Phase::Unknown, |(_, phase)| *phase)
    }
}

/// What `stated` has in force for a replica at `index`.
fn in_force(
    stated: &BTreeMap<(u64, u64), Stated>,
    which: (u64, u64),
    index: u64,
) -> Option<&(Vec<u64>, Vec<u64>)> {
    let own = stated.get(&which)?;
    own.range(..=index).next_back().map(|(_, held)| held)
}
