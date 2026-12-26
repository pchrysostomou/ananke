//! How often a run of the sharded sweep reaches the four harder situations that SHARD.md §12,
//! Stage D, asks of it beside the plain move (D-239), read off the trace:
//!
//! - a node that is no voter of a range applies the range's split. It deletes the right half's keys
//!   and makes no replica of it, which check 8 holds it to (D-228);
//! - the leader of a range crashes while the node that a change brings is still catching up. The
//!   change goes with it (D-032), and the move's operator has to begin it again (D-234);
//! - a split is asked for while the range's voters change. Its leader refuses it (Q23), and no
//!   replica ever finds a joint configuration in force where it applies a split;
//! - a node is given a range again whose replica it had removed (Q26, D-211), because the range had
//!   left it or because a move to it had come to nothing.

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
    /// joint, each as the range, the split's index and the node. A node's registration that is
    /// refused applies as nothing too, in the meta range alone, which no move here touches.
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
    pub(super) fn phase_at(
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

#[cfg(test)]
mod tests {
    use super::*;

    fn record(ms: u64, node: u64, event: TraceEvent) -> TraceRecord {
        let at = Instant::from_nanos(ms * 1_000_000);
        TraceRecord {
            at,
            decided: at,
            node: Some(node_id(node)),
            event,
        }
    }

    /// `node` is given range 2, whose voters are 1, 2 and 3 there, at index 5.
    fn created(ms: u64, node: u64, cause: RangeCause) -> TraceRecord {
        let event = TraceEvent::RangeCreated {
            range: 2,
            start: user_key(&key(0)),
            end: user_key(&key(16)),
            generation: 1,
            voters: vec![1, 2, 3],
            cause,
            parent: None,
            floor_index: 5,
            floor_term: 1,
            incarnation: ms,
        };
        record(ms, node, event)
    }

    /// `server` has the configuration of `index` in force. One with `new` voters is joint.
    fn config(ms: u64, server: u64, index: u64, old: &[u64], new: &[u64]) -> TraceRecord {
        let event = TraceEvent::RaftConfig {
            server,
            range: 2,
            index,
            old: old.to_vec(),
            new: new.to_vec(),
            joint: !new.is_empty(),
            learners: Vec::new(),
        };
        record(ms, server, event)
    }

    fn removed(ms: u64, node: u64, cause: RangeRemovedCause) -> TraceRecord {
        let event = TraceEvent::RangeRemoved {
            range: 2,
            generation: 2,
            incarnation: 1,
            cause,
            kept: None,
        };
        record(ms, node, event)
    }

    fn accepted(ms: u64, leader: u64, voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RaftChangeAccepted {
            range: 2,
            voters: voters.to_vec(),
            applied: 5,
            term: 1,
        };
        record(ms, leader, event)
    }

    fn crashed(ms: u64, node: u64) -> TraceRecord {
        let event = TraceEvent::NodeCrashed {
            node: node_id(node),
        };
        record(ms, node, event)
    }

    fn moving(ms: u64, phase: RebalancePhase) -> TraceRecord {
        let event = TraceEvent::RebalanceMove {
            range: 2,
            from: 3,
            to: 4,
            phase,
        };
        record(ms, 9, event)
    }

    /// Node 4 holds the range and is no voter of it by the last configuration at or below the
    /// split. One that is above the split says nothing of it, and neither does an entry that the
    /// log has lost since.
    #[test]
    fn a_split_applied_by_a_node_that_is_no_voter_there_is_counted() {
        let split = |node| {
            let event = TraceEvent::RangeSplit {
                range: 2,
                right: 7,
                key: user_key(&key(8)),
                index: 7,
            };
            record(100, node, event)
        };
        let by = |node, configs: &[TraceRecord]| {
            let first = [created(0, node, RangeCause::Snapshot)];
            let records = [&first[..], configs, &[split(node)]].concat();
            Reached::of(&records).on_non_voters
        };
        assert_eq!(by(4, &[]), vec![(2, 7, 4)]);
        assert_eq!(by(1, &[]), Vec::new());
        assert_eq!(by(4, &[config(9, 4, 6, &[1, 2, 4], &[])]), Vec::new());
        let above = config(9, 4, 8, &[1, 2, 3], &[1, 2, 4]);
        assert_eq!(by(4, std::slice::from_ref(&above)), vec![(2, 7, 4)]);
        let lost = config(9, 4, 6, &[1, 2, 4], &[]);
        let back = config(10, 4, 5, &[1, 2, 3], &[]);
        assert_eq!(by(4, &[lost, back]), vec![(2, 7, 4)]);
    }

    /// Only a crash of the leader that has accepted the change, before its joint entry, counts.
    #[test]
    fn a_leader_that_crashes_while_its_learner_catches_up_is_counted() {
        let with = |middle: &[TraceRecord]| {
            let first = [created(0, 1, RangeCause::Bootstrap)];
            Reached::of(&[&first[..], middle].concat()).leaders_lost
        };
        let change = accepted(10, 1, &[1, 2, 4]);
        let ended = [
            change.clone(),
            crashed(30, 1),
            moving(40, RebalancePhase::Abandoned),
            moving(50, RebalancePhase::Began),
        ];
        let mut lost = LeaderLost {
            range: 2,
            leader: 1,
            after: Duration::from_millis(20),
            then: Some(RebalancePhase::Abandoned),
            again: true,
        };
        assert_eq!(with(&ended), vec![lost.clone()]);
        (lost.then, lost.again) = (None, false);
        assert_eq!(with(&ended[..2]), vec![lost]);
        let office = TraceEvent::RaftTerm {
            server: 1,
            range: 2,
            term: 2,
            role: "follower",
            received: None,
        };
        for none in [
            vec![accepted(10, 1, &[3, 2, 1]), crashed(30, 1)],
            vec![change.clone(), crashed(30, 2)],
            vec![
                change.clone(),
                config(20, 1, 6, &[1, 2, 3], &[1, 2, 4]),
                crashed(30, 1),
            ],
            vec![change, record(20, 1, office), crashed(30, 1)],
        ] {
            assert_eq!(with(&none), Vec::new());
        }
    }

    /// A refused split is counted by how the change stood at the leader that refused it.
    #[test]
    fn a_refused_split_is_counted_by_how_the_change_stood() {
        let reached = Reached::of(&[
            created(0, 1, RangeCause::Bootstrap),
            accepted(10, 1, &[1, 2, 4]),
            config(20, 1, 6, &[1, 2, 3], &[1, 2, 4]),
            config(30, 1, 7, &[1, 2, 4], &[]),
        ]);
        let at = |ms: u64, node| {
            let at = Instant::from_nanos(ms * 1_000_000);
            reached.phase_at(2, node, at, |at| at)
        };
        let stood = [5, 15, 25, 35].map(|ms| at(ms, 1));
        let all = [Phase::Unknown, Phase::CatchingUp, Phase::Joint, Phase::Left];
        assert_eq!(stood, all);
        assert_eq!(at(15, 2), Phase::Unknown);
        assert_eq!(reached.catch_ups, vec![Duration::from_millis(10)]);
        assert_eq!(reached.joints, vec![Duration::from_millis(10)]);
    }

    /// A split that applies as nothing counts where the configuration at or below it is joint.
    #[test]
    fn a_split_applied_as_nothing_under_a_joint_configuration_is_counted() {
        let refused = |configs: &[TraceRecord]| {
            let event = TraceEvent::RaftApply {
                server: 1,
                range: 2,
                index: 8,
                entry_term: 1,
                hash: 0,
                key: None,
                effect: ApplyEffect::Refused,
            };
            let first = [created(0, 1, RangeCause::Bootstrap)];
            let records = [&first[..], configs, &[record(100, 1, event)]].concat();
            Reached::of(&records).refused_under_joint
        };
        let joint = |index| config(10 + index, 1, index, &[1, 2, 3], &[1, 2, 4]);
        assert_eq!(refused(&[]), Vec::new());
        assert_eq!(refused(&[joint(6)]), vec![(2, 8, 1)]);
        assert_eq!(refused(&[joint(9)]), Vec::new());
        let over = config(20, 1, 7, &[1, 2, 4], &[]);
        assert_eq!(refused(&[joint(6), over]), Vec::new());
    }

    /// A replica that a snapshot makes on a node that had removed one of the same range.
    #[test]
    fn a_node_that_is_given_a_range_again_is_counted() {
        let given = |records: &[TraceRecord]| Reached::of(records).readds;
        let (gone, back) = (
            removed(10, 3, RangeRemovedCause::Collected),
            created(20, 3, RangeCause::Snapshot),
        );
        assert_eq!(given(&[gone.clone(), back.clone()]), vec![(2, 3)]);
        assert_eq!(given(&[back.clone(), gone.clone()]), Vec::new());
        let other = created(20, 4, RangeCause::Snapshot);
        assert_eq!(given(&[gone, other]), Vec::new());
        let merged = removed(10, 3, RangeRemovedCause::Merged);
        assert_eq!(given(&[merged, back]), Vec::new());
    }
}
