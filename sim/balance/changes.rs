//! What became of the changes of voters in a run. Each one that a leader took is over at the end: it
//! came to its last configuration, its leader gave it up (D-245), or it went with its leader (D-032).
//! No leader takes one while another one of the range is not over. And no range is left under a leader
//! whose configuration is joint.
//!
//! A leader that was replaced and does not know it yet can take a change too. That one is lost as it is
//! taken.
//!
//! A leader traces a change as taken as often as it is asked for it. So one whose voters are in force
//! at that leader already, or are the new ones of its joint configuration, is no new change.
//!
//! The configurations of other servers than the leader are not judged at the end: one that has left
//! the range may never learn of the last one.
//!
//! [`asked_for`] holds the changes against what the rebalancers say of their moves.
// D-265

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RebalancePhase, TraceEvent};

/// The configuration in force on a server, as it traced it last.
#[derive(Clone, Debug)]
struct Config {
    /// The voters, or the old ones of a joint configuration.
    old: Vec<u64>,
    /// The new voters of a joint one.
    new: Option<Vec<u64>>,
}

/// A change that a leader took and that is not over.
#[derive(Clone, Debug)]
struct Taken {
    by: u64,
    term: u64,
    voters: Vec<u64>,
    /// The leader's applied index then. The change's last configuration comes behind it.
    applied: u64,
    at: Instant,
}

/// A change that is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Over {
    /// The range.
    pub range: u64,
    /// When its leader took the change.
    pub taken: Instant,
    /// When it was over.
    pub at: Instant,
    /// Whether it came to its last configuration.
    pub completed: bool,
}

/// The changes of a run, by how they ended.
#[derive(Clone, Debug, Default)]
pub struct Changes {
    /// By range.
    open: BTreeMap<u64, Taken>,
    /// By range and server.
    configs: BTreeMap<(u64, u64), Config>,
    leaders: BTreeMap<u64, (u64, u64)>,
    /// How many came to their last configuration.
    pub completed: usize,
    /// How many their leader gave up.
    pub given_up: usize,
    /// How many went with their leader.
    lost: usize,
    /// Those that are over, in the order in which they ended.
    pub over: Vec<Over>,
    /// The first change that a leader took while another one of the range was not over.
    broken: Option<String>,
}

impl Changes {
    /// Those of `records`.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Self {
        let mut changes = Self::default();
        for record in records {
            changes.push(record);
        }
        changes
    }

    /// How many went with their leader (D-032).
    #[must_use]
    pub const fn lost(&self) -> usize {
        self.lost
    }

    fn push(&mut self, record: &TraceRecord) {
        super::lead(&mut self.leaders, record);
        match &record.event {
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                applied,
                term,
            } => {
                let Some(by) = record.node.map(|node| u64::from(node.get())) else {
                    return;
                };
                let known = self.configs.get(&(*range, by)).is_some_and(|config| {
                    let heads_for = config.new.as_ref().unwrap_or(&config.old);
                    heads_for == voters
                });
                let replaced = self.leaders.get(range).is_some_and(|(_, led)| led > term);
                if !known && replaced {
                    self.lost += 1;
                } else if !known {
                    let taken = Taken {
                        by,
                        term: *term,
                        voters: voters.clone(),
                        applied: *applied,
                        at: record.at,
                    };
                    let before = self.open.insert(*range, taken);
                    let before = before.filter(|open| open.voters != *voters);
                    if let (Some(open), None) = (before, &self.broken) {
                        self.broken = Some(format!(
                            "range {range}: node {by} took a change to {voters:?} in term {term}, and \
                             the one to {:?} that node {} took in term {} was not over",
                            open.voters, open.by, open.term
                        ));
                    }
                }
            }
            TraceEvent::RaftChangeGivenUp { range, voters, .. } => {
                if self.ends(*range, record.at, |open| open.voters == *voters) {
                    self.given_up += 1;
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                index,
                old,
                new,
                joint,
                ..
            } => {
                let config = Config {
                    old: old.clone(),
                    new: joint.then(|| new.clone()),
                };
                self.configs.insert((*range, *server), config);
                let last = |open: &Taken| open.voters == *old && open.applied < *index;
                if !joint && self.ends(*range, record.at, last) {
                    self.completed += 1;
                    self.over.last_mut().expect("it is over").completed = true;
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if !self.is_joint(*range, *server) => {
                let lost = self.ends(*range, record.at, |open| open.term < *term);
                self.lost += usize::from(lost);
            }
            _ => {}
        }
    }

    fn is_joint(&self, range: u64, server: u64) -> bool {
        let config = self.configs.get(&(range, server));
        config.is_some_and(|config| config.new.is_some())
    }

    /// The open change of `range` is over at `at`, if there is one and `is_it` says so.
    fn ends(&mut self, range: u64, at: Instant, is_it: impl Fn(&Taken) -> bool) -> bool {
        if !self.open.get(&range).is_some_and(is_it) {
            return false;
        }
        let over = self.open.remove(&range).map(|open| Over {
            range,
            taken: open.at,
            at,
            completed: false,
        });
        self.over.extend(over);
        true
    }

    /// The ranges with a change in flight at `at`, by when it was over. One that never was has none.
    #[must_use]
    pub fn in_flight(&self, at: Instant) -> BTreeMap<u64, Option<Instant>> {
        let over = self.over.iter();
        let over = over.filter(|over| over.taken <= at && over.at > at);
        let open = self.open.iter().filter(|(_, open)| open.at <= at);
        over.map(|over| (over.range, Some(over.at)))
            .chain(open.map(|(range, _)| (*range, None)))
            .collect()
    }

    /// The most changes that were in flight at once, from `from` on.
    #[must_use]
    pub fn most_at_once(&self, from: Instant) -> usize {
        let taken = self.over.iter().map(|over| over.taken);
        let taken = taken.chain(self.open.values().map(|open| open.at));
        let at = taken.map(|taken| taken.max(from));
        at.map(|at| self.in_flight(at).len()).max().unwrap_or(0)
    }

    /// Whether every change is over, none was taken before the one before it was over, and no range
    /// rests between two configurations.
    ///
    /// # Errors
    ///
    /// The first range of which that is not so.
    pub fn verdict(&self) -> Result<(), String> {
        if let Some(broken) = &self.broken {
            return Err(broken.clone());
        }
        if let Some((range, open)) = self.open.first_key_value() {
            let Taken { by, at, voters, .. } = open;
            return Err(format!(
                "range {range}: a change is not over: node {by} took it for {voters:?} at {at:?}"
            ));
        }
        let between = |(range, (server, _)): &(&u64, &(u64, u64))| self.is_joint(**range, *server);
        match self.leaders.iter().find(between) {
            Some((range, (server, term))) => Err(format!(
                "range {range}: its leader, node {server} in term {term}, is left between two configurations"
            )),
            None => Ok(()),
        }
    }
}

/// Whether each change of voters that a leader took in `records` belongs to a move that a rebalancer
/// had begun by then, and leaves that leader among the voters.
///
/// It is for runs in which nobody but the rebalancers asks for a change of voters. There a change
/// without a move is one that the rebalancer did not say, and every check that reads its word misses
/// it. And a rebalancer has a leader hand over first and asks none to take itself out (SHARD.md §7).
///
/// A move that was given up counts too: its request can arrive later.
///
/// # Errors
///
/// The first change of which that is not so.
pub fn asked_for(records: &[TraceRecord]) -> Result<(), String> {
    let mut begun: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
    for record in records {
        match &record.event {
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase: RebalancePhase::Began,
            } => {
                begun.insert((*range, *from, *to));
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                let by = record.node.map_or(0, |node| u64::from(node.get()));
                let said = format!(
                    "range {range}: at {:?} node {by}, its leader in term {term}, took a change to \
                     {voters:?}",
                    record.at
                );
                let is_it = |(of, from, to): &(u64, u64, u64)| {
                    of == range && voters.contains(to) && !voters.contains(from)
                };
                if !begun.iter().any(is_it) {
                    return Err(format!("{said}, and no rebalancer had begun such a move"));
                }
                if !voters.contains(&by) {
                    return Err(format!("{said}, which takes itself out"));
                }
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use ananke_env::NodeId;

    use super::*;

    const RANGE: u64 = 5;

    fn at(node: u64, event: TraceEvent) -> TraceRecord {
        TraceRecord {
            at: Instant::ZERO,
            decided: Instant::ZERO,
            node: Some(NodeId::new(u32::try_from(node).expect("small"))),
            event,
        }
    }

    /// `leader` takes the change to nodes 2, 3 and 4, and has applied 9 entries.
    fn taken(leader: u64, term: u64) -> TraceRecord {
        let event = TraceEvent::RaftChangeAccepted {
            range: RANGE,
            voters: vec![2, 3, 4],
            applied: 9,
            term,
        };
        at(leader, event)
    }

    fn config(server: u64, index: u64, old: &[u64], new: &[u64]) -> TraceRecord {
        let event = TraceEvent::RaftConfig {
            server,
            range: RANGE,
            index,
            old: old.to_vec(),
            new: new.to_vec(),
            joint: !new.is_empty(),
            learners: Vec::new(),
        };
        at(server, event)
    }

    fn joint(server: u64) -> TraceRecord {
        config(server, 10, &[1, 2, 3], &[2, 3, 4])
    }

    fn last(server: u64) -> TraceRecord {
        config(server, 11, &[2, 3, 4], &[])
    }

    fn leads(server: u64, term: u64) -> TraceRecord {
        let event = TraceEvent::RaftLeader {
            server,
            range: RANGE,
            term,
            last_index: 9,
        };
        at(server, event)
    }

    fn given_up() -> TraceRecord {
        let event = TraceEvent::RaftChangeGivenUp {
            range: RANGE,
            voters: vec![2, 3, 4],
            silent: 4,
            term: 1,
        };
        at(2, event)
    }

    /// How many were completed, given up and lost, and what the verdict is.
    fn judged(records: &[TraceRecord]) -> ([usize; 3], Result<(), String>) {
        let changes = Changes::of(records);
        let ended = [changes.completed, changes.given_up, changes.lost];
        let completed = changes.over.iter().filter(|over| over.completed);
        assert_eq!(completed.count(), changes.completed);
        (ended, changes.verdict())
    }

    #[test]
    fn a_change_ends_with_its_last_configuration() {
        let done = [leads(2, 1), taken(2, 1), joint(2), last(2)];
        assert_eq!(judged(&done), ([1, 0, 0], Ok(())));
        for missing in 2..4 {
            let (ended, said) = judged(&done[..missing]);
            assert_eq!(ended, [0, 0, 0]);
            assert!(said.expect_err("open").contains("a change is not over"));
        }
    }

    #[test]
    fn a_change_that_is_given_up_is_over() {
        let given = [leads(2, 1), taken(2, 1), given_up()];
        assert_eq!(judged(&given), ([0, 1, 0], Ok(())));
    }

    /// The next leader has no joint entry: the change is gone. If it has one it goes on with it, and
    /// at the end it may not be left there, whoever took the change.
    #[test]
    fn a_change_goes_with_its_leader_unless_the_next_one_has_its_entry() {
        let lost = [leads(2, 1), taken(2, 1), joint(2), leads(3, 2)];
        assert_eq!(judged(&lost), ([0, 0, 1], Ok(())));
        let mut goes_on = vec![leads(2, 1), taken(2, 1), joint(2), joint(3), leads(3, 2)];
        assert!(judged(&goes_on).1.is_err());
        goes_on.push(last(3));
        assert_eq!(judged(&goes_on), ([1, 0, 0], Ok(())));
        let truncated = [leads(2, 1), taken(2, 1), joint(3), leads(3, 2), last(2)];
        let (_, said) = judged(&truncated);
        assert!(
            said.expect_err("joint")
                .contains("between two configurations")
        );
    }

    /// Asked for again: what is in force, or on its way, is no new change. After a loss it is one.
    #[test]
    fn a_change_that_is_there_already_is_no_new_one() {
        let done = [
            leads(2, 1),
            taken(2, 1),
            taken(2, 1),
            joint(2),
            taken(2, 1),
            last(2),
            taken(2, 1),
        ];
        assert_eq!(judged(&done), ([1, 0, 0], Ok(())));
        let again = [
            leads(2, 1),
            taken(2, 1),
            leads(3, 2),
            taken(3, 2),
            joint(3),
            last(3),
        ];
        assert_eq!(judged(&again), ([1, 0, 1], Ok(())));
    }

    /// A leader that was replaced and does not know it yet takes a change. It has gone with that
    /// leader, and what the later one took is still to end.
    #[test]
    fn a_change_that_a_replaced_leader_takes_is_lost() {
        let stale = [leads(2, 1), leads(3, 2), taken(2, 1)];
        assert_eq!(judged(&stale), ([0, 0, 1], Ok(())));
        let mut both = vec![leads(2, 1), leads(3, 2), taken(3, 2), taken(2, 1)];
        assert!(judged(&both).1.is_err());
        both.extend([joint(3), last(3)]);
        assert_eq!(judged(&both), ([1, 0, 1], Ok(())));
    }

    /// A leader takes a second change while its first has no end. The second one's end does not hide
    /// that.
    #[test]
    fn a_change_before_the_last_one_is_over_is_named() {
        let first = TraceEvent::RaftChangeAccepted {
            range: RANGE,
            voters: vec![1, 3, 4],
            applied: 9,
            term: 1,
        };
        let hidden = [leads(2, 1), at(2, first), taken(2, 1), joint(2), last(2)];
        let (ended, said) = judged(&hidden);
        assert_eq!(ended, [1, 0, 0]);
        let said = said.expect_err("the first has no end");
        assert!(said.contains("the one to [1, 3, 4] that node 2 took in term 1 was not over"));
    }

    /// A move of the range from node 1 to node 4 that the rebalancer on node 5 says it began.
    fn begun(range: u64) -> TraceRecord {
        let event = TraceEvent::RebalanceMove {
            range,
            from: 1,
            to: 4,
            phase: RebalancePhase::Began,
        };
        at(5, event)
    }

    #[test]
    fn each_change_belongs_to_a_move_that_was_begun() {
        assert_eq!(asked_for(&[begun(RANGE), taken(2, 1), taken(3, 2)]), Ok(()));
        for unsaid in [
            vec![taken(2, 1)],
            vec![begun(RANGE + 1), taken(2, 1)],
            vec![taken(2, 1), begun(RANGE)],
        ] {
            let said = asked_for(&unsaid).expect_err("nobody said it");
            assert!(
                said.contains("no rebalancer had begun such a move"),
                "{said}"
            );
        }
    }

    #[test]
    fn a_leader_that_takes_itself_out_is_named() {
        let said = asked_for(&[begun(RANGE), taken(1, 1)]).expect_err("node 1 leaves");
        assert!(said.contains("node 1, its leader in term 1"), "{said}");
        assert!(said.contains("takes itself out"), "{said}");
    }

    /// A server that lags behind and only now takes in an old configuration with the same voters
    /// ends nothing.
    #[test]
    fn an_older_configuration_with_the_same_voters_ends_nothing() {
        let old = [leads(2, 1), taken(2, 1), config(3, 9, &[2, 3, 4], &[])];
        assert_eq!(judged(&old).0, [0, 0, 0]);
        assert!(judged(&old).1.is_err());
    }
}
