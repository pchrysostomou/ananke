//! The timer check and the majority rule (SHARD.md §8), asked of a run that another scenario
//! drove, and what the two had to judge there.
//!
//! [`Report::check`] asks both of this scenario's own runs, in which no node gives up a range.
//! What they say of a replica that its node removed (D-174, D-187) was so held by hand-written
//! traces alone. The runs in which nodes do collect replicas are [`crate::membership`]'s on the
//! node and [`crate::collection`]'s, and those have reports of their own. A check that had
//! nothing to judge passes too, so [`Judged`] says what there was, and the tests print it.
// D-166

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::sim::{RunHeader, TraceRecord};
use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;

use super::{ClientStats, Cluster, RecordTime, Report, Run, votes_in_force};
use crate::lin::History;

/// What the timer check and the majority rule had to judge, in one run or in many.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Judged {
    /// The runs.
    pub runs: usize,
    /// The replicas that their nodes removed.
    pub removed: usize,
    /// The runs that were scheduled uniformly. The timer check is asked of no other, since the
    /// other policy may starve a task (D-016).
    pub uniform: usize,
    /// Of the replicas removed in the uniform runs, those that were voters of their own
    /// configuration in force until then. No other owes an election (D-174).
    pub owed: usize,
    /// Of those, the ones whose range was then away from the node for longer than the timer's
    /// bound. Each is a gap to a check that does not know of the removal.
    pub silent: usize,
    /// The replicas of the uniform runs that the timer check asked for no election because
    /// their own configuration in force gives them no vote.
    pub non_voters: usize,
    /// The ranges that the majority rule was asked of.
    pub ranges: usize,
    /// Those whose servers stated different voters at the end, so that the rule had to find
    /// whose log is the most up to date (D-186).
    pub disputed: usize,
    /// Those at a dead end ([`Report::dead_ends`]), which no check asks anything.
    pub dead_ends: usize,
}

impl Judged {
    /// Adds another run's.
    pub fn add(&mut self, other: Self) {
        let Self {
            runs,
            removed,
            uniform,
            owed,
            silent,
            non_voters,
            ranges,
            disputed,
            dead_ends,
        } = other;
        self.runs += runs;
        self.removed += removed;
        self.uniform += uniform;
        self.owed += owed;
        self.silent += silent;
        self.non_voters += non_voters;
        self.ranges += ranges;
        self.disputed += disputed;
        self.dead_ends += dead_ends;
    }
}

impl std::iter::Sum for Judged {
    fn sum<I: Iterator<Item = Self>>(runs: I) -> Self {
        runs.fold(Self::default(), |mut all, run| {
            all.add(run);
            all
        })
    }
}

impl std::fmt::Display for Judged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} runs, {} replicas removed; the timer check judged {} runs, in which {} of the \
             removed owed an election until then, {} of them were silent past the bound after \
             it, and {} replicas had no vote; the majority rule judged {} ranges, {} of them \
             with servers that state different voters, {} at a dead end",
            self.runs,
            self.removed,
            self.uniform,
            self.owed,
            self.silent,
            self.non_voters,
            self.ranges,
            self.disputed,
            self.dead_ends
        )
    }
}

impl Report {
    /// A report over a run on the node of which only the trace and its header are at hand, for
    /// [`Report::judged`]. The run's faults and its clients are not in it, so nothing that
    /// rests on them is to be asked of it.
    #[must_use]
    pub fn over_the_trace(seed: u64, header: RunHeader, records: Vec<TraceRecord>) -> Self {
        let ended = records.last().map_or_else(Instant::default, |last| last.at);
        Self::over_a_run(Run {
            seed,
            variants: Variants::default(),
            policy: header.policy(),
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
        })
    }

    /// Asks the majority rule of every range that the trace names, and the timer check where
    /// the run was scheduled uniformly. `lost` are the nodes whose store was lost: what such a
    /// node holds since has no vote (D-035), so it may be a voter that can help elect nobody.
    /// No other voter may be one, and every range has a majority that is up, or is at a dead
    /// end, which is counted.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn judged(&self, lost: &BTreeSet<u64>) -> Result<Judged, String> {
        let fail = |what: String| Err(format!("seed {}: {what}", self.seed));
        let mut judged = Judged {
            runs: 1,
            uniform: usize::from(self.uniform()),
            ..Judged::default()
        };
        let mut live = BTreeSet::new();
        for (range, electorate) in self.electorates() {
            if let Some(server) = electorate.impaired.difference(lost).next() {
                return fail(format!(
                    "majority: server {server} votes in range {range} and can help elect \
                     nobody, and its node lost no store"
                ));
            }
            if electorate.live {
                live.insert(range);
            } else if !electorate.dead_end {
                return fail(format!(
                    "majority: range {range} has no majority up, without the voters {:?}",
                    electorate.impaired
                ));
            }
            judged.ranges += 1;
            judged.disputed += usize::from(electorate.disputed);
            judged.dead_ends += usize::from(electorate.dead_end);
        }
        let (removed, owed, silent) = self.removals();
        judged.removed = removed;
        if self.uniform() {
            judged.owed = owed;
            judged.silent = silent;
            match self.timers_fire_in(&live, RecordTime::Decided) {
                Ok(skips) => judged.non_voters = skips.non_voters.len(),
                Err(violation) => return fail(violation),
            }
        }
        Ok(judged)
    }

    /// How many replicas their nodes removed, how many of those were voters of their own
    /// configuration in force until then, and how many of those were then silent for longer
    /// than their timer's bound: until the node held the range again, crashed, or the run ended.
    fn removals(&self) -> (usize, usize, usize) {
        let mut voters: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut gone: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let (mut removed, mut owed, mut silent) = (0, 0, 0);
        let past = |server: u64, since: Instant, until: Instant| {
            usize::from(until.duration_since(since) > self.timer_bound(server))
        };
        for record in &self.records {
            let on = record.node.map(|node| u64::from(node.get()));
            match (&record.event, on) {
                (
                    TraceEvent::RaftConfig {
                        server,
                        range,
                        old,
                        new,
                        joint,
                        ..
                    },
                    _,
                ) => {
                    if votes_in_force(*server, old, *joint, new) {
                        voters.insert((*range, *server));
                    } else {
                        voters.remove(&(*range, *server));
                    }
                }
                (
                    TraceEvent::RangeCreated {
                        range,
                        voters: named,
                        ..
                    },
                    Some(server),
                ) => {
                    if named.contains(&server) {
                        voters.insert((*range, server));
                    } else {
                        voters.remove(&(*range, server));
                    }
                    if let Some(since) = gone.remove(&(*range, server)) {
                        silent += past(server, since, record.at);
                    }
                }
                (TraceEvent::RangeRemoved { range, .. }, Some(server)) => {
                    removed += 1;
                    if voters.remove(&(*range, server)) {
                        owed += 1;
                        gone.insert((*range, server), record.at);
                    }
                }
                (TraceEvent::NodeCrashed { node }, _) => {
                    let crashed = u64::from(node.get());
                    gone.retain(|&(_, server), since| {
                        if server == crashed {
                            silent += past(server, *since, record.at);
                        }
                        server != crashed
                    });
                }
                _ => {}
            }
        }
        for ((_, server), since) in gone {
            silent += past(server, since, self.ended);
        }
        (removed, owed, silent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ananke_env::sim::{Sim, SimConfig};
    use ananke_env::{NodeId, RangeCause, RangeRemovedCause, RecoveredAs};
    use bytes::Bytes;
    use moirae_sched::Policy;

    const RANGE: u64 = 2;

    fn at(millis: u64, node: Option<u32>, event: TraceEvent) -> TraceRecord {
        let at = Instant::from_nanos(millis * 1_000_000);
        TraceRecord {
            at,
            decided: at,
            node: node.map(NodeId::new),
            event,
        }
    }

    fn term(server: u64, role: &'static str) -> TraceEvent {
        TraceEvent::RaftTerm {
            server,
            range: RANGE,
            term: 1,
            role,
            received: None,
        }
    }

    /// `node` makes its replica of the range, whose voters are `voters`, at 0 ms, and has the
    /// role `role` in it from there.
    fn made(node: u32, voters: &[u64], role: &'static str) -> [TraceRecord; 2] {
        let created = TraceEvent::RangeCreated {
            range: RANGE,
            cause: RangeCause::Bootstrap,
            parent: None,
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"z"),
            generation: 1,
            voters: voters.to_vec(),
            floor_index: 0,
            floor_term: 0,
            incarnation: u64::from(node),
        };
        [
            at(0, Some(node), created),
            at(0, Some(node), term(u64::from(node), role)),
        ]
    }

    fn quiet(millis: u64) -> TraceRecord {
        let to = Instant::from_nanos(millis * 1_000_000);
        at(millis, None, TraceEvent::TimeAdvanced { to })
    }

    /// What the two say of `records`, the trace of a uniform run.
    fn judged(records: Vec<TraceRecord>, lost: &[u64]) -> Result<Judged, String> {
        let mut config = SimConfig::new(0);
        config.policy = Some(Policy::Uniform);
        let header = Sim::new(config).run_header();
        Report::over_the_trace(0, header, records).judged(&lost.iter().copied().collect())
    }

    /// Node 1 leads the range alone after a change that node 3 never heard of: node 3 is a voter
    /// of its own configuration, and campaigned at 200 ms. Removed at 300 ms it is neither a gap
    /// nor a voter that is missing, however long its node is without the range, and the report
    /// counts it. Kept, it owes an election by 600 ms.
    #[test]
    fn a_removed_voter_is_no_violation_and_is_counted() {
        let mut dropped = Vec::new();
        dropped.extend(made(1, &[1, 3], "leader"));
        dropped.extend(made(3, &[1, 3], "follower"));
        let alone = TraceEvent::RaftConfig {
            server: 1,
            range: RANGE,
            index: 5,
            old: vec![1],
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        };
        dropped.push(at(100, Some(1), alone));
        dropped.push(at(200, Some(3), term(3, "pre-candidate")));

        let removed = TraceEvent::RangeRemoved {
            range: RANGE,
            generation: 1,
            incarnation: 3,
            cause: RangeRemovedCause::Collected,
            kept: None,
        };
        let run = |rest: Vec<TraceRecord>| {
            let mut records = dropped.clone();
            records.extend(rest);
            judged(records, &[])
        };
        let counted = Judged {
            runs: 1,
            removed: 1,
            uniform: 1,
            owed: 1,
            silent: 1,
            ranges: 1,
            ..Judged::default()
        };
        let removed = || at(300, Some(3), removed.clone());
        assert_eq!(run(vec![removed(), quiet(900)]), Ok(counted));
        let briefly = Judged {
            silent: 0,
            ..counted
        };
        assert_eq!(run(vec![removed(), quiet(650)]), Ok(briefly));
        let kept = run(vec![quiet(900)]).expect_err("node 3 owes an election");
        assert!(
            kept.starts_with("seed 0: timers: server 3's replica of range 2 heard from no leader"),
            "{kept}"
        );
    }

    /// A voter that cannot help elect is a violation, and none where its node lost the store. Two
    /// of three such voters leave the range without a majority, whatever became of their stores.
    #[test]
    fn a_voter_that_cannot_help_elect_is_a_violation_unless_its_store_was_lost() {
        let reseeded = |node: u32| {
            let server = u64::from(node);
            let recovered = TraceEvent::RaftRecovered {
                server,
                range: RANGE,
                term: 1,
                applied: 0,
                last_index: 0,
                incarnation: u64::from(node) + 10,
                state: RecoveredAs::Neither,
            };
            let quarantined = TraceEvent::RaftReseeded {
                server,
                range: RANGE,
            };
            [
                at(50, Some(node), recovered),
                at(50, Some(node), quarantined),
            ]
        };
        let mut records = Vec::new();
        records.extend(made(1, &[1, 2, 3], "leader"));
        records.extend(made(2, &[1, 2, 3], "follower"));
        records.extend(made(3, &[1, 2, 3], "follower"));
        records.extend(reseeded(3));
        assert_eq!(
            judged(records.clone(), &[]),
            Err(
                "seed 0: majority: server 3 votes in range 2 and can help elect nobody, and its \
                 node lost no store"
                    .to_owned()
            )
        );
        let expected = Judged {
            runs: 1,
            uniform: 1,
            ranges: 1,
            ..Judged::default()
        };
        assert_eq!(judged(records.clone(), &[3]), Ok(expected));
        records.extend(reseeded(2));
        assert_eq!(
            judged(records, &[2, 3]),
            Err(
                "seed 0: majority: range 2 has no majority up, without the voters {2, 3}"
                    .to_owned()
            )
        );
    }
}
