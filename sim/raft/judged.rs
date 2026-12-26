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
use std::time::Duration;

use ananke_env::sim::{RunHeader, TraceRecord};
use ananke_env::{Instant, RangeRemovedCause, TraceEvent};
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
    /// How often a node held a replica's core to delete the replica.
    pub holds: usize,
    /// Of those, how often it let the core go with nothing deleted.
    pub let_go: usize,
    /// The longest of those holds. The timer check excuses a replica for a hold that its node
    /// ends within [`COLLECTION_HOLD_WINDOWS`](super::COLLECTION_HOLD_WINDOWS) minimum election
    /// timeouts of its clock, and for no other.
    pub longest_hold: Duration,
    /// The runs that were scheduled uniformly. The timer check is asked of no other, since the
    /// other policy may starve a task (D-016).
    pub uniform: usize,
    /// Of the replicas removed in the uniform runs, those that were voters of their own
    /// configuration in force until then, and so owed an election (D-174). One that its
    /// configuration left out, and that did not know that entry to be committed, owed one too
    /// (D-213). It is not counted here.
    pub owed: usize,
    /// Of those, the ones whose range was then away from the node for longer than the timer's
    /// bound. Each is a gap to a check that does not know of the removal.
    pub silent: usize,
    /// The replicas of the uniform runs that the timer check asked for no election because
    /// their own configuration in force leaves them out and they knew that entry to be
    /// committed (D-213).
    pub non_voters: usize,
    /// The ranges that the majority rule was asked of.
    pub ranges: usize,
    /// Those whose servers stated different voters at the end, so that the rule had to find
    /// whose log is the most up to date (D-186).
    pub disputed: usize,
}

impl Judged {
    /// Adds another run's.
    pub fn add(&mut self, other: Self) {
        let Self {
            runs,
            removed,
            holds,
            let_go,
            longest_hold,
            uniform,
            owed,
            silent,
            non_voters,
            ranges,
            disputed,
        } = other;
        self.runs += runs;
        self.removed += removed;
        self.holds += holds;
        self.let_go += let_go;
        self.longest_hold = self.longest_hold.max(longest_hold);
        self.uniform += uniform;
        self.owed += owed;
        self.silent += silent;
        self.non_voters += non_voters;
        self.ranges += ranges;
        self.disputed += disputed;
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
            "{} runs, {} replicas removed, {} holds for that, the longest {:?} and {} let go \
             with nothing deleted; the timer check judged {} runs, in which {} of the \
             removed owed an election until then, {} of them were silent past the bound after \
             it, and {} replicas had no vote and knew it; the majority rule judged {} ranges, \
             {} of them with servers that state different voters",
            self.runs,
            self.removed,
            self.holds,
            self.longest_hold,
            self.let_go,
            self.uniform,
            self.owed,
            self.silent,
            self.non_voters,
            self.ranges,
            self.disputed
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
    /// No other voter may be one, and every range has a majority that is up. A replica that a
    /// node collects is one whose core it held. That a hold ends, and in time, is the timer
    /// check's to ask.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn judged(&self, lost: &BTreeSet<u64>) -> Result<Judged, String> {
        let fail = |what: String| Err(format!("seed {}: {what}", self.seed));
        let mut judged = match self.collections() {
            Ok(collected) => collected,
            Err(violation) => return fail(violation),
        };
        judged.runs = 1;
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
            } else {
                return fail(format!(
                    "majority: range {range} has no majority up, without the voters {:?}",
                    electorate.impaired
                ));
            }
            judged.ranges += 1;
            judged.disputed += usize::from(electorate.disputed);
        }
        if self.uniform() {
            judged.uniform = 1;
            match self.timers_fire_in(&live, RecordTime::Decided) {
                Ok(skips) => judged.non_voters = skips.non_voters.len(),
                Err(violation) => return fail(violation),
            }
        } else {
            (judged.owed, judged.silent) = (0, 0);
        }
        Ok(judged)
    }

    /// What the run's nodes collected, whatever its policy. After its removal a replica is
    /// silent until its node holds the range again, crashes, or the run ends. A hold lasts
    /// until the removal or the release, or the node's crash or the run's end.
    fn collections(&self) -> Result<Judged, String> {
        let mut voters: BTreeSet<(u64, u64)> = BTreeSet::new();
        let mut gone: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let mut held: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
        let mut found = Judged::default();
        let past = |server: u64, since: Instant, until: Instant| {
            usize::from(until.duration_since(since) > self.timer_bound(server))
        };
        let longer = |found: &mut Judged, since: Instant, until: Instant| {
            found.longest_hold = found.longest_hold.max(until.duration_since(since));
        };
        for record in &self.records {
            let on = record.node.map(|node| u64::from(node.get()));
            match (&record.event, on) {
                (TraceEvent::RangeCollectionHeld { server, range }, _) => {
                    found.holds += 1;
                    held.insert((*range, *server), record.at);
                }
                (TraceEvent::RangeCollectionReleased { server, range }, _) => {
                    found.let_go += 1;
                    if let Some(since) = held.remove(&(*range, *server)) {
                        longer(&mut found, since, record.at);
                    }
                }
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
                        found.silent += past(server, since, record.at);
                    }
                }
                (TraceEvent::RangeRemoved { range, cause, .. }, Some(server)) => {
                    match held.remove(&(*range, server)) {
                        Some(since) => longer(&mut found, since, record.at),
                        // D-NNN: a collector holds the core whichever proof it goes by.
                        None if matches!(
                            cause,
                            RangeRemovedCause::Collected | RangeRemovedCause::Ended
                        ) =>
                        {
                            return Err(format!(
                                "collection: server {server} deleted its replica of range \
                                 {range} at {:?} and never said that it held the core",
                                record.at
                            ));
                        }
                        None => {}
                    }
                    found.removed += 1;
                    if voters.remove(&(*range, server)) {
                        found.owed += 1;
                        gone.insert((*range, server), record.at);
                    }
                }
                (TraceEvent::NodeCrashed { node }, _) => {
                    let crashed = u64::from(node.get());
                    gone.retain(|&(_, server), since| {
                        if server == crashed {
                            found.silent += past(server, *since, record.at);
                        }
                        server != crashed
                    });
                    held.retain(|&(_, server), since| {
                        if server == crashed {
                            longer(&mut found, *since, record.at);
                        }
                        server != crashed
                    });
                }
                _ => {}
            }
        }
        for ((_, server), since) in gone {
            found.silent += past(server, since, self.ended);
        }
        for since in held.into_values() {
            longer(&mut found, since, self.ended);
        }
        Ok(found)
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
    /// of its own configuration, and campaigned at 200 ms. Its node holds it at 290 ms to delete
    /// it. Removed at 300 ms it is neither a gap nor a voter that is missing, however long its
    /// node is without the range, and the report counts it. It is no gap either if its node
    /// deletes it after a hold of up to 300 ms. After a longer hold it is a violation, and so it
    /// is if it is held when the run ends and is silent for longer than 400 ms by then. So is a
    /// hold that nothing ends on a replica that owes no election, once the hold itself is past
    /// 400 ms. Let go at 300 ms, or never held, the replica owes an election. A node that deletes
    /// a replica without a hold is a violation.
    #[test]
    fn a_removed_voter_is_no_violation_and_is_counted() {
        let mut dropped = Vec::new();
        dropped.extend(made(1, &[1, 3], "leader"));
        dropped.extend(made(3, &[1, 3], "follower"));
        let alone = |server| TraceEvent::RaftConfig {
            server,
            range: RANGE,
            index: 5,
            old: vec![1],
            new: Vec::new(),
            joint: false,
            learners: Vec::new(),
        };
        dropped.push(at(100, Some(1), alone(1)));
        dropped.push(at(200, Some(3), term(3, "pre-candidate")));

        let removed = TraceEvent::RangeRemoved {
            range: RANGE,
            generation: 1,
            incarnation: 3,
            cause: RangeRemovedCause::Collected,
            kept: None,
        };
        let run = |rest: &[TraceRecord]| judged([&dropped[..], rest].concat(), &[]);
        let (server, range) = (3, RANGE);
        let held_at = |millis| {
            let held = TraceEvent::RangeCollectionHeld { server, range };
            at(millis, Some(3), held)
        };
        let held = held_at(290);
        let let_go = TraceEvent::RangeCollectionReleased { server, range };
        let let_go = at(300, Some(3), let_go);
        let removed_at = |millis| at(millis, Some(3), removed.clone());

        let counted = Judged {
            runs: 1,
            removed: 1,
            holds: 1,
            longest_hold: Duration::from_millis(10),
            uniform: 1,
            owed: 1,
            silent: 1,
            ranges: 1,
            ..Judged::default()
        };
        assert_eq!(
            run(&[held.clone(), removed_at(300), quiet(900)]),
            Ok(counted)
        );
        let briefly = Judged {
            silent: 0,
            ..counted
        };
        assert_eq!(
            run(&[held.clone(), removed_at(300), quiet(650)]),
            Ok(briefly)
        );
        // Held for as long as the hold excuses it, it is silent for longer than 400 ms.
        let slowly = Judged {
            longest_hold: Duration::from_millis(300),
            ..briefly
        };
        assert_eq!(
            run(&[held_at(400), quiet(650), removed_at(700), quiet(950)]),
            Ok(slowly)
        );
        // The run ends in the hold, after 400 ms of silence. The two servers state different voters.
        let cut = Judged {
            removed: 0,
            owed: 0,
            disputed: 1,
            longest_hold: Duration::from_millis(200),
            ..slowly
        };
        assert_eq!(run(&[held_at(400), quiet(600)]), Ok(cut));
        let silent_by = |millis: u64| {
            Err(format!(
                "seed 0: timers: server 3's replica of range 2 heard from no leader of its term \
                 and granted no vote since Instant(200ms) and had not campaigned by \
                 Instant({millis}ms)"
            ))
        };
        for (by, no_excuse) in [
            (650, vec![held_at(400), quiet(650), removed_at(701)]),
            (601, vec![held_at(400), quiet(601)]),
            (800, vec![held.clone(), quiet(800), removed_at(900)]),
            (690, vec![held.clone(), quiet(690)]),
        ] {
            assert_eq!(run(&no_excuse), silent_by(by));
        }
        let knows = TraceEvent::RaftCommit {
            server,
            range,
            term: 1,
            index: 5,
        };
        let owes_none = [at(210, Some(3), alone(3)), at(210, Some(3), knows)];
        let for_good = [held.clone(), quiet(690), quiet(900)];
        assert_eq!(
            run(&[&owes_none[..], &for_good].concat()),
            Err(
                "seed 0: timers: server 3 has held the core of its replica of range 2 since \
                 Instant(290ms) to delete it, and had neither deleted the replica nor let the \
                 core go by Instant(900ms)"
                    .to_owned()
            )
        );

        let campaigns = at(600, Some(3), term(3, "pre-candidate"));
        let kept = Judged {
            removed: 0,
            let_go: 1,
            owed: 0,
            disputed: 1,
            ..briefly
        };
        assert_eq!(
            run(&[held.clone(), let_go.clone(), campaigns, quiet(900)]),
            Ok(kept)
        );
        for silent in [vec![quiet(900)], vec![held, let_go, quiet(900)]] {
            let violation = run(&silent).expect_err("node 3 owes an election");
            let words = "seed 0: timers: server 3's replica of range 2 heard from no leader";
            assert!(violation.starts_with(words), "{violation}");
        }
        assert_eq!(
            run(&[removed_at(300), quiet(900)]),
            Err(
                "seed 0: collection: server 3 deleted its replica of range 2 at Instant(300ms) \
                 and never said that it held the core"
                    .to_owned()
            )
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
