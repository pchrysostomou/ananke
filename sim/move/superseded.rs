//! **Shape (b) of the directed moves** (SHARD.md §10), a configuration that never comes into force.
//! X has the voters 1, 2 and 3, and node 3 leads it. X moves from node 3 to node 4. Node 3 is cut
//! off from the other servers at the moment that it has the last configuration of the move, voters
//! 1, 2 and 4, on its disk, and nobody else has it. The others elect a leader, which puts an entry
//! of its own in that place and then ends the move itself. The cut lasts half a second longer than
//! the silence after which a node asks whether it is out, and the run goes on for as long after it.
//!
//! So node 3 has a configuration in its log that leaves it out and that never committed. It may
//! delete its replica on a leader's answer alone, and none reaches it in the cut (SHARD.md §7,
//! step 5). `GcBeforeRemovalCommitted` deletes it at once.
//!
//! **What is read off the trace per seed** ([`CutOffLeader::replaced`]): the entry, on node 3's
//! disk at the instant of the cut and never on another's; the whole cut; the leader of the entry
//! that committed in its place; and when node 3 first asked. [`CutOffLeader::removed`] says when
//! node 3's one deletion came. [`CutOffLeader::check`] is the verdict, every check of the whole
//! run as for shape (a).
// D-NNN

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeRemovedCause, TraceEvent};
use ananke_raft::apply::{Command, Outcome, user_key_of};
use ananke_raft::client::Reply;
use ananke_raft::invariants::{Checker, IncomingJudged};
use ananke_shard::client::CollectionRead;
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::{INCOMING, OUTGOING, checked, compact_first_range, id, raft_checks, ready_cluster};
use crate::collection::silence;
use crate::raft::{leader_of_range, server_addr};
use crate::ranges::FIRST_RANGE;
use crate::ranges::fixture::start_move;

/// How long the driver waits for node 3 to append the last configuration.
const STEP: Duration = Duration::from_secs(3);

/// How long the cut lasts, and how long the run goes on once it has healed: half a second longer
/// than the silence after which a node asks whether it is out.
#[must_use]
pub fn stretch() -> Duration {
    silence() + Duration::from_millis(500)
}

/// One run of shape (b).
pub struct CutOffLeader {
    /// The seed.
    pub seed: u64,
    /// The place among the records of node 3's last configuration.
    appended: usize,
    /// The place of the first link that the cut took.
    cut: usize,
    /// The place of the first link that the heal gave back.
    healed: usize,
    /// The records, from the first start to a while after the heal.
    pub records: Vec<TraceRecord>,
}

/// What became of node 3's last configuration, once the shape is read off the trace.
#[derive(Clone, Copy, Debug)]
pub struct Replaced {
    /// How long after the cut an entry of a later leader's had committed in its place.
    pub after: Duration,
    /// Whether that was the first leader after the cut.
    pub by_the_first: bool,
    /// How long after the cut node 3 gave up its office, if its core was not held by then.
    pub led_on: Option<Duration>,
    /// How long after the cut node 3 first asked whether it is out of X, if it did in the cut.
    pub asked: Option<Duration>,
}

/// When node 3 deleted its replica of X.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Gone {
    /// In the cut: so long before any replica had applied a descriptor that leaves node 3 out, or
    /// `None` where one had.
    InTheCut(Option<Duration>),
    /// So long after the heal, and after such a descriptor was applied. An applied entry has
    /// committed, so a majority of X had it.
    AfterTheHeal(Duration),
}

impl CutOffLeader {
    /// Every check of the run, as [`HeldMove::check`](super::HeldMove::check) asks them.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<(), String> {
        self.checked().map(|_| ())
    }

    /// [`Self::check`], and how often check 13 had an incoming voter to judge.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn checked(&self) -> Result<IncomingJudged, String> {
        checked(self.seed, &self.records)
    }

    /// The Raft checks, folded over the whole run: [`Self::check`] says nothing of them where a
    /// check of the range layer fails.
    #[must_use]
    pub fn raft_checks(&self) -> Checker {
        raft_checks(&self.records)
    }

    /// That the run is of the shape it was built for, and what became of the configuration.
    ///
    /// Any leader after node 3 may be the one whose entry commits in that place. The first one can
    /// lose its office before that.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn replaced(&self) -> Result<Replaced, String> {
        let cut_at = self.records[self.cut].at;
        let own = self.records[..self.cut].iter().rev();
        let office = |record: &TraceRecord| match record.event {
            TraceEvent::RaftTerm {
                server: OUTGOING,
                range: FIRST_RANGE,
                term,
                role,
                ..
            } => Some((term, role)),
            _ => None,
        };
        let last = own.clone().find_map(|record| match record.event {
            TraceEvent::RaftAppend {
                server: OUTGOING,
                range: FIRST_RANGE,
                index,
                entry_term,
                ..
            } => Some((index, entry_term)),
            _ => None,
        });
        let (index, term) = last.ok_or_else(|| self.lost("node 3 had nothing on its disk"))?;
        if !matches!(&self.records[self.appended].event, TraceEvent::RaftConfig {
                server: OUTGOING, range: FIRST_RANGE, index: at, old, joint: false, ..
            } if *at == index && !old.contains(&OUTGOING))
        {
            return Err(self.lost("node 3's last entry before the cut was no removal of its own"));
        }
        if own.clone().find_map(office) != Some((term, "leader")) {
            return Err(self.lost("node 3 did not lead X as it was cut off"));
        }
        let taken: BTreeSet<(u64, u64)> = self.records[self.cut..]
            .iter()
            .take_while(|record| record.at == cut_at)
            .filter_map(|record| match record.event {
                TraceEvent::LinkBlocked { from, to } => Some((id(from), id(to))),
                _ => None,
            })
            .collect();
        let whole: BTreeSet<(u64, u64)> = (1..=INCOMING)
            .filter(|&other| other != OUTGOING)
            .flat_map(|other| [(OUTGOING, other), (other, OUTGOING)])
            .collect();
        if taken != whole || self.records[self.appended].at != cut_at {
            return Err(self.lost("node 3 was not cut off as it appended the last configuration"));
        }

        // The term of the entry that each other server has at the index, and who led each term.
        let (mut there, mut led) = (BTreeMap::new(), BTreeMap::new());
        let mut committed = None;
        for record in &self.records {
            match record.event {
                TraceEvent::RaftLeader {
                    server,
                    range: FIRST_RANGE,
                    term,
                    ..
                } => {
                    led.insert(term, server);
                }
                TraceEvent::RaftAppend {
                    server,
                    range: FIRST_RANGE,
                    index: at,
                    entry_term,
                    ..
                } if at == index && server != OUTGOING => {
                    if entry_term == term {
                        let what = format!("node {server} had node 3's last configuration too");
                        return Err(self.lost(&what));
                    }
                    there.insert(server, entry_term);
                }
                TraceEvent::RaftTruncate {
                    server,
                    range: FIRST_RANGE,
                    from_index,
                } if from_index <= index => {
                    there.remove(&server);
                }
                TraceEvent::RaftCommit {
                    server,
                    range: FIRST_RANGE,
                    index: at,
                    ..
                } if at >= index => {
                    if server == OUTGOING {
                        return Err(self.lost("node 3 committed its last configuration"));
                    }
                    if let Some(&of) = there.get(&server) {
                        committed = committed.or(Some((of, record.at)));
                    }
                }
                _ => {}
            }
        }
        let (of, at) = committed.ok_or_else(|| self.lost("no entry committed in its place"))?;
        if of <= term || led.get(&of).is_none_or(|&leader| leader == OUTGOING) {
            return Err(self.lost(&format!(
                "the entry in its place is of term {of}, and no later leader's: {led:?}"
            )));
        }
        let first = led.range(term + 1..).next();
        let in_the_cut = self.records[self.cut..self.healed].iter();
        let led_on = in_the_cut
            .filter(|record| office(record).is_some_and(|(_, role)| role != "leader"))
            .map(|record| record.at.duration_since(cut_at))
            .next();
        // Node 3 has other ranges, whose leaders it no longer hears either, and it asks about those
        // too. A node asks first where a range is, by the start of its span.
        let start = self.records.iter().find_map(|record| match &record.event {
            TraceEvent::RangeCreated {
                range: FIRST_RANGE,
                start,
                ..
            } => user_key_of(start).map(Bytes::copy_from_slice),
            _ => None,
        });
        let asked = self.records[self.cut..self.healed]
            .iter()
            .find(|record| {
                matches!(&record.event, TraceEvent::MessageSent { from, payload, .. }
                if *from == server_addr(OUTGOING)
                    && CollectionRead::decode(payload.clone()).is_ok_and(|read| {
                        matches!(read.request.command, Command::Lookup { key }
                            if Some(&key) == start.as_ref())
                    }))
            })
            .map(|record| record.at.duration_since(cut_at));
        Ok(Replaced {
            after: at.duration_since(cut_at),
            by_the_first: first.is_some_and(|(&first, _)| first == of),
            led_on,
            asked,
        })
    }

    /// When node 3 deleted its replica of X, which is the one deletion of the run.
    ///
    /// # Errors
    ///
    /// Another number of deletions or another one, or one that came after the heal and before any
    /// descriptor that leaves node 3 out.
    pub fn removed(&self) -> Result<Gone, String> {
        let removals: Vec<usize> = (0..self.records.len())
            .filter(|&at| matches!(self.records[at].event, TraceEvent::RangeRemoved { .. }))
            .collect();
        let [removal] = removals[..] else {
            let what = format!("{} replicas were deleted, not one", removals.len());
            return Err(self.lost(&what));
        };
        let record = &self.records[removal];
        if record.node.map(id) != Some(OUTGOING)
            || !matches!(
                record.event,
                TraceEvent::RangeRemoved {
                    range: FIRST_RANGE,
                    generation: FIRST_GENERATION,
                    cause: RangeRemovedCause::Collected,
                    ..
                }
            )
        {
            return Err(self.lost(&format!("the one deletion was {record:?}")));
        }
        let left_out = self.records.iter().position(|record| {
            matches!(&record.event, TraceEvent::RangeDescriptor {
                range: FIRST_RANGE, voters, ..
            } if !voters.contains(&OUTGOING))
        });
        let left_out = left_out.ok_or_else(|| self.lost("no descriptor leaves node 3 out"))?;
        let at = |place: usize| self.records[place].at;
        match (removal < self.healed, removal < left_out) {
            (true, early) => Ok(Gone::InTheCut(
                early.then(|| at(left_out).duration_since(at(removal))),
            )),
            (false, false) => Ok(Gone::AfterTheHeal(
                at(removal).duration_since(at(self.healed)),
            )),
            (false, true) => Err(self.lost(&format!(
                "node 3 deleted its replica at {:?}, and the first descriptor that leaves it out \
                 was applied at {:?}",
                at(removal),
                at(left_out)
            ))),
        }
    }

    fn lost(&self, what: &str) -> String {
        format!("seed {}: {what}", self.seed)
    }
}

/// Shape (b) on one seed: the move of X from node 3, its leader, to node 4, with node 3 cut off
/// while it alone has the last configuration.
///
/// # Panics
///
/// A step of the shape did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn cut_off_leader(seed: u64, variants: RangeVariants) -> CutOffLeader {
    let mut cluster = ready_cluster(seed, variants);
    assert_eq!(
        cluster.call(FIRST_RANGE, Command::Transfer { to: OUTGOING }),
        Reply::Outcome(Outcome::Done),
        "seed {seed}: X's leader did not hand it to node 3"
    );
    cluster.sim.run_for(Duration::from_secs(1));
    assert_eq!(
        leader_of_range(&cluster.sim, FIRST_RANGE),
        OUTGOING,
        "seed {seed}: node 3 does not lead X"
    );
    let initial = compact_first_range(&mut cluster);
    let mut seen = cluster.sim.trace_len();
    // The operator is not cut off. Who ends the move is read off the trace.
    let _attempt = start_move(&mut cluster, initial, OUTGOING, INCOMING);
    let give_up = cluster.sim.now() + STEP;
    let appended = loop {
        assert!(
            cluster.sim.now() < give_up,
            "seed {seed}: node 3 did not append the last configuration"
        );
        cluster.sim.run_steps(1);
        let fresh = cluster.sim.trace_from(seen);
        let last = fresh.iter().position(|record| {
            matches!(&record.event, TraceEvent::RaftConfig {
                server: OUTGOING, range: FIRST_RANGE, old, joint: false, ..
            } if !old.contains(&OUTGOING))
        });
        if let Some(at) = last {
            break seen + at;
        }
        seen += fresh.len();
    };
    let cut = cluster.sim.trace_len();
    let (source, _) = cluster.node(OUTGOING);
    cluster.isolate(source);
    if ananke_shard::rd171(3) {
        cluster.sim.run_for(Duration::from_secs(1));
        cluster.sim.heal();
        cluster.sim.run_for(Duration::from_millis(300));
        let (source, _) = cluster.node(OUTGOING);
        cluster.isolate(source);
        cluster.sim.run_for(stretch() - Duration::from_millis(1300));
    } else if ananke_shard::rd171(4) {
        cluster.sim.run_for(Duration::from_millis(1));
        let [one, two, four] = [1, 2, INCOMING].map(|id| cluster.node(id).0);
        cluster.sim.partition(&[one], &[two, four]);
        cluster.sim.partition(&[two], &[four]);
        cluster.sim.run_for(stretch() - Duration::from_millis(1));
    } else {
        cluster.sim.run_for(stretch());
    }
    let healed = cluster.sim.trace_len();
    cluster.sim.heal();
    cluster.sim.run_for(stretch());
    CutOffLeader {
        seed,
        appended,
        cut,
        healed,
        records: cluster.sim.trace(),
    }
}

#[cfg(test)]
mod tests {
    //! What a run of shape (b) must not lose: either half of [`CutOffLeader::check`], and each
    //! thing that [`CutOffLeader::replaced`] and [`CutOffLeader::removed`] read off the trace.

    use super::*;
    use crate::raft::run_end::{STILL_WAITS, left_waiting};

    /// Node 3's last configuration: its index and its term.
    fn the_entry(run: &CutOffLeader) -> (u64, u64) {
        let own = run.records[..run.cut].iter().rev();
        own.filter_map(|record| match record.event {
            TraceEvent::RaftAppend {
                server: OUTGOING,
                range: FIRST_RANGE,
                index,
                entry_term,
                ..
            } => Some((index, entry_term)),
            _ => None,
        })
        .next()
        .expect("node 3 appended it")
    }

    /// The first record from the cut on whose event `is`.
    fn first(run: &CutOffLeader, is: impl Fn(&TraceEvent) -> bool) -> usize {
        let after = run.records[run.cut..].iter();
        let at = after.map(|record| &record.event).position(is);
        run.cut + at.expect("the run has one")
    }

    /// Seed 0's correct run passes, and fails with one more thing wrong in its records that only
    /// one half of the verdict sees: a descriptor that still waits at the run's end, and a second
    /// leader of a term.
    #[test]
    fn a_cut_off_leaders_check_asks_both_layers_to_the_runs_end() {
        let mut run = cut_off_leader(0, RangeVariants::correct());
        assert_eq!(run.check(), Ok(()));
        let replaced = run.replaced().expect("the run is of its shape");
        assert!(replaced.by_the_first);
        // It leads X at the cut, so that its silence begins after that.
        assert!(replaced.asked.is_some_and(|asked| asked > silence()));
        assert!(matches!(run.removed(), Ok(Gone::AfterTheHeal(_))));

        let records = run.records.clone();
        run.records = left_waiting(&records);
        let why = run.check().expect_err("a descriptor still waits");
        assert!(why.contains(STILL_WAITS), "{why}");

        run.records = records;
        let led = first(&run, |event| {
            matches!(
                event,
                TraceEvent::RaftLeader {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        let mut second = run.records[led].clone();
        if let TraceEvent::RaftLeader { server, .. } = &mut second.event {
            *server = if *server == 1 { 2 } else { 1 };
        }
        run.records.push(second);
        let why = run.check().expect_err("one term has two leaders");
        assert!(why.starts_with("seed 0: election safety: "), "{why}");
    }

    /// The leader whose entry commits in the place of node 3's need not be the first after it.
    #[test]
    fn a_second_leaders_entry_replaces_node_3s_too() {
        let mut run = cut_off_leader(0, RangeVariants::correct());
        let (_, before) = the_entry(&run);
        // Every later term of X is one higher, and a leader that nobody followed had the first.
        let led = first(&run, |event| {
            matches!(
                event,
                TraceEvent::RaftLeader {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        let deposed = run.records[led].clone();
        for record in &mut run.records {
            match &mut record.event {
                TraceEvent::RaftLeader {
                    range: FIRST_RANGE,
                    term,
                    ..
                }
                | TraceEvent::RaftAppend {
                    range: FIRST_RANGE,
                    entry_term: term,
                    ..
                } if *term > before => {
                    *term += 1;
                }
                _ => {}
            }
        }
        run.records.insert(led, deposed);
        assert!(run.replaced().is_ok_and(|replaced| !replaced.by_the_first));
    }

    /// Each thing that a run states of its shape is read off the trace, and the run says which one
    /// its records lack.
    #[test]
    fn a_cut_that_lacks_a_part_says_which() {
        type Doctor = fn(&mut CutOffLeader);
        let lacks: [(Doctor, &str); 7] = [
            (
                |run| {
                    let joint = run.records[..run.appended].iter().rposition(|record| {
                        matches!(
                            record.event,
                            TraceEvent::RaftConfig {
                                server: OUTGOING,
                                range: FIRST_RANGE,
                                joint: true,
                                ..
                            }
                        )
                    });
                    run.appended = joint.expect("a joint entry");
                },
                "node 3's last entry before the cut was no removal of its own",
            ),
            (
                |run| {
                    for record in &mut run.records[..run.cut] {
                        if let TraceEvent::RaftTerm {
                            server: OUTGOING,
                            range: FIRST_RANGE,
                            role,
                            ..
                        } = &mut record.event
                        {
                            *role = "follower";
                        }
                    }
                },
                "node 3 did not lead X as it was cut off",
            ),
            (
                |run| {
                    run.records.remove(run.cut);
                },
                "node 3 was not cut off as it appended the last configuration",
            ),
            (
                |run| {
                    let (index, term) = the_entry(run);
                    let theirs = first(run, |event| {
                        matches!(
                            event,
                            TraceEvent::RaftAppend {
                                range: FIRST_RANGE,
                                ..
                            }
                        )
                    });
                    let TraceEvent::RaftAppend {
                        index: at,
                        entry_term,
                        server,
                        ..
                    } = &mut run.records[theirs].event
                    else {
                        unreachable!("found by its event");
                    };
                    (*at, *entry_term, *server) = (index, term, 1);
                },
                "node 1 had node 3's last configuration too",
            ),
            (
                |run| {
                    let (entry, _) = the_entry(run);
                    let commit = first(run, |event| {
                        matches!(event, TraceEvent::RaftCommit { range: FIRST_RANGE, index, .. }
                            if *index >= entry)
                    });
                    if let TraceEvent::RaftCommit { server, .. } = &mut run.records[commit].event {
                        *server = OUTGOING;
                    }
                },
                "node 3 committed its last configuration",
            ),
            (
                |run| {
                    for record in &mut run.records {
                        if let TraceEvent::RaftCommit {
                            range: FIRST_RANGE,
                            index,
                            ..
                        } = &mut record.event
                        {
                            *index = 0;
                        }
                    }
                },
                "no entry committed in its place",
            ),
            (
                |run| {
                    for record in &mut run.records {
                        if let TraceEvent::RaftLeader { server, .. } = &mut record.event {
                            *server = OUTGOING;
                        }
                    }
                },
                "the entry in its place is of term",
            ),
        ];
        for (doctor, what) in lacks {
            let mut run = cut_off_leader(0, RangeVariants::correct());
            doctor(&mut run);
            let why = run.replaced().map(|_| ()).expect_err(what);
            assert!(why.starts_with(&format!("seed 0: {what}")), "{why}");
        }
    }

    /// The one deletion of a run is node 3's, of X, and it falls in the cut before any descriptor
    /// that leaves node 3 out, or after the heal and after one.
    #[test]
    fn a_deletion_is_the_one_and_on_its_side_of_the_proof() {
        let mut run = cut_off_leader(0, RangeVariants::correct());
        let gone = first(&run, |event| {
            matches!(event, TraceEvent::RangeRemoved { .. })
        });
        let records = run.records.clone();

        run.records.push(records[gone].clone());
        let why = run.removed().expect_err("two deletions");
        assert!(why.ends_with("2 replicas were deleted, not one"), "{why}");

        run.records.clone_from(&records);
        run.records.remove(gone);
        let why = run.removed().expect_err("no deletion");
        assert!(why.ends_with("0 replicas were deleted, not one"), "{why}");

        run.records.clone_from(&records);
        run.records[gone].node = run.records[gone].node.map(|_| ananke_env::NodeId::new(1));
        let why = run.removed().expect_err("node 1's deletion");
        assert!(why.contains("the one deletion was"), "{why}");

        run.records.clone_from(&records);
        let healed = std::mem::replace(&mut run.healed, records.len() - 1);
        assert_eq!(run.removed(), Ok(Gone::InTheCut(None)));

        run.healed = run.cut;
        let removal = run.records.remove(gone);
        run.records.insert(run.cut, removal);
        let why = run
            .removed()
            .expect_err("after the heal and before the descriptor");
        assert!(
            why.contains("and the first descriptor that leaves it out"),
            "{why}"
        );
        run.healed = healed;
        assert!(matches!(run.removed(), Ok(Gone::InTheCut(Some(_)))));
    }
}
