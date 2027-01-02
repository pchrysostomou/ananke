//! A range that is made after node 3 lost its engine, and that node 3 hears of only once node 2 has lost its own.
//!
//! Node 3 loses its engine, has every range back and votes in each, as in [`super`]. Then it is cut off from both
//! others. They split the user range, and write on until the log of node 1 has thrown the split away. So node 3 cannot
//! make the right half from its log any more: once it is back it gets the left range by an install from behind the
//! split, and of the right half it knows nothing. Nobody goes away for good. But of the three stores that the right half
//! has voters for, one is that of node 1, one was built after a loss and waits for a word, and one is not there yet.
//! Node 1 cannot be elected there by itself, and nobody can say the word before a leader is. So the right half goes on
//! only if node 3 votes in it.
//!
//! It may: the right half was made after the loss of node 3, so the store that it lost never voted there.
// D-326

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::{NetFaults, RunHeader, TraceRecord};
use ananke_raft::invariants::no_vote_after_a_loss;
use ananke_shard::identity::Variant;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::system::{FIRST_USER_RANGE, META_RANGE};
use ananke_shard::variant::NodeVariants;

use super::{CLIENTS, FIRST, Late, MOST, Seen, Stage, holds, split, staged_with};
use crate::own::{NODES, pick};
use crate::tally;

/// So few entries a log keeps for a silent follower, so that a node which was away for a moment comes back by an install.
const FEW: u64 = 2;
/// The node that loses its engine as the second one.
const SECOND: u64 = 2;
/// The one that loses none.
const WELL: u64 = 1;
/// The range that has the records of all others.
const META: u64 = META_RANGE.get();
/// What a run says that ends because a range does not go on.
const STILL: Late = "every range goes on";
/// So many election timeouts may pass until each range goes on where a round trip can take as long as an election timeout
/// or longer. Every other run has 200 for it, as every other step has ([`super::MOST`]). Until node 3 has its replica of
/// the right half nobody but node 1 counts there, so a leader loses its office at each timeout in which its snapshot did
/// not get on. On five of 1,000 seeds the right half had 37 to 42 leaders in 200 timeouts, and on three of them node 3 had
/// its replica just before the end (run 53181937462). With 1,000 for each run the faster ones took 36 at most
/// (run 53197031321).
const LONG: u32 = 1_000;

/// When node 2 loses its engine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Course {
    /// Once the two have split the range and node 1 has thrown the split away. In a drawn half of the runs node 3 goes down
    /// for a moment once an install has taken the right half's keys from its left range. So what shows it the right half's
    /// age after that it has from its disk.
    Behind,
    /// The same, and nobody has told the meta range of the right half by then: node 2 led the left range, and the meta
    /// range had just lost its leader with node 3. So node 1 alone knows of the right half, which nobody leads.
    Untold,
    /// Before the split. Node 3 is cut off as the fence for the new store of node 2 is committed, so that store counts
    /// and does not vote yet. Its log takes the split before its word comes, so its right half has a mark.
    Before,
    /// Never. Node 3 is cut off once it was filled and before its word, or as the word comes and before it has applied
    /// the split that lies in front of it. So nothing shows it that the right half was made after its loss, and the right
    /// half waits for a word there. In the end the one that leads the right half goes down.
    Early,
}

impl Stage {
    /// Goes on by a millisecond at a time until it is `done`.
    fn closely(&mut self, what: Late, done: impl Fn(&Seen) -> bool) -> Result<(), Late> {
        let most = self.timeout.as_millis() * 200;
        for _ in 0..most {
            self.sim.run_for(Duration::from_millis(1));
            self.seen.read(&self.sim, &self.nodes);
            if done(&self.seen) {
                return Ok(());
            }
        }
        Err(what)
    }

    /// Cuts `node` off from both others, and no other link.
    fn cuts_off(&mut self, node: u64) {
        let own = self.nodes[pick(node - 1)];
        let others: Vec<_> = self.nodes.iter().copied().filter(|n| *n != own).collect();
        self.sim.partition(&[own], &others);
    }

    /// Has each range led by the node that `wanted` names for it, if it names one. Whoever leads one besides goes down for
    /// a moment until it is so. The network is fast as long as that takes. A round leaves a leader up for three election
    /// timeouts, and where a round trip can take longer than one that is too short for a node that is behind to get what
    /// it lacks. Until it has it nobody votes for it. So on three of 10,000 seeds 300 rounds did not bring the two leaders
    /// that [`Course::Untold`] names (run 53234065773).
    fn has_them_lead(
        &mut self,
        what: Late,
        wanted: impl Fn(u64) -> Option<u64>,
    ) -> Result<(), Late> {
        self.sim.set_net(NetFaults {
            delay_max: Duration::from_millis(3),
            ..self.net.clone()
        });
        let done = self.takes_turns(what, wanted);
        self.sim.set_net(self.net.clone());
        done
    }

    /// The rounds of [`Self::has_them_lead`].
    fn takes_turns(&mut self, what: Late, wanted: impl Fn(u64) -> Option<u64>) -> Result<(), Late> {
        // Who leads next is drawn.
        for _ in 0..300 {
            let other = |seen: &Seen| {
                let mut leaders = seen.leaders.iter();
                let wrong = leaders.find(|(range, (_, leads))| {
                    wanted(**range).is_some_and(|wanted| wanted != *leads)
                });
                wrong.map(|(_, (_, leads))| *leads)
            };
            let Some(down) = other(&self.seen) else {
                return Ok(());
            };
            self.goes_down(down);
            self.until("another leader", |seen| {
                seen.leaders.values().all(|(_, leads)| *leads != down)
            })?;
            self.comes_back(down);
            self.sim.run_for(self.timeout * 3);
            self.seen.read(&self.sim, &self.nodes);
        }
        Err(what)
    }

    fn has_node_1_lead(&mut self) -> Result<(), Late> {
        self.has_them_lead("node 1 leads every range", |_| Some(WELL))
    }

    /// Goes on until node 3 is settled, so that what follows lies behind its loss for each replica there.
    fn is_settled(&mut self) -> Result<(), Late> {
        self.until("node 3 is settled", |seen| {
            seen.all_vote() && seen.has_applied_its_words(FIRST)
        })
    }

    /// Every step of a run by `course` until node 3 hears the others again.
    fn is_made_without_node_3(&mut self, course: Course) -> Result<(), Late> {
        let user = FIRST_USER_RANGE;
        self.until("the start", Seen::has_begun)?;
        let thrown_away = |seen: &Seen| seen.thrown_away.contains(&(WELL, FIRST_USER_RANGE));
        if course == Course::Early {
            self.has_node_1_lead()?;
            self.sim.set_net(NetFaults {
                delay_max: Duration::from_millis(3),
                ..self.net.clone()
            });
            self.loses_its_engine(FIRST, "the first loss")?;
            self.closely("the fence", |seen| seen.fences.contains_key(&(user, FIRST)))?;
            self.asks(split());
            let told = self.drawn.below(2) == 0;
            self.closely("the first node's range", |seen| {
                let at = (FIRST, user);
                seen.held.contains(&at) && (!told || seen.told.contains(&at))
            })?;
            if told {
                // What is on its way would have node 3 apply the split that its log may hold already.
                let to = self.nodes[pick(FIRST - 1)];
                for from in [WELL, SECOND] {
                    self.sim.hold_frames(self.nodes[pick(from - 1)], to);
                }
            }
            self.cuts_off(FIRST);
            self.sim.set_net(self.net.clone());
            self.until_done("the split", Seen::is_split)?;
            self.until("node 1 throws the split away", thrown_away)?;
            // And all that the log of node 3 ends with, or node 3 goes on by its own log and applies the split itself.
            return self.until("node 1 throws away what node 3 has", |seen| {
                seen.compacted.get(&(WELL, user)) > seen.ends.get(&(FIRST, user))
            });
        }
        self.loses_its_engine(FIRST, "the first loss")?;
        self.until("the first node's votes", Seen::all_vote)?;
        let pause = self.drawn.below(1_000);
        self.sim.run_for(Duration::from_millis(pause));
        self.first_goes_down_again();
        match course {
            Course::Early => {}
            Course::Behind | Course::Untold => {
                if course == Course::Untold {
                    self.has_them_lead("node 3 leads the meta range", |range| match range {
                        META => Some(FIRST),
                        FIRST_USER_RANGE => Some(SECOND),
                        _ => None,
                    })?;
                }
                self.is_settled()?;
                self.cuts_off(FIRST);
                self.asks(split());
                self.until_done("the split", Seen::is_split)?;
                self.until("node 1 throws the split away", thrown_away)?;
                self.loses_its_engine(SECOND, "the second loss")?;
            }
            Course::Before => {
                self.has_node_1_lead()?;
                self.is_settled()?;
                self.loses_its_engine(SECOND, "the second loss")?;
                // Node 1 leads on while it hears nobody, since this takes less than an election timeout.
                self.sim.set_net(NetFaults {
                    p_drop: 0.0,
                    p_duplicate: 0.0,
                    // A frame is on its way for longer than one step of the run takes.
                    delay_min: Duration::from_millis(2),
                    delay_max: Duration::from_millis(3),
                    ..self.net.clone()
                });
                // Node 1 puts a fence behind the loss. Node 2 does not get it yet, so it is told no word.
                self.closely("the fence", |seen| {
                    seen.fences.contains_key(&(user, SECOND))
                })?;
                let (one, two) = (self.nodes[pick(WELL - 1)], self.nodes[pick(SECOND - 1)]);
                self.sim.hold_frames(one, two);
                self.sim.partition(&[one], &[two]);
                self.closely("the fence is committed", |seen| {
                    let fence = seen.fences[&(user, SECOND)];
                    seen.committed.get(&user).is_some_and(|at| *at >= fence)
                })?;
                self.cuts_off(FIRST);
                self.asks(split());
                self.closely("node 1 has the split in its log", |seen| {
                    seen.has_what_was_asked(WELL, user)
                })?;
                // What node 2 gets next holds the fence and the split.
                self.sim.heal();
                self.sim.set_net(self.net.clone());
                self.cuts_off(FIRST);
                self.until_done("the split", Seen::is_split)?;
                self.until("node 1 throws the split away", thrown_away)?;
            }
        }
        let right = self.seen.right().ok_or("a right half")?;
        if course == Course::Before {
            self.until("the right half of node 2", |seen| {
                seen.held.contains(&(SECOND, right))
            })?;
            if self.seen.votes_in(SECOND, right) {
                return Err("a mark on the right half of node 2");
            }
        }
        Ok(())
    }
}

/// What came of a run.
pub struct Report {
    /// The seed.
    pub seed: u64,
    /// When node 2 lost its engine.
    pub course: Course,
    /// The right half, and how it stands on each node in the end: no replica, one with a mark, or one that votes.
    pub right: Option<(u64, [Stands; 3])>,
    /// The first step of the run that did not end in time.
    pub late: Option<&'static str>,
    /// Whether the run came as far as node 3 hearing the others again.
    pub came: bool,
    /// Whether the meta range was told of the right half before node 3 heard the others again, and at all.
    pub named: [bool; 2],
    /// Whether node 3 gave the right half a mark.
    pub marked: bool,
    /// The shortest election timeout, and how long a frame is on its way at most.
    pub slow: [Duration; 2],
    /// How many election timeouts the last step had at most: 200, or 1,000 on a slow network.
    pub most: u32,
    /// Whether node 3 went down in between, as [`Course::Behind`] says.
    pub anew: bool,
    /// The ranges that stand still since node 3 hears the others again, each with how many nodes vote there.
    pub still: Vec<(u64, usize)>,
    /// The run's header.
    pub run: RunHeader,
    /// What was traced.
    pub records: Vec<TraceRecord>,
}

/// How a range stands on a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stands {
    /// It has no replica there.
    Away,
    /// Its replica there waits for a word and does not vote.
    Waits,
    /// Its replica there votes.
    Votes,
}

/// Runs `seed` by `course`, on nodes that go by the rules, or by `bug`.
///
/// # Panics
///
/// If the settings do not fit, or a disk does not take what a start needs.
#[must_use]
pub fn run(seed: u64, course: Course, bug: Option<RangeVariant>) -> Report {
    let rules = Variant::Correct;
    let bugs = (NodeVariants::default(), RangeVariants::of(bug.as_slice()));
    let sizes = super::Course::Split;
    let mut stage = staged_with(seed, sizes, bugs, rules, CLIENTS, Some(FEW));
    let (mut back, mut anew) = (None, false);
    let slow = [stage.timeout, stage.net.delay_max];
    let most = if slow[1] * 2 < slow[0] { MOST } else { LONG };
    let mut goes = || -> Result<(), Late> {
        stage.is_made_without_node_3(course)?;
        stage.sim.heal();
        back = Some(stage.sim.trace_len());
        if course == Course::Behind && stage.drawn.below(2) == 0 {
            stage.closely("the left range from behind the split", |seen| {
                let at = |node| (node, FIRST_USER_RANGE);
                seen.applied.get(&at(FIRST)) >= seen.split_at.get(&at(WELL))
            })?;
            stage.goes_down(FIRST);
            stage.sim.run_for(stage.timeout);
            stage.comes_back(FIRST);
            anew = true;
        }
        stage.until_within(STILL, most, Seen::all_vote)?;
        if course == Course::Early {
            let right = stage.seen.right().ok_or("a right half")?;
            stage.sim.run_for(stage.timeout * 2);
            stage.seen.read(&stage.sim, &stage.nodes);
            let down = stage.seen.leaders[&right].1;
            stage.goes_down(down);
            stage.until("another leader of the right half", |seen| {
                seen.leaders[&right].1 != down
            })?;
            stage.comes_back(down);
        }
        tally(&stage.shared).stop = true;
        let shared = stage.shared.clone();
        stage.until("the clients", |_| tally(&shared).ended == CLIENTS)
    };
    let late = goes().err();
    let (run, records) = (stage.sim.run_header(), stage.sim.trace());
    let seen = &stage.seen;
    let stands = |node: u64, range: u64| {
        if seen.votes_in(node, range) {
            Stands::Votes
        } else if seen.held.contains(&(node, range)) {
            Stands::Waits
        } else {
            Stands::Away
        }
    };
    let right = seen.splits.last().copied();
    Report {
        seed,
        course,
        right: right.map(|right| (right, [1, 2, 3].map(|node| stands(node, right)))),
        late,
        came: back.is_some(),
        named: [back.unwrap_or_default(), records.len()].map(|to| {
            let names = |record: &TraceRecord| match &record.event {
                TraceEvent::MetaApplied { descriptors, .. } => {
                    descriptors.iter().any(|of| Some(of.range) == right)
                }
                _ => false,
            };
            records[..to].iter().any(names)
        }),
        marked: records.iter().any(|record| {
            let of = |range| right.is_some_and(|right| right == range);
            matches!(record.event, TraceEvent::RaftReseeded { server: FIRST, range } if of(range))
        }),
        slow,
        most,
        anew,
        still: back.map_or_else(Vec::new, |back| still(seen, &records, back)),
        run,
        records,
    }
}

/// The ranges that have committed nothing new from the record `back` on and do not have the votes of all nodes, each with
/// how many it has. One that has them all and is asked nothing stands still and is well.
fn still(seen: &Seen, records: &[TraceRecord], back: usize) -> Vec<(u64, usize)> {
    let committed = |records: &[TraceRecord]| {
        let mut committed = BTreeMap::<u64, u64>::new();
        for record in records {
            if let TraceEvent::RaftCommit { range, index, .. } = record.event {
                let furthest = committed.entry(range).or_default();
                *furthest = (*furthest).max(index);
            }
        }
        committed
    };
    let (before, since) = (committed(&records[..back]), committed(&records[back..]));
    let ranges = seen.ranges().into_iter();
    let ranges = ranges.filter(|range| since.get(range) <= before.get(range));
    let votes = |range| {
        (1..=NODES)
            .filter(|node| seen.votes_in(*node, range))
            .count()
    };
    let ranges = ranges.map(|range| (range, votes(range)));
    ranges.filter(|(_, votes)| pick(NODES) > *votes).collect()
}

impl Report {
    /// The run in one line.
    #[must_use]
    pub fn figures(&self) -> String {
        format!(
            "seed {}, {:?}, late: {:?}, still: {:?}, marked: {}, in meta: {:?}, the right half: {:?}, {:?}, anew: {}, within {}",
            self.seed,
            self.course,
            self.late,
            self.still,
            self.marked,
            self.named,
            self.right,
            self.slow,
            self.anew,
            self.most
        )
    }

    /// What has to hold of a run.
    ///
    /// # Errors
    ///
    /// The first thing that does not.
    pub fn check(&self) -> Result<(), String> {
        let fail = |what: String| Err(format!("{what}: {}", self.figures()));
        holds(&self.records).or_else(fail)?;
        match (self.late, self.still.first()) {
            (None, _) if self.marked && self.course != Course::Early => {
                fail("node 3 gave a mark to a range that was made after its loss".into())
            }
            (None, _) => Ok(()),
            // Node 1 hears nobody for a moment there, and can step down where its election timeout is short.
            (Some(_), _) if !self.came && self.course == Course::Before => Ok(()),
            (Some(STILL), Some((range, votes))) => fail(format!(
                "range {range} stands still with nodes 1, 2 and 3 alive, and {votes} of them votes there"
            )),
            (Some(what), _) => fail(format!("not in time: {what}")),
        }
    }

    /// Whether no server voted in a range that its lost store may have voted in, whatever else is wrong with the run.
    ///
    /// # Errors
    ///
    /// The first vote.
    pub fn votes_for_no_lost_store(&self) -> Result<(), String> {
        no_vote_after_a_loss(crate::traced(&self.records))
    }

    /// The trace as moirae JSONL (D-052).
    ///
    /// # Panics
    ///
    /// If the records do not export, which the export's own tests exclude.
    #[must_use]
    pub fn jsonl(&self) -> String {
        let export = ananke_env::moirae::Export::new(&ananke_shard::frame::studio);
        let trace = self.run.to_moirae(&self.records, &export);
        trace.expect("the trace exports to moirae v2")
    }
}
