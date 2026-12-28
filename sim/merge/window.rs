//! A change of a range's voters that an operator asks for after the range's leader has proposed an
//! entry of a merge, and before that entry applies (SHARD.md §6).
//!
//! In between the range is live, and no replica's table tells of the entry. The two ranges differ
//! there:
//! - **L's leader refuses the change.** `MergeBegin` names the voters that L has at its index. A
//!   change behind it would give a merging L other voters than R has, and then only an abort can end
//!   the attempt. R would be frozen for nothing, and for good if that abort left no record.
//! - **R's leader takes it.** A change that it took before the `Subsume` came can also end after it,
//!   and no apply sees that one. So the voters change on a frozen R, which has to stay frozen. The
//!   coordinator hears of R's other voters and gives the attempt up.
//!
//! R's leader takes a split in the same way, and that one applies on a frozen R too. R's span is what
//! L gets at the merge, so the split has to be refused at its apply.
//!
//! From the leader's proposal on, the network keeps what the followers send to it, until the operator
//! has an answer. So the entry cannot commit before that.
// D-259

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, Instant, NodeId, RangeState, TraceEvent};
use ananke_raft::apply::{Command, Outcome, user_key_of};
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::merge::Standing;
use bytes::Bytes;

use super::crash::{Attempt, Entry};
use super::{AGAIN, FINE, LEFT, Pair, RIGHT, Report, SLICE, STEP};
use crate::raft::{leader_of_range, server_addr};
use crate::split::watch;

/// The voters that the operator asks for: [`OUT`] leaves the range.
const STAY: [u64; 2] = [1, 2];
/// The server that leaves.
const OUT: u64 = 3;
/// How long R's thaw may be past when [`OUT`] lets go of its replica. A node asks two seconds after it last
/// heard R's leader, and every two seconds again, and the network loses questions and answers.
const LETS_GO: Duration = Duration::from_secs(30);
/// How long the network keeps the followers' answers at most. A leader that hears from nobody for an
/// election timeout leaves its office, and that is 100 ms at least.
const OPEN: Duration = Duration::from_millis(60);
/// How often the operator asks in that time, since the network loses requests and answers.
const ASKS: Duration = Duration::from_millis(5);

/// What a run left in which a change of voters was asked for in the window of an entry.
pub struct Asked {
    /// The run.
    pub run: Report,
    /// When the attempt had ended and the change of voters had taken effect.
    pub since: Instant,
}

/// One attempt at a merge that is given up while the clients work. The leader of `entry`'s range is
/// asked for a change of the range's voters between its proposal of `entry` and the apply, for
/// `MergeBegin` or `Subsume`. The change is done in the end: where L's leader refused it, the
/// operator asks again after the thaw.
///
/// # Panics
///
/// If the leader answers another thing than the module tells, if the change ends R's freeze, or if
/// anything hangs. Where L's leader took the change, the attempt goes on first, and the message says
/// what became of R.
#[must_use]
pub fn asked_in_the_window(seed: u64, entry: Entry) -> Asked {
    let mut attempt = Attempt::up_to(seed, entry);
    let from = attempt.pair.cluster.sim.trace_len();
    let (leader, answer) = attempt.asks_that_they_stay(entry);
    if entry == Entry::Begin {
        if !names_a_live_range(&answer) {
            attempt.goes_on_with_others(leader, &answer, from);
        }
        for each in Entry::ALL {
            attempt.take(each);
        }
        attempt.pair.changes(LEFT);
    } else {
        attempt.is_frozen_with_others(leader, &answer, from);
    }
    let mut asked = attempt.serves_on();
    asked.run.shrunk = Some(entry.range());
    asked
}

/// How a server let go of its replica of R after it had left R.
pub struct Left {
    /// The run.
    pub run: Report,
    /// Whether it had applied its own removal while R was frozen. If not, it never heard of it.
    pub while_frozen: bool,
    /// How long after R's thaw the replica went.
    pub after: Duration,
}

/// As [`asked_in_the_window`] of R's leader, and on until `OUT` has let go of its replica of R.
///
/// It leaves R by the change that ends on the frozen R. If it applies that, it holds R as frozen for
/// good: it is no voter any more, so it hears of no thaw. R's leader tells it later that R is live,
/// at the same generation and with the same voters.
///
/// # Panics
///
/// If the replica is still there after `LETS_GO`, and where [`asked_in_the_window`] does.
#[must_use]
pub fn left_in_the_window(seed: u64) -> Left {
    let mut attempt = Attempt::up_to(seed, Entry::Freeze);
    let from = attempt.pair.cluster.sim.trace_len();
    let (leader, answer) = attempt.asks_that_they_stay(Entry::Freeze);
    attempt.is_frozen_with_others(leader, &answer, from);
    let thawed = attempt.pair.cluster.sim.now();
    let out = attempt.pair.cluster.node(OUT).0;
    let mut left_as = None;
    let gone = watch(
        &mut attempt.pair.cluster.sim,
        from,
        LETS_GO,
        SLICE,
        |record| match &record.event {
            TraceEvent::RangeDescriptor {
                range: RIGHT,
                voters,
                state,
                ..
            } if record.node == Some(out) && voters[..] == STAY => {
                left_as = Some(state.clone());
                None
            }
            TraceEvent::RangeRemoved { range: RIGHT, .. } if record.node == Some(out) => {
                Some(record.at)
            }
            _ => None,
        },
    );
    let Some(gone) = gone else {
        attempt.pair.give_up(&format!(
            "server {OUT}, which had left R as {left_as:?}, still had its replica {LETS_GO:?} \
             after the thaw"
        ));
    };
    let mut run = attempt.pair.end();
    run.shrunk = Some(RIGHT);
    Left {
        run,
        while_frozen: left_as.is_some_and(|state| state.is_subsumed()),
        after: gone.duration_since(thawed),
    }
}

/// One attempt at a merge that is given up while the clients work. R's leader is asked for a split of R
/// between its proposal of the `Subsume` and the apply, and takes it, so that the split applies on
/// the frozen R.
///
/// # Panics
///
/// If the leader takes no split, if the split changes R or makes a range of it, or if anything hangs.
#[must_use]
pub fn split_in_the_window(seed: u64) -> Asked {
    let mut attempt = Attempt::up_to(seed, Entry::Freeze);
    let from = attempt.pair.cluster.sim.trace_len();
    let right = attempt.pair.descriptor(RIGHT);
    // Behind R's first key and before every other one.
    let mut cut = user_key_of(&right.start).expect("a user key").to_vec();
    cut.push(b'x');
    let split = Command::Split {
        key: Bytes::from(cut),
        right: 0,
    };
    let (_, frozen, at) = attempt.asks_in_the_window(Entry::Freeze, &split, |_, fresh| {
        fresh.iter().find_map(|record| match &record.event {
            TraceEvent::RaftProposed {
                range,
                client,
                index,
                ..
            } if (*range, client >> 32) == (RIGHT, 0) => Some(*index),
            _ => None,
        })
    });
    assert!(
        frozen < at,
        "the split at {at} came before the freeze at {frozen}"
    );
    attempt.take(Entry::Freeze);
    assert_eq!(
        attempt.frozen, frozen,
        "the split at {at} stood behind another freeze"
    );
    attempt.is_not_cut(at, from);
    attempt.take(Entry::Abort);
    attempt.take(Entry::Unfreeze);
    attempt.serves_on()
}

impl Attempt {
    /// The run, a second after the attempt has ended.
    fn serves_on(mut self) -> Asked {
        let since = self.pair.cluster.sim.now();
        self.pair.run_for(Duration::from_secs(1));
        Asked {
            run: self.pair.end(),
            since,
        }
    }
}

/// Whether `answer` is a refusal with a descriptor that is live.
fn names_a_live_range(answer: &Reply) -> bool {
    let Reply::RangeMismatch { descriptors } = answer else {
        return false;
    };
    descriptors.iter().any(|own| {
        RangeDescriptor::decode(own.clone()).is_ok_and(|own| own.state == RangeState::Live)
    })
}

impl Attempt {
    /// Asks the leader of `entry`'s range, in the window of `entry`, for [`STAY`] as its voters. The leader
    /// and its answer.
    fn asks_that_they_stay(&mut self, entry: Entry) -> (u64, Reply) {
        let change = Command::Change {
            voters: STAY.to_vec(),
        };
        let (leader, _, answer) = self.asks_in_the_window(entry, &change, |answers, _| {
            answers
                .into_iter()
                .find(|one| !matches!(one, Reply::NotLeader { .. }))
        });
        (leader, answer)
    }

    /// Sends `entry`, and `asks` from the leader's proposal of the entry on, until `heard` finds what it
    /// looks for in the answers to that or in the records since. The leader, the entry's index and
    /// what `heard` found.
    fn asks_in_the_window<T>(
        &mut self,
        entry: Entry,
        asks: &Command,
        mut heard: impl FnMut(Vec<Reply>, &[TraceRecord]) -> Option<T>,
    ) -> (u64, u64, T) {
        let range = entry.range();
        let leader = leader_of_range(&self.pair.cluster.sim, range);
        let index = self.step_until(entry, |_, fresh| {
            fresh.iter().find_map(|record| match &record.event {
                // The numbers of the clients at work begin at 1 << 32.
                TraceEvent::RaftProposed {
                    server,
                    range: of,
                    client,
                    index,
                    ..
                } if (*server, *of, client >> 32) == (leader, range, 0) => Some(*index),
                _ => None,
            })
        });
        let to = self.pair.cluster.node(leader).0;
        let nodes = self.pair.cluster.nodes.iter().map(|(node, _)| *node);
        let followers: Vec<NodeId> = nodes.filter(|node| *node != to).collect();
        let from = self.pair.cluster.sim.trace_len();
        let proposed = self.pair.cluster.sim.now();
        let (mut again, mut asked) = (proposed, Vec::new());
        let answer = loop {
            let now = self.pair.cluster.sim.now();
            if now >= proposed + OPEN {
                self.pair.give_up(&format!(
                    "server {leader}, which had proposed {entry:?} at {index}, answered no \
                     {asks:?} within {OPEN:?}"
                ));
            }
            if now >= again {
                let to = server_addr(leader);
                asked.push(self.pair.cluster.send_at(range, asks.clone(), to).1);
                again = now + ASKS;
            }
            // A frame is under way for a millisecond at least, so none slips by.
            self.pair.run_for(FINE);
            for follower in &followers {
                self.pair.cluster.sim.hold_frames(*follower, to);
            }
            let answers = asked.iter().filter_map(|one| one.lock().unwrap().take());
            if let Some(found) = heard(answers.collect(), &self.pair.cluster.sim.trace_from(from)) {
                break found;
            }
        };
        let since = self.pair.cluster.sim.trace_from(from);
        if since.iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftCommit { range: of, index: up_to, .. }
                if *of == range && *up_to >= index)
        }) {
            self.pair.give_up(&format!(
                "{entry:?} at {index} committed before the operator had its answer"
            ));
        }
        for follower in followers {
            self.pair.cluster.sim.release_frames(follower, to);
        }
        (leader, index, answer)
    }

    /// The split at `at` has applied as nothing on every server, and R is whole and frozen as before
    /// it. `from` is a record from before R's freeze.
    fn is_not_cut(&mut self, at: u64, from: usize) {
        let mut applied = BTreeMap::new();
        let all = watch(&mut self.pair.cluster.sim, from, STEP, SLICE, |record| {
            if let TraceEvent::RaftApply {
                server,
                range: RIGHT,
                index,
                effect,
                ..
            } = &record.event
                && *index == at
            {
                assert_eq!(
                    *effect,
                    ApplyEffect::Refused,
                    "R's entry at {at} applied as a split on server {server}"
                );
                applied.insert(*server, record.at);
            }
            (applied.len() == self.pair.cluster.nodes.len()).then_some(())
        });
        if all.is_none() {
            self.pair.give_up(&format!(
                "the split of R at {at} applied on {applied:?} alone within {STEP:?}"
            ));
        }
        let since = self.pair.cluster.sim.trace_from(from);
        let made: Vec<&TraceEvent> = since
            .iter()
            .map(|record| &record.event)
            .filter(|event| {
                matches!(
                    event,
                    TraceEvent::RangeCreated {
                        parent: Some(RIGHT),
                        ..
                    }
                )
            })
            .collect();
        if !made.is_empty() {
            let frozen = self.frozen;
            self.pair.give_up(&format!(
                "R was frozen at {frozen} when a split applied at {at}, and that cut it: {made:?}"
            ));
        }
    }

    /// Proposes `entry` until the servers that [`STAY`] have recorded it. The third one may never hear
    /// of it. Its index.
    fn take_where_they_stay(&mut self, entry: Entry) -> u64 {
        let command = self.command(entry);
        let recorded = |event: &TraceEvent| entry.recorded_by(event);
        (self.pair).takes_effect_on(&STAY, entry.range(), &command, recorded)
    }

    /// L's leader took the change behind its `MergeBegin`. The attempt goes on, and is given up since
    /// L and R have other voters now. The run ends here, with what this did to R.
    fn goes_on_with_others(&mut self, leader: u64, answer: &Reply, from: usize) -> ! {
        self.begun = self.take_where_they_stay(Entry::Begin);
        self.take(Entry::Freeze);
        let frozen = self.pair.cluster.sim.now();
        self.stands_with_others(LEFT, from);
        let abort = self.command(Entry::Abort);
        // Not until it takes effect: it may apply as nothing.
        for _ in 0..10 {
            self.pair.send(LEFT, abort.clone());
            self.pair.run_for(AGAIN);
        }
        let given_up = self.standing(LEFT).given_up;
        let right = if given_up {
            self.take(Entry::Unfreeze);
            let long = self.pair.cluster.sim.now().duration_since(frozen);
            format!("R was frozen for {long:?} for an attempt that only an abort could end")
        } else {
            "the abort left no record, so R stays frozen for good".to_owned()
        };
        let [left_has, right_has] = [LEFT, RIGHT].map(|range| self.pair.descriptor(range).voters);
        self.pair.give_up(&format!(
            "server {leader} answered a change of L's voters with {answer:?} after its MergeBegin \
             at {}: L has voters {left_has:?} and R has {right_has:?}, and {right}",
            self.begun
        ))
    }

    /// R's leader took the change before its `Subsume` applied. The voters change on the frozen R,
    /// which has to stay frozen. The attempt is given up, and R is freed with its new voters.
    fn is_frozen_with_others(&mut self, leader: u64, answer: &Reply, from: usize) {
        if *answer != Reply::Outcome(Outcome::Done) {
            self.pair.give_up(&format!(
                "server {leader} answered a change of R's voters with {answer:?} before its Subsume \
                 applied"
            ));
        }
        self.frozen = self.take_where_they_stay(Entry::Freeze);
        let stands = self.stands_with_others(RIGHT, from);
        let frozen = self.frozen;
        let stays = |state: &RangeState| Entry::Freeze.leaves(state, frozen);
        if !stands.values().all(stays) {
            self.pair.give_up(&format!(
                "R was frozen at {frozen} when the change of its voters applied, and that left it \
                 as {stands:?}"
            ));
        }
        let right = self.standing(RIGHT).status.right;
        let voters: Vec<u64> = right.voters.iter().map(|voter| voter.0).collect();
        if voters[..] != STAY || !stays(&right.state) {
            self.pair.give_up(&format!(
                "R's leader told the coordinator that R is {right:?}, and not that its voters have \
                 changed"
            ));
        }
        self.take(Entry::Abort);
        self.take_where_they_stay(Entry::Unfreeze);
    }

    /// How `range` stood on each server that [`STAY`] when the change of its voters applied there. It can
    /// have applied at any time since record `from`.
    fn stands_with_others(&mut self, range: u64, from: usize) -> BTreeMap<NodeId, RangeState> {
        let nodes = STAY.map(|server| self.pair.cluster.node(server).0);
        let mut stands = BTreeMap::new();
        let changed = watch(&mut self.pair.cluster.sim, from, STEP, SLICE, |record| {
            let node = record.node.filter(|node| nodes.contains(node))?;
            match &record.event {
                TraceEvent::RangeDescriptor {
                    range: of,
                    voters,
                    state,
                    ..
                } if *of == range && voters[..] == STAY => {
                    stands.entry(node).or_insert_with(|| state.clone());
                }
                _ => {}
            }
            (stands.len() == nodes.len()).then_some(())
        });
        if changed.is_none() {
            self.pair.give_up(&format!(
                "the change of range {range}'s voters applied on {stands:?} alone within {STEP:?}"
            ));
        }
        stands
    }

    /// What `range`'s leader answers to the question how the attempt stands.
    fn standing(&mut self, range: u64) -> Standing {
        let limit = self.pair.cluster.sim.now() + STEP;
        while self.pair.cluster.sim.now() < limit {
            let leader = server_addr(leader_of_range(&self.pair.cluster.sim, range));
            let question = Command::MergeStatus {
                left: LEFT,
                begun: self.begun,
            };
            let (_, answer) = self.pair.cluster.send_at(range, question, leader);
            self.pair.run_for(AGAIN);
            let answer = answer.lock().unwrap().take();
            if let Some(Reply::Outcome(Outcome::Value(Some(bytes)))) = answer {
                return Standing::decode(bytes).expect("a standing");
            }
        }
        self.pair.give_up(&format!(
            "range {range} did not say how the attempt stands within {STEP:?}"
        ))
    }
}

impl Pair {
    /// Asks for [`STAY`] as `range`'s voters, as an operator does, until both of them have applied it.
    fn changes(&mut self, range: u64) {
        let change = Command::Change {
            voters: STAY.to_vec(),
        };
        self.takes_effect_on(&STAY, range, &change, |event| {
            matches!(event, TraceEvent::RangeDescriptor { range: of, voters, .. }
                if *of == range && voters[..] == STAY)
            .then_some(())
        });
    }
}
