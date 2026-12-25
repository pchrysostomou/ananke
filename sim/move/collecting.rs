//! **Shape (c) of the directed moves** (SHARD.md §10), the crash at a collection. X moves from
//! node 3 to node 4. Node 3 then hears no leader of X for ten election timeouts, asks, and
//! collects its replica on the answer (SHARD.md §7, step 5). [`Fault::CrashCollecting`] crashes
//! it within [`WINDOW`] of the `RangeRemoved`, and it starts again.
//!
//! **Two ways to the proof** ([`Leaves`]). Node 3 can be cut off through the move. Its own
//! descriptor names it still, and only an answer of a later generation proves that it is out.
//! Or it stays connected and applies the change that drops it. Its own descriptor leaves it out
//! then, and an answer of the same generation is enough.
//!
//! **What is asserted per seed** ([`CollectionCrash::window`]): the way that node 3 came to its
//! proof, by its own last descriptor and by the leader's answer that the removal names; the
//! crash in its window; no write that a client asked for applied on node 3 in it, since a node
//! has one log and the next sync of any range makes an unsynced deletion durable; and a start
//! after the crash that states the mark of the removal (D-211). [`CollectionCrash::check`] is
//! the verdict, every check of the whole run as for shape (a). [`CollectionCrash::removed_at_its_switch`]
//! holds the record to the instant at which the deletion is in force, on the correct node.
// D-167

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{
    ApplyEffect, Clock, Environment, Instant, Network, RangeRemovedCause, RebalancePhase, Socket,
    TraceEvent,
};
use ananke_raft::apply::Command;
use ananke_raft::client::Request;
use ananke_raft::invariants::{Checker, IncomingJudged};
use ananke_raft::store::KeyPrefix;
use ananke_shard::client::RangedRequest;
use ananke_shard::descriptor::FIRST_GENERATION;
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::{
    INCOMING, LOOK, OUTGOING, checked, compact_first_range, id, raft_checks, ready_cluster,
};
use crate::raft::{admin_addr, leader_of_range, server_addr};
use crate::ranges::FIRST_RANGE;
use crate::ranges::fixture::{Cluster, MoveResult, start, start_move};

/// The longest that node 3 lives after it traced its removal of X.
pub const WINDOW: Duration = Duration::from_millis(5);
/// How long the driver waits for a step of the move.
const STEP: Duration = Duration::from_secs(3);
/// How long it waits for the collection: ten maximum election timeouts are two seconds.
const WATCH: Duration = Duration::from_secs(8);
/// How long a run goes on after node 3 starts again.
const AFTER: Duration = Duration::from_secs(1);
/// The client that keeps X busy through the change in [`Leaves::Connected`].
const BUSY_CLIENT: u64 = 78;
/// How far apart its puts are: many to a round trip.
const BUSY_EVERY: Duration = Duration::from_micros(250);

/// The fault of shape (c), on a stream of its own, `collect-crash`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Node 3 crashes at the first look of the driver that finds its replica of X collected, and
    /// starts again at once.
    CrashCollecting {
        /// How far apart the looks are, and so how late the crash can be: at most [`WINDOW`].
        every: Duration,
    },
}

impl Fault {
    /// `seed`'s fault. The two ways to the proof have the same one.
    #[must_use]
    pub fn drawn(seed: u64) -> Self {
        let mut draw = moirae_sched::stream(seed, "collect-crash");
        Self::CrashCollecting {
            every: Duration::from_micros(250 + draw.below(4751)),
        }
    }
}

/// How node 3 comes to the proof that X has left it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Leaves {
    /// It is cut off from every other server from before the move until the move has ended. The
    /// answer is of a later generation than its own descriptor.
    CutOff,
    /// It is connected, and is fed the entry that drops it and that entry's commit. The answer
    /// is of its own descriptor's generation.
    Connected,
}

impl Leaves {
    /// Both ways.
    pub const ALL: [Self; 2] = [Self::CutOff, Self::Connected];
}

/// One run of shape (c).
pub struct CollectionCrash {
    /// The seed.
    pub seed: u64,
    /// How node 3 came to its proof.
    pub leaves: Leaves,
    /// When the network was whole and the move over, so that nothing but its own silence kept
    /// node 3 from asking.
    free: Instant,
    /// The place among the records of node 3's removal of X.
    removal: usize,
    /// The records, from the first start to a while after node 3's second.
    pub records: Vec<TraceRecord>,
}

/// What a run's window held, once its shape is read off the trace.
#[derive(Clone, Copy, Debug)]
pub struct Window {
    /// From the end of the move, or the heal after it, to the removal.
    pub waited: Duration,
    /// From the removal to the crash.
    pub lived: Duration,
    /// The syncs of node 3's log between the two.
    pub syncs: usize,
    /// The questions of node 3's collector that a server refused before the removal.
    pub refused: usize,
    /// Whether node 3 stated a replica of X when it started again.
    pub back: bool,
}

/// A descriptor of X as a node stated it: its generation, its voters and its span.
type Stated = (u64, Vec<u64>, (Bytes, Bytes));

impl CollectionCrash {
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
    // D-216
    pub fn checked(&self) -> Result<IncomingJudged, String> {
        checked(self.seed, &self.records)
    }

    /// The Raft checks, folded over the whole run: [`Self::check`] says nothing of them where a
    /// check of the range layer fails.
    #[must_use]
    pub fn raft_checks(&self) -> Checker {
        raft_checks(&self.records)
    }

    /// That the run is of the shape it was built for, and what its window held.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn window(&self) -> Result<Window, String> {
        let removal = &self.records[self.removal];
        let TraceEvent::RangeRemoved {
            range: FIRST_RANGE,
            generation,
            cause: RangeRemovedCause::Collected,
            kept: Some(kept),
            ..
        } = removal.event
        else {
            return Err(self.lost("node 3 did not collect X"));
        };
        // The way to the proof.
        let (own, voters, _) = self.stated()?;
        let as_built = match self.leaves {
            Leaves::CutOff => voters.contains(&OUTGOING) && own < kept.excluded_at,
            Leaves::Connected => !voters.contains(&OUTGOING) && own == kept.excluded_at,
        };
        if own != generation || !as_built {
            return Err(self.lost(&format!(
                "{:?}: node 3 stated X last at generation {own} with {voters:?}, collected it at \
                 {generation} and was told that it is out at {}",
                self.leaves, kept.excluded_at
            )));
        }
        let before = &self.records[..self.removal];
        let answered = before.iter().any(|record| {
            matches!(&record.event, TraceEvent::RangeCollectionAnswered {
                range: FIRST_RANGE, asker: OUTGOING, seq, generation, voters, ..
            } if *seq == kept.seq
                && *generation == Some(kept.excluded_at)
                && !voters.contains(&OUTGOING))
        });
        if !answered {
            return Err(self.lost("no leader gave the answer that the removal names"));
        }
        let refused = before.iter().filter(|record| {
            matches!(
                record.event,
                TraceEvent::RangeCollectionRefused {
                    range: FIRST_RANGE,
                    asker: OUTGOING,
                    ..
                }
            )
        });
        // The crash in its window, and the start after it.
        let after = &self.records[self.removal + 1..];
        let crash = after.iter().position(
            |record| matches!(record.event, TraceEvent::NodeCrashed { node } if id(node) == OUTGOING),
        );
        let crash = crash.ok_or_else(|| self.lost("node 3 did not crash"))?;
        let lived = after[crash].at.duration_since(removal.at);
        if lived > WINDOW {
            return Err(self.lost(&format!("node 3 crashed {lived:?} after its removal")));
        }
        let in_it = |is: fn(&TraceEvent) -> bool| {
            let of_node_3 = after[..crash].iter().filter(|record| on_node_3(record));
            of_node_3.filter(|record| is(&record.event)).count()
        };
        let written = in_it(|event| {
            matches!(
                event,
                TraceEvent::RaftApply {
                    key: Some(_),
                    effect: ApplyEffect::Applied,
                    ..
                }
            )
        });
        if written > 0 {
            return Err(self.lost("node 3 applied a client's write before it crashed"));
        }
        let mut again = after[crash..].iter().filter(|record| on_node_3(record));
        let restated = again.find_map(|record| match &record.event {
            TraceEvent::RangesRestated {
                ranges, departed, ..
            } => Some((ranges, departed)),
            _ => None,
        });
        let (ranges, departed) = restated.ok_or_else(|| self.lost("node 3 did not start again"))?;
        if !departed.contains(&(FIRST_RANGE, kept.excluded_at)) {
            return Err(self.lost(&format!(
                "node 3 left X at {} and its start says {departed:?}",
                kept.excluded_at
            )));
        }
        Ok(Window {
            waited: removal.at.duration_since(self.free),
            lived,
            syncs: in_it(|event| matches!(event, TraceEvent::WalSynced { .. })),
            refused: refused.count(),
            back: ranges.contains(&FIRST_RANGE),
        })
    }

    /// That the trace says the replica is gone from the instant at which it is: node 3's record
    /// before the removal is the switch of the manifest that its deletion planned, of the same
    /// instant, and that deletion took out X's Raft state and X's span and nothing else.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn removed_at_its_switch(&self) -> Result<(), String> {
        let mut before = self.records[..self.removal]
            .iter()
            .rev()
            .filter(|record| on_node_3(record));
        let Some(TraceRecord {
            at,
            event: TraceEvent::CurrentSwitched { manifest },
            ..
        }) = before.next()
        else {
            return Err(self.lost("node 3's removal of X does not follow a switch"));
        };
        if *at != self.records[self.removal].at {
            return Err(self.lost("node 3's removal of X is later than the switch before it"));
        }
        let deleted = before.find_map(|record| match &record.event {
            TraceEvent::SpanInstalled {
                manifest: planned,
                spans,
                added,
                repair: None,
                ..
            } if planned == manifest && added.is_empty() => Some(spans.clone()),
            _ => None,
        });
        let (.., span) = self.stated()?;
        let raft = KeyPrefix::group(FIRST_RANGE).span();
        let mut replica = vec![(raft.start, raft.end), span];
        replica.sort();
        if deleted.as_ref() != Some(&replica) {
            return Err(self.lost(&format!(
                "node 3 switched manifest {manifest}, which deleted {deleted:?}, and its replica \
                 of X was {replica:?}"
            )));
        }
        Ok(())
    }

    /// X as node 3 stated it last before it removed it.
    fn stated(&self) -> Result<Stated, String> {
        let before = self.records[..self.removal].iter().rev();
        before
            .filter(|record| on_node_3(record))
            .find_map(|record| match &record.event {
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE,
                    generation,
                    voters,
                    start,
                    end,
                    ..
                }
                | TraceEvent::RangeDescriptor {
                    range: FIRST_RANGE,
                    generation,
                    voters,
                    start,
                    end,
                    ..
                } => Some((*generation, voters.clone(), (start.clone(), end.clone()))),
                _ => None,
            })
            .ok_or_else(|| self.lost("node 3 stated no X"))
    }

    fn lost(&self, what: &str) -> String {
        format!("seed {}: {what}", self.seed)
    }
}

fn on_node_3(record: &TraceRecord) -> bool {
    record.node.map(id) == Some(OUTGOING)
}

/// Runs `cluster` for `step` at a time until a record from `seen` on is `wanted`: its place.
/// What was looked through is behind `seen` afterwards.
///
/// # Panics
///
/// No such record came in `budget`. The message is `what`, with the seed.
pub(crate) fn run_until(
    cluster: &mut Cluster,
    (step, budget): (Duration, Duration),
    seen: &mut usize,
    what: &str,
    wanted: impl Fn(&TraceRecord) -> bool,
) -> usize {
    let give_up = cluster.sim.now() + budget;
    loop {
        let fresh = cluster.sim.trace_from(*seen);
        if let Some(at) = fresh.iter().position(&wanted) {
            return *seen + at;
        }
        *seen += fresh.len();
        let seed = cluster.sim.seed();
        assert!(cluster.sim.now() < give_up, "seed {seed}: {what}");
        cluster.sim.run_for(step);
    }
}

/// Puts to X's leader, one every [`BUSY_EVERY`], while `busy` says so. Nobody reads the answers.
async fn keep_x_busy<E: Environment>(
    env: E,
    leader: u64,
    busy: Arc<Mutex<bool>>,
) -> io::Result<()> {
    let socket = env.net().bind(admin_addr(BUSY_CLIENT)).await?;
    let mut seq = 0;
    while *busy.lock().unwrap() {
        seq += 1;
        let put = RangedRequest {
            range: RangeId(FIRST_RANGE),
            generation: FIRST_GENERATION,
            request: Request {
                client: BUSY_CLIENT,
                seq,
                command: Command::Put {
                    key: Bytes::from_static(b"k0"),
                    value: Bytes::from(seq.to_string()),
                },
            },
        };
        socket.send(server_addr(leader), put.encode()).await?;
        env.clock().sleep(BUSY_EVERY).await;
    }
    Ok(())
}

/// Keeps X's `leader` busy from the joint entry on, until node 3 has applied the change that
/// drops it. The leader sends node 3 nothing of its own accord once it has appended the entry
/// without it. Each answer of node 3's to what was on its way by then still brings it what
/// follows, while anything does, and so the entry and its commit.
fn feed_past_the_change(cluster: &mut Cluster, leader: u64, seen: &mut usize) {
    let pace = (LOOK, STEP);
    let what = "X's leader did not append the joint entry";
    run_until(cluster, pace, seen, what, |record| {
        matches!(record.event, TraceEvent::RaftConfig {
            server, range: FIRST_RANGE, joint: true, ..
        } if server == leader)
    });
    let seed = cluster.sim.seed();
    let client = cluster.sim.add_node_with_clock(0, 0);
    let env = cluster.sim.env(client);
    let busy = Arc::new(Mutex::new(true));
    env.clone().spawn("busy client", {
        let busy = busy.clone();
        async move {
            keep_x_busy(env, leader, busy)
                .await
                .unwrap_or_else(|why| panic!("seed {seed}: the busy client: {why}"));
        }
    });
    let what = "node 3 did not apply the change that drops it";
    run_until(cluster, pace, seen, what, |record| {
        on_node_3(record)
            && matches!(&record.event, TraceEvent::RangeDescriptor {
                range: FIRST_RANGE, voters, ..
            } if !voters.contains(&OUTGOING))
    });
    *busy.lock().unwrap() = false;
}

/// Shape (c) on one seed: the move of X from node 3 to node 4, node 3 crashed at the collection
/// of its replica and started again.
///
/// # Panics
///
/// A step of the shape did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn crash_collecting(seed: u64, leaves: Leaves, variants: RangeVariants) -> CollectionCrash {
    let Fault::CrashCollecting { every } = Fault::drawn(seed);
    let mut cluster = ready_cluster(seed, variants);
    let initial = compact_first_range(&mut cluster);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    let (victim, config) = cluster.node(OUTGOING);
    if leaves == Leaves::CutOff {
        cluster.isolate(victim);
    }
    let mut seen = cluster.sim.trace_len();
    let attempt = start_move(&mut cluster, initial, OUTGOING, INCOMING);
    if leaves == Leaves::Connected {
        feed_past_the_change(&mut cluster, leader, &mut seen);
    }
    let give_up = cluster.sim.now() + STEP;
    while attempt.lock().unwrap().is_none() && cluster.sim.now() < give_up {
        cluster.sim.run_for(LOOK);
    }
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end"
    );
    if leaves == Leaves::CutOff {
        cluster.sim.heal();
    }
    let free = cluster.sim.now();

    let what = "node 3 did not collect X";
    let removal = run_until(&mut cluster, (every, WATCH), &mut seen, what, |record| {
        on_node_3(record)
            && matches!(
                record.event,
                TraceEvent::RangeRemoved {
                    range: FIRST_RANGE,
                    ..
                }
            )
    });
    cluster.sim.crash(victim);
    cluster.sim.restart(victim);
    start(&cluster.sim, victim, config);
    cluster.sim.run_for(AFTER);
    CollectionCrash {
        seed,
        leaves,
        free,
        removal,
        records: cluster.sim.trace(),
    }
}

#[cfg(test)]
mod tests {
    //! What a run of shape (c) must not lose: either half of [`CollectionCrash::check`], and
    //! each thing that [`CollectionCrash::window`] and
    //! [`CollectionCrash::removed_at_its_switch`] read off the trace.

    use super::*;
    use crate::raft::run_end::{STILL_WAITS, left_waiting};

    /// The place of node 3's last record before its removal of X, or its first from the crash
    /// on, whose event `is`.
    fn of_node_3(run: &CollectionCrash, after: bool, is: fn(&TraceEvent) -> bool) -> usize {
        let found = |at: &usize| on_node_3(&run.records[*at]) && is(&run.records[*at].event);
        let place = if after {
            (run.removal + 1..run.records.len()).find(found)
        } else {
            (0..run.removal).rev().find(found)
        };
        place.expect("the run has one")
    }

    fn is_crash(event: &TraceEvent) -> bool {
        matches!(event, TraceEvent::NodeCrashed { .. })
    }

    fn is_switch(event: &TraceEvent) -> bool {
        matches!(event, TraceEvent::CurrentSwitched { .. })
    }

    fn is_start(event: &TraceEvent) -> bool {
        matches!(event, TraceEvent::RangesRestated { .. })
    }

    /// Seed 0's correct run passes by either way. It fails with one more thing wrong in its
    /// records, which only its part sees: a descriptor that still waits at the run's end, and a
    /// second leader of a term.
    #[test]
    fn a_crash_at_a_collection_asks_both_layers_to_the_runs_end() {
        for leaves in Leaves::ALL {
            let mut run = crash_collecting(0, leaves, RangeVariants::correct());
            assert_eq!(run.check(), Ok(()));
            assert!(run.window().is_ok_and(|window| !window.back));
            assert_eq!(run.removed_at_its_switch(), Ok(()));

            let records = run.records.clone();
            run.records = left_waiting(&records);
            let why = run.check().expect_err("a descriptor still waits");
            assert!(why.contains(STILL_WAITS), "{why}");

            let led = records.iter().rev().find_map(|record| match record.event {
                TraceEvent::RaftLeader {
                    server,
                    range: FIRST_RANGE,
                    ..
                } => Some((record.clone(), server)),
                _ => None,
            });
            let (mut second, first) = led.expect("X has a leader");
            let TraceEvent::RaftLeader { server, .. } = &mut second.event else {
                unreachable!("found by its event");
            };
            *server = first % 4 + 1;
            run.records = records;
            run.records.push(second);
            let why = run.check().expect_err("one term has two leaders");
            assert!(why.starts_with("seed 0: election safety: "), "{why}");
        }
    }

    /// Each thing that a run states of its window is read off the trace, and the run says which
    /// one its records lack.
    #[test]
    fn a_window_that_lacks_a_part_says_which() {
        type Doctor = fn(&mut CollectionCrash);
        let lacks: [(Doctor, &str); 6] = [
            (
                |run| run.leaves = Leaves::CutOff,
                "CutOff: node 3 stated X last at generation 2",
            ),
            (
                |run| {
                    for record in &mut run.records {
                        if let TraceEvent::RangeCollectionAnswered { seq, .. } = &mut record.event {
                            *seq += 1;
                        }
                    }
                },
                "no leader gave the answer that the removal names",
            ),
            (
                |run| {
                    let removed = run.records[run.removal].at;
                    let crash = of_node_3(run, true, is_crash);
                    run.records[crash].at = removed + WINDOW + Duration::from_nanos(1);
                },
                "node 3 crashed 5.000001ms after its removal",
            ),
            (
                |run| {
                    let written = run.records.iter().rev().find(|record| {
                        matches!(
                            record.event,
                            TraceEvent::RaftApply {
                                key: Some(_),
                                effect: ApplyEffect::Applied,
                                ..
                            }
                        )
                    });
                    let mut written = written.expect("a client wrote").clone();
                    written.node = run.records[run.removal].node;
                    run.records.insert(run.removal + 1, written);
                },
                "node 3 applied a client's write before it crashed",
            ),
            (
                |run| {
                    let crash = of_node_3(run, true, is_crash);
                    run.records.truncate(crash + 1);
                },
                "node 3 did not start again",
            ),
            (
                |run| {
                    let start = of_node_3(run, true, is_start);
                    if let TraceEvent::RangesRestated { departed, .. } =
                        &mut run.records[start].event
                    {
                        departed.clear();
                    }
                },
                "node 3 left X at 2 and its start says []",
            ),
        ];
        for (doctor, what) in lacks {
            let mut run = crash_collecting(0, Leaves::Connected, RangeVariants::correct());
            doctor(&mut run);
            let why = run.window().map(|_| ()).expect_err(what);
            assert!(why.starts_with(&format!("seed 0: {what}")), "{why}");
        }
    }

    /// A removal is at its switch only where the record before it is that switch, of the same
    /// instant, and the switch is of the deletion of X's replica.
    #[test]
    fn a_removal_beside_its_switch_is_not_at_it() {
        type Doctor = fn(&mut CollectionCrash);
        let beside: [(Doctor, &str); 3] = [
            (
                |run| {
                    let switch = of_node_3(run, false, is_switch);
                    run.records[switch] = run.records[run.removal].clone();
                },
                "node 3's removal of X does not follow a switch",
            ),
            (
                |run| {
                    run.records[run.removal].at += Duration::from_nanos(1);
                },
                "node 3's removal of X is later than the switch before it",
            ),
            (
                |run| {
                    for record in &mut run.records {
                        if let TraceEvent::SpanInstalled { spans, .. } = &mut record.event {
                            spans.pop();
                        }
                    }
                },
                "node 3 switched manifest",
            ),
        ];
        for (doctor, what) in beside {
            let mut run = crash_collecting(0, Leaves::Connected, RangeVariants::correct());
            doctor(&mut run);
            let why = run.removed_at_its_switch().expect_err(what);
            assert!(why.starts_with(&format!("seed 0: {what}")), "{why}");
        }
    }
}
