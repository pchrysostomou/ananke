//! **A move that comes to nothing** (SHARD.md §7, step 6; D-032). X moves from node 3 to node 4.
//! Its leader takes the change and feeds node 4, and crashes before the joint entry is in its log.
//! The change was in that leader's memory alone, so it is gone, and nobody tells the operator.
//!
//! The operator looks, as it did all along. Once its patience is over and X's leader still names
//! the old voters, it traces the move `abandoned` and begins it again as soon as it may. Node 4 can
//! have a replica of X by then. The move is refused as long as it has
//! ([`MoveStart::Occupied`]). The node deletes it by itself, since no leader of X speaks to it
//! any more and the one that it asks leaves it out (D-166). `MoveNeverRetried` waits on, and says
//! nothing.
//!
//! **The instant of the crash** is drawn over the whole feeding. A run of the same seed goes first,
//! without a crash, to learn when each stage of it begins and ends ([`Stage`]). The seed's rest by
//! three is the stage, and stream `move-retried` draws the instant in it. X's snapshot goes in
//! chunks of [`CHUNK`] bytes, so that there is a middle.
//!
//! **What is read off the trace per seed** ([`Retried::built`]): the change that X's leader had
//! accepted as it crashed, that nobody had a joint entry of X, and how far node 4 had come.
//! [`Retried::phases`] are the operator's words. [`Retried::check`] is the verdict, every check of
//! the whole run as for shape (a), the bound on a move among them.
// D-NNN

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Clock, Environment, Instant, RebalancePhase, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::invariants::{Checker, IncomingJudged};
use ananke_raft::message::Message;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::movement::{MoveDriver, MoveStart, PATIENCE};
use ananke_shard::range_variant::RangeVariants;

use super::{
    INCOMING, LOOK, OUTGOING, checked, compact_first_range, id, raft_checks,
    ready_cluster_in_chunks,
};
use crate::raft::{admin_addr, leader_of_range, messages_of, server_addr};
use crate::ranges::fixture::{Cluster, start};
use crate::ranges::{FIRST_RANGE, NODES};

/// The most bytes in one chunk of a snapshot here. X's state is over four times that.
pub const CHUNK: usize = 2 * 1024;
/// How long X's crashed leader stays down.
const DOWN: Duration = Duration::from_millis(500);
/// How long the operator waits between two looks, and before it asks again.
const LOOKS: Duration = Duration::from_millis(40);
/// How long it waits for one answer.
const ANSWER: Duration = Duration::from_millis(100);
/// How long the driver waits for the joint entry in the run that goes first.
const STEP: Duration = Duration::from_secs(3);
/// How long a run lasts from the crash on if the operator says no end.
const LIMIT: Duration = Duration::from_secs(10);
/// How long it goes on once a move is done, longer than node 3 waits to ask whether it is out.
const AFTER: Duration = Duration::from_secs(3);
/// The operator's number, for its address and its client id.
const OPERATOR: u64 = 77;

/// How far node 4 had come when X's leader crashed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    /// It had no chunk of X's snapshot.
    BeforeTheFirstChunk,
    /// It had a chunk, and no replica of X yet. It can make one still, if it has them all.
    InTheMiddle,
    /// It had made its replica of X from the snapshot.
    Installed,
}

/// What the operator heard or said, beside what it traces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Said {
    /// It began a move.
    Began,
    /// Node 4 still held a replica of X.
    Occupied,
    /// It reached no leader of X, or not node 4 or range 0.
    Unavailable,
    /// How a move ended.
    Ended(RebalancePhase),
}

/// One run.
pub struct Retried {
    /// The seed.
    pub seed: u64,
    /// The stage that the seed drew.
    pub stage: Stage,
    /// X's leader, which crashed.
    pub leader: u64,
    /// What the operator heard and said, in order.
    pub said: Vec<(Instant, Said)>,
    /// The place among the records at which the operator started.
    asked: usize,
    /// The records, from the first start to a while after the end.
    pub records: Vec<TraceRecord>,
}

/// What a run was built to be, read off its records.
#[derive(Clone, Copy, Debug)]
pub struct Built {
    /// How long after X's leader had accepted the change it crashed.
    pub after: Duration,
    /// How many chunks of X's snapshot had reached node 4 by then.
    pub chunks: usize,
}

impl Retried {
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

    /// The Raft checks, folded over the whole run.
    #[must_use]
    pub fn raft_checks(&self) -> Checker {
        raft_checks(&self.records)
    }

    /// The operator's words, as it traced them.
    #[must_use]
    pub fn phases(&self) -> Vec<RebalancePhase> {
        let phase = |record: &TraceRecord| match record.event {
            TraceEvent::RebalanceMove { phase, .. } => Some(phase),
            _ => None,
        };
        self.records.iter().filter_map(phase).collect()
    }

    /// How often the operator was told that node 4 is occupied, and for how long from the word
    /// `abandoned` until it could begin again. `None` if it was never told so.
    #[must_use]
    pub fn occupied(&self) -> Option<(usize, Duration)> {
        let times = |said| self.said.iter().filter(move |(_, what)| *what == said);
        let told = times(Said::Occupied).count();
        let gave_up = times(Said::Ended(RebalancePhase::Abandoned)).next()?.0;
        let again = times(Said::Began).nth(1)?.0;
        (told > 0).then(|| (told, again.duration_since(gave_up)))
    }

    /// Whether node 4 had made a replica of X before the operator began again. It does so once
    /// it has every chunk, even if the leader that sent them has crashed by then.
    #[must_use]
    pub fn made_by_the_first(&self) -> bool {
        let begun = |record: &&TraceRecord| {
            matches!(
                record.event,
                TraceEvent::RebalanceMove {
                    phase: RebalancePhase::Began,
                    ..
                }
            )
        };
        let again = self.records.iter().filter(begun).nth(1);
        let before = |record: &&TraceRecord| again.is_none_or(|again| record.at < again.at);
        let first: Vec<TraceRecord> = (self.records[self.asked..].iter())
            .take_while(before)
            .cloned()
            .collect();
        fed(&first).installed.is_some()
    }

    /// That the run is of the shape it was built for: X's leader crashed after it had accepted the
    /// change and before anybody had a joint entry of X, with node 4 in the stage drawn.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn built(&self) -> Result<Built, String> {
        let lost = |what: String| Err(format!("seed {}: {what}", self.seed));
        let run = &self.records[self.asked..];
        let crash = run.iter().position(|record| {
            matches!(record.event, TraceEvent::NodeCrashed { node } if id(node) == self.leader)
        });
        let Some(crash) = crash else {
            return lost(format!("X's leader {} did not crash", self.leader));
        };
        let fed = fed(&run[..crash]);
        let Some(accepted) = fed.accepted.filter(|(_, by)| *by == self.leader) else {
            return lost(format!("X's leader {} had accepted no change", self.leader));
        };
        if fed.joint.is_some() {
            return lost("a joint entry of X was in a log at the crash".to_owned());
        }
        let stage = match (fed.chunks.len(), fed.installed) {
            (0, None) => Stage::BeforeTheFirstChunk,
            (_, None) => Stage::InTheMiddle,
            (_, Some(_)) => Stage::Installed,
        };
        if stage != self.stage {
            return lost(format!(
                "node 4 was {stage:?} at the crash, not {:?}",
                self.stage
            ));
        }
        Ok(Built {
            after: run[crash].at.duration_since(accepted.0),
            chunks: fed.chunks.len(),
        })
    }
}

/// What the records say of how X's leader fed node 4.
#[derive(Default)]
struct Fed {
    /// When a leader accepted a change that names node 4, and which one.
    accepted: Option<(Instant, u64)>,
    /// When each chunk of X's snapshot reached node 4.
    chunks: Vec<Instant>,
    /// How many of them go on with a file that an earlier one began.
    within: usize,
    /// When node 4 had made its replica of X.
    installed: Option<Instant>,
    /// When the first joint entry of X was in a log.
    joint: Option<Instant>,
}

/// Reads [`Fed`] off `records`, which begin before the move.
fn fed(records: &[TraceRecord]) -> Fed {
    let (mut fed, mut under_way) = (Fed::default(), BTreeMap::new());
    for record in records {
        match &record.event {
            TraceEvent::RaftChangeAccepted {
                range: FIRST_RANGE,
                voters,
                ..
            } if voters.contains(&INCOMING) && fed.accepted.is_none() => {
                fed.accepted = record.node.map(|node| (record.at, id(node)));
            }
            TraceEvent::MessageSent {
                id, to, payload, ..
            } if *to == server_addr(INCOMING) => {
                let chunk = |(range, message): (u64, Message)| match message {
                    Message::InstallSnapshot { offset, .. } if range == FIRST_RANGE => Some(offset),
                    _ => None,
                };
                if let Some(offset) = messages_of(payload).into_iter().find_map(chunk) {
                    under_way.insert(*id, offset);
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(offset) = under_way.remove(id) {
                    fed.chunks.push(record.at);
                    fed.within += usize::from(offset > 0);
                }
            }
            TraceEvent::RangeCreated {
                range: FIRST_RANGE, ..
            } if record.node.map(id) == Some(INCOMING) => {
                fed.installed = fed.installed.or(Some(record.at));
            }
            TraceEvent::RaftConfig {
                range: FIRST_RANGE,
                joint: true,
                ..
            } => fed.joint = fed.joint.or(Some(record.at)),
            _ => {}
        }
    }
    fed
}

/// A cluster whose operator has just started, and where its words will be.
struct Asked {
    cluster: Cluster,
    leader: u64,
    /// The place among the records at which the operator started.
    from: usize,
    said: Arc<Mutex<Vec<(Instant, Said)>>>,
}

/// The four nodes of the other shapes, and an operator that begins to move X. Two calls with one
/// seed run alike.
fn ask(seed: u64, variants: RangeVariants) -> Asked {
    let mut cluster = ready_cluster_in_chunks(seed, variants, CHUNK);
    let initial = compact_first_range(&mut cluster);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    let from = cluster.sim.trace_len();
    let said = Arc::new(Mutex::new(Vec::new()));
    let (env, words) = (cluster.sim.env(cluster.operator), said.clone());
    env.clone().spawn("retrying operator", async move {
        operate(env, variants, &initial, &words)
            .await
            .unwrap_or_else(|why| panic!("seed {seed}: the operator: {why}"));
    });
    Asked {
        cluster,
        leader,
        from,
        said,
    }
}

/// Moves X from node 3 to node 4, and begins again after each move that came to nothing, as soon
/// as it may, until one is done.
async fn operate<E: Environment>(
    env: E,
    variants: RangeVariants,
    initial: &RangeDescriptor,
    said: &Mutex<Vec<(Instant, Said)>>,
) -> io::Result<()> {
    let say = |what| said.lock().unwrap().push((env.clock().now(), what));
    let roots = (1..=NODES)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let mut driver = MoveDriver::bind(
        env.clone(),
        admin_addr(OPERATOR),
        800 + OPERATOR,
        roots,
        ANSWER,
    )
    .await?
    .with_variants(variants);
    loop {
        let (from, to) = (ServerId(OUTGOING), ServerId(INCOMING));
        let mut attempt = match driver.begin(initial, from, to, PATIENCE).await? {
            MoveStart::Started(attempt) => attempt,
            wait @ (MoveStart::Occupied | MoveStart::Unavailable) => {
                say(match wait {
                    MoveStart::Occupied => Said::Occupied,
                    _ => Said::Unavailable,
                });
                env.clock().sleep(LOOKS).await;
                continue;
            }
            refused => return Err(io::Error::other(format!("refused: {refused:?}"))),
        };
        say(Said::Began);
        let phase = loop {
            match driver.poll(&mut attempt).await? {
                RebalancePhase::Began => env.clock().sleep(LOOKS).await,
                phase => break phase,
            }
        };
        say(Said::Ended(phase));
        if phase == RebalancePhase::Done {
            return Ok(());
        }
    }
}

/// When X's leader crashes on `seed`: an instant of the stage drawn, from its beginning on and
/// before its end, as they lie in a run without a crash.
fn drawn(seed: u64, variants: RangeVariants) -> (Stage, Instant) {
    let mut first = ask(seed, variants);
    let give_up = first.cluster.sim.now() + STEP;
    let fed = loop {
        assert!(
            first.cluster.sim.now() < give_up,
            "seed {seed}: no joint entry of X without a crash"
        );
        first.cluster.sim.run_for(LOOK);
        let fed = fed(&first.cluster.sim.trace_from(first.from));
        if fed.joint.is_some() {
            break fed;
        }
    };
    assert!(
        fed.within > 0,
        "seed {seed}: each file of X's snapshot came in one chunk, and there is no middle"
    );
    let at = |what: Option<Instant>| {
        what.expect("node 4 was fed before the joint entry")
            .as_nanos()
    };
    let (accepted, chunk) = (
        at(fed.accepted.map(|(at, _)| at)),
        at(fed.chunks.first().copied()),
    );
    let (installed, joint) = (at(fed.installed), at(fed.joint));
    let (stage, from, until) = match seed % 3 {
        0 => (Stage::BeforeTheFirstChunk, accepted, chunk),
        1 => (Stage::InTheMiddle, chunk, installed),
        _ => (Stage::Installed, installed, joint),
    };
    let mut draw = moirae_sched::stream(seed, "move-retried");
    (stage, Instant::from_nanos(from + draw.below(until - from)))
}

/// One seed: the move, the crash of X's leader while it feeds node 4, and what the operator makes
/// of it. Under a variant whose operator never says an end the run stops `LIMIT` after the crash.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn crash_feeding(seed: u64, variants: RangeVariants) -> Retried {
    let (stage, at) = drawn(seed, variants);
    let mut run = ask(seed, variants);
    let sim = &mut run.cluster.sim;
    sim.run_for(at.duration_since(sim.now()));
    let (victim, config) = run.cluster.node(run.leader);
    let sim = &mut run.cluster.sim;
    sim.crash(victim);
    let give_up = sim.now() + LIMIT;
    sim.run_for(DOWN);
    sim.restart(victim);
    start(sim, victim, config);
    let done = (Said::Ended(RebalancePhase::Done), &run.said);
    while sim.now() < give_up
        && done
            .1
            .lock()
            .unwrap()
            .last()
            .is_none_or(|last| last.1 != done.0)
    {
        sim.run_for(LOOKS);
    }
    if sim.now() < give_up {
        sim.run_for(AFTER);
    }
    let said = run.said.lock().unwrap().clone();
    Retried {
        seed,
        stage,
        leader: run.leader,
        said,
        asked: run.from,
        records: run.cluster.sim.trace(),
    }
}

#[cfg(test)]
mod tests {
    //! What a run must not lose: either half of [`Retried::check`], and each thing that
    //! [`Retried::built`] reads off the trace.

    use super::*;
    use crate::raft::run_end::{STILL_WAITS, left_waiting};

    /// Seed 2's correct run passes, and fails with one more thing wrong in its records that only one
    /// part of the verdict sees: a descriptor that still waits at the run's end, a second leader of
    /// a term, and a word `abandoned` that is not there.
    #[test]
    fn a_retried_moves_check_asks_both_layers_and_the_bound() {
        let mut run = crash_feeding(2, RangeVariants::correct());
        assert_eq!(run.check(), Ok(()));
        let records = run.records.clone();
        run.records = left_waiting(&records);
        let why = run.check().expect_err("a descriptor still waits");
        assert!(why.contains(STILL_WAITS), "{why}");

        run.records.clone_from(&records);
        let led = records.iter().rev().find(|record| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    range: FIRST_RANGE,
                    ..
                }
            )
        });
        let mut second = led.expect("X has a leader").clone();
        if let TraceEvent::RaftLeader { server, .. } = &mut second.event {
            *server = if *server == 1 { 2 } else { 1 };
        }
        run.records.push(second);
        let why = run.check().expect_err("one term has two leaders");
        assert!(why.starts_with("seed 2: election safety: "), "{why}");

        run.records = records;
        run.records.retain(|record| {
            !matches!(record.event, TraceEvent::RebalanceMove { phase, .. }
                if phase == RebalancePhase::Abandoned)
        });
        let why = run
            .check()
            .expect_err("nobody said that the first move was over");
        assert!(why.starts_with("seed 2: move bound: "), "{why}");
    }

    /// Each stage is one that the records have to show, and the run says which thing they lack.
    #[test]
    fn a_run_that_lacks_a_part_says_which() {
        for (seed, stage) in [
            (0, Stage::BeforeTheFirstChunk),
            (1, Stage::InTheMiddle),
            (2, Stage::Installed),
        ] {
            let mut run = crash_feeding(seed, RangeVariants::correct());
            assert_eq!(run.stage, stage);
            assert!(run.built().is_ok(), "{:?}", run.built());
            for other in [
                Stage::BeforeTheFirstChunk,
                Stage::InTheMiddle,
                Stage::Installed,
            ] {
                run.stage = other;
                assert_eq!(
                    run.built().is_ok(),
                    other == stage,
                    "{stage:?} and {other:?}"
                );
            }
        }
        let run = || crash_feeding(1, RangeVariants::correct());
        let mut other = run();
        other.leader = OUTGOING;
        let why = other.built().expect_err("node 3 did not crash");
        assert!(why.ends_with("X's leader 3 did not crash"), "{why}");
        let mut unasked = run();
        unasked
            .records
            .retain(|record| !matches!(record.event, TraceEvent::RaftChangeAccepted { .. }));
        let why = unasked.built().expect_err("no change");
        assert!(why.ends_with("had accepted no change"), "{why}");
        let mut late = run();
        let joint = late.records.iter().find(|record| {
            matches!(
                record.event,
                TraceEvent::RaftConfig {
                    range: FIRST_RANGE,
                    joint: true,
                    ..
                }
            )
        });
        let joint = joint.expect("the second move's").clone();
        late.records.insert(late.asked, joint);
        let why = late.built().expect_err("a joint entry before the crash");
        assert!(why.ends_with("was in a log at the crash"), "{why}");
    }
}
