//! **A move whose new server falls silent** (RAFT.md §1; SHARD.md §7, step 6). X moves from node 3
//! to node 4, and node 5 holds nothing either. X's leader takes the change and waits for node 4
//! before anything of it but a no-op is in the log. While it waits it takes no other change of X's
//! voters and no split of X. It stays in office in every run here.
//!
//! - [`crash_incoming`] (#317): node 4 crashes as the change is accepted, and stays down. The
//!   operator says that the move came to nothing. The leader gives the change up, and then X moves
//!   to node 5 and splits. On the core that never gives a change up neither happens.
//! - [`complete_late`] (#399): node 4 is cut off for a while. The operator gives the move up before
//!   the leader does and asks for another, to node 5, which the leader refuses. Then node 4 is
//!   back, the first change completes, and node 4 leads X. The operator hears no leader at any
//!   address that it has, and learns from meta who has X now. It may be cut off from node 4 too,
//!   and then meta's word has to do.
//! - [`feed_slowly`]: node 4 takes X's snapshot in chunks of [`SLOW_CHUNK`] bytes. That lasts longer
//!   than the leader waits for a server that is silent, and node 4 is admitted all the same. While
//!   the snapshot's table goes over, only node 4's answers to the chunks reach the leader.
//! - [`leave_only_meta`]: X is on nodes 1, 2 and 4 by now, node 3 leads meta, and X is to move from
//!   node 4 to node 5. Once the leader has taken the change the operator reaches node 3 alone, so
//!   meta and no voter of X. The move completes meanwhile. Or node 5 is cut off too, and X's
//!   descriptor stays as it was until node 5 is back. Neither says that the move came to nothing.
//!
//! [`Silent::check`] is every check of the whole run, as for shape (a), the bound on a move among
//! them.
// D-245

use std::collections::BTreeMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Clock, Environment, RebalancePhase, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_raft::core::{RaftConfig, Variants};
use ananke_raft::invariants::IncomingJudged;
use ananke_raft::message::Message;
use ananke_shard::client::RangedResponse;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::movement::{MoveDriver, MoveStart, PATIENCE};
use ananke_shard::range_variant::RangeVariants;
use bytes::Bytes;

use super::{
    INCOMING, LOOK, OUTGOING, checked, compact_first_range, described, id, ready_cluster_to,
};
use crate::collection::{least_silence, silence};
use crate::raft::{admin_addr, leader_of_range, messages_of, server_addr};
use crate::ranges::fixture::{Cluster, start};
use crate::ranges::{FIRST_RANGE, META_RANGE, NODES, ROOT_RANGE};

/// The other node that holds nothing.
pub const OTHER: u64 = 5;
/// The most bytes in one chunk of a snapshot in [`feed_slowly`]. X's state is over 8 KiB, and
/// each chunk waits for the answer to the one before it.
pub const SLOW_CHUNK: usize = 8;
/// How long the operator waits between two looks, and before it asks again.
const LOOKS: Duration = Duration::from_millis(40);
/// How long it waits for one answer.
const ANSWER: Duration = Duration::from_millis(100);
/// How long a run waits for one step on a live cluster.
const STEP: Duration = Duration::from_secs(8);
/// How long a run goes on after its last step, longer than node 3 waits to ask whether it is out.
const AFTER: Duration = Duration::from_secs(3);
/// The operator's number for its first move, for its address and its client id. The second move
/// has the next one.
const OPERATOR: u64 = 75;

/// One run.
pub struct Silent {
    /// The seed.
    pub seed: u64,
    /// X's leader when the operator began.
    pub leader: u64,
    /// How the operator said that each of its moves ended, in order. `None` where it said no end.
    pub moves: Vec<Option<RebalancePhase>>,
    /// X's descriptor from which the operator began its last move.
    pub initial: RangeDescriptor,
    /// What X's leader answered to the split, where the run asks for one.
    pub split: Option<Reply>,
    /// The place among the records at which the operator started.
    asked: usize,
    /// The records, from the first start to a while after the end.
    pub records: Vec<TraceRecord>,
}

/// How X's leader fed node 4 in [`feed_slowly`].
#[derive(Clone, Copy, Debug)]
pub struct Fed {
    /// From the acceptance to node 4's replica of X.
    pub lasted: Duration,
    /// The chunks of X's snapshot that reached node 4 in it.
    pub chunks: usize,
    /// The answers to appends of X that the leader had of node 4 in it.
    pub answers: usize,
    /// The longest that the leader had neither of those nor an answer to a chunk.
    pub silent: Duration,
    /// The longest that the leader had no answer to an append, and so only the answers to the
    /// chunks.
    pub on_chunks: Duration,
}

impl Silent {
    /// Every check of the run, as [`HeldMove::check`](super::HeldMove::check) asks them, and how
    /// often check 13 had an incoming voter to judge.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<IncomingJudged, String> {
        checked(self.seed, &self.records)
    }

    /// The records from the operator's start on that `read` makes something of.
    pub fn since_asked<'a, T: 'a>(
        &'a self,
        read: impl Fn(&'a TraceRecord) -> Option<T> + 'a,
    ) -> impl Iterator<Item = T> + 'a {
        self.records[self.asked..].iter().filter_map(read)
    }

    /// The changes of X that a leader gave up: which node, and the server that was silent.
    #[must_use]
    pub fn given_up(&self) -> Vec<(u64, u64)> {
        self.since_asked(|record| match record.event {
            TraceEvent::RaftChangeGivenUp {
                range: FIRST_RANGE,
                silent,
                ..
            } => record.node.map(|node| (id(node), silent)),
            _ => None,
        })
        .collect()
    }

    /// How long after X's leader had accepted the first change it gave it up, from step to step,
    /// and the least that this may be ([`least_silence`]).
    #[must_use]
    pub fn waited(&self) -> Option<(Duration, Duration)> {
        let accepted = self.since_asked(|record| {
            matches!(
                record.event,
                TraceEvent::RaftChangeAccepted {
                    range: FIRST_RANGE,
                    ..
                }
            )
            .then_some((record.node, record.decided))
        });
        let given_up = self.since_asked(|record| gives_up(record).then_some(record.decided));
        let (leader, accepted) = accepted.take(1).last()?;
        let waited = given_up.take(1).last()?.duration_since(accepted);
        Some((waited, least_silence(&self.records, leader, accepted)))
    }

    /// How often X split.
    #[must_use]
    pub fn splits(&self) -> usize {
        let split = |record: &TraceRecord| {
            let of = matches!(
                record.event,
                TraceEvent::RangeSplit {
                    range: FIRST_RANGE,
                    ..
                }
            );
            of.then_some(())
        };
        self.since_asked(split).count()
    }

    /// The premise of [`complete_late`], and how long the operator took to say the second move's
    /// end. Node 4 has led X from before the operator's patience was over until that end, and
    /// nobody else has. So no node that the operator knew as it began could answer it, and it asked
    /// node 4 before it said anything.
    ///
    /// # Errors
    ///
    /// What was not so, with the seed.
    pub fn told_by_a_leader_that_it_did_not_know(&self) -> Result<Duration, String> {
        let lost = |what: String| Err(format!("seed {}: {what}", self.seed));
        let (mut began, mut ended, mut led, mut asked) = (None, None, None, 0_usize);
        let operator = admin_addr(OPERATOR + 1);
        for record in &self.records[self.asked..] {
            match &record.event {
                TraceEvent::RebalanceMove {
                    to: OTHER, phase, ..
                } => match phase {
                    RebalancePhase::Began => began = Some(record.at),
                    _ => {
                        ended = Some(record.at);
                        break;
                    }
                },
                TraceEvent::RaftLeader {
                    server,
                    range: FIRST_RANGE,
                    ..
                } => led = Some((*server, record.at)),
                TraceEvent::MessageSent { from, to, .. }
                    if *from == operator && *to == server_addr(INCOMING) =>
                {
                    asked += 1;
                }
                _ => {}
            }
        }
        let (Some(began), Some(ended)) = (began, ended) else {
            return lost(format!(
                "the second move began at {began:?} and its operator said an end at {ended:?}"
            ));
        };
        match led {
            Some((INCOMING, at)) if at < began + PATIENCE && asked > 0 => {
                Ok(ended.duration_since(began))
            }
            _ => lost(format!(
                "X's last leader was elected as {led:?}, the second move began at {began:?}, and \
                 its operator asked node 4 {asked} times"
            )),
        }
    }

    /// What meta told the operator of X in [`leave_only_meta`] once its patience was over: the
    /// descriptor in each answer, in order. The first word of any node but node 3 ends the list,
    /// and until then the operator has said no end of its move. It reads meta once in each look. So
    /// every look with an answer here, but for the last, left the move as it was.
    ///
    /// # Errors
    ///
    /// The operator said an end, and had heard nobody but node 3 since its patience was over. The
    /// message names the seed.
    pub fn told_by_meta_alone(&self) -> Result<Vec<RangeDescriptor>, String> {
        let operator = admin_addr(OPERATOR + 1);
        let (mut over, mut on_the_way, mut told) = (None, BTreeMap::new(), Vec::new());
        for record in &self.records[self.asked..] {
            match &record.event {
                TraceEvent::RebalanceMove {
                    to: OTHER, phase, ..
                } => match phase {
                    RebalancePhase::Began => over = Some(record.at + silence() / 2),
                    _ => break,
                },
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if *to == operator => {
                    on_the_way.insert(*id, payload);
                }
                TraceEvent::MessageDelivered { id, from, to, .. }
                    if *to == operator && over.is_some_and(|over| record.at >= over) =>
                {
                    if *from != server_addr(OUTGOING) {
                        return Ok(told);
                    }
                    let answer = RangedResponse::decode(on_the_way[id].bytes().clone());
                    if let Ok(answer) = answer
                        && answer.range.get() == META_RANGE
                        && let Reply::Outcome(Outcome::Value(Some(value))) = answer.response.reply
                        && let Ok(descriptor) = RangeDescriptor::decode(value)
                    {
                        told.push(descriptor);
                    }
                }
                _ => {}
            }
        }
        Err(format!(
            "seed {}: the operator ended its move and had heard nobody but node 3 since its \
             patience was over: meta told it {told:?}",
            self.seed
        ))
    }

    /// How X's leader fed node 4, from the acceptance to node 4's replica.
    ///
    /// # Errors
    ///
    /// What of it did not happen, with the seed.
    pub fn fed(&self) -> Result<Fed, String> {
        let (leader, incoming) = (server_addr(self.leader), server_addr(INCOMING));
        let mut under_way: BTreeMap<_, Vec<(u64, Message)>> = BTreeMap::new();
        let (mut accepted, mut heard, mut appended) = (None, None, None);
        let (mut chunks, mut answers) = (0, 0);
        let (mut silent, mut on_chunks) = (Duration::ZERO, Duration::ZERO);
        for record in &self.records[self.asked..] {
            match &record.event {
                TraceEvent::RaftChangeAccepted {
                    range: FIRST_RANGE, ..
                } if accepted.is_none() => {
                    (accepted, heard, appended) =
                        (Some(record.at), Some(record.at), Some(record.at));
                }
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } if [(leader, incoming), (incoming, leader)].contains(&(*from, *to)) => {
                    under_way.insert(*id, messages_of(payload));
                }
                TraceEvent::MessageDelivered { id, .. } => {
                    for (range, message) in under_way.remove(id).into_iter().flatten() {
                        let word = match message {
                            _ if range != FIRST_RANGE => false,
                            Message::InstallSnapshot { .. } => {
                                chunks += 1;
                                false
                            }
                            Message::AppendEntriesResponse { .. } => {
                                answers += 1;
                                if let Some(last) = appended.replace(record.at) {
                                    on_chunks = on_chunks.max(record.at.duration_since(last));
                                }
                                true
                            }
                            Message::InstallSnapshotResponse { .. } => true,
                            _ => false,
                        };
                        if word && let Some(last) = heard {
                            silent = silent.max(record.at.duration_since(last));
                            heard = Some(record.at);
                        }
                    }
                }
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE, ..
                } if record.node.map(id) == Some(INCOMING) => {
                    if let Some(accepted) = accepted {
                        return Ok(Fed {
                            lasted: record.at.duration_since(accepted),
                            chunks,
                            answers,
                            silent,
                            on_chunks,
                        });
                    }
                }
                _ => {}
            }
        }
        Err(format!(
            "seed {}: node 4 made no replica of X, after {chunks} chunks from the acceptance at \
             {accepted:?} on",
            self.seed
        ))
    }

    /// The voters of X that its first leader had in force at the end.
    #[must_use]
    pub fn voters(&self) -> Option<Vec<u64>> {
        self.since_asked(|record| match &record.event {
            TraceEvent::RaftConfig {
                server,
                range: FIRST_RANGE,
                joint: false,
                old,
                ..
            } if *server == self.leader => Some(old.clone()),
            _ => None,
        })
        .last()
    }
}

/// Whether a leader gives up a change of X in `record`.
fn gives_up(record: &TraceRecord) -> bool {
    matches!(
        record.event,
        TraceEvent::RaftChangeGivenUp {
            range: FIRST_RANGE,
            ..
        }
    )
}

/// Whether `file` of a snapshot is a table, which holds the keys.
fn table(file: &[u8]) -> bool {
    file.ends_with(b".sst")
}

/// The length of the frame that `record` sends from node 4 to X's leader, if an answer to a chunk
/// of the table in X's snapshot is all that is in it.
fn chunk_answered(record: &TraceRecord, leader: u64) -> Option<usize> {
    let TraceEvent::MessageSent {
        from, to, payload, ..
    } = &record.event
    else {
        return None;
    };
    ((*from, *to) == (server_addr(INCOMING), server_addr(leader))
        && matches!(
            messages_of(payload)[..],
            [(FIRST_RANGE, Message::InstallSnapshotResponse { ref file, .. })] if table(file)
        ))
    .then(|| payload.wire_len())
}

/// Whether X's leader sends node 4 the end of the table in X's snapshot in `record`.
fn table_sent(record: &TraceRecord, leader: u64) -> bool {
    let TraceEvent::MessageSent {
        from, to, payload, ..
    } = &record.event
    else {
        return false;
    };
    (*from, *to) == (server_addr(leader), server_addr(INCOMING))
        && messages_of(payload).iter().any(|(range, message)| {
            *range == FIRST_RANGE
                && matches!(message, Message::InstallSnapshot { file, offset, total, data, .. }
                    if table(file) && offset + data.len() as u64 == *total)
        })
}

/// Moves X from node `from` to node `to` and says how that ended. The operator gives the move up
/// after `patience`.
async fn operate<E: Environment>(
    env: E,
    number: u64,
    initial: &RangeDescriptor,
    (from, to): (u64, u64),
    patience: Duration,
    said: &Mutex<Option<RebalancePhase>>,
) -> io::Result<()> {
    let roots = (1..=NODES)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let address = admin_addr(number);
    let mut driver = MoveDriver::bind(env.clone(), address, 800 + number, roots, ANSWER).await?;
    let (from, to) = (ServerId(from), ServerId(to));
    let mut attempt = loop {
        match driver.begin(initial, from, to, patience).await? {
            MoveStart::Started(attempt) => break attempt,
            MoveStart::Unavailable => env.clock().sleep(LOOKS).await,
            refused => return Err(io::Error::other(format!("refused: {refused:?}"))),
        }
    };
    loop {
        match driver.poll(&mut attempt).await? {
            RebalancePhase::Began => env.clock().sleep(LOOKS).await,
            phase => {
                *said.lock().unwrap() = Some(phase);
                return Ok(());
            }
        }
    }
}

/// A cluster of five and its operator.
struct Run {
    cluster: Cluster,
    /// What meta said of X before the first move, or since.
    initial: RangeDescriptor,
    leader: u64,
    asked: usize,
    moves: Vec<Arc<Mutex<Option<RebalancePhase>>>>,
}

impl Run {
    fn new(seed: u64, core: Variants, chunk: usize) -> Self {
        let ranges = RangeVariants::correct();
        let mut cluster = ready_cluster_to(OTHER, seed, ranges, core, chunk);
        let initial = compact_first_range(&mut cluster);
        Self {
            leader: leader_of_range(&cluster.sim, FIRST_RANGE),
            asked: cluster.sim.trace_len(),
            cluster,
            initial,
            moves: Vec::new(),
        }
    }

    /// Has the operator move X from node 3 to node `to`, from what meta said at first. It gives
    /// the move up after `patience`.
    fn begin(&mut self, to: u64, patience: Duration) {
        self.begin_from(OUTGOING, to, patience);
    }

    /// The same from node `from`.
    fn begin_from(&mut self, from: u64, to: u64, patience: Duration) {
        let said = Arc::new(Mutex::new(None));
        let number = OPERATOR + u64::try_from(self.moves.len()).expect("small");
        let (env, seed) = (self.cluster.operator(), self.cluster.sim.seed());
        let (initial, word) = (self.initial.clone(), said.clone());
        env.clone().spawn("operator of a silent move", async move {
            operate(env, number, &initial, (from, to), patience, &word)
                .await
                .unwrap_or_else(|why| panic!("seed {seed}: the move of X to node {to}: {why}"));
        });
        self.moves.push(said);
    }

    /// Runs on until a record from `from` on is one that `seen` looks for, for `limit` at the
    /// most.
    fn until(
        &mut self,
        from: usize,
        limit: Duration,
        seen: impl Fn(&TraceRecord) -> bool,
    ) -> Option<usize> {
        let end = self.cluster.sim.now() + limit;
        let mut scanned = from;
        loop {
            let records = self.cluster.sim.trace_from(scanned);
            if let Some(at) = records.iter().position(&seen) {
                return Some(scanned + at);
            }
            scanned += records.len();
            if self.cluster.sim.now() >= end {
                return None;
            }
            self.cluster.sim.run_for(LOOK);
        }
    }

    /// [`until`](Self::until) for a step that a live cluster takes.
    fn step(&mut self, from: usize, what: &str, seen: impl Fn(&TraceRecord) -> bool) -> usize {
        let seed = self.cluster.sim.seed();
        self.until(from, STEP, seen)
            .unwrap_or_else(|| panic!("seed {seed}: {what}, in {STEP:?}"))
    }

    /// Runs on until X's leader has accepted the change of the move to node `to`.
    fn accepted(&mut self, to: u64) -> usize {
        let leader = self.leader;
        self.step(self.asked, "X's leader accepted no change", |record| {
            record.node.map(id) == Some(leader)
                && matches!(&record.event, TraceEvent::RaftChangeAccepted {
                    range: FIRST_RANGE, voters, ..
                } if voters.contains(&to))
        })
    }

    /// Gives node 3 the lead of `range`. Its leader may refuse at first.
    fn hand_over(&mut self, range: u64) {
        let (seed, from) = (self.cluster.sim.seed(), self.cluster.sim.trace_len());
        let leader = server_addr(leader_of_range(&self.cluster.sim, range));
        let leads = |record: &TraceRecord| {
            matches!(record.event, TraceEvent::RaftLeader { server: OUTGOING, range: of, .. }
                if of == range)
        };
        let led = (0..10).any(|_| {
            let to = Command::Transfer { to: OUTGOING };
            let _ = self.cluster.send_at(range, to, leader);
            self.until(from, ANSWER, leads).is_some()
        });
        assert!(led, "seed {seed}: node 3 does not lead range {range}");
    }

    /// Cuts the operator off from every node but node 3.
    fn leave_node_3(&mut self) {
        let hidden = [1, 2, INCOMING, OTHER].map(|node| self.cluster.node(node).0);
        let operator = self.cluster.operator;
        self.cluster.sim.partition(&[operator], &hidden);
    }

    /// Runs on until the operator has said how its last move ended, for [`STEP`] at the most.
    fn ended(&mut self) {
        let end = self.cluster.sim.now() + STEP;
        let said = self.moves.last().expect("a move began").clone();
        while said.lock().unwrap().is_none() && self.cluster.sim.now() < end {
            self.cluster.sim.run_for(LOOK);
        }
    }

    /// Goes on for a while, and hands the run over.
    fn finish(mut self, split: Option<Reply>) -> Silent {
        self.cluster.sim.run_for(AFTER);
        Silent {
            seed: self.cluster.sim.seed(),
            leader: self.leader,
            moves: (self.moves.iter())
                .map(|said| *said.lock().unwrap())
                .collect(),
            initial: self.initial,
            split,
            asked: self.asked,
            records: self.cluster.sim.trace(),
        }
    }
}

/// #317 on one seed, with `core` in every core: node 4 crashes within `LOOK` of the acceptance.
/// Once the operator has given the move up and the leader the change, X moves from node 3 to node
/// 5, and is split after that. The run waits for the leader for twice as long as it may take. Node
/// 4 starts again at the end.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn crash_incoming(seed: u64, core: Variants) -> Silent {
    let mut run = Run::new(seed, core, RaftConfig::default().snapshot_chunk);
    run.begin(INCOMING, PATIENCE);
    let accepted = run.accepted(INCOMING);
    let (node, config) = run.cluster.node(INCOMING);
    run.cluster.sim.crash(node);
    run.ended();
    let _ = run.until(accepted, silence() * 2, gives_up);
    run.begin(OTHER, PATIENCE);
    run.ended();
    // The operator's word comes with the last configuration's entry, and the split after its
    // commit.
    run.cluster.sim.run_for(Duration::from_millis(500));
    let key = Bytes::from_static(b"k1");
    let split = Command::Split { key, right: 0 };
    let answer = run.cluster.call(FIRST_RANGE, split);
    run.cluster.sim.restart(node);
    start(&run.cluster.sim, node, config);
    run.finish(Some(answer))
}

/// #399 on one seed: node 4 is cut off from the other nodes as the change is accepted, until the
/// operator has given that move up, after half of the time that the leader waits, and has asked
/// for the next one. Then the first change completes, and the lead of X goes to node 4. With
/// `hidden` the operator is cut off from node 4 once that node leads, so no leader ever answers it.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn complete_late(seed: u64, hidden: bool) -> Silent {
    let chunk = RaftConfig::default().snapshot_chunk;
    let mut run = Run::new(seed, Variants::correct(), chunk);
    run.begin(INCOMING, silence() / 2);
    run.accepted(INCOMING);
    let node = run.cluster.node(INCOMING).0;
    run.cluster.isolate(node);
    run.ended();
    let from = run.cluster.sim.trace_len();
    run.begin(OTHER, PATIENCE);
    run.step(from, "the second move did not begin", |record| {
        matches!(
            record.event,
            TraceEvent::RebalanceMove {
                to: OTHER,
                phase: RebalancePhase::Began,
                ..
            }
        )
    });
    // The request is on its way to the leader, which refuses it.
    run.cluster.sim.run_for(LOOKS);
    run.cluster.sim.heal();
    let leader = run.leader;
    run.step(from, "the first change did not complete", |record| {
        matches!(&record.event, TraceEvent::RaftConfig {
            server, range: FIRST_RANGE, joint: false, old, ..
        } if *server == leader && old.contains(&INCOMING))
    });
    let leads = |record: &TraceRecord| {
        matches!(
            record.event,
            TraceEvent::RaftLeader {
                server: INCOMING,
                range: FIRST_RANGE,
                ..
            }
        )
    };
    for _ in 0..10 {
        let to = Command::Transfer { to: INCOMING };
        let _ = (run.cluster).send_at(FIRST_RANGE, to, server_addr(leader));
        if run.until(from, ANSWER, leads).is_some() {
            break;
        }
    }
    if hidden {
        let operator = run.cluster.operator;
        run.cluster.sim.partition(&[operator], &[node]);
    }
    run.ended();
    run.finish(None)
}

/// The operator reaches meta and no voter of X, on one seed. Node 3 gets the lead of range 0 and of
/// meta first, and X moves from node 3 to node 4. Once meta has heard of that, X is to move from
/// node 4 to node 5. As its leader accepts this, the operator is cut off from every node but node 3,
/// for so much longer than its patience that it reads meta twice in between. The patience is half of
/// the time that the leader waits, and the move completes within it. With `held` node 5 is cut off
/// from the other nodes as well, and so the move completes only afterwards. The operator reaches the
/// other nodes again as soon as X's leader has the new descriptor.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn leave_only_meta(seed: u64, held: bool) -> Silent {
    let chunk = RaftConfig::default().snapshot_chunk;
    let mut run = Run::new(seed, Variants::correct(), chunk);
    run.hand_over(ROOT_RANGE);
    run.hand_over(META_RANGE);
    run.begin(INCOMING, PATIENCE);
    run.ended();
    // X's leader tells meta, and asks again after a while if nobody answers.
    let heard = (0..10).any(|_| {
        run.initial = described(&mut run.cluster);
        run.initial.voters.contains(&ServerId(INCOMING))
    });
    assert!(heard, "seed {seed}: meta has not heard that X is on node 4");
    let from = run.cluster.sim.trace_len();
    run.begin_from(INCOMING, OTHER, silence() / 2);
    run.accepted(OTHER);
    run.leave_node_3();
    if held {
        let node = run.cluster.node(OTHER).0;
        run.cluster.isolate(node);
    }
    // One look takes the time of two answers that do not come, and the wait before the next one.
    run.cluster.sim.run_for(silence() / 2 + ANSWER * 5);
    if held {
        // This takes every cut away, so the operator's is made again at once.
        run.cluster.sim.heal();
        run.leave_node_3();
    }
    let leader = run.leader;
    run.step(from, "X did not move to node 5", |record| {
        record.node.map(id) == Some(leader)
            && matches!(&record.event, TraceEvent::RangeDescriptor {
                range: FIRST_RANGE, voters, ..
            } if voters.contains(&OTHER))
    });
    run.cluster.sim.heal();
    run.ended();
    run.finish(None)
}

/// The slow server on one seed: X's snapshot goes to node 4 in chunks of [`SLOW_CHUNK`] bytes. From
/// node 4's first answer to a chunk of the table until the table's last chunk is on its way, every
/// longer frame from node 4 to the leader is lost. An answer to an append is one: 83 bytes, and an
/// answer to a chunk names its file and has 81 for `000001.sst`. [`Fed::on_chunks`] says that it held.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn feed_slowly(seed: u64) -> Silent {
    let mut run = Run::new(seed, Variants::correct(), SLOW_CHUNK);
    run.begin(INCOMING, PATIENCE);
    let accepted = run.accepted(INCOMING);
    let leader = run.leader;
    let answered = run.step(
        accepted,
        "node 4 answered no chunk of the table",
        |record| chunk_answered(record, leader).is_some(),
    );
    let longest = chunk_answered(&run.cluster.sim.trace_from(answered)[0], leader);
    let (node, lead) = (run.cluster.node(INCOMING).0, run.cluster.node(leader).0);
    let longest = longest.expect("the record that was found");
    run.cluster.sim.limit_frames(node, lead, longest);
    let _ = run.until(answered, STEP * 2, |record| {
        gives_up(record) || table_sent(record, leader)
    });
    run.cluster.sim.heal();
    // Whether the leader admits node 4 or gives it up is for the test to see.
    let _ = run.until(accepted, STEP * 2, |record| {
        gives_up(record)
            || matches!(&record.event, TraceEvent::RaftConfig {
                server, range: FIRST_RANGE, joint: false, old, ..
            } if *server == leader && old.contains(&INCOMING))
    });
    run.ended();
    run.finish(None)
}
