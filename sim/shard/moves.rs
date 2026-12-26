//! The moves that the sharded sweep draws, and the operator that carries one out (SHARD.md §7,
//! §10; §12, Stage D).
//!
//! **What is drawn.** A seed that draws a shape draws one move too, from the stream `shard-moves`,
//! at an instant in the faults' span: a client's key, a voter that goes and a node that comes. The
//! draws are numbers. What they name is read when the move fires, so the stream never depends on
//! what the run did (D-031). [`Schedule::without_moves`] is the schedule without them, and every
//! seed that was pinned before the sweep moved anything runs that one.
//!
//! **What the operator does.** It is a client like the driver's other ones and has no word from the
//! trace. It asks the meta range which range has the key, registers node 4 or 5 in range 0 if that
//! is the node that comes, begins the move and looks until it is over. A move that came to nothing
//! is begun once more, the same range and the same two nodes. A refusal is obeyed: `Occupied` and
//! `Unavailable` are asked again after a pause, and after `Changed` the descriptor is read again.
//! It begins no move whose end it could not see to within [`MOVE_BOUND`] before the driver's time
//! is up, and it stops then.
//!
//! **How a node that comes is reached.** On a schedule with a move no node's configuration names
//! node 4 or 5. A range's configuration brings the address of each of its
//! voters (D-223), and range 0 has the record that the operator wrote. So the sweep reaches a
//! joiner as a service would.
// D-239

use std::io;

use ananke_env::RebalancePhase;
use ananke_shard::invariants::MOVE_BOUND;
use ananke_shard::movement::{MoveDriver, MoveStart, PATIENCE};

use super::*;
use crate::raft::Unheld;

/// The admin number that drawn move `i` binds, `MOVE_ADMIN + i`: past every action's number, and
/// short of the restart arm's.
const MOVE_ADMIN: u64 = 50;
/// The operators' client ids in requests, one for each drawn move.
const OPERATOR: u64 = 94 << 32;
/// How long an operator waits for an answer.
const ANSWER: Duration = Duration::from_millis(150);
/// The operator's pause between two looks, and before it asks again after a refusal.
const LOOKS: Duration = Duration::from_millis(40);
/// The most that [`MoveDriver::begin`] can take before it traces the move: four reads, each of
/// which may go without an answer.
const BEGINNING: Duration = Duration::from_millis(600);
/// How often an operator begins the same move: once, and once more if that came to nothing.
const BEGINNINGS: usize = 2;

/// What a drawn move does. The next draws of Stage D come here, each from a stream of its own: a
/// crash of the leader while it feeds the node that comes, a move back to a node that had the
/// range, a move right after a split, and a split under a move's joint configuration.
// D-239
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// One voter of the range that has the drawn key gives its place to a node that is none.
    Replace,
}

/// One drawn move, as numbers that the operator reads when it fires.
// D-239
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Move {
    /// When it fires, after the faults begin.
    pub at: Duration,
    /// What it does.
    pub kind: Kind,
    /// The client's key whose range moves, below [`KEYS`].
    pub key: u64,
    /// The draw that picks the voter that goes.
    pub from: u64,
    /// The draw that picks the node that comes, among those that are no voters.
    pub to: u64,
}

/// Puts the ordinary move of `seed` on `schedule`.
pub(super) fn draw(seed: u64, schedule: &mut Schedule) {
    let mut moves = moirae_sched::stream(seed, "shard-moves");
    let span = u64::try_from(schedule.faults_span().as_millis()).expect("small");
    schedule.moves.push(Move {
        at: Duration::from_millis(moves.below(span.max(1))),
        kind: Kind::Replace,
        key: moves.below(KEYS),
        from: moves.below(1 << 16),
        to: moves.below(1 << 16),
    });
}

/// `config` as a node of a run with a move has it: it names the bootstrap nodes and nobody else.
pub(super) fn without_joiners(mut config: ServerConfig) -> ServerConfig {
    config.servers.retain(|(id, _)| id.0 <= BOOTSTRAP);
    config
}

/// How a drawn move ended, as its operator has it.
// D-239
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Last {
    /// The range's leader said that the move is done.
    Done,
    /// The operator had given the move up, and then found that it was done after all (#317).
    DoneLate,
    /// It came to nothing as often as the operator begins one.
    Abandoned,
    /// The driver's time was up while the move was open.
    Open,
    /// The driver's time was up before the operator could begin the move, or begin it again.
    OutOfTime,
    /// The range cannot make this move.
    Ineligible,
    /// The operator's socket failed, or what it read did not decode.
    Failed(String),
}

/// Why a drawn move has no end when its run is over.
// D-239
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Unended {
    /// Too few of its range's voters can elect a leader, so nobody can say how it stands.
    Leaderless,
    /// The run was over within [`MOVE_BOUND`] of the move's beginning, or of the last fault that
    /// touched it.
    InsideTheBound,
    /// Its operator had no time to begin it, or to begin it again.
    OutOfTime,
    /// One of the first two, and only since a voter that holds no replica of the range votes for
    /// nobody. The majority rule counts one that has a placeholder at most (#220), and by that rule
    /// the move would have no reason.
    Placeholders,
}

/// One beginning of a move, on the operator's clock.
// D-239
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attempt {
    /// When the change had been sent.
    pub began: Instant,
    /// When its end was said, and which end.
    pub ended: Option<(Instant, RebalancePhase)>,
}

/// What became of one drawn move, as its operator saw it.
// D-239
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fate {
    /// The move that was drawn.
    pub drawn: Move,
    /// The range that moved, the voter that went and the node that came, once they were read.
    pub what: Option<(u64, u64, u64)>,
    /// Each time that it was begun.
    pub attempts: Vec<Attempt>,
    /// How often each refusal came, by its name.
    pub refused: BTreeMap<&'static str, u64>,
    /// How it ended.
    pub last: Last,
}

/// The operator of drawn move `i`. It stops at `until`, the end of the driver's time on its clock.
pub(super) async fn operate<E: Environment>(
    env: E,
    i: u64,
    drawn: Move,
    variants: RangeVariants,
    until: Instant,
    stats: Driver,
) {
    let mut fate = Fate {
        drawn,
        what: None,
        attempts: Vec::new(),
        refused: BTreeMap::new(),
        last: Last::Open,
    };
    fate.last = carry_out(&env, i, variants, until, &mut fate)
        .await
        .unwrap_or_else(|why| Last::Failed(why.to_string()));
    let mut stats = lock(&stats);
    stats.moves.push(fate);
    stats.operating -= 1;
}

async fn carry_out<E: Environment>(
    env: &E,
    i: u64,
    variants: RangeVariants,
    until: Instant,
    fate: &mut Fate,
) -> io::Result<Last> {
    let roots = (1..=BOOTSTRAP)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let mut driver = MoveDriver::bind(
        env.clone(),
        admin_addr(MOVE_ADMIN + i),
        OPERATOR | (i + 1),
        roots,
        ANSWER,
    )
    .await?
    .with_variants(variants);
    let mut looked = fate.drawn.key;
    let mut registered = false;
    loop {
        if env.clock().now() + BEGINNING + MOVE_BOUND > until {
            return Ok(Last::OutOfTime);
        }
        let Some(descriptor) = driver.range_for_key(key(looked)).await? else {
            env.clock().sleep(LOOKS).await;
            continue;
        };
        let (from, to) = match fate.what {
            Some((_, from, to)) => (ServerId(from), ServerId(to)),
            None => {
                let Some((from, to)) = resolved(&fate.drawn, &descriptor) else {
                    return Ok(Last::Ineligible);
                };
                // The first of the clients' keys in the span is the left half's whatever splits
                // the range, so this reads the same range again.
                looked = (0..KEYS)
                    .find(|&i| descriptor.contains(&user_key(&key(i))))
                    .unwrap_or(looked);
                fate.what = Some((descriptor.range.get(), from.0, to.0));
                (from, to)
            }
        };
        // A move that was given up can complete all the same (#317).
        if !descriptor.voters.contains(&from) && descriptor.voters.contains(&to) {
            return Ok(Last::DoneLate);
        }
        if to.0 > BOOTSTRAP && !registered {
            registered = driver.register_node(to, server_addr(to.0)).await?;
            if !registered {
                env.clock().sleep(LOOKS).await;
                continue;
            }
        }
        let refusal = match driver.begin(&descriptor, from, to, PATIENCE).await? {
            MoveStart::Started(mut attempt) => {
                fate.attempts.push(Attempt {
                    began: env.clock().now(),
                    ended: None,
                });
                let phase = loop {
                    match driver.poll(&mut attempt).await? {
                        RebalancePhase::Began if env.clock().now() >= until => {
                            return Ok(Last::Open);
                        }
                        RebalancePhase::Began => env.clock().sleep(LOOKS).await,
                        phase => break phase,
                    }
                };
                if let Some(attempt) = fate.attempts.last_mut() {
                    attempt.ended = Some((env.clock().now(), phase));
                }
                match phase {
                    RebalancePhase::Done => return Ok(Last::Done),
                    _ if fate.attempts.len() == BEGINNINGS => return Ok(Last::Abandoned),
                    _ => continue,
                }
            }
            MoveStart::Ineligible => return Ok(Last::Ineligible),
            MoveStart::Occupied => "occupied",
            MoveStart::Changed => "changed",
            MoveStart::Unavailable => "unavailable",
        };
        *fate.refused.entry(refusal).or_default() += 1;
        env.clock().sleep(LOOKS).await;
    }
}

/// A move that was begun, as the whole trace has it.
struct Begun {
    at: Instant,
    /// The operator's node, the voters that the range had, and the node that comes.
    parties: BTreeSet<u64>,
    /// When a fault last came to one of them or left it.
    touched: Option<Instant>,
}

/// The nodes of the simulator's record of a fault that comes or goes. A partition is a fault of
/// every node.
fn faulted(event: &TraceEvent) -> Option<BTreeSet<u64>> {
    let nodes = match event {
        TraceEvent::NodeCrashed { node }
        | TraceEvent::NodeRestarted { node }
        | TraceEvent::NodePaused { node }
        | TraceEvent::NodeResumed { node } => vec![*node],
        TraceEvent::LinkBlocked { from, to }
        | TraceEvent::LinkUnblocked { from, to }
        | TraceEvent::LinkLimited { from, to, .. }
        | TraceEvent::LinkUnlimited { from, to }
        | TraceEvent::FramesHeld { from, to, .. }
        | TraceEvent::FramesReleased { from, to, .. } => vec![*from, *to],
        TraceEvent::PartitionStarted { .. } | TraceEvent::PartitionHealed { .. } => {
            return Some((1..=NODES).collect());
        }
        _ => return None,
    };
    Some(nodes.iter().map(|node| u64::from(node.get())).collect())
}

/// The moves that have no end in the run of `report`, which is over, each with its reason.
///
/// This holds the bound on a move ([`MOVE_BOUND`]) from its other side. The bound follows the run
/// record by record, and a move's time stands still while it finds that too few voters could elect
/// a leader. Where it finds that of a healthy range, it says nothing for ever. This rule reads the
/// run once it is over and takes nothing from the bound. Who can vote is the majority rule's word
/// (`raft::Report::ranges_without_a_leader`), but for a voter that holds no replica: that one can
/// not, for the bound and for this rule and for no other check (#220). A move's time runs from the
/// last fault that came to one of its parties or left it: its operator, the voters that its range
/// had, and the node that comes. The range can lack a majority then and get one back later, with a
/// replica that a split's apply or a snapshot makes. The time runs from that record on, as the
/// bound's does.
///
/// # Errors
///
/// A move that was begun, that has no end, and for which neither is a reason.
// D-239
pub(super) fn unended(report: &Report) -> Result<Vec<Unended>, String> {
    let over = report.checked.ended;
    let mut voters: BTreeMap<u64, (u64, &[u64])> = BTreeMap::new();
    let mut open: BTreeMap<(u64, u64, u64), Begun> = BTreeMap::new();
    for record in report.records() {
        if let Some(nodes) = faulted(&record.event) {
            for one in open.values_mut() {
                if !one.parties.is_disjoint(&nodes) {
                    one.touched = Some(record.at);
                }
            }
        }
        match &record.event {
            TraceEvent::RangeCreated {
                range,
                generation,
                voters: named,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters: named,
                ..
            } if voters.get(range).is_none_or(|(at, _)| at < generation) => {
                voters.insert(*range, (*generation, named.as_slice()));
            }
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase: RebalancePhase::Began,
            } => {
                let mut parties: BTreeSet<u64> = voters
                    .get(range)
                    .map(|(_, named)| named.iter().copied().collect())
                    .unwrap_or_default();
                parties.insert(*to);
                parties.extend(record.node.map(|node| u64::from(node.get())));
                let begun = Begun {
                    at: record.at,
                    parties,
                    touched: None,
                };
                open.insert((*range, *from, *to), begun);
            }
            TraceEvent::RebalanceMove {
                range, from, to, ..
            } => {
                open.remove(&(*range, *from, *to));
            }
            _ => {}
        }
    }
    let mut reasons = Vec::new();
    for ((range, from, to), begun) in &open {
        let since = begun.touched.unwrap_or(begun.at);
        let reason = |unheld: Unheld| {
            let checked = &report.checked;
            if checked.ranges_without_a_leader(unheld).contains(range) {
                Some(Unended::Leaderless)
            } else if over <= since + MOVE_BOUND
                || (checked.majority_back_since(*range, since, unheld))
                    .is_some_and(|back| over <= back + MOVE_BOUND)
            {
                Some(Unended::InsideTheBound)
            } else {
                None
            }
        };
        reasons.push(if let Some(why) = reason(Unheld::DoesNot) {
            reason(Unheld::Counts).map_or(Unended::Placeholders, |_| why)
        } else {
            return Err(format!(
                "the move of range {range} from node {from} to node {to} began at {:?} and has no \
                 end in a run that was over at {over:?}. No fault has touched it since {since:?}, \
                 a majority of the range's voters can elect a leader, and the bound of \
                 {MOVE_BOUND:?} on a move has not said that it is late",
                begun.at
            ));
        });
    }
    // An operator that is still at work has said nothing, and its move is open or never began.
    let said = |fate: &&Fate| !matches!(fate.last, Last::Open | Last::OutOfTime);
    let ended = report.driver.moves.iter().filter(said).count();
    let idle = (report.schedule.moves.len()).saturating_sub(ended + open.len());
    reasons.extend(std::iter::repeat_n(Unended::OutOfTime, idle));
    Ok(reasons)
}

/// The voter that goes and the node that comes, of the range that `descriptor` says.
fn resolved(drawn: &Move, descriptor: &RangeDescriptor) -> Option<(ServerId, ServerId)> {
    let Kind::Replace = drawn.kind;
    let coming: Vec<ServerId> = (1..=NODES)
        .map(ServerId)
        .filter(|id| !descriptor.voters.contains(id))
        .collect();
    let of = |ids: &[ServerId], pick: u64| {
        let at = usize::try_from(pick).ok()?.checked_rem(ids.len())?;
        Some(ids[at])
    };
    Some((of(&descriptor.voters, drawn.from)?, of(&coming, drawn.to)?))
}

/// A range's first descriptor, as far as the trace has it: what any replica stated of it at the
/// lowest generation. Without a merge a range only shrinks, so no other statement is wider.
struct First {
    start: Bytes,
    end: Bytes,
    generation: u64,
    voters: Vec<u64>,
}

/// What nodes 4 and 5 may hold, asked of a whole run: replicas and placeholders of the user ranges
/// that a move brought there, and of the ranges that were cut from one of those while the node was
/// its voter.
///
/// The placements are read first, from every record of the run: the moves that began, and the
/// descriptors that any replica stated, at a creation, an apply, an install or a restart. Only then
/// is each replica judged. A node can make the right half's placeholder before any record says that
/// the right half was created: the leader applies the split, crashes before it traces it, and asks
/// for votes after its restart, where it has only restated what it holds.
///
/// A range that was cut from another starts with its parent's voters (§5; check 8 holds it to
/// them), so a joiner among a range's first voters is one that a move took to a range whose span
/// had this one's. A later descriptor names a joiner only where a move of the range itself began.
/// What a joiner holds was made after the move that explains it had begun.
///
/// # Errors
///
/// A move of a system range, or to a node that range 0 never took in; a bootstrap on a joiner; a
/// descriptor that names one, or a replica or a placeholder there, with no such move; a replica or
/// a placeholder there that is older than the move.
// D-239
pub fn placements(records: &[TraceRecord]) -> Result<(), String> {
    let mut first: BTreeMap<u64, First> = BTreeMap::new();
    let mut registered: BTreeSet<u64> = BTreeSet::new();
    // Where in the trace the first move that explains it began.
    let mut placed: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    let mut moved: Vec<(usize, u64, u64)> = Vec::new();
    for (at, record) in records.iter().enumerate() {
        match &record.event {
            TraceEvent::NodeAdded { node } => {
                registered.insert(*node);
            }
            TraceEvent::RebalanceMove {
                range,
                to,
                phase: RebalancePhase::Began,
                ..
            } => moved.push((at, *range, *to)),
            TraceEvent::RangeCreated {
                range,
                start,
                end,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                start,
                end,
                generation,
                voters,
                ..
            } => {
                let lower = first
                    .get(range)
                    .is_none_or(|at| *generation < at.generation);
                if lower {
                    first.insert(
                        *range,
                        First {
                            start: start.clone(),
                            end: end.clone(),
                            generation: *generation,
                            voters: voters.clone(),
                        },
                    );
                }
            }
            _ => {}
        }
    }
    for (at, range, to) in moved {
        if RangeId(range).is_system() {
            return Err(format!(
                "a move of the system range {range} to node {to} began"
            ));
        }
        if to > BOOTSTRAP && !registered.contains(&to) {
            return Err(format!(
                "a move of range {range} to node {to} began, which range 0 never took in"
            ));
        }
        placed.entry((range, to)).or_insert(at);
    }
    // The range that another was cut from comes before it: its span starts no later, and of two
    // that start together the wider one is the elder.
    let mut elders: Vec<(&u64, &First)> = first.iter().collect();
    elders.sort_by(|(_, a), (_, b)| a.start.cmp(&b.start).then(b.end.cmp(&a.end)));
    for (at, (range, own)) in elders.iter().enumerate() {
        for &voter in own.voters.iter().filter(|voter| **voter > BOOTSTRAP) {
            let explains = (elders[..at].iter())
                .filter(|(_, wider)| own.end <= wider.end)
                .map(|(elder, _)| **elder)
                .chain([**range])
                .filter_map(|range| placed.get(&(range, voter)).copied())
                .min();
            let Some(began) = explains else {
                return Err(format!(
                    "range {range} has node {voter} among its first voters, and no move took it \
                     there or to a range that this one was cut from"
                ));
            };
            placed.insert((**range, voter), began);
        }
    }
    for (at, record) in records.iter().enumerate() {
        let node = record.node.map_or(0, |node| u64::from(node.get()));
        let (range, held) = match &record.event {
            TraceEvent::RangeCreated { range, cause, .. } => {
                if *cause == RangeCause::Bootstrap && node > BOOTSTRAP {
                    return Err(format!(
                        "node {node}, which joins, bootstrapped range {range}"
                    ));
                }
                (*range, "a replica")
            }
            TraceEvent::RangeReplicaCreated { range } => (*range, "a placeholder"),
            _ => (0, ""),
        };
        if !held.is_empty() && node > BOOTSTRAP {
            let why = match placed.get(&(range, node)) {
                None => "no move took that range there, or one that it was cut from",
                Some(began) if at < *began => "that was before the move that explains it had begun",
                Some(_) => continue,
            };
            return Err(format!(
                "node {node}, which joins and holds nothing but what a move brings, made {held} \
                 of range {range}: {why}"
            ));
        }
        if let TraceEvent::RangeDescriptor { range, voters, .. } = &record.event
            && let Some(voter) = voters
                .iter()
                .find(|voter| **voter > BOOTSTRAP && !placed.contains_key(&(*range, **voter)))
        {
            return Err(format!(
                "node {node} has node {voter} among the voters of range {range}, and no move took \
                 it there"
            ));
        }
    }
    Ok(())
}

/// What the moves of one run came to, read off its trace.
// D-239
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Figures {
    /// How often an operator began a move.
    pub begun: usize,
    /// How many of those it saw done.
    pub done: usize,
    /// How many it gave up.
    pub abandoned: usize,
    /// How many of the beginnings were of a move that had been begun before.
    pub again: usize,
    /// From each beginning to its end, where it was done.
    pub to_done: Vec<Duration>,
    /// The replicas that nodes 4 and 5 made from a snapshot.
    pub joiners_installed: usize,
    /// The right halves that nodes 4 and 5 made as voters of a range that a move had taken there.
    pub joiners_split: usize,
    /// The replicas that a node removed because it was told that it is out.
    pub collected: usize,
    /// Answers that went back to where their request came from, for want of a route (D-230).
    pub returned: usize,
    /// Placeholders' rejections that did so (D-180).
    pub refusals_returned: usize,
}

impl Figures {
    /// The figures of the run whose trace is `records`.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Self {
        let mut figures = Self::default();
        let mut open: BTreeMap<(u64, u64, u64), Instant> = BTreeMap::new();
        let mut before: BTreeSet<(u64, u64, u64)> = BTreeSet::new();
        for record in records {
            let joiner = record
                .node
                .is_some_and(|node| (BOOTSTRAP + 1..=NODES).contains(&u64::from(node.get())));
            match &record.event {
                TraceEvent::RebalanceMove {
                    range,
                    from,
                    to,
                    phase,
                } => {
                    let which = (*range, *from, *to);
                    match phase {
                        RebalancePhase::Began => {
                            figures.begun += 1;
                            figures.again += usize::from(!before.insert(which));
                            open.insert(which, record.at);
                        }
                        RebalancePhase::Done => {
                            figures.done += 1;
                            if let Some(began) = open.remove(&which) {
                                figures.to_done.push(record.at.duration_since(began));
                            }
                        }
                        _ => {
                            figures.abandoned += 1;
                            open.remove(&which);
                        }
                    }
                }
                TraceEvent::RangeCreated { cause, .. } if joiner => match cause {
                    RangeCause::Snapshot => figures.joiners_installed += 1,
                    RangeCause::Split => figures.joiners_split += 1,
                    _ => {}
                },
                TraceEvent::RangeRemoved { .. } => figures.collected += 1,
                TraceEvent::AnswerReturned { .. } => figures.returned += 1,
                TraceEvent::PlaceholderRefusalReturned { .. } => figures.refusals_returned += 1,
                _ => {}
            }
        }
        figures
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::{MessageId, RangeState};
    use ananke_raft::message::{Frame, Message};
    use ananke_raft::node::SINGLE_GROUP;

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

    fn stated(ms: u64, node: u64, range: u64, span: (u64, u64), voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RangeDescriptor {
            range,
            index: 0,
            applied: 0,
            start: user_key(&key(span.0)),
            end: user_key(&key(span.1)),
            generation: 1 + ms / 100,
            voters: voters.to_vec(),
            state: RangeState::Live,
        };
        record(ms, node, event)
    }

    fn placeholder(ms: u64, node: u64, range: u64) -> TraceRecord {
        record(ms, node, TraceEvent::RangeReplicaCreated { range })
    }

    /// `node` makes a replica of range 2 at its first start.
    fn created(ms: u64, node: u64, voters: &[u64]) -> TraceRecord {
        let event = TraceEvent::RangeCreated {
            range: 2,
            start: user_key(&key(0)),
            end: user_key(&key(16)),
            generation: 1,
            voters: voters.to_vec(),
            cause: RangeCause::Bootstrap,
            parent: None,
            floor_index: 0,
            floor_term: 0,
            incarnation: 1,
        };
        record(ms, node, event)
    }

    /// [`moved`], where of range 2's voters `holders` hold a replica and the others a placeholder.
    fn moved_with(holders: &[u64]) -> Vec<TraceRecord> {
        let first = (1..=3).map(|node| {
            if holders.contains(&node) {
                created(0, node, &[1, 2, 3])
            } else {
                placeholder(0, node, 2)
            }
        });
        first.chain(moved()).collect()
    }

    /// Range 2, moved from node 3 to node 4.
    fn moved() -> Vec<TraceRecord> {
        let began = TraceEvent::RebalanceMove {
            range: 2,
            from: 3,
            to: 4,
            phase: RebalancePhase::Began,
        };
        vec![
            stated(0, 1, 2, (0, 16), &[1, 2, 3]),
            record(10, 1, TraceEvent::NodeAdded { node: 4 }),
            record(20, 1, began),
            placeholder(30, 4, 2),
            stated(100, 4, 2, (0, 16), &[1, 2, 4]),
        ]
    }

    /// The right half of a range that moved has a placeholder on node 4 before any record says
    /// that it was created: node 1 applied the split, crashed before it traced it, and only
    /// restated the half at its restart. The replicas are judged when the whole run is read.
    #[test]
    fn a_joiners_placeholder_of_a_half_that_was_only_restated_is_in_its_place() {
        let mut records = moved();
        records.push(stated(200, 1, 7, (8, 16), &[1, 2, 4]));
        records.push(placeholder(210, 4, 7));
        assert_eq!(placements(&records), Ok(()));
        // Even where the statement stands later in the trace than the placeholder.
        records.swap(5, 6);
        assert_eq!(placements(&records), Ok(()));
        // And a half of that half.
        records.push(stated(300, 2, 9, (12, 16), &[1, 2, 4]));
        records.push(placeholder(310, 4, 9));
        assert_eq!(placements(&records), Ok(()));
    }

    /// Without the move, or beside it, a joiner holds nothing: not a placeholder, not a vote.
    #[test]
    fn a_joiner_that_no_move_reached_holds_nothing() {
        let says = |records: &[TraceRecord], what: &str| {
            let said = placements(records).expect_err(what);
            assert!(said.contains(what), "{said}");
        };
        let mut other = moved();
        other.push(placeholder(110, 5, 2));
        says(&other, "node 5, which joins");
        let mut none = moved();
        none.remove(2);
        says(&none, "made a placeholder of range 2");
        let mut unnamed = moved();
        unnamed.push(placeholder(210, 4, 7));
        says(&unnamed, "made a placeholder of range 7");
        // A half that was cut off before the move, whose voters were the first three.
        let mut before = moved();
        before.push(stated(0, 2, 7, (8, 16), &[1, 2, 3]));
        before.push(placeholder(210, 4, 7));
        says(&before, "made a placeholder of range 7");
        // And a half that names a joiner to which nothing brought its parent.
        let mut first = moved();
        first.push(stated(200, 1, 7, (8, 16), &[1, 2, 5]));
        says(&first, "range 7 has node 5 among its first voters");
        let mut later = moved();
        later.push(stated(200, 1, 2, (0, 16), &[1, 2, 5]));
        says(&later, "has node 5 among the voters of range 2");
        let mut unregistered = moved();
        unregistered.remove(1);
        says(&unregistered, "which range 0 never took in");
        // A range beside the one that moved, a move of a system range, and a joiner's own bootstrap.
        let mut beside = moved();
        beside.push(stated(200, 1, 7, (16, 20), &[1, 2, 4]));
        says(&beside, "range 7 has node 4 among its first voters");
        let mut system = moved();
        let began = TraceEvent::RebalanceMove {
            range: META_RANGE,
            from: 3,
            to: 4,
            phase: RebalancePhase::Began,
        };
        system.push(record(20, 1, began));
        says(&system, "a move of the system range 1");
        let mut own = moved();
        own.push(created(210, 4, &[1, 2, 4]));
        says(&own, "bootstrapped range 2");
        // The range and its half have their placeholders on node 4 before the move began.
        for range in [2, 7] {
            let mut early = moved();
            early.push(stated(200, 1, 7, (8, 16), &[1, 2, 4]));
            assert_eq!(placements(&early), Ok(()));
            early.insert(2, placeholder(15, 4, range));
            says(&early, "before the move that explains it had begun");
        }
    }

    /// A move that has no end when its run is over has a reason that the run shows. A healthy
    /// range's move has none once the bound on a move has passed since the last fault ended.
    #[test]
    fn a_move_without_an_end_has_a_reason() {
        let drawn = Move {
            at: Duration::ZERO,
            kind: Kind::Replace,
            key: 0,
            from: 0,
            to: 0,
        };
        let fate = |last| Fate {
            drawn,
            what: None,
            attempts: Vec::new(),
            refused: BTreeMap::new(),
            last,
        };
        let healed = Instant::from_nanos(1_000_000_000);
        let back = |ms, node| {
            let event = TraceEvent::NodeRestarted {
                node: node_id(node),
            };
            record(ms, node, event)
        };
        let mut report = run(0);
        report.schedule.moves = vec![drawn];
        report.driver.moves = vec![fate(Last::Open)];
        report.checked.records = moved_with(&[1, 2, 3]);
        // Node 3 is a voter of the range as the move begins, and node 5 has nothing to do with it.
        report
            .checked
            .records
            .extend([back(1_000, 3), back(2_000, 5)]);
        report.checked.ended = healed + MOVE_BOUND;
        assert_eq!(
            report.moves_without_an_end(),
            Ok(vec![Unended::InsideTheBound])
        );
        report.checked.ended = healed + MOVE_BOUND + Duration::from_nanos(1);
        let said = report
            .moves_without_an_end()
            .expect_err("nothing keeps the operator from the range's leader");
        assert!(
            said.contains("the move of range 2 from node 3 to node 4 began"),
            "{said}"
        );
        // One voter of three cannot vote: the other two elect a leader.
        let refused = |server| TraceEvent::RaftReplicaRefused { server, range: 2 };
        report.checked.records.push(record(500, 1, refused(1)));
        assert!(report.moves_without_an_end().is_err());
        report.checked.records.push(record(500, 2, refused(2)));
        assert_eq!(report.moves_without_an_end(), Ok(vec![Unended::Leaderless]));
        // Voter 2 is back long after the last fault, and the bound's time runs from there.
        let back = Instant::from_nanos(3_000_000_000);
        let recovered = TraceEvent::RaftRecovered {
            server: 2,
            range: 2,
            term: 1,
            applied: 0,
            last_index: 0,
            incarnation: 1,
            state: ananke_env::RecoveredAs::Neither,
        };
        report.checked.records.push(record(3_000, 2, recovered));
        report.checked.ended = back + MOVE_BOUND;
        assert_eq!(
            report.moves_without_an_end(),
            Ok(vec![Unended::InsideTheBound])
        );
        report.checked.ended = back + MOVE_BOUND + Duration::from_nanos(1);
        assert!(report.moves_without_an_end().is_err());
        // The same run with the move's end, and with an operator that never began one.
        let mut records = moved();
        let done = TraceEvent::RebalanceMove {
            range: 2,
            from: 3,
            to: 4,
            phase: RebalancePhase::Done,
        };
        records.push(record(110, 1, done));
        report.checked.records = records;
        report.driver.moves = vec![fate(Last::Done)];
        assert_eq!(report.moves_without_an_end(), Ok(Vec::new()));
        report.checked.records.clear();
        report.driver.moves = vec![fate(Last::OutOfTime)];
        assert_eq!(report.moves_without_an_end(), Ok(vec![Unended::OutOfTime]));
        // One that is still at work when the run is over has said nothing at all.
        report.driver.moves.clear();
        assert_eq!(report.moves_without_an_end(), Ok(vec![Unended::OutOfTime]));
    }

    /// Of three voters two hold no replica, and nobody is elected (#220). The move has no end for
    /// that reason alone, and the majority rule goes on calling the range live for the other checks
    /// about time. Once a second voter is given the range the move has the bound's time from there. A
    /// range of which two voters hold a replica is asked for its move's end from the start.
    // D-239
    #[test]
    fn a_move_is_let_go_while_two_of_three_voters_hold_no_replica() {
        let mut report = run(0);
        report.driver.moves.clear();
        report.schedule.moves.clear();
        let began = Instant::from_nanos(20_000_000);
        let late = began + MOVE_BOUND + Duration::from_nanos(1);
        for holders in [&[1, 2][..], &[1, 3], &[2, 3]] {
            report.checked.records = moved_with(holders);
            report.checked.ended = late;
            let said = report.moves_without_an_end().expect_err("two can elect");
            assert!(said.contains("the move of range 2 from node 3"), "{said}");
            assert!(report.moves_let_go().is_err(), "{holders:?}");
        }
        for holder in 1..=3 {
            report.checked.records = moved_with(&[holder]);
            report.checked.ended = late;
            let why = Ok(vec![Unended::Placeholders]);
            assert_eq!(report.moves_without_an_end(), why, "node {holder}");
            assert_eq!(report.moves_let_go(), Ok(true));
            assert!(report.checked.ranges_excused().is_empty());
            let second = 1 + u64::from(holder == 1);
            // Its creation says so, or where a crash cut that record its node's next start (D-187).
            let recovered = TraceEvent::RaftRecovered {
                server: second,
                range: 2,
                term: 1,
                applied: 0,
                last_index: 0,
                incarnation: 1,
                state: ananke_env::RecoveredAs::Neither,
            };
            let given = if holder == 2 {
                record(3_000, second, recovered)
            } else {
                created(3_000, second, &[1, 2, 3])
            };
            let back = given.at + MOVE_BOUND;
            report.checked.records.push(given);
            report.checked.ended = back;
            assert_eq!(report.moves_without_an_end(), why, "node {holder}");
            report.checked.ended = back + Duration::from_nanos(1);
            assert!(report.moves_without_an_end().is_err(), "node {holder}");
        }
    }

    /// With one holder of three voters a range is live by the majority rule, and nobody can lead it.
    /// It is named, with the writes called on its keys since the heal: no read, no write from
    /// before, and none on a key outside it. With two holders it is not named.
    // D-239
    #[test]
    fn a_range_that_nobody_can_lead_is_named_with_the_writes_called_on_its_keys() {
        let mut report = run(0);
        report.checked.last_heal = Instant::from_nanos(1_000_000_000);
        let called = |ms, op| {
            let event = TraceEvent::ClientInvoke {
                client: 90,
                seq: 0,
                op,
            };
            record(ms, 5, event)
        };
        let put = |k| ClientOp::Put {
            key: key(k),
            value: Bytes::new(),
        };
        let calls = [
            called(999, put(3)),
            called(1_000, put(3)),
            called(1_500, put(15)),
            called(1_600, ClientOp::Get { key: key(3) }),
            called(1_700, put(16)),
        ];
        for holder in 1..=3 {
            report.checked.records = [moved_with(&[holder]), calls.to_vec()].concat();
            let named = report.ranges_nobody_can_lead();
            assert_eq!(named, BTreeMap::from([(2, 2)]), "node {holder}");
        }
        for holders in [[1, 2], [1, 3], [2, 3]] {
            report.checked.records = [moved_with(&holders), calls.to_vec()].concat();
            assert!(report.ranges_nobody_can_lead().is_empty(), "{holders:?}");
        }
    }

    /// A node's store is refused while another voter is down, and that voter comes back. The
    /// refusal names no range, and it is still what the majority that comes back is dated from.
    // D-239
    #[test]
    fn a_refused_store_ends_the_majority_that_a_voter_later_gives_back() {
        let mut report = run(0);
        report.driver.moves.clear();
        report.schedule.moves.clear();
        report.checked.records = moved_with(&[1, 2, 3]);
        let events = [
            (
                500,
                1,
                TraceEvent::RaftReplicaRefused {
                    server: 1,
                    range: 2,
                },
            ),
            (
                600,
                2,
                TraceEvent::RaftRefused {
                    server: 2,
                    reason: String::new(),
                },
            ),
        ];
        let events = events.map(|(ms, node, event)| record(ms, node, event));
        report.checked.records.extend(events);
        report.checked.ended = Instant::from_nanos(20_000_000_000);
        // The other checks about time go on counting node 2, whose replica the bootstrap made.
        let why = Ok(vec![Unended::Placeholders]);
        assert_eq!(report.moves_without_an_end(), why);
        let recovered = TraceEvent::RaftRecovered {
            server: 1,
            range: 2,
            term: 1,
            applied: 0,
            last_index: 0,
            incarnation: 1,
            state: ananke_env::RecoveredAs::Neither,
        };
        let recovered = record(3_000, 1, recovered);
        let back = recovered.at + MOVE_BOUND;
        report.checked.records.push(recovered);
        report.checked.ended = back;
        assert_eq!(report.moves_without_an_end(), why);
        report.checked.ended = back + Duration::from_nanos(1);
        assert!(report.moves_without_an_end().is_err());
    }

    /// A joiner's address is in no node's configuration on a schedule that moves.
    #[test]
    fn no_configuration_names_a_joiner_where_the_schedule_moves() {
        for id in 1..=NODES {
            let config = server_config(
                id,
                Variants::default(),
                NodeVariants::correct(),
                RangeVariants::correct(),
            );
            let named: Vec<u64> = without_joiners(config)
                .servers
                .iter()
                .map(|(id, _)| id.0)
                .collect();
            assert_eq!(named, vec![1, 2, 3], "node {id}");
        }
    }

    /// What a move does to range 2, at the least: node 4 gets a replica, takes the leader's one
    /// entry, and is counted among the voters. The leader decides that at 1,000 ms, after a
    /// catch-up round if `round` says so. With `answer`, a store of node 4 that came after the one
    /// that took the entry answers the leader, and that reaches it at `answer` ms. The records begin
    /// with `first`, the bootstrap of nodes 1 to 3.
    fn counted(first: &[TraceRecord], round: bool, answer: Option<u64>) -> Vec<TraceRecord> {
        let (server, range, term) = (1, SINGLE_GROUP, 1);
        // Its replica has the descriptor that the range has.
        let copy = |record: &TraceRecord| match &record.event {
            TraceEvent::RangeCreated {
                range: of,
                start,
                end,
                generation,
                voters,
                ..
            } if *of == range => Some(TraceEvent::RangeCreated {
                range,
                start: start.clone(),
                end: end.clone(),
                generation: *generation,
                voters: voters.clone(),
                cause: RangeCause::Snapshot,
                parent: None,
                floor_index: 0,
                floor_term: 0,
                incarnation: 7,
            }),
            _ => None,
        };
        let made = first
            .iter()
            .find_map(copy)
            .expect("the bootstrap makes range 2");
        let took = |ms, node| {
            let event = TraceEvent::RaftAppend {
                server: node,
                range,
                index: 1,
                entry_term: term,
                hash: 7,
            };
            record(ms, node, event)
        };
        let mut records = first.to_vec();
        let leads = TraceEvent::RaftLeader {
            server,
            range,
            term,
            last_index: 0,
        };
        let began = TraceEvent::RebalanceMove {
            range,
            from: 3,
            to: 4,
            phase: RebalancePhase::Began,
        };
        let accepted = TraceEvent::RaftChangeAccepted {
            range,
            voters: vec![1, 2, 4],
            applied: 0,
            term,
        };
        records.extend([
            record(1, 1, leads),
            took(2, 1),
            record(10, 1, TraceEvent::NodeAdded { node: 4 }),
            record(20, 1, began),
            record(21, 1, accepted),
            record(40, 4, made),
            took(50, 4),
        ]);
        if let Some(ms) = answer {
            let message = Message::AppendEntriesResponse {
                term,
                success: false,
                prev_index: 1,
                match_index: 0,
                hint: 1,
                echo: 1,
                local: 1,
                incarnation: 8,
                refused: false,
                reseeded: false,
            };
            let from = ananke_raft::ServerId(4);
            let payload = Frame { from, message }.encode();
            let (id, len) = (MessageId::new(1), payload.len());
            let (from, to) = (server_addr(4), server_addr(1));
            let sent = TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            };
            let dup = false;
            let there = TraceEvent::MessageDelivered {
                id,
                from,
                to,
                len,
                dup,
            };
            records.extend([record(ms - 1, 4, sent), record(ms, 1, there)]);
        }
        let caught_up = TraceEvent::RaftLearnerRound {
            range,
            learner: 4,
            from_index: 0,
            to_index: 1,
            ticks: 1,
            caught_up: true,
        };
        if round {
            records.push(record(1000, 1, caught_up));
        }
        let joint = TraceEvent::RaftConfig {
            server,
            range,
            index: 2,
            old: vec![1, 2, 3],
            new: vec![1, 2, 4],
            joint: true,
            learners: Vec::new(),
        };
        records.push(record(1000, 1, joint));
        records
    }

    /// A run of the sweep fails where a leader counts a new voter that has not caught up, or whose
    /// caught-up store it knows to be gone (check 13). No other check says a word of it, and the
    /// watch over the run does not ask. An answer that comes less than the margin before says
    /// nothing (D-237), so the answers are read, and at the time at which they were delivered.
    // D-239
    #[test]
    fn a_new_voter_that_has_not_caught_up_fails_the_run() {
        let mut report = crate::shard::run(0);
        // The checks about time are for a run whose nodes go on.
        report.checked.policy = moirae_sched::Policy::Pct { depth: 1 };
        report.driver = DriverStats::default();
        let bootstrap = |r: &&TraceRecord| {
            let cause = RangeCause::Bootstrap;
            matches!(&r.event, TraceEvent::RangeCreated { cause: of, .. } if *of == cause)
        };
        let mut first: Vec<TraceRecord> =
            report.records().iter().filter(bootstrap).cloned().collect();
        for one in &mut first {
            (one.at, one.decided) = (Instant::ZERO, Instant::ZERO);
        }
        let mut says = |round, answer| {
            report.checked.records = counted(&first, round, answer);
            report.check_counting()
        };
        let judged = |answers| IncomingJudged {
            voters: 1,
            gone_on: 0,
            answers,
        };
        assert_eq!(says(true, None), Ok(judged(0)));
        assert_eq!(says(true, Some(801)), Ok(judged(0)), "too late to count");
        let gone = says(true, Some(800)).expect_err("the store that took the log is gone");
        assert!(gone.contains("round target 1 was gone"), "{gone}");
        let hasty = says(false, None).expect_err("node 4 was given no round");
        assert!(
            hasty.contains("without a completed catch-up round"),
            "{hasty}"
        );
    }
}
