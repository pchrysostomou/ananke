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
use ananke_shard::movement::{MoveAttempt, MoveDriver, MoveStart, PATIENCE};

use super::*;
use crate::raft::Unheld;

/// The admin number that drawn move `i` binds, `MOVE_ADMIN + i`: past every action's number, and
/// short of the restart arm's.
const MOVE_ADMIN: u64 = 50;
/// The admin number that the split before drawn move `i` binds, `MOVE_SPLIT + i`.
const MOVE_SPLIT: u64 = 60;
/// The operators' client ids in requests, one for each drawn move.
const OPERATOR: u64 = 94 << 32;
/// How long an operator waits for an answer.
const ANSWER: Duration = Duration::from_millis(150);
/// The operator's pause between two looks, and before it asks again after a refusal.
const LOOKS: Duration = Duration::from_millis(40);
/// The most that [`MoveDriver::begin`] can take before it traces the move: four reads, each of
/// which may go without an answer.
pub(super) const BEGINNING: Duration = Duration::from_millis(600);
/// How long an operator that has asked for a split asks for the left half as it will be. A split
/// that has not taken effect by then was refused, or a fault holds it up.
// PROPOSED(D-253)
const SPLIT_WITHIN: Duration = Duration::from_secs(1);
/// How often an operator begins the same move: once, and once more if that came to nothing.
const BEGINNINGS: usize = 2;

/// Of so many seeds that move something, [`BACK`] draw a [`Kind::Back`], [`LOST`] a
/// [`Kind::LeaderLost`], [`SPLIT`] a [`Kind::AfterSplit`] and the rest a plain move.
const PARTS: u64 = 32;
/// See [`PARTS`].
const BACK: u64 = 4;
/// See [`PARTS`].
const LOST: u64 = 4;
/// See [`PARTS`].
const SPLIT: u64 = 8;
/// How long a [`Fault::CrashFeeding`] waits for its move's operator to send the change. Nothing
/// crashes after that.
pub(super) const SENT_WITHIN: Duration = Duration::from_millis(500);

/// What a drawn move does.
// D-239
// PROPOSED(D-253): the harder ones beside the plain move.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// One voter of the range that has the drawn key gives its place to a node that is none.
    Replace,
    /// [`Kind::Replace`], and once that is done the range goes back to the node that it left, which
    /// has deleted its replica by then (SHARD.md §7, step 5). The draw picks the voter that gives
    /// it the place. The first move comes in the first third of the faults' span, since a node
    /// deletes a replica only after a long silence (Q27).
    Back(u64),
    /// [`Kind::Replace`] under a fault of its own, [`Fault::CrashFeeding`]: the range's leader
    /// crashes while the node that comes catches up. The change is lost with it (D-032), and the
    /// operator begins the move again once its patience is over (D-234).
    LeaderLost,
    /// The operator splits the range that has the drawn key, at the key that the draw picks, and
    /// begins [`Kind::Replace`] on the left half at once. Its leader's log still has the split
    /// then, so the node that comes can be given a checkpoint from before it and apply it as no
    /// voter (D-228). Where that range has too few keys to split, the operator takes the next
    /// range that has enough. Where none has, the range with the drawn key moves as it is. The
    /// move comes in the first half of the faults' span: the driver splits ranges too, and leaves
    /// fewer and fewer that have enough keys.
    AfterSplit(u64),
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

/// The ordinary move of `seed` on `schedule`, and its stream behind the draws of that move.
fn plain(seed: u64, schedule: &Schedule) -> (Move, moirae_sched::Pcg32) {
    let mut moves = moirae_sched::stream(seed, "shard-moves");
    let span = u64::try_from(schedule.faults_span().as_millis()).expect("small");
    let drawn = Move {
        at: Duration::from_millis(moves.below(span.max(1))),
        kind: Kind::Replace,
        key: moves.below(KEYS),
        from: moves.below(1 << 16),
        to: moves.below(1 << 16),
    };
    (drawn, moves)
}

/// Puts the ordinary move of `seed` on `schedule`.
pub(super) fn draw_plain(seed: u64, schedule: &mut Schedule) {
    let (drawn, _) = plain(seed, schedule);
    schedule.moves.push(drawn);
}

/// Puts the move of `seed` on `schedule`: the ordinary one, or a harder one with its numbers.
// PROPOSED(D-253)
pub(super) fn draw(seed: u64, schedule: &mut Schedule) {
    let (mut drawn, mut moves) = plain(seed, schedule);
    let part = moves.below(PARTS);
    if part < BACK {
        drawn.at /= 3;
        drawn.kind = Kind::Back(moves.below(1 << 16));
    } else if part < BACK + LOST {
        drawn.kind = Kind::LeaderLost;
        drawn.at = crash_feeding(&mut moves, schedule);
    } else if part < BACK + LOST + SPLIT {
        drawn.at /= 2;
        drawn.kind = Kind::AfterSplit(moves.below(1 << 16));
    }
    schedule.moves.push(drawn);
}

/// Puts a [`Fault::CrashFeeding`] in the first half of `schedule`'s faults, where the operator has
/// time to begin the move again, and says when it begins. The driver's actions keep their times, as
/// they do for the other arms.
fn crash_feeding(moves: &mut moirae_sched::Pcg32, schedule: &mut Schedule) -> Duration {
    let half = schedule.faults.len() / 2;
    let i = usize::try_from(moves.below(half as u64 + 1)).expect("small");
    let mut ms = |lo: u64, hi: u64| Duration::from_millis(lo + moves.below(hi - lo + 1));
    // Half of the nodes that come have caught up 321 ms after the change was accepted, and 90 of
    // 100 after 599 ms.
    let after = ms(0, 250);
    let down = ms(50, 400);
    let quiet = ms(450, 700);
    let before = schedule.faults.iter().zip(&schedule.gaps).take(i);
    let at = before.map(|(fault, gap)| fault.length() + *gap).sum();
    schedule
        .faults
        .insert(i, Fault::CrashFeeding { after, down });
    schedule.gaps.insert(i, quiet);
    schedule.picks.insert(i, 0);
    at
}

/// `config` as a node of a run with a move has it: it names the bootstrap nodes and nobody else.
pub(super) fn without_joiners(mut config: ServerConfig) -> ServerConfig {
    config.servers.retain(|(id, _)| id.0 <= BOOTSTRAP);
    config
}

/// What came of a move that was not begun, since the operator has one of that range open. No server refused it:
/// nothing was sent.
// D-NNN
pub const OWN_OPEN: &str = "the operator has one open there";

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
    /// Whether this is the second move of a [`Kind::Back`], which has a record of its own.
    pub back: bool,
    /// The range that moved, the voter that went and the node that came, once they were read.
    pub what: Option<(u64, u64, u64)>,
    /// Each time that it was begun.
    pub attempts: Vec<Attempt>,
    /// How often each refusal came, by its name.
    pub refused: BTreeMap<&'static str, u64>,
    /// How often it was to begin while the operator had a move of that range open, the one beside a merge
    /// ([`OWN_OPEN`]). It looked again each time.
    // D-NNN
    pub own_open: u64,
    /// How it ended.
    pub last: Last,
}

impl Fate {
    fn of(drawn: Move, back: bool) -> Self {
        Self {
            drawn,
            back,
            what: None,
            attempts: Vec::new(),
            refused: BTreeMap::new(),
            own_open: 0,
            last: Last::Open,
        }
    }

    /// The draw of the voter that goes and the node that comes, where the range has a second move
    /// to make after this one.
    fn goes_back(&self) -> Option<(u64, u64)> {
        let over = matches!(self.last, Last::Done | Last::DoneLate) && !self.back;
        match (self.drawn.kind, self.what) {
            (Kind::Back(pick), Some((_, gone, _))) if over => Some((pick, gone)),
            _ => None,
        }
    }
}

/// The operator of drawn move `i`. It stops at `until`, the end of the driver's time on its clock,
/// on which the last fault heals at `heal`.
pub(super) async fn operate<E: Environment>(
    env: E,
    i: u64,
    drawn: Move,
    variants: RangeVariants,
    until: Instant,
    heal: Instant,
    stats: Driver,
) {
    let mut fate = Fate::of(drawn, false);
    let mut looked = drawn.key;
    let mut driver = match bound(&env, i, variants).await {
        Ok(driver) => driver,
        Err(why) => {
            fate.last = Last::Failed(why.to_string());
            let mut stats = lock(&stats);
            stats.moves.push(fate);
            stats.operating -= 1;
            return;
        }
    };
    let mut left = None;
    if let Kind::AfterSplit(pick) = drawn.kind {
        // A socket that fails here fails for the move as well, which says so.
        left = split_first(
            &env,
            i,
            &mut driver,
            (&drawn, pick),
            (until, heal),
            &mut looked,
            &stats,
        )
        .await
        .unwrap_or_default();
    }
    let mut back = None;
    loop {
        fate.last = carry_out(
            &env,
            &mut driver,
            until,
            &stats,
            &mut looked,
            &mut fate,
            (back, left.take()),
        )
        .await
        .unwrap_or_else(|why| Last::Failed(why.to_string()));
        back = fate.goes_back();
        lock(&stats).moves.push(fate);
        if back.is_none() {
            break;
        }
        fate = Fate::of(drawn, true);
    }
    lock(&stats).operating -= 1;
}

/// The left half of a split that the operator has asked for, as SHARD.md §5 says that the split
/// leaves it.
// PROPOSED(D-253)
struct LeftHalf {
    /// The parent's descriptor with the split's key for its end and the next generation. A split
    /// changes neither the range's id nor its voters. The range's leader is asked whether this
    /// holds before anything moves ([`MoveDriver::begin`]).
    descriptor: RangeDescriptor,
    /// How long the operator asks for it before it reads meta again, as after any other refusal.
    until: Instant,
}

/// Asks for a split of the range that has the key `looked`, or of the next one that has enough
/// keys, at the key that `pick` names among those that leave [`MIN_KEYS`] on each side. It leaves a
/// key of the left half in `looked` and says what the left half will be.
///
/// The leader compacts its log after a few entries more, and the node that comes gets a checkpoint
/// from before the split only until then. So the operator does first what takes time and does not
/// need the split: it registers the node that comes, which the parent's voters tell it. The split
/// is asked by a process of its own, the driver's asker, so every check of a split's asker holds
/// it too, and the move begins beside it.
// PROPOSED(D-253)
async fn split_first<E: Environment>(
    env: &E,
    i: u64,
    driver: &mut MoveDriver<E>,
    (drawn, pick): (&Move, u64),
    (until, heal): (Instant, Instant),
    looked: &mut u64,
    stats: &Driver,
) -> io::Result<Option<LeftHalf>> {
    let least = usize::try_from(MIN_KEYS).expect("small");
    let mut registered = None;
    // How many keys are in the ranges that were passed over.
    let mut passed = 0;
    let (descriptor, held) = loop {
        if env.clock().now() + BEGINNING + MOVE_BOUND > until {
            return Ok(None);
        }
        let Some(descriptor) = driver.range_for_key(key(*looked)).await? else {
            env.clock().sleep(LOOKS).await;
            continue;
        };
        let held: Vec<u64> = (0..KEYS)
            .filter(|&i| descriptor.contains(&user_key(&key(i))))
            .collect();
        if held.len() < 2 * least {
            passed += held.len() as u64;
            if passed >= KEYS {
                *looked = drawn.key;
                return Ok(None);
            }
            *looked = (held.last().unwrap_or(looked) + 1) % KEYS;
            continue;
        }
        let Some((_, to)) = resolved(drawn, None, &descriptor) else {
            return Ok(None);
        };
        if to.0 <= BOOTSTRAP || registered == Some(to) {
            break (descriptor, held);
        }
        if driver.register_node(to, server_addr(to.0)).await? {
            registered = Some(to);
        } else {
            env.clock().sleep(LOOKS).await;
        }
    };
    let cuts = &held[least..=held.len() - least];
    let cut = cuts[usize::try_from(pick).expect("small") % cuts.len()];
    *looked = held[0];
    {
        let mut stats = lock(stats);
        stats.splits_asked += 1;
        stats.outstanding += 1;
    }
    let asker = split_admin(
        env.clone(),
        MOVE_SPLIT + i,
        descriptor.voters[0].0,
        descriptor.range.get(),
        descriptor.generation,
        key(cut),
        stats.clone(),
        Duration::ZERO,
        heal,
    );
    env.spawn("move-split", asker);
    Ok(Some(LeftHalf {
        until: env.clock().now() + SPLIT_WITHIN,
        descriptor: RangeDescriptor {
            end: user_key(&key(cut)),
            generation: descriptor.generation + 1,
            ..descriptor
        },
    }))
}

/// The connection of drawn move `i`'s operator.
async fn bound<E: Environment>(
    env: &E,
    i: u64,
    variants: RangeVariants,
) -> io::Result<MoveDriver<E>> {
    let roots = (1..=BOOTSTRAP)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let driver = MoveDriver::bind(
        env.clone(),
        admin_addr(MOVE_ADMIN + i),
        OPERATOR | (i + 1),
        roots,
        ANSWER,
    )
    .await?;
    Ok(driver.with_variants(variants))
}

/// Begins a move as [`MoveDriver::begin`] does, or says `None` and sends nothing where the operator has one of
/// that range open.
///
/// The operator of a drawn move and the mover beside a merge live on one node, and the bound on a move takes a
/// node for one operator (`ananke_shard::invariants::Moves`). That is what an operator is: one hand that knows
/// what it has begun. So the two share [`DriverStats::moving`]. The look and the entry there are one step
/// before the first read, so of two that would begin at the same time one finds the range taken. A move that
/// did not begin gives it back here, and one that did gives it back with its end ([`look`]).
// D-NNN
pub(super) async fn begin_alone<E: Environment>(
    driver: &mut MoveDriver<E>,
    descriptor: &RangeDescriptor,
    (from, to): (ServerId, ServerId),
    stats: &Driver,
) -> io::Result<Option<MoveStart>> {
    let range = descriptor.range.get();
    if !lock(stats).moving.insert(range) {
        return Ok(None);
    }
    let start = driver.begin(descriptor, from, to, PATIENCE).await;
    if !matches!(start, Ok(MoveStart::Started(_))) {
        lock(stats).moving.remove(&range);
    }
    start.map(Some)
}

/// How the operator's move `attempt` of the range that `of` says stands ([`MoveDriver::poll`]). Once its end is
/// said the operator can begin another one of that range.
// D-NNN
pub(super) async fn look<E: Environment>(
    driver: &mut MoveDriver<E>,
    attempt: &mut MoveAttempt,
    of: &RangeDescriptor,
    stats: &Driver,
) -> io::Result<RebalancePhase> {
    let phase = driver.poll(attempt).await?;
    if phase != RebalancePhase::Began {
        lock(stats).moving.remove(&of.range.get());
    }
    Ok(phase)
}

/// Makes the move of `fate`: the drawn one, or the second of a [`Kind::Back`], which `back` names
/// by the draw of the voter that goes and the node that comes. `looked` is a key of the range, and
/// `left` is that range once a split that was asked for has taken effect. The node that comes to
/// `left` is registered already.
async fn carry_out<E: Environment>(
    env: &E,
    driver: &mut MoveDriver<E>,
    until: Instant,
    stats: &Driver,
    looked: &mut u64,
    fate: &mut Fate,
    (back, mut left): (Option<(u64, u64)>, Option<LeftHalf>),
) -> io::Result<Last> {
    let mut registered = left.is_some();
    loop {
        if env.clock().now() + BEGINNING + MOVE_BOUND > until {
            return Ok(Last::OutOfTime);
        }
        left = left.filter(|left| env.clock().now() < left.until);
        let read = match &left {
            Some(left) => Some(left.descriptor.clone()),
            None => driver.range_for_key(key(*looked)).await?,
        };
        let Some(descriptor) = read else {
            env.clock().sleep(LOOKS).await;
            continue;
        };
        let (from, to) = match fate.what {
            Some((_, from, to)) => (ServerId(from), ServerId(to)),
            None => {
                // The leader said that the first move is done, and meta may not have it yet.
                if back.is_some_and(|(_, gone)| descriptor.voters.contains(&ServerId(gone))) {
                    env.clock().sleep(LOOKS).await;
                    continue;
                }
                let Some((from, to)) = resolved(&fate.drawn, back, &descriptor) else {
                    return Ok(Last::Ineligible);
                };
                // The first of the clients' keys in the span is the left half's whatever splits
                // the range, so this reads the same range again.
                *looked = (0..KEYS)
                    .find(|&i| descriptor.contains(&user_key(&key(i))))
                    .unwrap_or(*looked);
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
        let Some(start) = begin_alone(driver, &descriptor, (from, to), stats).await? else {
            fate.own_open += 1;
            env.clock().sleep(LOOKS).await;
            continue;
        };
        let refusal = match start {
            MoveStart::Started(mut attempt) => {
                left = None;
                lock(stats).sent_to.get_or_insert(attempt.leader());
                fate.attempts.push(Attempt {
                    began: env.clock().now(),
                    ended: None,
                });
                let phase = loop {
                    match look(driver, &mut attempt, &descriptor, stats).await? {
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
        // The split has not taken effect yet, and the reads of the next try are the pause.
        if left.is_none() || refusal != "changed" {
            env.clock().sleep(LOOKS).await;
        }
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
    // A range that goes back has a second move to make once the first is done.
    let seconds = (report.driver.moves.iter()).filter(|fate| fate.goes_back().is_some());
    // So has a move that was made beside a merge, and that its operator left open.
    // D-NNN
    let beside = (report.driver.beside_merges.iter()).filter(|asked| asked.answer == merges::OPEN);
    let asked = report.schedule.moves.len() + seconds.count() + beside.count();
    let idle = asked.saturating_sub(ended + open.len());
    reasons.extend(std::iter::repeat_n(Unended::OutOfTime, idle));
    Ok(reasons)
}

/// The voter that goes and the node that comes, of the range that `descriptor` says. A second move
/// has them from `back`.
fn resolved(
    drawn: &Move,
    back: Option<(u64, u64)>,
    descriptor: &RangeDescriptor,
) -> Option<(ServerId, ServerId)> {
    let coming: Vec<ServerId> = (1..=NODES)
        .map(ServerId)
        .filter(|id| !descriptor.voters.contains(id))
        .collect();
    let of = |ids: &[ServerId], pick: u64| {
        let at = usize::try_from(pick).ok()?.checked_rem(ids.len())?;
        Some(ids[at])
    };
    match back {
        Some((pick, gone)) => Some((of(&descriptor.voters, pick)?, ServerId(gone))),
        None => Some((of(&descriptor.voters, drawn.from)?, of(&coming, drawn.to)?)),
    }
}

/// A range's first descriptor, as far as the trace has it: what any replica stated of it at the
/// lowest generation. Without a merge a range only shrinks, so no other statement is wider.
struct First {
    start: Bytes,
    end: Bytes,
    /// The end furthest to the right that any replica stated: a merge moves it there, and a split of the
    /// merged range cuts from that span.
    // D-NNN
    widest: Bytes,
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
    placements_with(records, &[])
}

/// [`placements`], where an operator sent `changes` to the ranges themselves: when each went out first, the
/// range, and the node that it brings. No driver of moves had a part in them, so the trace has no
/// [`TraceEvent::RebalanceMove`] of one. It explains what the node holds as a move that began then does.
///
/// # Errors
///
/// As [`placements`].
// D-NNN
pub fn placements_with(
    records: &[TraceRecord],
    changes: &[(Instant, u64, u64)],
) -> Result<(), String> {
    let mut first: BTreeMap<u64, First> = BTreeMap::new();
    let mut registered: BTreeSet<u64> = BTreeSet::new();
    // Where in the trace the first move that explains it began.
    let mut placed: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    let mut moved: Vec<(usize, u64, u64)> = (changes.iter())
        .map(|&(sent, range, to)| (records.partition_point(|one| one.at < sent), range, to))
        .collect();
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
                let before = first.get(range).map(|at| at.widest.clone());
                let widest = before.map_or_else(|| end.clone(), |before| before.max(end.clone()));
                if lower {
                    first.insert(
                        *range,
                        First {
                            start: start.clone(),
                            end: end.clone(),
                            widest,
                            generation: *generation,
                            voters: voters.clone(),
                        },
                    );
                } else if let Some(at) = first.get_mut(range) {
                    at.widest = widest;
                }
            }
            _ => {}
        }
    }
    moved.sort_unstable();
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
                .filter(|(_, wider)| own.end <= wider.widest)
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

    /// A change that an operator sent to the range itself explains what the node holds, as a move does, from
    /// the instant on at which it was sent, and for its own range and node alone.
    // D-NNN
    #[test]
    fn a_change_that_no_driver_made_explains_what_its_node_holds() {
        let mut none = moved();
        none.remove(2);
        let sent = |ms: u64| Instant::ZERO + Duration::from_millis(ms);
        assert!(placements(&none).is_err());
        assert_eq!(placements_with(&none, &[(sent(20), 2, 4)]), Ok(()));
        for other in [(sent(20), 2, 5), (sent(20), 7, 4), (sent(5_000), 2, 4)] {
            assert!(placements_with(&none, &[other]).is_err(), "{other:?}");
        }
        // Beside a move that began later, the change counts from when it was sent.
        let mut both = moved();
        both.insert(2, placeholder(15, 4, 2));
        assert!(placements(&both).is_err());
        assert_eq!(placements_with(&both, &[(sent(12), 2, 4)]), Ok(()));
    }

    /// A merge moves the end of a range to the right, and a split of what came of it cuts the range again. So a
    /// half of what the merge brought is explained by the move of the range that took it in, which stated a
    /// shorter span before the merge and has one again. A range beyond every end that this one stated is not.
    // D-NNN
    #[test]
    fn a_half_of_what_a_merge_brought_is_explained_by_the_move_of_the_range_that_took_it_in() {
        let voters = [1, 2, 4];
        let mut records = moved();
        records[0] = stated(0, 1, 2, (0, 8), &[1, 2, 3]);
        records[4] = stated(100, 4, 2, (0, 8), &voters);
        records.extend([
            stated(200, 4, 2, (0, 14), &voters),
            stated(300, 4, 2, (0, 11), &voters),
            stated(310, 4, 7, (11, 14), &voters),
        ]);
        assert_eq!(placements(&records), Ok(()));
        records.push(stated(320, 4, 9, (14, 16), &voters));
        let why = placements(&records).expect_err("range 2 never had that span");
        assert!(
            why.contains("range 9 has node 4 among its first voters"),
            "{why}"
        );
    }

    /// A change that its range refused explains nothing, so a node that comes all the same is found. It
    /// explains what the node holds wherever the range may have taken it.
    // D-NNN
    #[test]
    fn a_change_that_its_range_refused_explains_no_joiner() {
        let sent = Instant::ZERO + Duration::from_millis(1_020);
        let own = |range: u64| RangeDescriptor {
            range: RangeId(range),
            start: user_key(&key(0)),
            end: user_key(&key(16)),
            generation: 2,
            voters: [1, 2, 3].map(ServerId).to_vec(),
            state: RangeState::Live,
            since: 0,
        };
        let names = |ranges: &[u64]| {
            let descriptors = ranges.iter().map(|range| own(*range).encode()).collect();
            Some(Reply::RangeMismatch { descriptors })
        };
        let refusal = || Some(Reply::Outcome(Outcome::Refused(SplitRefusal::NotLive)));
        let nobody = || Some(Reply::NotLeader { leader: None });
        let done = || Some(Reply::Outcome(Outcome::Done));
        // Node 4 comes to range 2 ten milliseconds behind the change, and no move brings it. All this is a second
        // into the run, so that no clock of it is behind so far that it still shows zero.
        let mut report = crate::shard::run(0);
        let clock = &report.checked.run;
        let sent = (clock.node_time(report.admin, sent)).expect("a node of the run");
        let mut records: Vec<TraceRecord> = (1..=BOOTSTRAP)
            .flat_map(|node| {
                [ROOT_RANGE, META_RANGE, FIRST_RANGE].map(|range| {
                    let mut one = created(0, node, &[1, 2, 3]);
                    let TraceEvent::RangeCreated { range: of, .. } = &mut one.event else {
                        unreachable!("made so")
                    };
                    *of = range;
                    one
                })
            })
            .collect();
        records.push(record(1_010, 1, TraceEvent::NodeAdded { node: 4 }));
        let (asker, server) = (admin_addr(80), server_addr(1));
        let change = TraceEvent::MessageSent {
            id: MessageId::new(76),
            from: asker,
            to: server,
            payload: Bytes::new().into(),
        };
        records.push(TraceRecord {
            node: Some(report.admin),
            ..record(1_020, 1, change)
        });
        records.push(placeholder(1_030, 4, 2));
        let mut shape = |heard: &[Option<Reply>], extra: Option<TraceRecord>| {
            report.driver.beside_merges = vec![merges::Asked {
                drawn: merges::Beside {
                    right: true,
                    after: Duration::ZERO,
                    what: merges::What::Change(0),
                },
                range: 2,
                answer: "",
                changed: Some(merges::Changed {
                    sent,
                    to: 4,
                    from: admin_addr(80),
                    heard: heard.to_vec(),
                }),
            }];
            let mut all = records.clone();
            all.extend(extra);
            all.sort_by_key(|record| record.at);
            report.checked.records = all.into();
            report.shape()
        };
        // It said no, and every request before that was answered.
        for heard in [
            vec![refusal()],
            vec![names(&[2])],
            vec![names(&[7, 2])],
            vec![nobody(), names(&[]), nobody(), names(&[2])],
        ] {
            let why = shape(&heard, None).expect_err("the range refused it");
            assert!(why.contains("made a placeholder of range 2"), "{why}");
        }
        // It took the change, or it may have.
        for heard in [
            vec![done()],
            vec![None, names(&[2])],
            vec![nobody(), None, refusal()],
            vec![nobody(), None],
            vec![nobody()],
            // Servers that hold none of the range speak for themselves alone.
            vec![names(&[])],
            vec![names(&[7])],
            // The socket failed.
            vec![],
        ] {
            assert_eq!(shape(&heard, None), Ok(()), "{heard:?}");
        }
        // The network brought one message of the two twice.
        let twice = |ms: u64, from: SocketAddr, to: SocketAddr, dup: bool| {
            let (id, len) = (MessageId::new(77), 9);
            Some(record(
                ms,
                1,
                TraceEvent::MessageDelivered {
                    id,
                    from,
                    to,
                    len,
                    dup,
                },
            ))
        };
        for (from, to) in [(asker, server), (server, asker)] {
            assert_eq!(shape(&[names(&[2])], twice(1_029, from, to, true)), Ok(()));
            // A first copy, one from before the change, and one between two others say nothing of it.
            for other in [
                twice(1_029, from, to, false),
                twice(1_019, from, to, true),
                twice(1_029, server_addr(2), server, true),
            ] {
                shape(&[names(&[2])], other).expect_err("the range refused it");
            }
        }
    }

    /// A change beside a merge has its time from the operator's clock, and the trace has the true one. So it stands
    /// where that clock showed the time: ahead of what it brought, and behind what was there before it.
    // D-NNN
    #[test]
    fn a_change_beside_a_merge_stands_where_its_operators_clock_showed_the_time() {
        let records: Vec<TraceRecord> = [10, 25, 30, 60].map(|ms| placeholder(ms, 4, 2)).into();
        let ms = |ms: u64| Instant::from_nanos(ms * 1_000_000);
        let stands = |sent: u64, ahead: u64, behind: u64| {
            let asked = merges::Asked {
                drawn: merges::Beside {
                    right: true,
                    after: Duration::ZERO,
                    what: merges::What::Change(0),
                },
                range: 2,
                answer: "done",
                changed: Some(merges::Changed {
                    sent: ms(sent),
                    to: 4,
                    from: admin_addr(80),
                    heard: vec![Some(Reply::Outcome(Outcome::Done))],
                }),
            };
            let read =
                |at: Instant| at + Duration::from_millis(ahead) - Duration::from_millis(behind);
            asked.may_have_taken(&records, read)
        };
        assert_eq!(stands(25, 0, 0), Some((ms(25), 2, 4)), "a true clock");
        assert_eq!(stands(65, 40, 0), Some((ms(25), 2, 4)), "40 ms ahead");
        assert_eq!(stands(17, 0, 8), Some((ms(25), 2, 4)), "8 ms behind");
    }

    /// Both movers of the driver's node set out at once to move range 20 from node 1 to node 4, and nobody answers
    /// them. The operator has a move of the ranges `open` open. What each came to, how many messages went out,
    /// and which ranges are taken at the end.
    fn both_set_out(open: &[u64]) -> (Fate, &'static str, usize, BTreeSet<u64>) {
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let own = RangeDescriptor {
            range: RangeId(20),
            start: user_key(&key(0)),
            end: user_key(&key(9)),
            generation: 3,
            voters: (1..=BOOTSTRAP).map(ServerId).collect(),
            state: RangeState::Live,
            since: 0,
        };
        let stats: Driver = Arc::default();
        lock(&stats).moving.extend(open);
        let until = Instant::ZERO + MOVE_BOUND + BEGINNING + Duration::from_secs(1);
        let correct = RangeVariants::correct();
        let drawn = Move {
            at: Duration::ZERO,
            kind: Kind::Replace,
            key: 0,
            from: 0,
            to: 0,
        };
        let fate = Arc::new(Mutex::new(Fate::of(drawn, false)));
        let beside = Arc::new(Mutex::new("still at work"));
        let (env, share, of, said) = (sim.env(node), stats.clone(), own.clone(), fate.clone());
        sim.env(node).spawn("the drawn mover", async move {
            let mut driver = bound(&env, 0, correct).await.expect("bound");
            let (mut looked, mut fate) = (0, Fate::of(drawn, false));
            let left = LeftHalf {
                descriptor: of,
                until,
            };
            let what = (None, Some(left));
            let last = carry_out(
                &env,
                &mut driver,
                until,
                &share,
                &mut looked,
                &mut fate,
                what,
            );
            fate.last = last.await.expect("a socket");
            *lock(&said) = fate;
        });
        let (env, share, said) = (sim.env(node), stats.clone(), beside.clone());
        sim.env(node).spawn("the mover beside a merge", async move {
            let parties = (ServerId(1), ServerId(4));
            let came = merges::moved(&env, 0, &own, parties, (correct, until), &share);
            *lock(&said) = came.await.expect("a socket");
        });
        sim.run_until(until);
        let sent = |record: &&TraceRecord| matches!(record.event, TraceEvent::MessageSent { .. });
        let sent = sim.trace_from(0).iter().filter(sent).count();
        let (fate, beside) = (lock(&fate).clone(), *lock(&beside));
        let taken = lock(&stats).moving.clone();
        (fate, beside, sent, taken)
    }

    /// An operator knows what it has begun: the two movers of its node have one move of a range open between them.
    /// Neither calls the other's a refusal, since no server was asked.
    // D-NNN
    #[test]
    fn an_operator_begins_no_move_of_a_range_on_which_it_has_one_open() {
        let (fate, beside, sent, taken) = both_set_out(&[20]);
        assert_eq!(beside, OWN_OPEN);
        assert!(fate.own_open > 1, "the drawn one looks again: {fate:?}");
        assert!(fate.refused.is_empty(), "nobody refused it: {fate:?}");
        assert_eq!(fate.last, Last::OutOfTime);
        assert_eq!((sent, taken), (0, BTreeSet::from([20])), "none is begun");
        // One of another range holds up neither, and a move that did not begin leaves its range free.
        let (fate, beside, sent, taken) = both_set_out(&[21]);
        assert!(sent > 0);
        assert_eq!(taken, BTreeSet::from([21]), "each gave its range back");
        // The two set out for the same range at the same time, and one of them finds it taken.
        let held_up = (beside == OWN_OPEN, fate.own_open > 0);
        assert!(
            held_up.0 != held_up.1,
            "one of two that begin at once finds the range taken: {beside}, {fate:?}"
        );
        assert!(fate.refused.contains_key("unavailable"), "{fate:?}");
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
            last,
            ..Fate::of(drawn, false)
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
        report.checked.records = moved_with(&[1, 2, 3]).into();
        // Node 3 is a voter of the range as the move begins, and node 5 has nothing to do with it.
        let returns = [back(1_000, 3), back(2_000, 5)];
        report.checked.records = report
            .checked
            .records
            .with(|records| records.extend(returns));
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
        report.checked.records = report
            .checked
            .records
            .with(|records| records.push(record(500, 1, refused(1))));
        assert!(report.moves_without_an_end().is_err());
        report.checked.records = report
            .checked
            .records
            .with(|records| records.push(record(500, 2, refused(2))));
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
        report.checked.records = report
            .checked
            .records
            .with(|records| records.push(record(3_000, 2, recovered)));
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
        report.checked.records = records.into();
        report.driver.moves = vec![fate(Last::Done)];
        assert_eq!(report.moves_without_an_end(), Ok(Vec::new()));
        report.checked.records = ananke_env::sim::Trace::default();
        report.driver.moves = vec![fate(Last::OutOfTime)];
        assert_eq!(report.moves_without_an_end(), Ok(vec![Unended::OutOfTime]));
        // One that is still at work when the run is over has said nothing at all.
        report.driver.moves.clear();
        assert_eq!(report.moves_without_an_end(), Ok(vec![Unended::OutOfTime]));
        // A range that goes back has a second move to make, and only once the first is done.
        let mut first = fate(Last::Abandoned);
        first.drawn.kind = Kind::Back(0);
        first.what = Some((2, 3, 4));
        report.driver.moves = vec![first.clone()];
        assert_eq!(report.moves_without_an_end(), Ok(Vec::new()));
        first.last = Last::DoneLate;
        report.driver.moves = vec![first.clone()];
        assert_eq!(report.moves_without_an_end(), Ok(vec![Unended::OutOfTime]));
        first.back = true;
        report.driver.moves.push(first);
        assert_eq!(report.moves_without_an_end(), Ok(Vec::new()));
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
            report.checked.records = moved_with(holders).into();
            report.checked.ended = late;
            let said = report.moves_without_an_end().expect_err("two can elect");
            assert!(said.contains("the move of range 2 from node 3"), "{said}");
            assert!(report.moves_let_go().is_err(), "{holders:?}");
        }
        for holder in 1..=3 {
            report.checked.records = moved_with(&[holder]).into();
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
            report.checked.records = report.checked.records.with(|records| records.push(given));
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
            report.checked.records = [moved_with(&[holder]), calls.to_vec()].concat().into();
            let named = report.ranges_nobody_can_lead();
            assert_eq!(named, BTreeMap::from([(2, 2)]), "node {holder}");
        }
        for holders in [[1, 2], [1, 3], [2, 3]] {
            report.checked.records = [moved_with(&holders), calls.to_vec()].concat().into();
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
        report.checked.records = moved_with(&[1, 2, 3]).into();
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
        report.checked.records = report
            .checked
            .records
            .with(|records| records.extend(events));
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
        report.checked.records = report
            .checked
            .records
            .with(|records| records.push(recovered));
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
    /// that took the entry answers the leader, and that reaches it at `answer` ms.
    fn counted(round: bool, answer: Option<u64>) -> Vec<TraceRecord> {
        let (server, range, term) = (1, SINGLE_GROUP, 1);
        let made = |ms, node, range, cause, incarnation| {
            let event = TraceEvent::RangeCreated {
                range,
                start: user_key(&key(0)),
                end: user_key(&key(16)),
                generation: 1,
                voters: vec![1, 2, 3],
                cause,
                parent: None,
                floor_index: 0,
                floor_term: 0,
                incarnation,
            };
            record(ms, node, event)
        };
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
        let mut records: Vec<TraceRecord> = (1..=3)
            .map(|node| made(0, node, range, RangeCause::Bootstrap, 1))
            .collect();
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
            made(40, 4, range, RangeCause::Snapshot, 7),
            took(50, 4),
        ]);
        if let Some(ms) = answer {
            records.push(made(ms - 2, 4, range, RangeCause::Snapshot, 8));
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
                payload: payload.into(),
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

    /// The verdict of the sweep asks check 13. A run passes as it is, and fails once no record says
    /// that the node which came had caught up. No other check of the sweep reads those records.
    // D-239
    #[test]
    fn a_new_voter_without_a_catch_up_round_fails_the_run() {
        let judged = |report: &Report| {
            let judged = report.check_counting();
            judged.expect("the run is correct as it is")
        };
        let mut runs = (0..20).map(crate::shard::run);
        let mut report = runs
            .find(|report| {
                let judged = judged(report);
                judged.voters > 0 && judged.answers > 0
            })
            .expect("one of twenty seeds counts a new voter by its answers");
        let done = |record: &TraceRecord| {
            let event = &record.event;
            matches!(event, TraceEvent::RaftLearnerRound { caught_up, .. } if *caught_up)
        };
        report.checked.records = report
            .checked
            .records
            .with(|records| records.retain(|record| !done(record)));
        let hasty = report.check().expect_err("nobody has caught up");
        let words = "without a completed catch-up round";
        assert!(hasty.contains(words), "{hasty}");
    }

    /// The sweep's check 13 names a leader that counts a new voter without a round, or whose
    /// caught-up store it knows to be gone. An answer that comes less than the margin before says
    /// nothing (D-237), so the answers are read, and at the time at which they were delivered.
    // D-239
    #[test]
    fn a_leader_that_counts_a_voter_whose_store_is_gone_is_named() {
        let mut report = crate::shard::run(0);
        let mut says = |round, answer| {
            report.checked.records = counted(round, answer).into();
            report.new_voters()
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
