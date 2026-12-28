//! The merges that the sharded sweep draws, and the operator that asks for one (SHARD.md §6, §10;
//! §12, Stage E).
//!
//! **What is drawn.** One in [`ONE_IN`] of the seeds that draw a shape draws one merge too, from the
//! stream `shard-merges`: an instant in the faults' span and a number that names two neighbours. On
//! some of these seeds the stream `shard-merge-changes` draws a change of voters or a split beside it. The
//! change puts another node in the place of one voter, so it never leaves a range with fewer voters.
//! What the numbers name is read when the merge fires, so no draw depends on what the run did (D-031).
//! [`Schedule::without_merges`] is the schedule without them, and every seed that was pinned before the
//! sweep merged anything runs that one.
//!
//! **The order of the bounds.** After the last heal each key has to take a write within two seconds, and
//! while a merge goes on the right range takes none. A freeze can be longer than those two seconds where a
//! leader is lost. So the last request falls [`OVER_WITHIN`] before the last heal at the latest, and what
//! it begins is over by then. The bound on the write stays as it is, and no time is taken out of it. A seed
//! whose faults leave no room for that draws no merge ([`Schedule::merges_end_before_the_heal`]).
//!
//! That is the draw's half. The run has a half of its own: what is frozen when the last fault heals, or
//! freezes after that, is free again or merged [`FREE_WITHIN`] of that heal ([`over_after_the_heal`]). That
//! counts by the clock of the frozen range's leader where it is slow, as the write bound counts by the one
//! that its range needs (`sim/raft/slow_clock.rs`), and the run goes on until the time is over. A key that is
//! frozen after the last heal is owed its write from the thaw on.
//! Nobody can write to a range that stays frozen. The write bound cannot say so, for it reads the clients'
//! history, and a write that no leader proposed is not in it (ananke#197).
//!
//! **What the operator does.** It has no word from the trace, as the moves' operator has none. It reads the
//! ranges from the meta range until there are two, and takes the first pair from the drawn one on whose
//! voters agree: other pairs are refused. It asks the left one's leader for the merge. A request that nobody
//! answers goes to the next voter under the same number, which begins one attempt at most (D-249). After a
//! refusal that is not final it asks again under a new number. Once an attempt has begun it only reads, and
//! a read begins nothing, until the left range says how the attempt ended. An attempt that was given up is
//! asked for once more.
// D-280

use std::io;

use ananke_env::RebalancePhase;
use ananke_shard::movement::{MoveDriver, MoveStart};

use super::*;
use crate::raft::slow_clock::{Late, Owed, first_of};

/// The admin number under which drawn merge `i`'s operator reads the meta range, `MERGE_READS + i`: past
/// the moves' numbers, and short of the restart arm's.
const MERGE_READS: u64 = 70;
/// The admin number under which it asks for the merge.
const MERGE_ASKS: u64 = 75;
/// The admin number of the change or the split beside it.
const MERGE_BESIDE: u64 = 80;
/// The admin number of the moves' driver that makes such a change of a range that is live.
const MERGE_MOVES: u64 = 85;
/// The client ids of the four, one for each drawn merge.
const LOOKER: u64 = 93 << 32;
/// See [`LOOKER`].
const MERGER: u64 = 92 << 32;
/// See [`LOOKER`].
const BESIDER: u64 = 91 << 32;
/// See [`LOOKER`].
const MOVER: u64 = 90 << 32;
/// How long the operator waits for an answer to a read.
const ANSWER: Duration = Duration::from_millis(150);
/// How long it waits for the answer to its request, which comes once the entry that begins the attempt has
/// applied.
const BEGUN_WITHIN: Duration = Duration::from_millis(400);
/// Its pause between two looks, and before it asks again after a refusal.
const LOOKS: Duration = Duration::from_millis(40);
/// How often it asks for the same merge: once, and once more if that attempt was given up.
const BEGINNINGS: usize = 2;
/// How often a change or a split beside the merge is sent.
const BESIDE_TRIES: usize = 6;
/// What came of a move beside a merge that has no end when its operator stops.
pub(super) const OPEN: &str = "open";

/// Of so many seeds that draw a shape, one asks for a merge.
pub const ONE_IN: u64 = 2;
/// Of so many seeds that ask for a merge, one asks for a change or a split beside it.
const BESIDE_ONE_IN: u64 = 2;
/// The latest that a change or a split comes after its attempt has begun.
const BESIDE_AFTER: u64 = 250;
/// The operator begins in the first of so many parts of its time, and has the others to find two ranges and
/// an answer.
// D-280
const EARLY: u64 = 2;
/// From the last request of an operator to the last heal, at the least: the time in which what that request
/// begins is over.
// D-280: the longest attempt of seeds 0 to 999 took 2.08 s from its first entry to the end of the freeze. That
// and a quarter of it, and the time that a request waits, are 3 s.
pub const OVER_WITHIN: Duration = Duration::from_secs(4);

/// From the last heal to the end of the last freeze, at the most ([`over_after_the_heal`]). The left range's
/// leader waits a second by its own clock before it gives the merge up, and the frozen range's leader as long by
/// its own, from its election on, before it asks what became of it. So this is time by the clock of the one that
/// has to act. The two seconds in which each key has to take a write do not count for a key while it is frozen,
/// and begin at the thaw.
// D-280: measured on 1,000 seeds, with the last heal moved to the worst moment. With each merge given up at its
// freeze and the node that leads both ranges down as the last fault heals the longest freeze ended 2.04 s after
// the heal, by the clock that it needs: elections, the second of the wait and the ask. Where the attempt went on
// and its leader was lost behind the freeze it was 2.25 s, on a seed where two of the frozen range's three
// voters held no replica of it at the heal (52296561539). This is a quarter more. As the sweep draws its merges
// no freeze of seeds 0 to 999 outlasts the last heal.
pub const FREE_WITHIN: Duration = Duration::from_millis(2820);

/// One drawn merge, as numbers that the operator reads when it fires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Merge {
    /// When its operator begins, after the faults begin.
    pub at: Duration,
    /// When it sends no request any more, after the faults begin.
    pub last: Duration,
    /// The draw that picks the two neighbours among those that the operator finds.
    pub pair: u64,
    /// What is asked of one of the two while the first attempt runs.
    pub beside: Option<Beside>,
}

/// A change of voters or a split that is sent to one of the two ranges while the attempt runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Beside {
    /// Whether it goes to the right range, and not to the left one.
    pub right: bool,
    /// How long after the operator heard that the attempt has begun.
    pub after: Duration,
    /// What is asked.
    pub what: What,
}

/// See [`Beside`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum What {
    /// The draw picks a voter that goes, and the node that takes its place.
    Change(u64),
    /// The range is split at the key that the draw picks.
    Split(u64),
}

/// Puts the merge of `seed` on `schedule`, if the seed asks for one and there is room for it.
pub(super) fn draw(seed: u64, schedule: &mut Schedule) {
    let mut merges = moirae_sched::stream(seed, "shard-merges");
    if merges.below(ONE_IN) != 0 {
        return;
    }
    let Some(last) = schedule.last_heal().checked_sub(OVER_WITHIN) else {
        return;
    };
    let room = u64::try_from(last.as_millis()).expect("small");
    schedule.merges.push(Merge {
        at: Duration::from_millis(merges.below((room / EARLY).max(1))),
        last,
        pair: merges.below(1 << 16),
        beside: beside(seed),
    });
    assert!(
        schedule.merges_end_before_the_heal(),
        "seed {seed} draws a merge whose freeze can outlast the last fault"
    );
}

/// What `seed` asks for beside its merge.
fn beside(seed: u64) -> Option<Beside> {
    let mut changes = moirae_sched::stream(seed, "shard-merge-changes");
    let draws = changes.below(BESIDE_ONE_IN) == 0;
    let right = changes.below(2) == 1;
    let after = Duration::from_millis(changes.below(BESIDE_AFTER + 1));
    let (split, pick) = (changes.below(2) == 1, changes.below(1 << 16));
    let what = if split { What::Split } else { What::Change };
    draws.then(|| Beside {
        right,
        after,
        what: what(pick),
    })
}

/// How a drawn merge ended, as its operator has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Last {
    /// The left range holds the right one's keys.
    Merged,
    /// The pair cannot merge as it stands: the refusal's name.
    Refused(&'static str),
    /// Each attempt was given up, or there was no time to ask again after one that was.
    GivenUp,
    /// The time for requests was over before an attempt began.
    OutOfTime,
    /// The operator's time was up before anybody told it how its attempt ended.
    NotKnown,
    /// The operator's socket failed, or what it read did not decode.
    Failed(String),
}

/// One attempt of the operator, on its clock.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attempt {
    /// When the request that began it was sent for the first time.
    pub asked: Instant,
    /// When the operator heard that it has begun.
    pub began: Instant,
    /// When it heard how it ended, and whether the two ranges are one.
    pub ended: Option<(Instant, bool)>,
}

/// What became of one drawn merge, as its operator saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fate {
    /// The merge that was drawn.
    pub drawn: Merge,
    /// The two ranges, once they were read.
    pub pair: Option<(u64, u64)>,
    /// How many requests were sent, copies with them.
    pub requests: u64,
    /// How many of those went out under the number of the one before.
    pub repeated: u64,
    /// Each attempt that it heard to begin.
    pub attempts: Vec<Attempt>,
    /// How often each refusal came, by its name.
    pub refused: BTreeMap<&'static str, u64>,
    /// How it ended.
    pub last: Last,
}

/// What came of a change or a split beside a merge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Asked {
    /// What was drawn.
    pub drawn: Beside,
    /// The range that it was sent to.
    pub range: u64,
    /// The answer: `done`, a refusal's name, or why there is none.
    pub answer: &'static str,
    /// The change that was sent to a range that merged or was frozen.
    pub changed: Option<Changed>,
}

/// A change of voters that went to a range that merged or was frozen.
///
/// It is no move of the moves' driver, so no `RebalanceMove` names it. A range that is done with its merge
/// when the change comes takes it, and then the change explains what its node holds
/// ([`moves::placements_with`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Changed {
    /// When it went out first, on its operator's clock.
    pub sent: Instant,
    /// The node that it brings.
    pub to: u64,
    /// The socket that it went out from. From `sent` on, nothing else does.
    pub from: SocketAddr,
    /// What each of its requests heard, in their order, and `None` for one that had no answer in time.
    pub heard: Vec<Option<Reply>>,
}

impl Asked {
    /// The change that this range may have taken: when it went out first, the range, and the node that it
    /// brings. `read` says what the operator's clock showed at a time of the trace. The change has its time from
    /// that clock, and the answer has the trace's.
    ///
    /// There is none where the range said no: the last answer is a refusal or a mismatch that names the
    /// range, and every request before it was answered too. A server that answers so has taken nothing
    /// (SHARD.md §6), and one that takes the change all the same is wrong. A request without an answer may
    /// have been taken. So may one where the network brought a message of the two twice: the second copy of
    /// a request can come when the range is free again, and that of an answer can pass for the next one's.
    // D-280
    pub(crate) fn may_have_taken(
        &self,
        records: &[TraceRecord],
        read: impl Fn(Instant) -> Instant,
    ) -> Option<(Instant, u64, u64)> {
        let changed = self.changed.as_ref()?;
        // The request itself is on the trace at the moment that this finds, or behind it.
        let first = records.partition_point(|record| read(record.at) < changed.sent);
        let sent = records.get(first).map_or(changed.sent, |record| record.at);
        let names = |one: &Bytes| {
            RangeDescriptor::decode(one.clone()).is_ok_and(|one| one.range.get() == self.range)
        };
        let refused = match changed.heard.last() {
            Some(Some(Reply::Outcome(Outcome::Refused(_)))) => true,
            Some(Some(Reply::RangeMismatch { descriptors })) => descriptors.iter().any(names),
            _ => false,
        };
        let twice = |record: &TraceRecord| {
            record.at >= sent
                && matches!(&record.event, TraceEvent::MessageDelivered { from, to, dup: true, .. }
                    if [from, to].contains(&&changed.from))
        };
        let answered = changed.heard.iter().all(Option::is_some);
        let took_nothing = refused && answered && !records.iter().any(twice);
        (!took_nothing).then_some((sent, self.range, changed.to))
    }
}

/// What an answer to a request for a merge says.
enum Heard {
    /// The attempt has begun, or is over already.
    Begun,
    /// Another server leads, if one is known.
    Elsewhere(Option<ServerId>),
    /// Nothing began, and a new request can fare better.
    Again(&'static str),
    /// The two are no neighbours any more.
    Another,
    /// Nothing will come of this pair.
    Never(&'static str),
}

/// The operator of drawn merge `i`. It sends no request from `last` on, and stops at `until`, the end of the
/// driver's time, both on its clock.
pub(super) async fn operate<E: Environment>(
    env: E,
    i: u64,
    drawn: Merge,
    variants: RangeVariants,
    (last, until): (Instant, Instant),
    stats: Driver,
) {
    let mut fate = Fate {
        drawn,
        pair: None,
        requests: 0,
        repeated: 0,
        attempts: Vec::new(),
        refused: BTreeMap::new(),
        last: Last::NotKnown,
    };
    fate.last = work(&env, i, variants, (last, until), &mut fate, &stats)
        .await
        .unwrap_or_else(|why| Last::Failed(why.to_string()));
    let mut stats = lock(&stats);
    stats.merges.push(fate);
    stats.operating -= 1;
}

/// [`operate`] until it knows how the drawn merge ended.
async fn work<E: Environment>(
    env: &E,
    i: u64,
    variants: RangeVariants,
    (last, until): (Instant, Instant),
    fate: &mut Fate,
    stats: &Driver,
) -> io::Result<Last> {
    let roots = (1..=BOOTSTRAP)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let reads = admin_addr(MERGE_READS + i);
    let meta = MoveDriver::bind(env.clone(), reads, LOOKER | (i + 1), roots, ANSWER).await?;
    let mut meta = meta.with_variants(variants);
    let sock = env.net().bind(admin_addr(MERGE_ASKS + i)).await?;
    let mut line = Line {
        process: MERGER | (i + 1),
        seq: 0,
        target: ServerId(1),
    };
    loop {
        let Some((left, right)) = neighbours(env, &mut meta, fate.drawn.pair, last).await? else {
            return Ok(ended_unasked(fate));
        };
        fate.pair = Some((left.range.get(), right.range.get()));
        // The node that a change beside the merge brings is registered before the merge is asked for: that
        // takes time, and a freeze is short.
        if let Some(Beside {
            right: of_right,
            what: What::Change(pick),
            ..
        }) = fate.drawn.beside
            && let Some((_, to)) = replaced(if of_right { &right } else { &left }, pick)
        {
            while to.0 > BOOTSTRAP
                && env.clock().now() < last
                && !meta.register_node(to, server_addr(to.0)).await?
            {
                env.clock().sleep(LOOKS).await;
            }
        }
        line.target = left.voters[0];
        // One request after the other for this pair, until an attempt has begun.
        let mut asked: Option<Instant> = None;
        let begun = loop {
            let now = env.clock().now();
            if now >= last {
                return Ok(ended_unasked(fate));
            }
            fate.repeated += u64::from(asked.is_some());
            if asked.is_none() {
                line.seq += 1;
            }
            let sent = *asked.get_or_insert(now);
            fate.requests += 1;
            let request = Command::RequestMerge {
                right: right.range.get(),
            };
            let answer = line.ask(env, &sock, &left, request, BEGUN_WITHIN).await?;
            match answer.map_or(Heard::Elsewhere(None), |answer| {
                heard(answer, &left, &right)
            }) {
                Heard::Begun => break Some(sent),
                Heard::Elsewhere(leader) => line.turn(leader, &left),
                Heard::Again(why) => {
                    *fate.refused.entry(why).or_default() += 1;
                    asked = None;
                    env.clock().sleep(LOOKS).await;
                }
                Heard::Another => {
                    *fate.refused.entry("not-neighbours").or_default() += 1;
                    env.clock().sleep(LOOKS).await;
                    break None;
                }
                Heard::Never(why) => {
                    *fate.refused.entry(why).or_default() += 1;
                    return Ok(Last::Refused(why));
                }
            }
        };
        let Some(asked) = begun else {
            continue;
        };
        fate.attempts.push(Attempt {
            asked,
            began: env.clock().now(),
            ended: None,
        });
        if let (Some(beside), 1) = (fate.drawn.beside, fate.attempts.len()) {
            lock(stats).operating += 1;
            let to = if beside.right { &right } else { &left };
            let asker = ask_beside(
                env.clone(),
                i,
                beside,
                to.clone(),
                line.target,
                (variants, until),
                stats.clone(),
            );
            env.spawn("merge-beside", asker);
        }
        let Some(merged) =
            how_it_ended(env, &mut meta, &sock, &mut line, (&left, &right), until).await?
        else {
            return Ok(Last::NotKnown);
        };
        if let Some(attempt) = fate.attempts.last_mut() {
            attempt.ended = Some((env.clock().now(), merged));
        }
        if merged {
            return Ok(Last::Merged);
        }
        if fate.attempts.len() == BEGINNINGS {
            return Ok(Last::GivenUp);
        }
        env.clock().sleep(LOOKS).await;
    }
}

/// How a merge ended whose operator may send no request any more.
fn ended_unasked(fate: &Fate) -> Last {
    if fate.attempts.is_empty() {
        Last::OutOfTime
    } else {
        Last::GivenUp
    }
}

/// The two neighbours that `pick` names, as the meta range has them, once there are two ranges: the first
/// pair from the drawn one on whose voters agree, or the drawn one where none agrees. `None` if there is
/// none before `last`.
async fn neighbours<E: Environment>(
    env: &E,
    meta: &mut MoveDriver<E>,
    pick: u64,
    last: Instant,
) -> io::Result<Option<(RangeDescriptor, RangeDescriptor)>> {
    loop {
        let mut ranges: Vec<RangeDescriptor> = Vec::new();
        let mut next = Some(0);
        while let Some(i) = next {
            if env.clock().now() >= last {
                return Ok(None);
            }
            // Meta can lag behind a split or a merge: what it has does not fit together then, and is read
            // again from the start.
            let read = meta.range_for_key(key(i)).await?;
            match read.filter(|one| ranges.last().is_none_or(|before| before.end == one.start)) {
                Some(one) => {
                    next = (i..KEYS).find(|&i| !one.contains(&user_key(&key(i))));
                    ranges.push(one);
                }
                None => {
                    env.clock().sleep(LOOKS).await;
                    ranges.clear();
                    next = Some(0);
                }
            }
        }
        let pairs = ranges.len() as u64 - 1;
        if pairs == 0 {
            env.clock().sleep(LOOKS).await;
            continue;
        }
        let at = |n: u64| usize::try_from((pick + n) % pairs).expect("small");
        let agree = |&at: &usize| voters(&ranges[at]) == voters(&ranges[at + 1]);
        let chosen = (0..pairs).map(at).find(agree).unwrap_or(at(0));
        return Ok(Some((ranges[chosen].clone(), ranges[chosen + 1].clone())));
    }
}

/// The voters of `range`, in one order.
fn voters(range: &RangeDescriptor) -> BTreeSet<ServerId> {
    range.voters.iter().copied().collect()
}

/// What `answer` to a request for a merge of `left` and `right` says.
fn heard(answer: Reply, left: &RangeDescriptor, right: &RangeDescriptor) -> Heard {
    let descriptors = match answer {
        Reply::Outcome(Outcome::Refused(reason)) => {
            return match reason {
                SplitRefusal::NotLive
                | SplitRefusal::ConfigurationChanging
                | SplitRefusal::SplitOpen => Heard::Again(reason.name()),
                reason => Heard::Never(reason.name()),
            };
        }
        Reply::Outcome(_) => return Heard::Begun,
        Reply::NotLeader { leader } => return Heard::Elsewhere(leader),
        Reply::RangeMismatch { descriptors } => descriptors,
    };
    let named: Vec<RangeDescriptor> = (descriptors.into_iter())
        .filter_map(|one| RangeDescriptor::decode(one).ok())
        .collect();
    let of = |range: RangeId| named.iter().find(|one| one.range == range);
    // A server that holds no replica of the range names nothing.
    let Some(own) = of(left.range) else {
        return Heard::Elsewhere(None);
    };
    // A copy of a request that began an attempt hears how the left range stands.
    if matches!(own.state, RangeState::Merging { right: of, .. } if of == right.range.get())
        || own.end > right.start
    {
        return Heard::Begun;
    }
    if own.end < right.start {
        return Heard::Another;
    }
    match of(right.range) {
        // The server gave the request up, since nobody could say how the right range stands.
        None => Heard::Again("unanswered"),
        Some(other) if own.state != RangeState::Live || other.state != RangeState::Live => {
            Heard::Again("not-live")
        }
        Some(other) if other.start != own.end => Heard::Another,
        Some(other) if voters(own) != voters(other) => Heard::Never("voters"),
        Some(_) => Heard::Again("changed"),
    }
}

/// Reads until the left range is `Merging` no more, and says whether it took the right one in. `None` if
/// nobody has said so by `until`.
async fn how_it_ended<E: Environment, S: Socket>(
    env: &E,
    meta: &mut MoveDriver<E>,
    sock: &S,
    line: &mut Line,
    (left, right): (&RangeDescriptor, &RangeDescriptor),
    until: Instant,
) -> io::Result<Option<bool>> {
    let mut rights = (0..KEYS).map(key);
    let of_the_right = rights.find(|key| right.contains(&user_key(key)));
    while env.clock().now() < until {
        line.seq += 1;
        let own = match line
            .ask(env, sock, left, Command::DescribeRange, ANSWER)
            .await?
        {
            Some(Reply::Outcome(Outcome::Value(Some(own)))) => RangeDescriptor::decode(own)?,
            Some(Reply::NotLeader { leader }) => {
                line.turn(leader, left);
                env.clock().sleep(LOOKS).await;
                continue;
            }
            Some(_) => {
                line.turn(None, left);
                env.clock().sleep(LOOKS).await;
                continue;
            }
            None => {
                line.turn(None, left);
                continue;
            }
        };
        if own.end > right.start {
            return Ok(Some(true));
        }
        if !matches!(own.state, RangeState::Merging { .. }) {
            // Given up, or merged and split since at the same key or before it. In the second case the
            // right range is gone.
            if let Some(key) = &of_the_right
                && let Some(holds) = meta.range_for_key(key.clone()).await?
            {
                return Ok(Some(holds.range != right.range));
            }
        }
        env.clock().sleep(LOOKS).await;
    }
    Ok(None)
}

/// The connection of one asker to the servers of one range.
struct Line {
    process: u64,
    seq: u64,
    target: ServerId,
}

impl Line {
    /// Sends `command` to the range that `of` says, under the number at hand, and waits for its answer.
    async fn ask<E: Environment, S: Socket>(
        &self,
        env: &E,
        sock: &S,
        of: &RangeDescriptor,
        command: Command,
        wait: Duration,
    ) -> io::Result<Option<Reply>> {
        let request = RangedRequest {
            range: of.range,
            generation: of.generation,
            request: Request {
                client: self.process,
                seq: self.seq,
                command,
            },
        };
        sock.send(server_addr(self.target.0), request.encode())
            .await?;
        let deadline = env.clock().now() + wait;
        loop {
            let recv = pin!(sock.recv());
            let timer = pin!(env.clock().sleep_until(deadline));
            match race(env, recv, timer).await {
                Either::Left(Ok((_, bytes))) => {
                    let Ok(answer) = RangedResponse::decode(bytes) else {
                        continue;
                    };
                    let answer = answer.response;
                    if (answer.client, answer.seq) == (self.process, self.seq) {
                        return Ok(Some(answer.reply));
                    }
                }
                Either::Left(Err(why)) => return Err(why),
                Either::Right(()) => return Ok(None),
            }
        }
    }

    /// How the range that `of` says stands, by the word of its leader, or of a server that refuses for it.
    /// `None` if nobody says so.
    async fn describes<E: Environment, S: Socket>(
        &mut self,
        env: &E,
        sock: &S,
        of: &RangeDescriptor,
    ) -> io::Result<Option<RangeDescriptor>> {
        for _ in 0..BESIDE_TRIES {
            self.seq += 1;
            let look = self.ask(env, sock, of, Command::DescribeRange, ANSWER);
            match look.await? {
                Some(Reply::Outcome(Outcome::Value(Some(own)))) => {
                    return RangeDescriptor::decode(own).map(Some);
                }
                Some(Reply::RangeMismatch { descriptors }) => {
                    let mut named = (descriptors.into_iter())
                        .filter_map(|one| RangeDescriptor::decode(one).ok());
                    if let Some(own) = named.find(|one| one.range == of.range) {
                        return Ok(Some(own));
                    }
                    self.turn(None, of);
                }
                Some(Reply::NotLeader { leader }) => {
                    self.turn(leader, of);
                    env.clock().sleep(LOOKS).await;
                }
                Some(_) | None => self.turn(None, of),
            }
        }
        Ok(None)
    }

    /// Turns to `leader`, or to the voter of `of` that comes after the one asked last.
    fn turn(&mut self, leader: Option<ServerId>, of: &RangeDescriptor) {
        let at = of.voters.iter().position(|voter| *voter == self.target);
        let next = at.map_or(0, |at| (at + 1) % of.voters.len());
        self.target = leader.unwrap_or(of.voters[next]);
    }
}

/// Asks for the change or the split that was drawn beside drawn merge `i`, of the range that `of` says.
async fn ask_beside<E: Environment>(
    env: E,
    i: u64,
    drawn: Beside,
    of: RangeDescriptor,
    target: ServerId,
    (variants, until): (RangeVariants, Instant),
    stats: Driver,
) {
    env.clock().sleep(drawn.after).await;
    let mut changed = None;
    let heard = (&stats, &mut changed);
    let sent = sent_beside(&env, i, drawn, &of, target, (variants, until), heard);
    let answer = sent.await.unwrap_or("failed");
    let mut stats = lock(&stats);
    stats.beside_merges.push(Asked {
        drawn,
        range: of.range.get(),
        answer,
        changed,
    });
    stats.operating -= 1;
}

/// The voter of `range` that goes and the node that takes its place, both by the draw `pick`.
fn replaced(range: &RangeDescriptor, pick: u64) -> Option<(ServerId, ServerId)> {
    let coming: Vec<ServerId> = (1..=NODES)
        .map(ServerId)
        .filter(|id| !range.voters.contains(id))
        .collect();
    let pick = usize::try_from(pick).expect("small");
    let goes = range
        .voters
        .get(pick.checked_rem(range.voters.len())?)
        .copied()?;
    let of_the_rest = pick / range.voters.len();
    Some((goes, coming[of_the_rest.checked_rem(coming.len())?]))
}

/// Moves a replica of the live range `own` from the first node to the second, as the moves' operator does,
/// and follows the move to its end. Where that operator has a move of `own` open it begins none.
pub(super) async fn moved<E: Environment>(
    env: &E,
    i: u64,
    own: &RangeDescriptor,
    parties: (ServerId, ServerId),
    (variants, until): (RangeVariants, Instant),
    stats: &Driver,
) -> io::Result<&'static str> {
    if env.clock().now() + moves::BEGINNING + MOVE_BOUND > until {
        return Ok("out-of-time");
    }
    let roots = (1..=BOOTSTRAP)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let at = admin_addr(MERGE_MOVES + i);
    let driver = MoveDriver::bind(env.clone(), at, MOVER | (i + 1), roots, ANSWER).await?;
    let mut driver = driver.with_variants(variants);
    let mut attempt = match moves::begin_alone(&mut driver, own, parties, stats).await? {
        None => return Ok(moves::OWN_OPEN),
        Some(MoveStart::Started(attempt)) => attempt,
        Some(MoveStart::Ineligible) => return Ok("ineligible"),
        Some(MoveStart::Occupied) => return Ok("occupied"),
        Some(MoveStart::Changed) => return Ok("changed"),
        Some(MoveStart::Unavailable) => return Ok("unavailable"),
    };
    while env.clock().now() < until {
        match moves::look(&mut driver, &mut attempt, own, stats).await? {
            RebalancePhase::Began => env.clock().sleep(LOOKS).await,
            RebalancePhase::Done => return Ok("moved"),
            _ => return Ok("abandoned"),
        }
    }
    Ok(OPEN)
}

/// [`ask_beside`], and what came of it.
///
/// A change is a move where the range is live, as after an attempt that is over. The moves' driver asks
/// nothing of a range that merges or is frozen, since it reads the range's descriptor first. There the
/// change itself is sent, and the range's leader has to refuse it (SHARD.md §6).
async fn sent_beside<E: Environment>(
    env: &E,
    i: u64,
    drawn: Beside,
    of: &RangeDescriptor,
    target: ServerId,
    (variants, until): (RangeVariants, Instant),
    (stats, changed): (&Driver, &mut Option<Changed>),
) -> io::Result<&'static str> {
    let from = admin_addr(MERGE_BESIDE + i);
    let sock = env.net().bind(from).await?;
    let mut line = Line {
        process: BESIDER | (i + 1),
        seq: 0,
        target,
    };
    let command = match drawn.what {
        What::Change(pick) => {
            let Some(own) = line.describes(env, &sock, of).await? else {
                return Ok("unanswered");
            };
            let Some((out, to)) = replaced(&own, pick) else {
                return Ok("ineligible");
            };
            if own.state == RangeState::Live {
                return moved(env, i, &own, (out, to), (variants, until), stats).await;
            }
            *changed = Some(Changed {
                sent: env.clock().now(),
                to: to.0,
                from,
                heard: Vec::new(),
            });
            let after = |voter: &ServerId| if *voter == out { to.0 } else { voter.0 };
            Command::Change {
                voters: own.voters.iter().map(after).collect(),
            }
        }
        What::Split(pick) => {
            let least = usize::try_from(MIN_KEYS).expect("small");
            let held: Vec<Bytes> = (0..KEYS)
                .map(key)
                .filter(|key| of.contains(&user_key(key)))
                .collect();
            if held.len() < 2 * least {
                return Ok("too-few-keys");
            }
            let cuts = &held[least..=held.len() - least];
            let cut = usize::try_from(pick).expect("small") % cuts.len();
            Command::Split {
                key: cuts[cut].clone(),
                right: 0,
            }
        }
    };
    line.seq += 1;
    for _ in 0..BESIDE_TRIES {
        let answer = line
            .ask(env, &sock, of, command.clone(), SPLIT_WAIT)
            .await?;
        if let Some(changed) = changed {
            changed.heard.push(answer.clone());
        }
        match answer {
            Some(Reply::Outcome(Outcome::Refused(reason))) => return Ok(reason.name()),
            Some(Reply::Outcome(_)) => return Ok("done"),
            Some(Reply::NotLeader { leader }) => {
                line.turn(leader, of);
                env.clock().sleep(LOOKS).await;
            }
            // A server of the range says how it stands, and one that holds none of it says nothing.
            Some(Reply::RangeMismatch { descriptors }) if !descriptors.is_empty() => {
                return Ok("mismatch");
            }
            Some(Reply::RangeMismatch { .. }) | None => line.turn(None, of),
        }
    }
    Ok("unanswered")
}

/// One attempt at a merge, as the trace has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempted {
    /// The left range, the right one, and the index of the attempt's first entry in the left one's log.
    pub name: (u64, u64, u64),
    /// When the first replica of the left range had the first entry.
    pub at: Instant,
    /// When the first replica of the right range was frozen for it.
    pub frozen: Option<Instant>,
    /// When the first replica had its end, and whether the two ranges are one.
    pub ended: Option<(Instant, bool)>,
    /// When the first replica of the right range was free again, or the keys were the left one's. From
    /// then on some server can take a write.
    pub free: Option<Instant>,
    /// When a client first heard after that how its write to a key of the right range ended.
    pub written: Option<Instant>,
}

impl Attempted {
    /// Whether it held `range` frozen at `at`.
    pub(crate) fn freezes(&self, range: u64, at: Instant) -> bool {
        let begun = self.frozen.is_some_and(|frozen| frozen <= at);
        self.name.1 == range && begun && self.free.is_none_or(|free| at < free)
    }

    /// Whether it held its right range frozen when the last fault healed, at `healed`, or froze it after that.
    // D-280
    #[must_use]
    pub fn outlasts(&self, healed: Instant) -> bool {
        self.frozen.is_some() && self.free.is_none_or(|free| healed < free)
    }

    /// The range whose leader has to act at `at` for the freeze to end: the left one's while the attempt is
    /// open, for nobody else can end it, and the right one's from then on.
    pub(crate) fn waits_for(&self, at: Instant) -> u64 {
        let (left, right, _) = self.name;
        let open = self.ended.is_none_or(|(ended, _)| at < ended);
        if open { left } else { right }
    }

    /// Why nobody can end its freeze in the state that a run ended in, where the ranges `live` have a
    /// majority ([`raft::Report::ranges_with_a_majority_up`]). `None` where somebody can, and where nothing is
    /// frozen for it.
    // D-280
    pub(crate) fn nobody_ends(&self, live: &BTreeSet<u64>) -> Option<Lost> {
        let (left, right, _) = self.name;
        let shut = self.frozen.is_some() && self.free.is_none();
        if shut && !live.contains(&right) {
            Some(Lost::Right)
        } else if shut && self.ended.is_none() && !live.contains(&left) {
            Some(Lost::Left)
        } else {
            None
        }
    }
}

/// Which range of a merge lost the data of a majority of its replicas, so that its freeze has no end.
// D-280
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// The right one. Nobody can lead it or let it go.
    Right,
    /// The left one and not the right one, while the attempt is open. Its leader alone could end that.
    Left,
}

/// What the trace of a run that still goes says of its freezes, so that nobody has to copy that trace to know
/// whether one outlasts the last heal (D-264).
// D-280
#[derive(Debug, Default)]
pub(crate) struct Freezes {
    /// How many records it has read.
    read: usize,
    /// Those of them that say when an attempt began, froze its right range and let it go.
    kept: Vec<TraceRecord>,
}

impl Freezes {
    /// Reads the next records of the trace.
    pub(crate) fn extend(&mut self, records: &[TraceRecord]) {
        self.read += records.len();
        self.kept
            .extend(records.iter().filter(of_an_attempt).cloned());
    }

    /// How many records it has read.
    pub(crate) fn read(&self) -> usize {
        self.read
    }

    /// Whether a range was frozen when the last fault healed, at `healed`, or froze after that. `rest` is what
    /// the trace has behind the records that were read.
    pub(crate) fn outlast(&self, rest: &[TraceRecord], healed: Instant) -> bool {
        let all = self.kept.iter().chain(rest.iter().filter(of_an_attempt));
        let all: Vec<TraceRecord> = all.cloned().collect();
        attempts_of(&all).iter().any(|one| one.outlasts(healed))
    }
}

/// Whether [`attempts_of`] reads `record` for the times of an attempt.
fn of_an_attempt(record: &&TraceRecord) -> bool {
    match &record.event {
        TraceEvent::RangeDescriptor { state, .. } => matches!(state, RangeState::Merging { .. }),
        TraceEvent::RangeSubsumed { .. }
        | TraceEvent::RangeMerged { .. }
        | TraceEvent::RangeMergeAborted { .. }
        | TraceEvent::RangeUnfrozen { .. } => true,
        _ => false,
    }
}

/// The freezes of `run` that were not over [`FREE_WITHIN`] of `healed`, when the last fault healed, by the
/// clock that they need ([`Owed::Thaw`]). One that nobody has ended yet is among them from the start: the
/// run goes on for it, and is judged when its time is over ([`over_after_the_heal`]).
///
/// Where the servers lost the data of a majority of the right range, nobody can lead it or let it go, and
/// the write bound leaves it out as well. So it is with the left range for as long as the attempt is open
/// ([`Attempted::nobody_ends`]). A freeze that was let go had its leaders, and is judged. Time in which the
/// left range had no majority and the attempt was open does not count, and what follows it counts anew.
// D-280
pub(crate) fn late_thaws(run: &raft::Report, healed: Instant) -> Vec<Late> {
    let within = FREE_WITHIN;
    let live = run.ranges_with_a_majority_up();
    let late = |one: Attempted| {
        one.frozen?;
        let (left, right, begun) = one.name;
        let never = one.nobody_ends(&live).is_none();
        let why = format!(
            "the merge of range {right} into range {left} that began at index {begun} froze range {right} \
             at {:?}, ended at {:?} and let it go at {:?}, where the last fault healed at {healed:?} and a \
             freeze ends {within:?} after that at the latest, by the clock of the leader of range {left} \
             until the merge has ended and then by that of range {right}",
            one.frozen, one.ended, one.free
        );
        let free = one.free;
        let owed = Owed::Thaw {
            one,
            healed,
            within,
        };
        let late = free.map_or(never, |free| !run.has_time(&owed, free));
        late.then_some(Late { owed, why })
    };
    attempts_of(&run.records)
        .into_iter()
        .filter_map(late)
        .collect()
}

/// Whether each range that was frozen when the last fault healed, at `healed`, or froze after that, was let
/// go in time (`late_thaws`): the run's half of the order of the bounds. A freeze that has time left when
/// the run ends is not judged.
///
/// # Errors
///
/// The first freeze that was too long, with its times.
// D-280
pub fn over_after_the_heal(run: &raft::Report, healed: Instant) -> Result<(), String> {
    let late = late_thaws(run, healed).into_iter();
    first_of(late.filter(|late| run.time_is_over(late)).collect())
}

/// The freezes that had no end when `run` was over and of which [`over_after_the_heal`] asks nothing, each by
/// its attempt's name and with the reason.
// D-280
#[must_use]
pub fn left_out(run: &raft::Report) -> Vec<((u64, u64, u64), Lost)> {
    let live = run.ranges_with_a_majority_up();
    let why = |one: Attempted| Some((one.name, one.nobody_ends(&live)?));
    let attempts = attempts_of(&run.records).into_iter();
    attempts.filter_map(why).collect()
}

/// Every attempt at a merge in `records`, in the order in which they began.
#[must_use]
pub fn attempts_of(records: &[TraceRecord]) -> Vec<Attempted> {
    let mut attempts: Vec<Attempted> = Vec::new();
    // The span of each right range, and the keys of the writes that no client has heard of yet.
    let mut spans: BTreeMap<u64, (Bytes, Bytes)> = BTreeMap::new();
    let mut writes: BTreeMap<(u64, u64), Bytes> = BTreeMap::new();
    for TraceRecord { at, event, .. } in records {
        let (range, begun) = match event {
            TraceEvent::RangeDescriptor {
                range,
                start,
                end,
                state: RangeState::Subsumed { .. },
                ..
            } => {
                spans.insert(*range, (start.clone(), end.clone()));
                continue;
            }
            TraceEvent::ClientInvoke { client, seq, op } if op.is_write() => {
                writes.insert((*client, *seq), user_key(op.key()));
                continue;
            }
            TraceEvent::ClientReturn { client, seq, .. } => {
                let Some(key) = writes.remove(&(*client, *seq)) else {
                    continue;
                };
                for one in attempts.iter_mut().filter(|one| one.free.is_some()) {
                    let span = spans.get(&one.name.1);
                    if span.is_some_and(|(start, end)| *start <= key && key < *end) {
                        one.written.get_or_insert(*at);
                    }
                }
                continue;
            }
            TraceEvent::RangeDescriptor {
                range,
                state: RangeState::Merging { right, begun, .. },
                ..
            } => {
                let name = (*range, *right, *begun);
                if attempts.iter().all(|one| one.name != name) {
                    attempts.push(Attempted {
                        name,
                        at: *at,
                        frozen: None,
                        ended: None,
                        free: None,
                        written: None,
                    });
                }
                continue;
            }
            TraceEvent::RangeSubsumed { into, begun, .. } => (*into, *begun),
            TraceEvent::RangeMerged { range, begun, .. }
            | TraceEvent::RangeMergeAborted { range, begun, .. } => (*range, *begun),
            TraceEvent::RangeUnfrozen { from, begun, .. } => (*from, *begun),
            _ => continue,
        };
        let mut named = attempts.iter_mut();
        let Some(one) = named.find(|one| (one.name.0, one.name.2) == (range, begun)) else {
            continue;
        };
        match event {
            TraceEvent::RangeSubsumed { .. } => {
                one.frozen.get_or_insert(*at);
            }
            TraceEvent::RangeMerged { .. } => {
                one.ended.get_or_insert((*at, true));
                one.free.get_or_insert(*at);
            }
            TraceEvent::RangeMergeAborted { .. } => {
                one.ended.get_or_insert((*at, false));
            }
            _ => {
                one.free.get_or_insert(*at);
            }
        }
    }
    attempts
}

/// How often a run's merges met what the directed runs are built for, read off its trace and off what the
/// askers heard.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Met {
    /// Splits of either range that took effect while an attempt at them was open, from the request on.
    pub splits: usize,
    /// Splits and changes that a range refused because it was not `Live`.
    pub refused: usize,
    /// Moves of a replica of either range that began within a second before an attempt or during it.
    pub moves: usize,
    /// Crashes of the server that led the left range or the right one: before anything was frozen, before
    /// the end was in the left one's log, and before the right one's keys were free again.
    pub crashes: [usize; 3],
    /// Replicas that got a merge by a snapshot and not by its entry.
    pub snapshots: usize,
    /// Requests that went out once more under their number.
    pub repeated: usize,
}

impl Met {
    /// What the run met whose trace is `records`, with `attempts` as its attempts and `driver` as what its
    /// askers heard.
    #[must_use]
    pub fn of(records: &[TraceRecord], attempts: &[Attempted], driver: &DriverStats) -> Self {
        let beside = driver.beside_merges.iter();
        let not_live = SplitRefusal::NotLive.name();
        let refused = beside.filter(|asked| asked.answer == not_live).count() as u64
            + driver.refused.get(not_live).copied().unwrap_or(0);
        let mut met = Self {
            refused: usize::try_from(refused).expect("small"),
            repeated: driver.merges.iter().map(|fate| fate.repeated).sum::<u64>() as usize,
            ..Self::default()
        };
        for one in attempts {
            met.follow(records, one);
        }
        met
    }

    /// Adds what one attempt met.
    fn follow(&mut self, records: &[TraceRecord], one: &Attempted) {
        let (left, right, begun) = one.name;
        let either = |range: u64| range == left || range == right;
        let before = |at: Instant, by: Duration| at + by >= one.at;
        let free = one.free.or(one.ended.map(|(at, _)| at));
        let within = |at: Instant| free.is_none_or(|free| at <= free);
        let mut led: BTreeMap<u64, u64> = BTreeMap::new();
        let mut merged: BTreeSet<u64> = BTreeSet::new();
        let mut ends_at = u64::MAX;
        for TraceRecord { at, event, .. } in records {
            let at = *at;
            match event {
                TraceEvent::RaftLeader { server, range, .. } if either(*range) => {
                    led.insert(*range, *server);
                }
                TraceEvent::RangeSplit { range, .. } if either(*range) => {
                    self.splits += usize::from(at >= one.at && within(at));
                }
                TraceEvent::RebalanceMove {
                    range,
                    phase: RebalancePhase::Began,
                    ..
                } if either(*range) => {
                    self.moves += usize::from(before(at, Duration::from_secs(1)) && within(at));
                }
                TraceEvent::NodeCrashed { node } if at >= one.at && within(at) => {
                    let leads = led.values().any(|&server| server == u64::from(node.get()));
                    let step = match (one.frozen, one.ended) {
                        (Some(frozen), _) if at < frozen => 0,
                        (None, _) => 0,
                        (_, Some((ended, _))) if at >= ended => 2,
                        _ => 1,
                    };
                    self.crashes[step] += usize::from(leads);
                }
                TraceEvent::RangeMerged {
                    range,
                    begun: of,
                    index,
                    ..
                } if (*range, *of) == (left, begun) => {
                    ends_at = ends_at.min(*index);
                }
                _ => {}
            }
        }
        for record in records {
            let node = record.node.map_or(0, |node| u64::from(node.get()));
            match &record.event {
                TraceEvent::RangeMerged {
                    range, begun: of, ..
                } if (*range, *of) == (left, begun) => {
                    merged.insert(node);
                }
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    taken: false,
                    ..
                } if *range == left && *last_index >= ends_at && merged.insert(*server) => {
                    self.snapshots += 1;
                }
                _ => {}
            }
        }
    }
}
