//! What carries a merge out (SHARD.md §6): at each tick the leader of L goes on with the attempt that
//! its range is in, and one task of the node asks the other range for it.
//!
//! **By level and not by event.** Nothing starts a [`Coordinator`] when an entry applies or when a
//! leader takes office. The tick makes one for every range that this node leads and whose descriptor
//! says `Merging`, once an entry of the leader's own term has applied: until then the end of the
//! attempt can stand in its log (D-NNN). So it finds an attempt too that applies long after its
//! leader took office. It drops it with the office, or once the attempt has ended and nothing is
//! left to do for it.
//!
//! **Who does what.** The tick reads what the node knows ([`View`]), asks the rules what comes next,
//! and waits for nothing. What L has to do goes into L's log as any request of this node does. What R
//! or its replicas are asked is sent by the task [`merge_sender`]. It has one request in flight for
//! each attempt. The first request sets a deadline, and no later one moves it, as in the node's
//! `meta` task (D-209). What comes back waits in [`Merges`] for the next tick.
// D-261

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{
    Clock, Either, Environment, Instant, MergeEnd, Network, RangeState, Socket, TraceEvent, race,
};
use ananke_raft::apply::{SplitRefusal, user_key_of};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, Role};
use ananke_raft::queue::Queue;
use ananke_raft::types::{Index, Term};
use ananke_raft::{Command, Outcome, Raft, ServerId};
use bytes::Bytes;

use super::super::{Local, ServerHost, Target, lock, meta_client};
use super::joins::Joins;
use super::rules_under;
use crate::client::{RangedRequest, RangedResponse};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::merge::{
    self, AbortRecord, Act, Coordinator, Entry, MergeBegin, Refusal, Rule, Rules, Standing, Status,
    Subsume, Unfreeze, View,
};
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::registry::{self, PeerLookup};
use crate::round::Cores;
use crate::system::META_RANGE;

#[cfg(test)]
mod tests;

/// The client id under which a node's `merge` task asks other ranges for what a merge needs. The leader
/// of such a range can be the same node. The answers are for that task alone.
#[must_use]
pub fn merge_client(id: ServerId) -> u64 {
    meta_client(id) ^ (1 << 59)
}

/// The client id under which the tick of a node asks one of its own cores to append an entry of a merge:
/// the end of an attempt, or the `Unfreeze` of a range whose leader has found out by itself that the
/// attempt is over. It is not [`merge_client`]: a request that the tick does not want any more is
/// dropped, and one that the node's own task sent to it is not.
#[must_use]
pub fn merge_tick_client(id: ServerId) -> u64 {
    merge_client(id) ^ (1 << 58)
}

/// An index that no entry has. Asked with it, a range says how it stands while no attempt names it.
const NO_ATTEMPT: Index = 0;

/// How many ticks an operator's request lives, or longer where a coordinator of the node waits longer. The
/// `merge` task has to find meta's leader for it and then R's. It asks one server after the other, each
/// for the shortest election timeout, which is ten ticks. In the simulator that took up to six of these
/// steps, and here are ten.
const REQUEST_LIVES: u64 = 100;

/// How long the `merge` task waits for an answer until it asks again.
#[derive(Clone, Copy, Debug)]
struct Resend {
    /// For an attempt: a heartbeat's interval, after which a leader sends to a follower again, too. An
    /// attempt waits for a bounded time and freezes R meanwhile, and each of its messages can be lost. With
    /// the shortest election timeout here, seven lost messages were enough for an attempt that nothing else
    /// disturbed to be given up after its wait of ten of these: one of 1,000 of the simulator's runs, on a
    /// network that loses one message in twenty. An answer that is only slow costs a request more, which
    /// goes out under the same number.
    // D-267
    attempt: Duration,
    /// For an operator's request and for a frozen range, whose errands have no such bound: the shortest
    /// election timeout, as the `meta` task does. They look meta up again after a few of these, and a
    /// leader that needs longer for its answer than those take would never be heard.
    other: Duration,
}

impl Resend {
    fn of(raft: &RaftConfig) -> Self {
        let ticks = |ticks: u64| Duration::from_nanos(raft.tick_nanos.saturating_mul(ticks));
        Self {
            attempt: ticks(raft.heartbeat_ticks),
            other: ticks(raft.election_ticks.0),
        }
    }
}

/// What a node knows of the merges that it carries out. The tick and the `merge` task share it.
pub(in crate::server) struct Merges {
    /// Where this node hears the answers to what it asks of its own ranges.
    own: SocketAddr,
    /// How many ticks a coordinator waits (D-191). A node that was given none begins no merge, and
    /// gives up at once an attempt that it finds.
    wait: Option<NonZeroU64>,
    /// A rule that its coordinators do without, in a test
    /// ([`ServerConfig::merge_without`](super::super::ServerConfig::merge_without)).
    without: Option<Rule>,
    /// Wakes the `merge` task: there is something new to send.
    wake: Queue<()>,
    /// What the `merge` task's requests were answered, and by whom.
    answers: Queue<(SocketAddr, RangedResponse)>,
    state: Mutex<State>,
}

#[derive(Default)]
pub(super) struct State {
    /// The node's ticks.
    now: u64,
    /// The number of the last request. The first is the run's own, as for the `meta` task (D-100).
    seq: u64,
    /// Whether the `merge` task runs. It starts with the first thing that it has to send, so a node
    /// that merges nothing has none.
    running: bool,
    /// The attempts of the ranges that this node leads, by L and `h`. Beside one that is under way there
    /// can be an older one of the same range, whose R is not freed yet.
    attempts: BTreeMap<(RangeId, Index), Attempt>,
    /// Operators' requests that wait for R's leader, by L, client and number.
    requests: BTreeMap<(RangeId, u64, u64), Asked>,
    /// What is asked for those requests, by L and R. All who want one merge share one question. So however
    /// fast they come, at most one question of theirs is out, and a leader that is cut off and can confirm
    /// no read does not fill up with them.
    ///
    /// A request that comes while the question is out waits for that answer and puts off no deadline. R's
    /// leader can have given the answer before the request came. A merge may begin on such an answer: all that
    /// it says of R is asked again before R is taken in. A refusal may not rest on it. The request waits for the
    /// next question then, which is asked after it came ([`Asked::out`]).
    ///
    /// A question goes with its answer, or with the last request that waits for it.
    // ananke#420, D-271
    questions: BTreeMap<(RangeId, RangeId), Errand>,
    /// The frozen ranges that this node leads.
    thaws: BTreeMap<RangeId, Thaw>,
    /// The servers that join a range which this node leads and which has merged.
    // D-276
    pub(super) joins: Joins,
}

/// The numbers under which the tick has asked its own core for one act, from the first to the last.
///
/// The tick asks again under a new number until the core has appended the entry. A core whose persist is
/// outstanding keeps its node's own requests in order, and each write that it takes closes that queue
/// again. So under load a request can wait for longer than a tick. If the last number alone counted,
/// each request would be too old when its turn comes, and the core would never append one. So all of them
/// count for as long as the tick wants the same act.
#[derive(Clone, Copy, Debug)]
struct Asks {
    first: u64,
    last: u64,
}

impl Asks {
    /// `number` is the last one now, after those `before` it that asked for the same.
    fn with(before: Option<Self>, number: u64) -> Self {
        Self {
            first: before.map_or(number, |asks| asks.first),
            last: number,
        }
    }

    /// Counted from the first: a run's numbers begin anywhere, and zero follows the largest.
    const fn contain(self, number: u64) -> bool {
        number.wrapping_sub(self.first) <= self.last.wrapping_sub(self.first)
    }
}

/// An attempt in the hands of this node, which leads L in `term`.
struct Attempt {
    term: Term,
    coordinator: Coordinator,
    /// How R's leader has said that R stands. The next tick reads it.
    stands: Vec<Status>,
    /// How far each replica of R has said that it has applied.
    applied: Vec<(ServerId, Index)>,
    errand: Errand,
    /// What the last tick asked its own core to append, and the numbers of the requests for it.
    proposal: Option<(Asks, Act)>,
    /// R's leader has answered the `Unfreeze`, so that has applied.
    freed: bool,
}

/// An operator's request for a merge, as long as the node does not know how R stands.
struct Asked {
    term: Term,
    from: SocketAddr,
    right: RangeId,
    /// The tick at which it came.
    since: u64,
    /// The number of the question that was out when it came. What is said under that number can be older
    /// than the request.
    out: Option<u64>,
    /// What R's leader has said, and under which number.
    stands: Option<(u64, Status)>,
}

impl Asked {
    /// Whether this request of `left` waits for what is asked under `name`.
    fn waits_for(&self, left: RangeId, name: (RangeId, RangeId)) -> bool {
        self.stands.is_none() && name == (left, self.right)
    }
}

/// A frozen range that this node leads in `term`, and what its leader has heard of the attempt.
struct Thaw {
    term: Term,
    /// The range's state, which names the attempt and the entry that froze it.
    freeze: RangeState,
    /// The tick at which this node first saw this freeze as the range's leader.
    since: u64,
    /// The tick of the last ask.
    asked: Option<u64>,
    /// One for each key by which it looks for whom to ask.
    errands: Vec<Errand>,
    /// The records that the answers told of.
    records: Vec<AbortRecord>,
    /// The numbers under which the tick has asked its own core to append the `Unfreeze`. It is the
    /// same one for as long as this freeze lasts.
    proposal: Option<Asks>,
    /// The core has appended it.
    proposed: bool,
}

/// What a range that merges needs from another one.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Want {
    /// That R is frozen, and then its leader's word on how it stands.
    Freeze(Subsume),
    /// The descriptors that these replicas of R have applied.
    Applied(Vec<ServerId>),
    /// That R is free again.
    Unfreeze(Unfreeze),
    /// Its leader's word on how it stands.
    Stands,
}

/// What an answer told the errand that asked.
#[derive(Debug, PartialEq, Eq)]
enum Told {
    Stands(Standing),
    Applied(ServerId, Index),
    Freed,
}

/// What the task asks for one attempt or for one request, and whom. It asks again after each deadline,
/// until the tick wants something else.
struct Errand {
    want: Option<Want>,
    /// The range that is asked.
    right: RangeId,
    /// Whoever holds the key is asked, also where that is another range than `right`.
    heir: bool,
    /// A user's key in it, by which meta knows its voters, where this node was not told them.
    key: Option<Bytes>,
    /// Its voters, once they are known.
    voters: Option<Vec<ServerId>>,
    /// Whom the next request goes to, and the deadline.
    target: Target,
    /// The number of the request in flight. A request keeps it when it goes out again, and an answer
    /// under another number is one to an earlier request, which counts for nothing.
    number: Option<u64>,
    /// There is something new to send, which waits for no deadline.
    fresh: bool,
    /// R's leader has applied the `Subsume`, so only the question is left.
    frozen: bool,
    /// How many deadlines have passed since a leader of that range answered.
    silent: usize,
}

impl Errand {
    fn new(right: RangeId, voters: Option<Vec<ServerId>>, key: Option<Bytes>) -> Self {
        Self {
            want: None,
            right,
            heir: false,
            key,
            voters,
            target: Target::new(RangeVariants::correct()),
            number: None,
            fresh: false,
            frozen: false,
            silent: 0,
        }
    }

    /// The tick wants this now. Gives back whether there is something new to send.
    fn turn_to(&mut self, want: Option<Want>) -> bool {
        if self.want == want {
            return false;
        }
        // The replicas that are still behind have the question already.
        let same_question = matches!(
            (&self.want, &want),
            (Some(Want::Applied(_)), Some(Want::Applied(_)))
        );
        self.want = want;
        if same_question {
            return false;
        }
        self.number = None;
        self.frozen = false;
        self.fresh = self.want.is_some();
        if self.want.is_none() {
            self.target.due = None;
        }
        self.fresh
    }

    /// What goes out at `now` for the attempt `begun` of `left`, and to whom. `meta` are the meta range's
    /// voters.
    fn sends(
        &mut self,
        (left, begun): (RangeId, Index),
        meta: &[ServerId],
        seq: &mut u64,
        now: Instant,
        resend: Duration,
    ) -> Vec<(ServerId, RangeId, u64, Command)> {
        let Some(want) = self.want.clone() else {
            return Vec::new();
        };
        let late = self.target.due.is_some_and(|due| now >= due);
        if !late && !self.fresh {
            return Vec::new();
        }
        self.fresh = false;
        if late && self.key.is_some() {
            // Nobody of whom meta said that they have the range leads it. Meta may know better by now.
            self.silent += 1;
            if self
                .voters
                .as_ref()
                .is_some_and(|voters| self.silent > voters.len())
            {
                self.look_up_again();
            }
        }
        let voters = self.voters.as_deref().unwrap_or(meta);
        if late {
            self.target.tick(voters, now + resend);
        } else {
            self.target.begin(voters, now + resend);
        }
        let one: Vec<ServerId> = self.target.server(voters).into_iter().collect();
        let status = Command::MergeStatus {
            left: left.get(),
            begun,
        };
        let (to, range, command) = match (&self.voters, &self.key, want) {
            (None, Some(key), _) => (one, META_RANGE, Command::Lookup { key: key.clone() }),
            (_, _, Want::Freeze(subsume)) if !self.frozen => {
                (one, self.right, Entry::Subsume(subsume).command())
            }
            (_, _, Want::Freeze(_) | Want::Stands) => (one, self.right, status),
            (_, _, Want::Applied(behind)) => (behind, self.right, Command::ProbeReplica),
            (_, _, Want::Unfreeze(unfreeze)) => {
                (one, self.right, Entry::Unfreeze(unfreeze).command())
            }
        };
        let number = *self.number.get_or_insert_with(|| {
            *seq = seq.wrapping_add(1);
            *seq
        });
        to.into_iter()
            .map(|to| (to, range, number, command.clone()))
            .collect()
    }

    fn look_up_again(&mut self) {
        let due = self.target.due;
        self.voters = None;
        self.target = Target::new(RangeVariants::correct());
        self.target.due = due;
        self.number = None;
        self.silent = 0;
    }

    /// The answer to the request in flight. `sent_by` says whether it came from a server.
    fn hear(&mut self, reply: &Reply, sent_by: impl Fn(ServerId) -> bool) -> Option<Told> {
        if let Some(Want::Applied(behind)) = &self.want {
            // Each replica speaks for itself here, whoever leads.
            let server = behind.iter().copied().find(|server| sent_by(*server))?;
            let Reply::Outcome(Outcome::Value(Some(bytes))) = reply else {
                return None;
            };
            // The index is one of R's log. So a replica that is frozen for an older attempt still counts
            // as behind, and nothing has to be asked about which attempt it is.
            return match RangeDescriptor::decode(bytes.clone()).ok()?.state {
                RangeState::Subsumed { index, .. } => Some(Told::Applied(server, index)),
                _ => None,
            };
        }
        self.target.hear(reply);
        let Reply::Outcome(outcome) = reply else {
            return None;
        };
        self.silent = 0;
        // The next request is a new one. It waits for the deadline, but where this answer opens the way.
        self.number = None;
        let value = match outcome {
            Outcome::Value(value) => value.clone(),
            _ => None,
        };
        if self.voters.is_none() && self.key.is_some() {
            let found = RangeDescriptor::decode(value?).ok()?;
            if found.range == self.right || self.heir {
                self.right = found.range;
                self.voters = Some(found.voters);
                let due = self.target.due;
                self.target = Target::new(RangeVariants::correct());
                self.target.due = due;
                self.fresh = true;
            }
            return None;
        }
        match self.want.as_ref()? {
            Want::Freeze(_) if !self.frozen => {
                self.frozen = true;
                self.fresh = true;
                None
            }
            Want::Freeze(_) | Want::Stands => {
                let standing = Standing::decode(value?).ok()?;
                // One that is not frozen has to be asked to freeze again, and not only how it stands.
                self.frozen = standing.status.frozen;
                Some(Told::Stands(standing))
            }
            Want::Unfreeze(_) => Some(Told::Freed),
            Want::Applied(_) => None,
        }
    }
}

/// The record that the attempt was given up for which a range is in the state `freeze`.
fn named_by(freeze: &RangeState) -> Option<AbortRecord> {
    match freeze {
        RangeState::Subsumed {
            into,
            into_start,
            begun,
            ..
        } => Some(AbortRecord {
            left: *into,
            left_start: into_start.clone(),
            begun: *begun,
        }),
        _ => None,
    }
}

impl State {
    /// The earliest deadline of a request in flight.
    fn due(&self) -> Option<Instant> {
        let attempts = self.attempts.values().map(|attempt| &attempt.errand);
        let thaws = self.thaws.values().flat_map(|thaw| &thaw.errands);
        attempts
            .chain(self.questions.values())
            .chain(thaws)
            .filter_map(|errand| errand.target.due)
            .chain(self.joins.due())
            .min()
    }

    /// Everything that goes out at `now`.
    fn sends(
        &mut self,
        meta: &[ServerId],
        now: Instant,
        resend: Resend,
    ) -> Vec<(ServerId, RangeId, u64, Command)> {
        let Resend {
            attempt: soon,
            other: resend,
        } = resend;
        let seq = &mut self.seq;
        let mut sends = Vec::new();
        for (name, attempt) in &mut self.attempts {
            sends.extend(attempt.errand.sends(*name, meta, seq, now, soon));
        }
        for ((left, _), question) in &mut self.questions {
            sends.extend(question.sends((*left, NO_ATTEMPT), meta, seq, now, resend));
        }
        for thaw in self.thaws.values_mut() {
            if let RangeState::Subsumed { into, begun, .. } = thaw.freeze {
                for errand in &mut thaw.errands {
                    sends.extend(errand.sends((RangeId(into), begun), meta, seq, now, resend));
                }
            }
        }
        // As for an attempt: a change waits for the answer, and nothing else goes on in the range.
        sends.extend(self.joins.sends(seq, now, soon));
        sends
    }

    /// Makes the coordinator of the attempt that `left` is in, where there is none. `core` leads that range.
    ///
    /// All that it holds comes from this one reading of L's descriptor. In a second one the attempt could
    /// have ended and another begun, and the coordinator would stand under the number of the first.
    ///
    /// Its wait counts from this tick, whether this leader began the attempt or found it. The rules
    /// count the wait of one who began it from the first ask, and that is due in this tick too.
    fn take_up(&mut self, left: &RangeDescriptor, core: &Raft, rules: Rules) {
        let RangeState::Merging { right, begun, .. } = left.state else {
            return;
        };
        let name = (left.range, begun);
        if self.attempts.contains_key(&name) {
            return;
        }
        // Who began it makes a difference to the variant `MergeNotResumed` alone, which carries on what its own
        // office began: there the entry of `MergeBegin` has the term of the office.
        // D-271
        let found = rules.hold(Rule::Resume) || core.term_at(begun) != Some(core.term());
        if let Some(mut coordinator) = Coordinator::of(left, found, self.now, rules) {
            coordinator.asked(self.now);
            let attempt = Attempt {
                term: core.term(),
                coordinator,
                stands: Vec::new(),
                applied: Vec::new(),
                errand: Errand::new(RangeId(right), Some(left.voters.clone()), None),
                proposal: None,
                freed: false,
            };
            self.attempts.insert(name, attempt);
        }
    }

    /// An answer to one of the requests. Gives back the operators' requests that can go on with it.
    fn heard(&mut self, answer: &RangedResponse, sent_by: impl Fn(ServerId) -> bool) -> Vec<Local> {
        let (number, reply) = (answer.response.seq, &answer.response.reply);
        if self.joins.heard(answer, &sent_by) {
            return Vec::new();
        }
        for attempt in self.attempts.values_mut() {
            if attempt.errand.number == Some(number) {
                match attempt.errand.hear(reply, &sent_by) {
                    Some(Told::Stands(standing)) => attempt.stands.push(standing.status),
                    Some(Told::Applied(server, index)) => attempt.applied.push((server, index)),
                    Some(Told::Freed) => attempt.freed = true,
                    None => {}
                }
                return Vec::new();
            }
        }
        for thaw in self.thaws.values_mut() {
            for errand in &mut thaw.errands {
                if errand.number == Some(number) {
                    if let Some(Told::Stands(standing)) = errand.hear(reply, &sent_by) {
                        errand.turn_to(None);
                        if standing.given_up {
                            thaw.records.extend(named_by(&thaw.freeze));
                        }
                    }
                    return Vec::new();
                }
            }
        }
        let mut questions = self.questions.iter_mut();
        let Some((&name, question)) = questions.find(|(_, one)| one.number == Some(number)) else {
            return Vec::new();
        };
        let Some(Told::Stands(standing)) = question.hear(reply, &sent_by) else {
            return Vec::new();
        };
        self.questions.remove(&name);
        let mut go_on = Vec::new();
        for (&(left, client, seq), asked) in &mut self.requests {
            if asked.waits_for(left, name) {
                asked.stands = Some((number, standing.status.clone()));
                let right = asked.right.get();
                go_on.push(Local::Request {
                    range: left,
                    from: asked.from,
                    request: Request {
                        client,
                        seq,
                        command: Command::RequestMerge { right },
                    },
                });
            }
        }
        go_on
    }

    /// Drops the questions for whose answer nobody waits any more.
    fn drop_questions(&mut self) {
        let requests = &self.requests;
        self.questions.retain(|name, _| {
            let mut asked = requests.iter();
            asked.any(|((left, ..), asked)| asked.waits_for(*left, *name))
        });
    }
}

impl Merges {
    pub(in crate::server) fn new(
        own: SocketAddr,
        wait: Option<NonZeroU64>,
        without: Option<Rule>,
    ) -> Arc<Self> {
        Arc::new(Self {
            own,
            wait,
            without,
            wake: Queue::new(),
            answers: Queue::new(),
            state: Mutex::default(),
        })
    }

    pub(super) fn state(&self) -> std::sync::MutexGuard<'_, State> {
        lock(&self.state)
    }

    /// A server that joins has to be asked something new. Before the `merge` task runs, the next
    /// tick starts it ([`ServerHost::coordinate`]).
    // D-276
    pub(super) fn wake_for_a_join(&self) {
        if lock(&self.state).running {
            self.wake.push(());
        }
    }

    /// Hands the `merge` task an answer. Before the task runs there is none that anybody waits for: the
    /// tick reads from L's table what came of its own proposals.
    pub(in crate::server) fn answered(&self, from: SocketAddr, answer: RangedResponse) {
        if lock(&self.state).running {
            self.answers.push((from, answer));
        }
    }

    /// Whether the tick still wants the proposal that it asked of its own core under `seq`, with `range`
    /// led in `term`. One that a later tick has asked for again is as good as the later one ([`Asks`]).
    /// One from an earlier office is dropped, and so is one for an act that the last tick did not want.
    ///
    /// The rule is the same for every entry that the tick proposes: `Merge`, the abort and the
    /// `Unfreeze` of a frozen range. Every request for it that counts carries the entry that the last
    /// tick wanted. So an attempt has one end: once the tick asks for the abort in the place of
    /// `Merge`, no request for `Merge` counts any more.
    pub(in crate::server) fn wants(&self, range: RangeId, term: Term, seq: u64) -> bool {
        let state = lock(&self.state);
        let of_a_merge = state.attempts.iter().any(|((left, _), attempt)| {
            *left == range
                && attempt.term == term
                && attempt
                    .proposal
                    .as_ref()
                    .is_some_and(|(asks, _)| asks.contain(seq))
        });
        let of_a_thaw = state.thaws.get(&range).is_some_and(|thaw| {
            thaw.term == term && thaw.proposal.is_some_and(|asks| asks.contain(seq))
        });
        of_a_merge || of_a_thaw
    }

    /// The core of `range` has appended what the tick asked for under `seq`. A coordinator goes by this
    /// and not by what it asked for, since a core can refuse a proposal. The other requests for the
    /// same entry do not count any more, so at most one is appended. Where the entry ends an attempt,
    /// this gives back the record of that, for the trace.
    pub(in crate::server) fn proposed(
        &self,
        range: RangeId,
        core: &Raft,
        seq: u64,
    ) -> Option<TraceEvent> {
        let (index, term) = (core.last_index(), core.term());
        let mut state = lock(&self.state);
        if let Some(thaw) = state.thaws.get_mut(&range)
            && thaw.term == term
            && thaw.proposal.take_if(|asks| asks.contain(seq)).is_some()
        {
            thaw.proposed = true;
        }
        let (begun, act) = state
            .attempts
            .iter_mut()
            .find_map(|((left, begun), attempt)| {
                if *left != range || attempt.term != term {
                    return None;
                }
                let (_, act) = attempt.proposal.take_if(|(asks, _)| asks.contain(seq))?;
                attempt.coordinator.proposed(&act);
                Some((*begun, act))
            })?;
        let (end, right) = match act {
            Act::Merge(entry) => (MergeEnd::Merge, entry.right.range.get()),
            Act::Abort(entry) => (MergeEnd::Abort, entry.right),
            Act::Freeze(_) | Act::AskApplied(_) | Act::Unfreeze(_) => return None,
        };
        Some(TraceEvent::RangeMergeProposed {
            server: core.id().0,
            range: range.get(),
            right,
            begun,
            end,
            index,
            term,
            own_term_applied: core.applied_own_term(),
        })
    }
}

impl<E: Environment> ServerHost<E> {
    /// Before the first number: the numbers of this run begin after those of every earlier one.
    fn number_from_the_run(&self, state: &mut State) {
        if state.seq == 0 {
            state.seq = lock(&self.ids).run();
        }
    }

    /// Asks this node's own core of `range` to append `command`, and gives back the number that it has.
    fn append_own(&self, state: &mut State, range: RangeId, command: Command) -> u64 {
        self.number_from_the_run(state);
        state.seq = state.seq.wrapping_add(1);
        self.local.push(Local::Request {
            range,
            from: self.merges.own,
            request: Request {
                client: merge_tick_client(self.id),
                seq: state.seq,
                command,
            },
        });
        state.seq
    }

    /// The `merge` task has something new to send.
    fn wake_merges(&self, state: &mut State) {
        if !state.running {
            state.running = true;
            self.number_from_the_run(state);
            self.env.spawn(
                "merge",
                merge_sender(
                    self.env.clone(),
                    self.id,
                    self.sock.clone(),
                    self.addrs.clone(),
                    self.peer_lookup.clone(),
                    self.initial.clone(),
                    self.merges.clone(),
                    self.local.clone(),
                    Resend::of(&self.raft),
                ),
            );
        }
        self.merges.wake.push(());
    }

    /// What the leader of `range` says to an operator who asks it to take in `right` (SHARD.md §6):
    /// the entry that begins the merge, a refusal, or nothing yet. How R stands comes from R's leader and
    /// not from meta, which may lag. So the first call sends for it, or waits with the others for whom that is
    /// asked already ([`State::questions`]), and the request comes back here with the answer. A copy that
    /// comes in between is dropped, since the first is answered. Once the request is back it is forgotten
    /// here, whatever comes of it, so nothing answers it twice. Only a refusal by what R's leader can have
    /// said before the request came is no answer yet: it waits again, for no longer than it would have.
    /// If it begins an attempt, the replica remembers its number ([`super::super::Replica::proposed`])
    /// and no later copy comes to this place.
    ///
    /// `begin` is [`super::super::Replica::begin`].
    pub(in crate::server) fn merge_asked(
        &self,
        range: RangeId,
        right: RangeId,
        (core, begin): (&Raft, Option<(Index, Term)>),
        (from, request): (SocketAddr, &Request),
    ) -> Result<Option<MergeBegin>, Reply> {
        let refused = |reason| Reply::Outcome(Outcome::Refused(reason));
        let standing = |ranges: &[&RangeDescriptor]| Reply::RangeMismatch {
            descriptors: ranges.iter().map(|own| own.encode()).collect(),
        };
        let name = (range, request.client, request.seq);
        let mut state = lock(&self.merges.state);
        let asked = match state.requests.get(&name) {
            Some(asked) if asked.stands.is_none() => return Ok(None),
            _ => state.requests.remove(&name),
        };
        if range.is_system() || right.is_system() {
            return Err(refused(SplitRefusal::SystemRange));
        }
        let Some(wait) = self.merges.wait else {
            return Err(refused(SplitRefusal::NoMergeWait));
        };
        if core.changing() {
            return Err(refused(SplitRefusal::ConfigurationChanging));
        }
        let Some(left) = lock(&self.descriptors).get(&range).cloned() else {
            return Err(standing(&[]));
        };
        if !self.may_change(range, begin, core) {
            return Err(standing(&[&left]));
        }
        // Asked after the table: a split is on the list before the table has the range as it left it.
        // D-262
        if self.has_a_split_open(range) {
            return Err(refused(SplitRefusal::SplitOpen));
        }
        let (now, came) = (state.now, asked.as_ref().map(|asked| asked.since));
        if let Some((out, (number, status))) =
            asked.and_then(|asked| Some((asked.out, asked.stands?)))
        {
            let begins = merge::request(
                (&left, core.changing()),
                (&status.right, status.changing, status.open),
                Some(wait.get()),
                rules_under(self.range_variants),
            );
            // Not older than the request, or no refusal.
            if out != Some(number) || begins.is_ok() {
                return begins.map(Some).map_err(|refusal| match refusal {
                    Refusal::NoBound => refused(SplitRefusal::NoMergeWait),
                    Refusal::Changing => refused(SplitRefusal::ConfigurationChanging),
                    Refusal::SplitOpen => refused(SplitRefusal::SplitOpen),
                    // Both ranges as they stand. They say which voters differ, so which replica to move (D-208).
                    Refusal::NotAdjacent | Refusal::NotLive | Refusal::Voters { .. } => {
                        standing(&[&left, &status.right])
                    }
                });
            }
        }
        // The last range of the keyspace has none to its right.
        let Some(end) = user_key_of(&left.end).map(Bytes::copy_from_slice) else {
            return Err(standing(&[&left]));
        };
        // One that looks for R at an end that L no longer has would find another range there, for as long as
        // requests come that wait for it.
        let question = state.questions.entry((range, right));
        let question = question.or_insert_with(|| Errand::new(right, None, None));
        if question.key.as_ref() != Some(&end) {
            *question = Errand::new(right, None, Some(end));
        }
        let wakes = question.turn_to(Some(Want::Stands));
        let asked = Asked {
            term: core.term(),
            from,
            right,
            since: came.unwrap_or(now),
            // What is out by now was asked after a request that has come back.
            out: question.number.filter(|_| came.is_none()),
            stands: None,
        };
        state.requests.insert(name, asked);
        if wakes {
            self.wake_merges(&mut state);
        }
        Ok(None)
    }

    /// One tick of the merges that this node carries out.
    ///
    /// It holds the lock on [`Merges`] and takes a replica's for a moment. What a core's own input and its
    /// step ask of [`Merges`] takes the two the other way round. All three run in the node's `raft`
    /// task, so none waits for another. The `merge` task takes the first of the two locks alone.
    pub(in crate::server) fn coordinate(&self, cores: &Cores) {
        let mut state = lock(&self.merges.state);
        let state = &mut *state;
        state.now += 1;
        let led = |range: RangeId| cores.core(range).filter(|core| core.role() == Role::Leader);
        let leads = |range, term| led(range).is_some_and(|core| core.term() == term);
        state
            .attempts
            .retain(|(range, _), attempt| leads(*range, attempt.term));
        state
            .requests
            .retain(|(range, ..), asked| leads(*range, asked.term));
        let own = |range: RangeId| lock(&self.descriptors).get(&range).cloned();
        state.thaws.retain(|range, thaw| {
            leads(*range, thaw.term) && own(*range).is_some_and(|own| own.state == thaw.freeze)
        });
        self.give_up_requests(state);
        // D-276: the core of a server that joins is told by the `raft` task before each step.
        let change = |range| cores.core(range).and_then(Raft::change_id);
        state.joins.keep(change);
        if !state.running && !state.joins.is_empty() {
            self.wake_merges(state);
        }
        if self.range_variants.contains(RangeVariant::MergesByHand) {
            return;
        }
        for range in cores.ranges().filter(|range| !range.is_system()) {
            if let (Some(core), Some(own)) = (led(range), own(range)) {
                match own.state {
                    RangeState::Merging { .. } => {
                        // Before it has applied an entry of its own term, a leader can have the abort in
                        // its log and not know it. The right range may be free on that abort, and to ask
                        // for its freeze would take it from the clients for one more wait.
                        // D-NNN
                        let early = RangeVariant::AttemptTakenUpAtOnce;
                        if core.applied_own_term() || self.range_variants.contains(early) {
                            state.take_up(&own, core, rules_under(self.range_variants));
                        }
                    }
                    RangeState::Subsumed { .. } => self.thaw(state, &own, core),
                    _ => {}
                }
            }
        }
        let names: Vec<(RangeId, Index)> = state.attempts.keys().copied().collect();
        for name in names {
            if let Some(core) = led(name.0) {
                self.go_on(state, name, core);
            }
        }
    }

    /// The operators whose requests have lived for as long as [`REQUEST_LIVES`] says hear how L stands. They
    /// ask again if they still want it.
    ///
    /// Not so one that R's leader has answered. It is on its way back to L's core and can wait there
    /// behind a persist. Were it given up here, [`ServerHost::merge_asked`] would take it for a new
    /// one at its turn, and could begin the attempt after the operator has had its answer. That call
    /// takes it out, or the tick that finds the office gone.
    fn give_up_requests(&self, state: &mut State) {
        let wait = self.merges.wait.map_or(0, NonZeroU64::get);
        let (now, lives) = (state.now, wait.max(REQUEST_LIVES));
        state.requests.retain(|&(range, client, seq), asked| {
            let waits = asked.stands.is_some() || now.saturating_sub(asked.since) < lives;
            if !waits {
                self.answer_later(range, asked.from, client, seq, self.how_it_stands(range));
            }
            waits
        });
        state.drop_questions();
    }

    /// What an operator hears whose request begins nothing: `range` as this node's table has it.
    pub(in crate::server) fn how_it_stands(&self, range: RangeId) -> Reply {
        let own = lock(&self.descriptors)
            .get(&range)
            .map(RangeDescriptor::encode);
        Reply::RangeMismatch {
            descriptors: own.into_iter().collect(),
        }
    }

    /// What comes next for one attempt, by the rules.
    fn go_on(&self, state: &mut State, name: (RangeId, Index), core: &Raft) {
        let (range, now) = (name.0, state.now);
        let without = self.merges.without.into_iter();
        let rules = without.fold(rules_under(self.range_variants), Rules::and_without);
        let left = lock(&self.descriptors).get(&range).cloned();
        let records = self
            .replica(range)
            .map(|replica| lock(&replica).given_up.clone());
        let (Some(left), Some(mut attempt)) = (left, state.attempts.remove(&name)) else {
            return;
        };
        for status in std::mem::take(&mut attempt.stands) {
            attempt.coordinator.heard(&status, &left, rules);
        }
        if let Some(right) = lock(&self.descriptors).get(&attempt.errand.right) {
            attempt.coordinator.saw_own(right, &left, rules);
        }
        let view = View {
            left: &left,
            records: &records.unwrap_or_default(),
            own_term_applied: core.applied_own_term(),
            changing: core.changing(),
            applied: &attempt.applied,
            now,
            bound: self.merges.wait.map(NonZeroU64::get),
        };
        let acts = attempt.coordinator.next(&view, rules);
        let under_way = matches!(left.state, RangeState::Merging { begun, .. } if begun == name.1);
        if !under_way && (attempt.freed || acts.is_empty()) {
            return;
        }
        let mut want = None;
        // What this tick does not ask for again is not wanted any more.
        let before = attempt.proposal.take();
        for act in acts {
            let proposal = match &act {
                Act::Freeze(subsume) => {
                    want = Some(Want::Freeze(subsume.clone()));
                    None
                }
                Act::AskApplied(behind) => {
                    want = Some(Want::Applied(behind.clone()));
                    None
                }
                Act::Unfreeze(unfreeze) => {
                    want = Some(Want::Unfreeze(unfreeze.clone()));
                    None
                }
                Act::Merge(entry) => Some(Entry::Merge(entry.clone())),
                Act::Abort(entry) => Some(Entry::Abort(entry.clone())),
            };
            if let Some(entry) = proposal {
                let number = self.append_own(state, range, entry.command());
                let same = before.as_ref().filter(|(_, asked)| *asked == act);
                let asks = Asks::with(same.map(|(asks, _)| *asks), number);
                attempt.proposal = Some((asks, act));
            }
        }
        let wakes = attempt.errand.turn_to(want);
        state.attempts.insert(name, attempt);
        if wakes {
            self.wake_merges(state);
        }
    }

    /// One tick of the frozen range `own`, which this node leads: what became of the attempt that froze
    /// it (SHARD.md §6)? Its coordinator can have failed after the abort and before the unfreeze.
    ///
    /// It asks once the range has been frozen for as long as a coordinator waits, and again after every
    /// such time. An attempt that is open is told as open, so to ask early costs a message and nothing
    /// else. A node that was given no wait begins no merge, but it can lead a range that another node's
    /// merge froze. It waits for one longest election timeout.
    ///
    /// L had the same voters, so most often this node has the record itself. It looks first at the aborts
    /// that it has applied since it started. It takes that list and not L's table, since a record is in
    /// the list only once it is in the trace (D-244). The table can be ahead of the trace here: this
    /// node may follow in L, and an install and a start both fill what a replica has applied before
    /// they state its descriptor. So the list lacks what came by a snapshot or before the start. That
    /// costs one ask through meta, as where the node has no L, and it can answer nothing wrong.
    fn thaw(&self, state: &mut State, own: &RangeDescriptor, core: &Raft) {
        let RangeState::Subsumed { into, .. } = own.state else {
            return;
        };
        let (now, longest) = (state.now, self.raft.election_ticks.1);
        let rules = rules_under(self.range_variants);
        let mut thaw = state.thaws.remove(&own.range).unwrap_or_else(|| Thaw {
            term: core.term(),
            freeze: own.state.clone(),
            since: now,
            asked: None,
            errands: Vec::new(),
            records: Vec::new(),
            proposal: None,
            proposed: false,
        });
        let mut wakes = false;
        let bound = self.merges.wait.map_or(longest, NonZeroU64::get);
        if thaw.records.is_empty() && merge::ask_is_due(thaw.since, thaw.asked, now, bound, rules) {
            thaw.asked = Some(now);
            let here = self
                .replica(RangeId(into))
                .map(|replica| lock(&replica).given_up.clone())
                .unwrap_or_default();
            if merge::unfreeze_on(own, &here, rules).is_some() {
                thaw.records = here;
            } else {
                // One that nobody has answered goes on. An answered one begins with meta again, since
                // the record can have moved with its key since then.
                thaw.errands.retain(|errand| errand.want.is_some());
                for key in merge::keys_to_ask(own, rules) {
                    let key = user_key_of(&key).map(Bytes::copy_from_slice);
                    if key.is_some() && thaw.errands.iter().all(|errand| errand.key != key) {
                        let mut errand = Errand::new(RangeId(into), None, key);
                        errand.heir = true;
                        wakes |= errand.turn_to(Some(Want::Stands));
                        thaw.errands.push(errand);
                    }
                }
            }
        }
        if let Some(unfreeze) = merge::unfreeze_on(own, &thaw.records, rules)
            && !thaw.proposed
        {
            thaw.errands.clear();
            let command = Entry::Unfreeze(unfreeze).command();
            let number = self.append_own(state, own.range, command);
            thaw.proposal = Some(Asks::with(thaw.proposal, number));
        }
        state.thaws.insert(own.range, thaw);
        if wakes {
            self.wake_merges(state);
        }
    }
}

/// The node's `merge` task: it sends what the attempts and the requests in [`Merges`] need from other
/// ranges, and writes there what comes back.
#[allow(clippy::too_many_arguments)]
async fn merge_sender<E: Environment>(
    env: E,
    id: ServerId,
    sock: Arc<<E::Net as Network>::Socket>,
    addrs: BTreeMap<ServerId, SocketAddr>,
    peer_lookup: Option<PeerLookup>,
    meta: Vec<ServerId>,
    merges: Arc<Merges>,
    local: Queue<Local>,
    resend: Resend,
) {
    loop {
        let due = lock(&merges.state).due();
        let event = {
            let wake = pin!(merges.wake.pop());
            let answer = pin!(merges.answers.pop());
            let inner = pin!(race(&env, wake, answer));
            let timer = pin!(async {
                match due {
                    None => std::future::pending::<()>().await,
                    Some(due) => env.clock().sleep_until(due).await,
                }
            });
            race(&env, inner, timer).await
        };
        let now = env.clock().now();
        let route = |peer| registry::route(&addrs, peer_lookup.as_ref(), peer, now);
        match event {
            Either::Left(Either::Left(None) | Either::Right(None)) => return,
            Either::Left(Either::Left(Some(()))) | Either::Right(()) => {}
            Either::Left(Either::Right(Some((from, answer)))) => {
                let sent_by = |peer| route(peer) == Some(from);
                let go_on = lock(&merges.state).heard(&answer, sent_by);
                for request in go_on {
                    local.push(request);
                }
            }
        }
        let sends = lock(&merges.state).sends(&meta, now, resend);
        for (to, range, seq, command) in sends {
            let request = RangedRequest {
                range,
                generation: FIRST_GENERATION,
                request: Request {
                    client: merge_client(id),
                    seq,
                    command,
                },
            };
            if let Some(addr) = route(to) {
                let _ = sock.send(addr, request.encode()).await;
            }
        }
    }
}
