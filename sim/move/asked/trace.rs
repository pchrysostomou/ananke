//! What the trace says of the replicas that a node holds, to be put beside what the node says.
//!
//! The words are made from the events alone. A core changes in a step, and the events of the
//! step are traced once it is durable. So an event of a core counts from the instant at which
//! the step was decided, and an event of the node's tables from the one at which it is traced.
// D-246

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, RangeCause, RangeState, RecoveredAs, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::Reply;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::range::RangeId;
use ananke_shard::rebalance::RangeView;
use ananke_shard::summary::{NodeSummary, ReplicaSummary};

use super::super::{INCOMING, id};
use crate::raft::server_addr;

/// How long after the event that makes the right half of a split the node may still not name it:
/// it is named once its core is there. Asked every millisecond on 20 seeds, a node lacked it for
/// up to 1.66 ms.
const MAKES: Duration = Duration::from_micros(2_400);
/// The same for a replica that an install makes. The node reads the whole range back and opens its
/// store before the core is there. Asked every millisecond on 200 seeds, a node first named one 18
/// to 79 ms after the event. A larger range takes longer.
const INSTALLS: Duration = Duration::from_millis(118);
/// How long after the event of its removal the node may still name a replica, as it was. The engine
/// traces the event at the switch to a manifest without the replica's data, and then deletes the tables
/// and the log segments that held them. The task that collects the replica waits for that deletion, and
/// takes the replica out of the node's tables in the step after it. Asked every millisecond on 1,000
/// seeds, a node named one for up to 7.03 ms (52143714170). The bound is half as long again. A node that
/// forgot a replica 50 ms late is named on the 20 seeds of the test (52145572797).
const LEAVES: Duration = Duration::from_micros(10_540);
/// How long after a replica has applied the last configuration of a change the node may still say
/// that the change is under way: the core hears of the apply in a step of its own, which waits while
/// what an earlier step wrote is not durable. Asked every millisecond on 1,000 seeds, a node said so
/// in 9 answers, for up to 2.51 ms (52130205894). The bound is half as long again.
// PROPOSED(D-NNN)
const TELLS: Duration = Duration::from_micros(3_770);

/// One answer of a node.
pub(super) struct Told {
    /// The node.
    pub(super) node: u64,
    /// When the question reached it.
    pub(super) asked: Instant,
    /// When the answer left it. It was made between the two.
    pub(super) told: Instant,
    /// The answer.
    pub(super) says: NodeSummary,
}

/// The nodes by the addresses they serve at.
fn servers() -> BTreeMap<SocketAddr, u64> {
    (1..=INCOMING)
        .map(|node| (server_addr(node), node))
        .collect()
}

/// Every answer to `asker`'s questions, in the order in which they left.
///
/// # Errors
///
/// An answer that is no summary, one to a question that never came, and a question that a node
/// did not answer: it came more than `within` before the run's end, and the node did not crash
/// after it.
pub(super) fn answers(
    records: &[TraceRecord],
    asker: SocketAddr,
    within: Duration,
) -> Result<Vec<Told>, String> {
    let servers = servers();
    let mut sent = BTreeMap::new();
    let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut answers = Vec::new();
    for record in records {
        match &record.event {
            TraceEvent::MessageSent {
                id, from, payload, ..
            } if *from == asker => {
                let question = RangedRequest::decode(payload.bytes().clone())
                    .map_err(|why| format!("a question that nobody can read: {why}"))?;
                sent.insert(*id, question.request.seq);
            }
            TraceEvent::MessageDelivered { id, to, .. } => {
                if let (Some(seq), Some(node)) = (sent.remove(id), servers.get(to)) {
                    open.insert((*node, seq), record.at);
                }
            }
            TraceEvent::MessageSent {
                from, to, payload, ..
            } if *to == asker => {
                let node = servers[from];
                let answer = RangedResponse::decode(payload.bytes().clone())
                    .map_err(|why| format!("node {node}'s answer: {why}"))?
                    .response;
                let says = match answer.reply {
                    Reply::Outcome(Outcome::Value(Some(bytes))) => NodeSummary::decode(bytes)
                        .map_err(|why| format!("node {node}'s answer: {why}"))?,
                    other => return Err(format!("node {node} answered {other:?}")),
                };
                let asked = open
                    .remove(&(node, answer.seq))
                    .ok_or_else(|| format!("node {node} answered what it was not asked"))?;
                answers.push(Told {
                    node,
                    asked,
                    told: record.at,
                    says,
                });
            }
            TraceEvent::NodeCrashed { .. } => {
                let crashed = record.node.map(id);
                open.retain(|(node, _), _| Some(*node) != crashed);
            }
            _ => {}
        }
    }
    let end = records
        .last()
        .map_or(Instant::from_nanos(0), |last| last.at);
    match open
        .iter()
        .find(|(_, asked)| end.duration_since(**asked) > within)
    {
        Some(((node, _), asked)) => Err(format!("node {node} was asked at {asked:?} in vain")),
        None => Ok(answers),
    }
}

/// One thing that the trace says of a replica.
enum Fact<'a> {
    /// An event about it.
    Traced(&'a TraceEvent),
    /// A request to hand over has reached the node.
    AskedToHandOver,
    /// The node has answered that request. If its core has begun a hand-over by it, an event says
    /// so.
    TookTheRequest,
}

/// What the trace says of one replica from some instant on.
#[derive(Clone, Default)]
pub(super) struct Replica {
    /// Whether the node holds it.
    held: bool,
    /// When it was made, by a split or an install, and for how long from then on the node may still
    /// not name it.
    made: Option<(Instant, Duration)>,
    /// Whether the node has a placeholder for its range, and no replica.
    pub(super) placeholder: bool,
    /// When it left the node.
    left: Option<Instant>,
    term: u64,
    leads: bool,
    quarantined: bool,
    /// The generation of the last descriptor that it has applied, and its voters.
    // PROPOSED(D-NNN)
    generation: u64,
    described: Vec<u64>,
    live: bool,
    /// Whether it has taken a change on and not proposed it yet.
    accepted: bool,
    joint: bool,
    /// The voters that the change it has taken on, or the joint configuration, leads to.
    // PROPOSED(D-NNN)
    leads_to: Vec<u64>,
    /// The index of the configuration in force, and its voters.
    configured_at: u64,
    voters: Vec<u64>,
    commit: u64,
    applied: u64,
    /// When it applied the configuration in force, and so the last one of a change.
    // PROPOSED(D-NNN)
    over: Option<Instant>,
    /// The last index of the snapshot that it has. A start takes no more than that as committed,
    /// so a replica can say that a change is under way until its leader has told it of a commit.
    snapshot: u64,
    handing_over: bool,
    /// Whether `TimeoutNow` has left in this term. A hand-over has no end from then on.
    handed_over: bool,
    /// Whether a request to hand over has come and is not answered yet.
    asked: bool,
}

impl Replica {
    fn take(&mut self, at: Instant, fact: &Fact<'_>) {
        let event = match fact {
            Fact::Traced(event) => event,
            Fact::AskedToHandOver => {
                self.asked = self.leads;
                return;
            }
            Fact::TookTheRequest => {
                self.asked = false;
                return;
            }
        };
        match event {
            TraceEvent::NodeCrashed { .. } => *self = Self::default(),
            TraceEvent::RangeRemoved { .. } => {
                self.held = false;
                self.left = Some(at);
            }
            TraceEvent::RangeReplicaCreated { .. } => self.placeholder = true,
            TraceEvent::RangeCreated {
                cause,
                generation,
                floor_term,
                voters,
                ..
            } => {
                self.generation = *generation;
                self.live = true;
                self.placeholder = false;
                self.voters.clone_from(voters);
                self.described.clone_from(voters);
                // A replica of the cluster's first start is held once its core is there.
                self.held |= *cause != RangeCause::Bootstrap;
                let within = match cause {
                    RangeCause::Snapshot => INSTALLS,
                    _ => MAKES,
                };
                self.made = Some((at, within));
                if *cause == RangeCause::Split {
                    self.term = *floor_term;
                }
            }
            TraceEvent::RangeDescriptor {
                generation,
                voters,
                state,
                ..
            } => {
                self.generation = *generation;
                self.described.clone_from(voters);
                self.live = *state == RangeState::Live;
            }
            TraceEvent::RaftRecovered {
                term,
                applied,
                state,
                ..
            } => {
                self.held = true;
                self.placeholder = false;
                self.term = *term;
                self.commit = self.snapshot;
                self.applied = *applied;
                self.quarantined = *state != RecoveredAs::Neither;
                self.leads = false;
                self.accepted = false;
                self.handing_over = false;
                self.handed_over = false;
            }
            TraceEvent::RaftTerm { term, role, .. } => {
                self.term = *term;
                self.leads = *role == "leader";
                self.accepted = false;
                self.handing_over = false;
                self.handed_over = false;
            }
            TraceEvent::RaftChangeAccepted { voters, .. } => {
                self.accepted = true;
                self.leads_to.clone_from(voters);
            }
            // D-245
            TraceEvent::RaftChangeGivenUp { .. } => self.accepted = false,
            TraceEvent::RaftConfig {
                index,
                joint,
                old,
                new,
                ..
            } => {
                self.leads_to.clone_from(new);
                self.accepted = false;
                self.voters.clone_from(old);
                self.joint = *joint;
                self.configured_at = *index;
            }
            TraceEvent::RaftCommit { index, .. } => self.commit = *index,
            TraceEvent::RaftApply { index, .. } => {
                self.applied = *index;
                if self.configured_at == *index {
                    self.over = Some(at);
                }
            }
            TraceEvent::RaftSnapshot { last_index, .. } => {
                self.snapshot = *last_index;
                self.applied = self.applied.max(*last_index);
            }
            // D-250
            TraceEvent::RaftHandOver { .. } => self.handing_over = true,
            TraceEvent::RaftHandOverEnded { .. } => self.handing_over = self.handed_over,
            TraceEvent::RaftTransfer { .. } => {
                self.handing_over = true;
                self.handed_over = true;
            }
            _ => {}
        }
    }

    /// Whether it has left the node.
    pub(super) fn gone(&self) -> bool {
        !self.held && self.left.is_some()
    }

    /// What the node should say of it: nothing where it holds none.
    fn word(&self, range: u64) -> Option<ReplicaSummary> {
        self.held.then(|| self.named(range))
    }

    /// The voter that leaves and the one that comes, where this replica leads a change of one voter
    /// for another. The last configuration no longer names the one that left, and the descriptor
    /// does until it is applied.
    // PROPOSED(D-NNN)
    fn swaps(&self) -> Option<(ServerId, ServerId)> {
        let only = |of: &[u64], but: &[u64]| {
            let rest: Vec<u64> = of.iter().copied().filter(|id| !but.contains(id)).collect();
            <[u64; 1]>::try_from(rest).ok().map(|[id]| ServerId(id))
        };
        let new = if self.accepted || self.joint {
            &self.leads_to
        } else {
            &self.voters
        };
        let ends = || Some((only(&self.described, new)?, only(new, &self.described)?));
        self.leads.then(ends).flatten()
    }

    fn named(&self, range: u64) -> ReplicaSummary {
        ReplicaSummary {
            range: RangeId(range),
            term: self.term,
            generation: self.generation,
            leads: self.leads,
            quarantined: self.quarantined,
            changing: self.accepted
                || self.joint
                || self.configured_at > self.commit.min(self.applied),
            swaps: self.swaps(),
            handing_over: self.handing_over,
            live: self.live,
        }
    }

    /// Whether `said` is what the node should say of it at `at`. While a request to hand over is in
    /// the node, either word is right. So it is for [`MAKES`], [`INSTALLS`], [`LEAVES`] and
    /// [`TELLS`].
    fn agrees(&self, range: u64, said: Option<ReplicaSummary>, at: Instant) -> bool {
        let just = |since: Option<(Instant, Duration)>| {
            since.is_some_and(|(since, within)| at.duration_since(since) <= within)
        };
        if self.held && said.is_none() {
            return just(self.made);
        }
        if self.gone() && said == Some(self.named(range)) {
            return just(self.left.map(|left| (left, LEAVES)));
        }
        let told = just(self.over.map(|over| (over, TELLS)));
        let either = |(word, said): (ReplicaSummary, ReplicaSummary)| ReplicaSummary {
            handing_over: word.handing_over || (self.asked && said.handing_over),
            changing: word.changing || (told && said.changing),
            ..word
        };
        self.word(range).zip(said).map(either) == said
    }

    /// How `said` differs from what the node should say of it at `at`.
    fn differs(&self, range: u64, said: Option<ReplicaSummary>, at: Instant) -> String {
        match (self.word(range), said) {
            (Some(is), Some(said)) => {
                let flags = [
                    ("leads", said.leads, is.leads),
                    ("quarantined", said.quarantined, is.quarantined),
                    ("under change", said.changing, is.changing),
                    ("handing over", said.handing_over, is.handing_over),
                    ("live", said.live, is.live),
                ];
                let flags = flags
                    .into_iter()
                    .filter(|(_, said, is)| said != is)
                    .map(|(what, said, is)| format!("{what}: {said}, and the trace says {is}"));
                let numbers = [
                    ("term", said.term, is.term),
                    ("generation", said.generation, is.generation),
                ];
                let numbers = numbers
                    .into_iter()
                    .filter(|(_, said, is)| said != is)
                    .map(|(what, said, is)| format!("{what} {said}, and the trace says {is}"));
                let ends = (said.swaps != is.swaps)
                    .then(|| format!("swaps {:?}, and the trace says {:?}", said.swaps, is.swaps));
                let wrong: Vec<String> = numbers.chain(flags).chain(ends).collect();
                format!("says of range {range} {}", wrong.join("; "))
            }
            (Some(_), None) => format!(
                "does not name range {range}, which it has had for {:?}",
                self.made.map(|(made, _)| at.duration_since(made))
            ),
            (None, _) if self.placeholder => {
                format!("names range {range}, for which it has a placeholder alone")
            }
            (None, _) => match self.left {
                Some(left) => format!(
                    "names range {range}, which left it {:?} before",
                    at.duration_since(left)
                ),
                None => format!("names range {range}, which it does not hold"),
            },
        }
    }
}

/// What the trace says of every node's replicas, and since when.
#[derive(Default)]
pub(super) struct Words {
    /// By node and range, each word with the instant from which on it holds.
    replicas: BTreeMap<(u64, u64), Vec<(Instant, Replica)>>,
    /// When each node that a re-seed gave its engine refused the one before.
    reseeded: BTreeMap<u64, Instant>,
    /// The nodes' crashes.
    crashes: Vec<(u64, Instant)>,
}

/// The range that an event of a replica is about, for the events that change a word.
fn range_of(event: &TraceEvent) -> Option<u64> {
    match event {
        TraceEvent::RangeReplicaCreated { range }
        | TraceEvent::RangeRemoved { range, .. }
        | TraceEvent::RangeCreated { range, .. }
        | TraceEvent::RangeDescriptor { range, .. }
        | TraceEvent::RaftRecovered { range, .. }
        | TraceEvent::RaftTerm { range, .. }
        | TraceEvent::RaftChangeAccepted { range, .. }
        | TraceEvent::RaftChangeGivenUp { range, .. }
        | TraceEvent::RaftConfig { range, .. }
        | TraceEvent::RaftCommit { range, .. }
        | TraceEvent::RaftApply { range, .. }
        | TraceEvent::RaftSnapshot { range, .. }
        | TraceEvent::RaftHandOver { range, .. }
        | TraceEvent::RaftHandOverEnded { range, .. }
        | TraceEvent::RaftTransfer { range, .. } => Some(*range),
        _ => None,
    }
}

impl Words {
    pub(super) fn of(records: &[TraceRecord]) -> Self {
        let servers = servers();
        let mut words = Self::default();
        let mut facts: BTreeMap<(u64, u64), Vec<(Instant, Fact<'_>)>> = BTreeMap::new();
        // Each request to hand over: by its message until it comes, then by its number.
        let mut sent = BTreeMap::new();
        let mut open = BTreeMap::new();
        for record in records {
            match &record.event {
                TraceEvent::MessageSent {
                    id,
                    from,
                    to,
                    payload,
                } if servers.contains_key(to) && !servers.contains_key(from) => {
                    if let Ok(asked) = RangedRequest::decode(payload.bytes().clone())
                        && matches!(asked.request.command, Command::Transfer { .. })
                    {
                        sent.insert(*id, asked);
                    }
                }
                TraceEvent::MessageDelivered { id, to, .. } => {
                    if let Some(asked) = sent.remove(id) {
                        let at = (servers[to], asked.range.get());
                        open.insert((asked.request.client, asked.request.seq), at);
                        let fact = (record.at, Fact::AskedToHandOver);
                        facts.entry(at).or_default().push(fact);
                    }
                }
                TraceEvent::MessageSent {
                    from, to, payload, ..
                } if servers.contains_key(from) && !servers.contains_key(to) => {
                    if let Ok(answer) = RangedResponse::decode(payload.bytes().clone())
                        && let Some(at) =
                            open.remove(&(answer.response.client, answer.response.seq))
                    {
                        let fact = (record.at, Fact::TookTheRequest);
                        facts.entry(at).or_default().push(fact);
                    }
                }
                _ => {}
            }
            let Some(node) = record.node.map(id) else {
                continue;
            };
            match &record.event {
                TraceEvent::RaftRefused { .. } => {
                    words.reseeded.entry(node).or_insert(record.at);
                }
                TraceEvent::NodeCrashed { .. } => {
                    words.crashes.push((node, record.at));
                    for (_, facts) in facts.range_mut((node, 0)..=(node, u64::MAX)) {
                        facts.push((record.at, Fact::Traced(&record.event)));
                    }
                }
                event => {
                    let at = match event {
                        TraceEvent::RaftTerm { .. }
                        | TraceEvent::RaftChangeAccepted { .. }
                        | TraceEvent::RaftChangeGivenUp { .. }
                        | TraceEvent::RaftConfig { .. }
                        | TraceEvent::RaftCommit { .. }
                        | TraceEvent::RaftHandOver { .. }
                        | TraceEvent::RaftHandOverEnded { .. }
                        | TraceEvent::RaftTransfer { .. } => record.decided,
                        _ => record.at,
                    };
                    if let Some(range) = range_of(event) {
                        let facts = facts.entry((node, range)).or_default();
                        facts.push((at, Fact::Traced(event)));
                    }
                }
            }
        }
        for (replica, mut facts) in facts {
            facts.sort_by_key(|(at, _)| *at);
            let mut now = Replica::default();
            let said = facts.iter().map(|(at, fact)| {
                now.take(*at, fact);
                (*at, now.clone())
            });
            words.replicas.insert(replica, said.collect());
        }
        words
    }

    /// The words that held at `at` about each range that `node` ever had to do with. There is
    /// more than one where something changed at that very instant.
    pub(super) fn at(&self, node: u64, at: Instant) -> BTreeMap<u64, &[(Instant, Replica)]> {
        let of = self.replicas.range((node, 0)..=(node, u64::MAX));
        of.filter_map(|((_, range), words)| {
            let to = words.partition_point(|(since, _)| *since <= at);
            let from = words.partition_point(|(since, _)| *since < at);
            let held = &words[from.saturating_sub(1)..to];
            (!held.is_empty()).then_some((*range, held))
        })
        .collect()
    }

    /// Whether a re-seed had built `node`'s engine by `at`, and whether the node had crashed
    /// since then.
    pub(super) fn reseeded(&self, node: u64, at: Instant) -> (bool, bool) {
        let since = self.reseeded.get(&node).filter(|since| **since <= at);
        let again = |since: &Instant| {
            let mut crashes = self.crashes.iter();
            crashes.any(|(crashed, when)| *crashed == node && since < when && *when <= at)
        };
        (since.is_some(), since.is_some_and(again))
    }

    /// What a view of `range` should be at `at`, on a cluster where nothing is under way: the
    /// leader of the latest term, its voters, and the other nodes that hold a replica.
    pub(super) fn view(&self, range: u64, at: Instant) -> Option<RangeView> {
        let held: Vec<(u64, &Replica)> = (1..=INCOMING)
            .filter_map(|node| Some((node, &self.at(node, at).remove(&range)?.last()?.1)))
            .filter(|(_, replica)| replica.held)
            .collect();
        let leaders = held.iter().filter(|(_, replica)| replica.leads);
        let (leader, first) = leaders.max_by_key(|(_, replica)| replica.term)?;
        let voters: BTreeSet<ServerId> = first.voters.iter().map(|id| ServerId(*id)).collect();
        let holders = held.iter().map(|(node, _)| ServerId(*node));
        Some(RangeView {
            leftovers: holders.filter(|node| !voters.contains(node)).collect(),
            voters,
            leader: Some(ServerId(*leader)),
            live: true,
            pending: None,
        })
    }

    /// The instant between a question's coming and its answer's going at which the trace says
    /// all that the node said.
    ///
    /// # Errors
    ///
    /// There is none. The message says how the answer differs where it differs least.
    pub(super) fn judge(&self, told: &Told) -> Result<Instant, String> {
        let mut instants = BTreeSet::from([told.asked]);
        for (_, words) in self.replicas.range((told.node, 0)..=(told.node, u64::MAX)) {
            let changes = words.iter().map(|(at, _)| *at);
            instants.extend(changes.filter(|at| told.asked < *at && *at <= told.told));
        }
        let mut least: Option<Vec<String>> = None;
        for at in instants {
            let wrong = self.wrong(told, at);
            if wrong.is_empty() {
                return Ok(at);
            }
            if least.as_ref().is_none_or(|least| wrong.len() < least.len()) {
                least = Some(wrong);
            }
        }
        Err(format!(
            "node {}, asked at {:?}, {}",
            told.node,
            told.asked,
            least.unwrap_or_default().join(", and ")
        ))
    }

    /// How the answer differs from what the trace says at `at`.
    fn wrong(&self, told: &Told, at: Instant) -> Vec<String> {
        let mut said: BTreeMap<u64, ReplicaSummary> = BTreeMap::new();
        said.extend(
            told.says
                .replicas
                .iter()
                .map(|says| (says.range.get(), *says)),
        );
        let mut wrong = Vec::new();
        for (range, words) in self.at(told.node, at) {
            let said = said.remove(&range);
            if !words.iter().any(|(_, word)| word.agrees(range, said, at)) {
                let (_, last) = words.last().expect("not empty");
                wrong.push(last.differs(range, said, at));
            }
        }
        let unheard = |range: u64| format!("names range {range}, which it never heard of");
        wrong.extend(said.into_keys().map(unheard));
        let (reseeded, _) = self.reseeded(told.node, at);
        if told.says.reseeded != reseeded {
            wrong.push(format!(
                "says that a re-seed built its engine: {}, and the trace says {reseeded}",
                told.says.reseeded
            ));
        }
        wrong
    }
}
