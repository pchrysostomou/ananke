//! The rebalancer's task: it asks, decides, and has leaders handed over and replicas moved
//! (SHARD.md §7; Q29 to Q31).
//!
//! It runs on every node that is configured with it ([`RebalanceConfig`]) and works on the one
//! whose replica of range 0 leads. That lead is its office. The host writes the term of it into an
//! [`Office`] at every tick, and the task reads it before each thing that it sends. So a node that
//! has lost range 0 asks for nothing more once it knows. While it does not know, two rebalancers
//! can be at work. That costs attempts and never safety, because a leader looks before it hands
//! over whether it leads and whether the other node votes (Q29). An attempt has its price: a leader
//! that has sent `TimeoutNow` in vain has no lease until its term ends (D-215).
//!
//! A round begins every [`RebalanceConfig::every`]. It reads the register of nodes from this node's
//! replica of range 0 and the user ranges from its replica of range 1, both as they are applied
//! here and perhaps old. Ranges 0 and 1 have no record there, so it takes them from the node's own
//! descriptors. It asks every registered node which replicas it holds (D-246), and waits until all
//! have answered or one minimum election timeout has passed. A node that has not answered by then
//! is silent for this round. Nothing is read through a Raft log, and nothing is written. Then the
//! policy ([`crate::rebalance::step`]) names at most one hand-over, and as many moves as there are
//! free slots ([`RebalanceConfig::moves`]). What became of the moves is in [`moves`].
//!
//! **A hand-over that came to nothing.** The leader's word that it hands over stays until its term
//! ends (D-246), and nothing tells the leader that nobody took over. So the task has a limit of its
//! own. Two minimum election timeouts after it asked, or first saw the word, the hand-over counts as
//! ended. The range is then left alone for the next [`PASSED_OVER`] rounds, so that one hand-over
//! that never works does not take every round's one transfer. After that the word of that term
//! counts for nothing.
//!
//! **A node that is to go.** The policy has every replica moved off it. The task says once in its
//! office that the node is empty ([`Memory::emptied`]), and an operator can stop it then. A change of
//! voters that began before the operator's command can still bring the node a replica, and the leader
//! that took it can be silent. So the word waits until a leader of every range has answered since the
//! task saw the command, or [`MOVE_BOUND`] has passed since then. Range 0's register keeps the node as
//! one that is to go.
//!
//! What the task remembers ends with the office.
//!
//! **A new office begins nothing blind.** Moves of the office before it can be in flight. Only the
//! leader of a range knows of a change there, and right after a crash some ranges have none. So the
//! task looks, and asks for no move and no hand-over, until it has had the word of a leader of every
//! range once, or [`MOVE_BOUND`] has passed since the office began. A range that is still unheard
//! then has no leader that this node knows, and the policy asks for nothing there. What it finds in
//! flight counts as a move of its own does ([`moves`]). It calls no node empty before that either: no
//! office sees a command before it begins, so this wait is a part of the one for the word.
// D-257
// D-265: the moves.
// D-269: what a new office waits for.
// D-277: the word that a node is empty.

mod moves;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Instant, RebalancePhase, Socket, TraceEvent, race};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::queue::Queue;
use ananke_raft::store::RaftStore;
use ananke_raft::types::{ServerId, Term};
use ananke_storage::Engine;
use bytes::Bytes;

use self::moves::{Moves, Next, behind, changes, led_by};
use super::{ServerHost, lock, meta_client};
use crate::client::{RangedRequest, RangedResponse};
use crate::descriptor::RangeDescriptor;
use crate::invariants::MOVE_BOUND;
use crate::meta;
use crate::range::RangeId;
use crate::range_variant::RangeVariant;
use crate::rebalance::{Action, Pending, Settings, View, step};
use crate::registry::NodeRecord;
use crate::summary::NodeSummary;
use crate::system::{self, META_RANGE, ROOT_RANGE};

/// How many rounds a range is left alone after a hand-over or a move of it that came to nothing.
const PASSED_OVER: u32 = 5;

/// What a node's rebalancer is configured with. A node without this runs none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RebalanceConfig {
    /// How long after the beginning of one round the next one begins, by the node's clock. A round
    /// that takes longer is followed at once by the next.
    pub every: Duration,
    /// How long after the node's start its first round begins. A cluster that starts elects its
    /// leaders one after the other, and evening them out before that ends would move them twice.
    pub wait: Duration,
    /// How many moves of replicas may be in flight at once, across the cluster (Q30). With none
    /// the rebalancer hands leaders over and moves nothing.
    // D-265
    pub moves: usize,
}

impl Default for RebalanceConfig {
    fn default() -> Self {
        let every = Duration::from_millis(500);
        Self {
            every,
            wait: every,
            moves: Settings::default().moves,
        }
    }
}

/// The client number that the rebalancer asks under. The answers go to its task and to nobody
/// else.
pub(super) fn rebalance_client(id: ServerId) -> u64 {
    meta_client(id) ^ (1 << 60)
}

/// The term in which this node leads range 0, or none: the rebalancer's office. The host writes it
/// at every tick, from the core of range 0 that it has then.
#[derive(Clone, Debug, Default)]
pub(super) struct Office(Arc<Mutex<Option<Term>>>);

impl Office {
    pub(super) fn set(&self, term: Option<Term>) {
        *lock(&self.0) = term;
    }

    fn held(&self) -> Option<Term> {
        *lock(&self.0)
    }
}

/// A hand-over of a range that the task asked for, or whose word it saw first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HandOver {
    /// The leader and the term in which it leads. A later office of the range ends it.
    leader: ServerId,
    term: Term,
    /// To whom, if this task asked.
    to: Option<ServerId>,
    /// When it was asked for, or first seen.
    since: Instant,
    /// `None` while it is taken to be under way. After its limit, for how many rounds more the
    /// range is left alone. At zero the leader's word counts for nothing, for the rest of its term.
    left_alone: Option<u32>,
}

/// Of which ranges a leader has answered since some moment.
// D-277
#[derive(Debug)]
struct Heard {
    since: Instant,
    of: BTreeSet<RangeId>,
}

impl Heard {
    const fn new(since: Instant) -> Self {
        Self {
            since,
            of: BTreeSet::new(),
        }
    }

    /// Takes in the answers of a round. Whether a leader of every range in `view` has answered by now,
    /// or as much time has passed as a move that began before `since` may take.
    fn all(
        &mut self,
        view: &View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        now: Instant,
    ) -> bool {
        let led = view.ranges.keys().copied();
        self.of
            .extend(led.filter(|range| led_by(answers, *range).is_some()));
        now >= self.since + MOVE_BOUND || view.ranges.keys().all(|id| self.of.contains(id))
    }
}

/// What an office knows of a node that is to go.
// D-277
#[derive(Debug)]
struct Leaving {
    /// The count of the node's record. It is another one where the node was taken back and is to go
    /// again, also if no round saw it in between.
    changes: u64,
    /// Who has answered since the first round in which this office saw that the node is to go. The
    /// answers of that round count, since a round reads the register before it asks.
    heard: Heard,
    /// The ranges whose leader named, when it last answered, a change of voters that can bring the
    /// node a replica.
    coming: BTreeSet<RangeId>,
    /// Whether this office has said that the node is empty, and nothing came to it since.
    said: bool,
}

/// What the task remembers for as long as its office lasts.
#[derive(Debug)]
struct Memory {
    term: Term,
    /// Who has answered since the office began.
    // D-269, D-277
    heard: Heard,
    hand_overs: BTreeMap<RangeId, HandOver>,
    moves: Moves,
    /// The nodes that are to go. One that was taken back is forgotten, also if it is to go again.
    // D-277
    leaving: BTreeMap<ServerId, Leaving>,
}

impl Memory {
    fn new(term: Term, began: Instant) -> Self {
        Self {
            term,
            heard: Heard::new(began),
            hand_overs: BTreeMap::new(),
            moves: Moves::default(),
            leaving: BTreeMap::new(),
        }
    }

    /// Whether the office may begin something: it has heard of every range from a leader, or it has
    /// waited for as long as a move of an earlier one may take.
    // D-269
    fn sees(
        &mut self,
        view: &View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        now: Instant,
    ) -> bool {
        self.heard.all(view, answers, now)
    }

    /// Puts what the task knows of hand-overs into `view`, and forgets the ones whose leader has
    /// another office since. `limit` is how long one is taken to be under way.
    fn settle(
        &mut self,
        view: &mut View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        now: Instant,
        limit: Duration,
    ) {
        for (id, range) in &mut view.ranges {
            let Some(leader) = range.leader else {
                continue;
            };
            let Some(term) = term_of(answers, leader, *id) else {
                continue;
            };
            let said = range.pending == Some(Pending::HandOver);
            let known = self.hand_overs.get(id);
            if known.is_some_and(|seen| (seen.leader, seen.term) != (leader, term)) {
                self.hand_overs.remove(id);
            }
            if said && !self.hand_overs.contains_key(id) {
                let seen = HandOver {
                    leader,
                    term,
                    to: None,
                    since: now,
                    left_alone: None,
                };
                self.hand_overs.insert(*id, seen);
            }
            let Some(seen) = self.hand_overs.get_mut(id) else {
                continue;
            };
            // A change of voters is the leader's word, and stands before a hand-over's.
            if changes(range.pending) {
                continue;
            }
            if seen.left_alone.is_none() && now >= seen.since + limit {
                seen.left_alone = Some(PASSED_OVER);
            }
            range.pending = match (&mut seen.left_alone, seen.to) {
                (None, Some(to)) if range.voters.contains(&to) => Some(Pending::Transfer { to }),
                (None, _) => Some(Pending::HandOver),
                (Some(0), _) => None,
                (Some(rounds), _) => {
                    *rounds -= 1;
                    view.left_alone.insert(*id);
                    Some(Pending::HandOver)
                }
            };
        }
    }

    fn asked(&mut self, range: RangeId, hand_over: HandOver) {
        self.hand_overs.insert(range, hand_over);
    }

    /// The nodes that are to go and are empty now, and of which this office has not said so yet. Every
    /// round asks, since the wait for a node counts from the first round that saw it to go.
    ///
    /// A node is empty if no range names it as a voter and it has just said that it holds nothing: no
    /// replica that votes, and none that was removed and is not deleted yet. A silent node is not
    /// called empty. The word waits as well
    ///
    /// - while a change of voters is under way that can bring the node a replica. That is one that
    ///   began before the operator's command, or one that this task did not ask for, since it does
    ///   not know then where the replica goes. What a leader named when it last answered counts by
    ///   itself. The view has a move that this task asked for in the place of it, and the leader
    ///   can have taken another one of that range before.
    /// - until a leader of every range has answered since this office saw that the node is to go, or
    ///   [`MOVE_BOUND`] has passed since then. A leader that took such a change can be silent, and the
    ///   last that it said can be from before it. An office that is new waits for the same, because it
    ///   sees no command before it begins.
    /// - while any node has a replica of a range that meta does not have. That can be the right half of a
    ///   split, which can name the node, and the node can be so far behind that it has none of it yet.
    ///   This ends: the range gets its record, or it was merged and its replicas are deleted.
    // D-277
    fn emptied(
        &mut self,
        nodes: &BTreeMap<ServerId, NodeRecord>,
        view: &View,
        answers: &BTreeMap<ServerId, NodeSummary>,
        now: Instant,
    ) -> Vec<ServerId> {
        let to_go = nodes.iter().filter(|(_, record)| record.draining);
        let to_go: BTreeMap<_, _> = to_go
            .map(|(node, record)| (*node, record.changes))
            .collect();
        self.leaving
            .retain(|node, leaving| to_go.get(node) == Some(&leaving.changes));
        let mut held = answers.values().flat_map(|answer| &answer.replicas);
        let unknown = held.any(|replica| !view.ranges.contains_key(&replica.range));
        let mut emptied = Vec::new();
        for (node, changes) in to_go {
            let leaving = self.leaving.entry(node).or_insert_with(|| Leaving {
                changes,
                heard: Heard::new(now),
                coming: BTreeSet::new(),
                said: false,
            });
            let heard = leaving.heard.all(view, answers, now);
            for id in view.ranges.keys() {
                let Some((_, said)) = led_by(answers, *id) else {
                    continue;
                };
                if said.changing && said.swaps.is_none_or(|(_, to)| to == node) {
                    leaving.coming.insert(*id);
                } else {
                    leaving.coming.remove(id);
                }
            }
            // A range that was merged into another one has no leader any more that could say so.
            leaving.coming.retain(|id| view.ranges.contains_key(id));
            let Some(answer) = answers.get(&node) else {
                continue;
            };
            let named = view
                .ranges
                .values()
                .any(|range| range.voters.contains(&node));
            let coming = view.ranges.iter().any(|(id, range)| match range.pending {
                Some(Pending::Move { to, .. }) => to == node,
                Some(Pending::Change) => self.moves.goes_to(*id).is_none_or(|to| to == node),
                _ => false,
            });
            if named || !answer.replicas.is_empty() {
                leaving.said = false;
            } else if heard && !unknown && !coming && leaving.coming.is_empty() && !leaving.said {
                leaving.said = true;
                emptied.push(node);
            }
        }
        emptied
    }
}

/// The term in which `leader` says it leads `range`.
fn term_of(
    answers: &BTreeMap<ServerId, NodeSummary>,
    leader: ServerId,
    range: RangeId,
) -> Option<Term> {
    // An answer names its ranges in order, and one that does not is refused on receipt (D-246).
    let said = &answers.get(&leader)?.replicas;
    let at = said
        .binary_search_by_key(&range, |replica| replica.range)
        .ok()?;
    Some(said[at].term)
}

/// What a round reads of this node's own tables, at one version of the engine.
struct Tables {
    /// Range 0's register.
    nodes: BTreeMap<ServerId, NodeRecord>,
    /// The user ranges, as the meta range has them, and ranges 0 and 1, which it does not have
    /// (§1): those are as this node's own replicas of them are.
    ranges: Vec<RangeDescriptor>,
}

impl Tables {
    async fn read<E: Environment>(
        engine: &Engine<E>,
        own: Vec<RangeDescriptor>,
    ) -> io::Result<Self> {
        let version = engine.snapshot();
        let span = system::node_span();
        let mut nodes = BTreeMap::new();
        for (key, value) in engine
            .scan(&span.start[..]..&span.end[..], &version)
            .await?
        {
            if let Some(id) = system::node_of(&key) {
                nodes.insert(id, NodeRecord::decode(&value)?);
            }
        }
        // Meta can hold two pieces of one range for a moment (§1). They have the same voters if they
        // are of one generation, and otherwise the later one is right.
        let mut ranges: BTreeMap<RangeId, RangeDescriptor> = BTreeMap::new();
        for (end, record) in meta::records(engine, &version).await? {
            let described = record.descriptor(end);
            let held = ranges.get(&described.range);
            if held.is_none_or(|held| held.generation < described.generation) {
                ranges.insert(described.range, described);
            }
        }
        for described in own {
            ranges.entry(described.range).or_insert(described);
        }
        Ok(Self {
            nodes,
            ranges: ranges.into_values().collect(),
        })
    }
}

/// The task. See the module.
pub(super) struct Rebalancer<E: Environment> {
    env: E,
    id: ServerId,
    sock: Arc<crate::identity::Named<E>>,
    stores: Arc<Mutex<BTreeMap<RangeId, Arc<RaftStore<E>>>>>,
    descriptors: Arc<Mutex<BTreeMap<RangeId, RangeDescriptor>>>,
    office: Office,
    answers: Queue<RangedResponse>,
    config: RebalanceConfig,
    /// The minimum election timeout: how long a round waits for the nodes' answers. Twice as long
    /// is a hand-over taken to be under way.
    timeout: Duration,
    settings: Settings,
    /// SHARD.md §10's `MoveNeverRetried`: a move that came to nothing is waited for without end.
    never_retried: bool,
    /// The number of the last request. It begins at the run's nonce, so that no answer to a
    /// request of an earlier run is taken for one of this run's.
    seq: u64,
    memory: Option<Memory>,
}

impl<E: Environment> Rebalancer<E> {
    /// The task of the node that `host` is of.
    pub(super) fn new(
        host: &ServerHost<E>,
        office: Office,
        answers: Queue<RangedResponse>,
        config: RebalanceConfig,
        timeout: Duration,
        nonce: u64,
    ) -> Self {
        let knows = |ignores| !host.range_variants.contains(ignores);
        Self {
            env: host.env.clone(),
            id: host.id,
            sock: host.sock.clone(),
            stores: host.stores.clone(),
            descriptors: host.descriptors.clone(),
            office,
            answers,
            config,
            timeout,
            settings: Settings {
                moves: config.moves,
                leaders: knows(RangeVariant::RebalancerIgnoresLeaders),
                counts: knows(RangeVariant::RebalancerIgnoresTheCap),
                drains: knows(RangeVariant::RebalancerIgnoresDrains),
                quarantine: knows(RangeVariant::RebalancerIgnoresQuarantine),
                // D-316: a rebuilt node is not emptied where its stores vote again.
                heals: host.raft.votes_again(),
                ..Settings::default()
            },
            never_retried: host.range_variants.contains(RangeVariant::MoveNeverRetried),
            seq: nonce,
            memory: None,
        }
    }

    pub(super) async fn run(mut self) {
        let mut due = self.env.clock().now() + self.config.wait;
        loop {
            // The queue closes when the node stops, and the task ends with it.
            let closed = {
                let timer = pin!(self.env.clock().sleep_until(due));
                let answer = pin!(self.answers.pop());
                match race(&self.env, answer, timer).await {
                    // An answer that came too late for its round.
                    Either::Left(late) => {
                        if late.is_some() {
                            continue;
                        }
                        true
                    }
                    Either::Right(()) => false,
                }
            };
            if closed {
                return;
            }
            due = self.env.clock().now() + self.config.every;
            let Some(term) = self.in_office() else {
                continue;
            };
            if self.round(term).await.is_none() {
                return;
            }
        }
    }

    /// The term of the office that the node has now. Traces the end of the one it had and the
    /// beginning of the one it has, where they differ, and forgets what it knew in the old one. The
    /// moves that it still waited for there are given up aloud.
    fn in_office(&mut self) -> Option<Term> {
        let held = self.office.held();
        let had = self.memory.as_ref().map(|memory| memory.term);
        if held != had {
            // How a move ends is no longer this office's to learn, so the task stops waiting for each
            // that is open and says so, as it does of one that takes too long. The change may go on.
            // Whoever has the next office hears of it from the range's leader.
            // D-265
            if let Some(ended) = self.memory.take() {
                for (range, from, to) in ended.moves.open() {
                    self.said(range, from, to, RebalancePhase::Abandoned);
                }
                self.env.trace(TraceEvent::RebalancerOffice {
                    term: ended.term,
                    began: false,
                });
            }
            if let Some(term) = held {
                self.memory = Some(Memory::new(term, self.env.clock().now()));
                self.env
                    .trace(TraceEvent::RebalancerOffice { term, began: true });
            }
        }
        held
    }

    /// One round in the office of `term`. `None` if the node has stopped.
    async fn round(&mut self, term: Term) -> Option<()> {
        let store = lock(&self.stores).get(&ROOT_RANGE).cloned();
        let own = {
            let held = lock(&self.descriptors);
            [ROOT_RANGE, META_RANGE]
                .iter()
                .filter_map(|range| held.get(range).cloned())
                .collect()
        };
        let Some(store) = store else {
            return Some(());
        };
        // An error of the engine is the node's end, and the task that writes to it says so.
        let Ok(mut tables) = Tables::read(store.engine(), own).await else {
            return Some(());
        };
        let Some(answers) = self.ask(term, &tables.nodes).await? else {
            return Some(());
        };
        let quiet = self.memory.as_mut().map(|memory| {
            memory.moves.recall(&mut tables.ranges);
            memory.moves.quiet(&answers, &tables.ranges)
        });
        let Some(described) = self
            .describe(term, &tables.nodes, quiet.unwrap_or_default())
            .await?
        else {
            return Some(());
        };
        let now = self.env.clock().now();
        let (limit, never) = (self.timeout * 2, self.never_retried);
        let Some(memory) = &mut self.memory else {
            return Some(());
        };
        memory.moves.correct(&mut tables.ranges, &described);
        let behind = behind(&answers, &tables.ranges);
        let mut view = View::of(&tables.nodes, &tables.ranges, &answers, self.settings.heals);
        let sees = memory.sees(&view, &answers, now);
        memory.settle(&mut view, &answers, now, limit);
        let due = memory
            .moves
            .settle(&mut view, &answers, (&described, &behind), now, never);
        for node in memory.emptied(&tables.nodes, &view, &answers, now) {
            self.env.trace(TraceEvent::NodeDrained { node: node.0 });
        }
        for next in due {
            self.carry_on(term, &tables.nodes, next).await?;
        }
        if !sees {
            return Some(());
        }
        for action in step(&view, &self.settings) {
            if self.in_office() != Some(term) {
                return Some(());
            }
            match action {
                Action::Transfer { range, from, to } => {
                    self.hand_over(term, &tables, &answers, (range, from, to))
                        .await?;
                }
                Action::Move { range, from, to } => {
                    let leader = view.ranges.get(&range).and_then(|seen| seen.leader);
                    self.begin(&tables, leader, (range, from, to)).await?;
                }
            }
        }
        Some(())
    }

    /// Asks the leader of `range` to hand over from `from`, which leads it, to `to`.
    async fn hand_over(
        &mut self,
        term: Term,
        tables: &Tables,
        answers: &BTreeMap<ServerId, NodeSummary>,
        (range, from, to): (RangeId, ServerId, ServerId),
    ) -> Option<()> {
        let described = tables.ranges.iter().find(|held| held.range == range);
        let (Some(address), Some(described), Some(led)) = (
            tables.nodes.get(&from).map(|record| record.address),
            described,
            term_of(answers, from, range),
        ) else {
            return Some(());
        };
        self.env.trace(TraceEvent::LeaderTransferDecided {
            range: range.0,
            from: from.0,
            to: to.0,
            term,
        });
        if let Some(memory) = &mut self.memory {
            let hand_over = HandOver {
                leader: from,
                term: led,
                to: Some(to),
                since: self.env.clock().now(),
                left_alone: None,
            };
            memory.asked(range, hand_over);
        }
        let command = Command::Transfer { to: to.0 };
        self.send(address, range, described.generation, command)
            .await
            .map(|_| ())
    }

    /// Asks the `leader` of `range` for the first time to move a replica from `from` to `to`.
    async fn begin(
        &mut self,
        tables: &Tables,
        leader: Option<ServerId>,
        (range, from, to): (RangeId, ServerId, ServerId),
    ) -> Option<()> {
        let described = tables.ranges.iter().find(|held| held.range == range);
        let address = leader.and_then(|leader| tables.nodes.get(&leader));
        let (Some(address), Some(described)) = (address.map(|record| record.address), described)
        else {
            return Some(());
        };
        self.said(range, from, to, RebalancePhase::Began);
        if let Some(memory) = &mut self.memory {
            let now = self.env.clock().now();
            memory.moves.ask(described, from, to, now);
        }
        self.ask_to_move(address, range, described.generation, from, to)
            .await
    }

    /// Says how a move ended, or asks for it again.
    async fn carry_on(
        &mut self,
        term: Term,
        nodes: &BTreeMap<ServerId, NodeRecord>,
        next: Next,
    ) -> Option<()> {
        match next {
            Next::Ended {
                range,
                from,
                to,
                phase,
            } => {
                self.said(range, from, to, phase);
                Some(())
            }
            Next::Again {
                range,
                leader,
                generation,
                from,
                to,
            } => {
                let address = nodes.get(&leader).map(|record| record.address);
                let Some(address) = address.filter(|_| self.in_office() == Some(term)) else {
                    return Some(());
                };
                self.ask_to_move(address, range, generation, from, to).await
            }
        }
    }

    fn said(&self, range: RangeId, from: ServerId, to: ServerId, phase: RebalancePhase) {
        self.env.trace(TraceEvent::RebalanceMove {
            range: range.0,
            from: from.0,
            to: to.0,
            phase,
        });
    }

    async fn ask_to_move(
        &mut self,
        leader: SocketAddr,
        range: RangeId,
        generation: u64,
        from: ServerId,
        to: ServerId,
    ) -> Option<()> {
        let command = Command::MoveReplica {
            generation,
            from: from.0,
            to: to.0,
        };
        let sent = self.send(leader, range, generation, command).await;
        sent.map(|_| ())
    }

    /// Asks each of the leaders in `quiet` for its range's descriptor, as an operator does, and
    /// gives those that came in time. The two `None` are those of [`Self::ask`].
    async fn describe(
        &mut self,
        term: Term,
        nodes: &BTreeMap<ServerId, NodeRecord>,
        quiet: Vec<(RangeId, u64, ServerId)>,
    ) -> Option<Option<BTreeMap<RangeId, RangeDescriptor>>> {
        let deadline = self.env.clock().now() + self.timeout;
        let mut asked = BTreeMap::new();
        for (range, generation, leader) in quiet {
            let Some(record) = nodes.get(&leader) else {
                continue;
            };
            if self.in_office() != Some(term) {
                return Some(None);
            }
            let command = Command::DescribeRange;
            let number = self
                .send(record.address, range, generation, command)
                .await?;
            asked.insert(number, range);
        }
        let mut described = BTreeMap::new();
        for (range, bytes) in self.collect(asked, deadline).await? {
            if let Ok(held) = RangeDescriptor::decode(bytes)
                && held.range == range
            {
                described.insert(range, held);
            }
        }
        Some((self.in_office() == Some(term)).then_some(described))
    }

    /// Asks every node in `nodes` which replicas it holds, and gives what those said that answered
    /// in time. The inner `None` is an office that ended meanwhile, the outer one a node that has
    /// stopped.
    async fn ask(
        &mut self,
        term: Term,
        nodes: &BTreeMap<ServerId, NodeRecord>,
    ) -> Option<Option<BTreeMap<ServerId, NodeSummary>>> {
        let deadline = self.env.clock().now() + self.timeout;
        let mut asked: BTreeMap<u64, ServerId> = BTreeMap::new();
        for (node, record) in nodes {
            if self.in_office() != Some(term) {
                return Some(None);
            }
            let number = self
                .send(record.address, ROOT_RANGE, 0, Command::NodeSummary)
                .await?;
            asked.insert(number, *node);
        }
        let mut answers = BTreeMap::new();
        for (node, bytes) in self.collect(asked, deadline).await? {
            if let Ok(summary) = NodeSummary::decode(bytes) {
                answers.insert(node, summary);
            }
        }
        Some((self.in_office() == Some(term)).then_some(answers))
    }

    /// Waits until `deadline` for the answers to the requests in `asked`, and gives the values that
    /// came, by what was asked. `None` if the node has stopped.
    async fn collect<K: Ord>(
        &mut self,
        mut asked: BTreeMap<u64, K>,
        deadline: Instant,
    ) -> Option<BTreeMap<K, Bytes>> {
        let mut values = BTreeMap::new();
        while !asked.is_empty() {
            let answer = {
                let answer = pin!(self.answers.pop());
                let timer = pin!(self.env.clock().sleep_until(deadline));
                match race(&self.env, answer, timer).await {
                    Either::Left(answer) => answer?,
                    Either::Right(()) => break,
                }
            };
            // An answer to an earlier round has another number.
            let Some(of) = asked.remove(&answer.response.seq) else {
                continue;
            };
            // Anything but a value is no answer: who was asked is silent.
            if let Reply::Outcome(Outcome::Value(Some(bytes))) = answer.response.reply {
                values.insert(of, bytes);
            }
        }
        Some(values)
    }

    /// Sends `command` to the node at `to` and gives its number. `None` if the node has stopped.
    async fn send(
        &mut self,
        to: SocketAddr,
        range: RangeId,
        generation: u64,
        command: Command,
    ) -> Option<u64> {
        self.seq = self.seq.wrapping_add(1);
        let request = RangedRequest {
            range,
            generation,
            request: Request {
                client: rebalance_client(self.id),
                seq: self.seq,
                command,
            },
        };
        let sent = self.sock.send(to, request.encode()).await;
        sent.is_ok().then_some(self.seq)
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::Network;
    use std::collections::BTreeSet;

    use std::path::PathBuf;

    use ananke_env::RangeState;
    use ananke_env::sim::{Sim, SimConfig};
    use ananke_raft::client::Response;
    use ananke_raft::store::KeyPrefix;
    use ananke_storage::{EngineConfig, WriteBatch};

    use super::*;
    use crate::movement::PATIENCE;
    use crate::rebalance::{NodeView, RangeView};
    use crate::summary::ReplicaSummary;
    use crate::system::MetaRecord;

    mod rounds;

    const RANGE: RangeId = RangeId(2);
    const LIMIT: Duration = Duration::from_millis(300);

    fn at(ms: u64) -> Instant {
        Instant::ZERO + Duration::from_millis(ms)
    }

    /// One range that node 1 leads in `term`, as the nodes' answers and the view have it.
    fn seen(term: u64, handing_over: bool) -> (View, BTreeMap<ServerId, NodeSummary>) {
        let mut view = View::default();
        let range = RangeView {
            voters: BTreeSet::from([1, 2, 3].map(ServerId)),
            leftovers: BTreeSet::new(),
            leader: Some(ServerId(1)),
            live: true,
            pending: handing_over.then_some(Pending::HandOver),
        };
        view.ranges.insert(RANGE, range);
        let said = NodeSummary {
            reseeded: false,
            replicas: vec![ReplicaSummary {
                range: RANGE,
                term,
                generation: 1,
                leads: true,
                quarantined: false,
                changing: false,
                swaps: None,
                handing_over,
                live: true,
            }],
        };
        (view, BTreeMap::from([(ServerId(1), said)]))
    }

    fn pending(memory: &mut Memory, now: u64, term: u64, handing_over: bool) -> Option<Pending> {
        let (mut view, answers) = seen(term, handing_over);
        memory.settle(&mut view, &answers, at(now), LIMIT);
        view.ranges[&RANGE].pending
    }

    /// The answer of a node that holds a replica of each of `ranges`, and leads none.
    fn holding(ranges: &[RangeId]) -> NodeSummary {
        let replica = |range: &RangeId| ReplicaSummary {
            range: *range,
            term: 1,
            generation: 1,
            leads: false,
            quarantined: false,
            changing: false,
            swaps: None,
            handing_over: false,
            live: true,
        };
        NodeSummary {
            reseeded: false,
            replicas: ranges.iter().map(replica).collect(),
        }
    }

    /// Node 4 is to go. The word that it is empty waits for each thing that can still be there or
    /// come there, is said once, and is said again after the node was taken back and is to go again.
    // D-277
    #[test]
    fn a_node_that_is_to_go_is_called_empty_once_and_only_when_it_is() {
        const OTHER: RangeId = RangeId(3);
        let (from, to) = (ServerId(1), ServerId(4));
        // What meta says of the range's voters, what is under way for it, what node 4 answers, and
        // whether it is to go.
        let round = |memory: &mut Memory, voters: [u64; 3], pending, answer, draining| {
            let (mut view, mut answers) = seen(1, false);
            let range = view.ranges.get_mut(&RANGE).expect("the range");
            range.voters = voters.into_iter().map(ServerId).collect();
            range.pending = pending;
            if let Some(answer) = answer {
                answers.insert(to, answer);
            }
            let record = NodeRecord {
                address: answers_at(to.0),
                draining,
                changes: 2,
                store: None,
            };
            memory.emptied(&BTreeMap::from([(to, record)]), &view, &answers, at(0))
        };
        let nothing = || Some(holding(&[]));
        let others = [1, 2, 3];
        let mut memory = Memory::new(1, at(0));
        let quiet = [
            ("it is not to go", others, None, nothing(), false),
            ("it is silent", others, None, None, true),
            ("meta names it", [1, 2, 4], None, nothing(), true),
            // A removed replica that is not deleted yet, of a range that names it no more.
            ("it holds one", others, None, Some(holding(&[RANGE])), true),
            // Of a range that meta does not have, as the right half of a split at first.
            (
                "meta lacks one",
                others,
                None,
                Some(holding(&[OTHER])),
                true,
            ),
            (
                "one is on its way",
                others,
                Some(Pending::Move { from, to }),
                nothing(),
                true,
            ),
            (
                "one may be on its way",
                others,
                Some(Pending::Change),
                nothing(),
                true,
            ),
        ];
        for (why, voters, pending, answer, draining) in quiet {
            let said = round(&mut memory, voters, pending, answer, draining);
            assert_eq!(said, [], "{why}");
        }
        let elsewhere = Some(Pending::Move {
            from,
            to: ServerId(5),
        });
        assert_eq!(round(&mut memory, others, elsewhere, nothing(), true), [to]);
        // Once, also where the node is silent for a while or a change begins elsewhere.
        for (pending, answer) in [
            (None, nothing()),
            (None, None),
            (Some(Pending::Change), nothing()),
        ] {
            assert_eq!(round(&mut memory, others, pending, answer, true), []);
        }
        assert_eq!(round(&mut memory, others, None, nothing(), true), []);
        // A move that the network had held back brought it a replica after all.
        assert_eq!(round(&mut memory, [1, 2, 4], None, nothing(), true), []);
        assert_eq!(round(&mut memory, others, None, nothing(), true), [to]);
        // It brought one of a range that has left the node out again by now, and that is deleted
        // then.
        let left_out = Some(holding(&[RANGE]));
        assert_eq!(round(&mut memory, others, None, left_out, true), []);
        assert_eq!(round(&mut memory, others, None, nothing(), true), [to]);
        assert_eq!(round(&mut memory, others, None, nothing(), false), []);
        assert_eq!(round(&mut memory, others, None, nothing(), true), [to]);
    }

    /// A new office acts once a leader of every range has answered in it, whichever round that was in,
    /// or once the bound on a move has passed. What an office before it heard counts for nothing.
    #[test]
    fn a_new_office_begins_nothing_before_it_has_heard_of_every_range() {
        let (mut view, of_one) = seen(4, false);
        let other = RangeId(3);
        let known = view.ranges[&RANGE].clone();
        view.ranges.insert(other, known);
        let mut of_other = of_one.clone();
        let said = of_other.get_mut(&ServerId(1)).expect("node 1");
        said.replicas[0].range = other;
        let mut follows = of_other.clone();
        let said = follows.get_mut(&ServerId(1)).expect("node 1");
        said.replicas[0].leads = false;
        let began = 1_000;
        let mut memory = Memory::new(4, at(began));
        for unheard in [&of_one, &follows, &BTreeMap::new()] {
            assert!(!memory.sees(&view, unheard, at(1_100)));
        }
        assert!(
            memory.sees(&view, &of_other, at(1_200)),
            "it has heard of both"
        );
        assert!(
            memory.sees(&view, &BTreeMap::new(), at(1_300)),
            "and remembers it"
        );
        let mut next = Memory::new(5, at(began));
        let bound = began + u64::try_from(MOVE_BOUND.as_millis()).expect("small");
        assert!(!next.sees(&view, &of_one, at(bound - 1)));
        assert!(next.sees(&view, &of_one, at(bound)));
    }

    /// What the engine of range 0's leader holds for the task: a register of five nodes, of which node 4
    /// is to go, and meta's records of three ranges, each on nodes 1, 2 and 3.
    async fn a_root<E: Environment>(env: &E) -> RaftStore<E> {
        let dir = EngineConfig::new(PathBuf::from("/n1"));
        let opened = RaftStore::open_dir(env.clone(), dir, KeyPrefix::group(ROOT_RANGE.get()));
        let (store, _) = opened.await.expect("the store opens");
        let mut writes = WriteBatch::new();
        for node in 1..=5 {
            let record = NodeRecord {
                address: answers_at(node),
                draining: node == 4,
                changes: 1 + u64::from(node == 4),
                store: None,
            };
            writes.put(system::node_key(ServerId(node)), record.encode());
        }
        for range in 2..=4u8 {
            let record = MetaRecord {
                start: Bytes::from(vec![b'a' + range]),
                range: RangeId(u64::from(range)),
                generation: 1,
                voters: [1, 2, 3].map(ServerId).to_vec(),
                since: 0,
            };
            let end = system::meta_record_key(&[b'b' + range]);
            writes.put(end, record.encode());
        }
        store.apply(1, writes).await.expect("an apply");
        store
    }

    /// Where `node` answers the task. The task's own socket is another one, on node 1 too.
    fn answers_at(node: u64) -> SocketAddr {
        SocketAddr::from(([10, 0, 1, u8::try_from(node).expect("small")], 7_000))
    }

    /// `node` says from `from` on what it holds to whoever asks, and nothing else.
    fn answers<E: Environment>(env: &E, node: u64, holds: NodeSummary, from: Instant) {
        let (env, said) = (env.clone(), holds.encode().expect("small"));
        env.clone().spawn("a node that answers", async move {
            let sock = env.net().bind(answers_at(node)).await.expect("a socket");
            while let Ok((to, bytes)) = sock.recv().await {
                let asked = RangedRequest::decode(bytes).expect("a request");
                let (client, seq) = (asked.request.client, asked.request.seq);
                if asked.request.command != Command::NodeSummary || env.clock().now() < from {
                    continue;
                }
                let reply = Reply::Outcome(Outcome::Value(Some(said.clone())));
                let response = Response { client, seq, reply };
                let range = asked.range;
                let answer = RangedResponse { range, response };
                sock.send(to, answer.encode()).await.expect("sent");
            }
        });
    }

    /// Of five nodes, node 4 is to go and holds nothing, and node 5 has just joined and holds nothing
    /// either. So a move to node 5 is due and node 4 is empty, by all that the task hears. Node 3 leads
    /// one of the three ranges, and is silent. A move that an earlier office began for that range may be
    /// under way, to node 4 too. So the task begins nothing and calls no node empty in this office
    /// before node 3 has answered once, or [`MOVE_BOUND`] has passed.
    // D-277
    #[test]
    fn a_new_office_waits_with_its_moves_and_its_word_for_the_leader_that_is_silent() {
        let silent_for = Duration::from_secs(1);
        for speaks in [Some(silent_for), None] {
            let mut sim = Sim::new(SimConfig::new(1));
            let node = sim.add_node();
            let env = sim.env(node);
            let world = env.clone();
            env.spawn("the test", async move {
                let store = Arc::new(a_root(&world).await);
                let (mut task, _office) = in_term_3(world.clone()).await;
                lock(&task.stores).insert(ROOT_RANGE, store);
                let began = task.memory.as_ref().expect("an office").heard.since;
                for node in 1..=5 {
                    let mut holds = holding(if node < 4 {
                        &[RANGE, RangeId(3), RangeId(4)]
                    } else {
                        &[]
                    });
                    if let Some(leads) = holds
                        .replicas
                        .iter_mut()
                        .find(|held| held.range.get() == node + 1)
                    {
                        leads.leads = true;
                    }
                    let from = match (node, speaks) {
                        (3, Some(after)) => began + after,
                        (3, None) => began + MOVE_BOUND * 10,
                        _ => began,
                    };
                    answers(&world, node, holds, from);
                }
                let (sock, heard) = (task.sock.clone(), task.answers.clone());
                world.spawn("what the task is told", async move {
                    while let Ok((_, bytes)) = sock.recv().await {
                        heard.push(RangedResponse::decode(bytes).expect("an answer"));
                    }
                });
                task.config.wait = Duration::ZERO;
                task.run().await;
            });
            sim.run_for(MOVE_BOUND * 2);
            let trace = sim.trace();
            let first = |what: fn(&TraceEvent) -> bool| {
                let mut found = trace.iter().filter(|record| what(&record.event));
                found.next().map(|record| record.at)
            };
            let office = first(|event| matches!(event, TraceEvent::RebalancerOffice { .. }));
            let waits = office.expect("an office") + speaks.unwrap_or(MOVE_BOUND);
            let asks = RebalanceConfig::default().every + LIMIT * 2;
            let word = first(|event| matches!(event, TraceEvent::NodeDrained { node: 4 }));
            let moves = first(|event| {
                matches!(
                    event,
                    TraceEvent::RebalanceMove {
                        phase: RebalancePhase::Began,
                        to: 5,
                        ..
                    }
                )
            });
            for (what, at) in [("the word", word), ("the first move", moves)] {
                let at =
                    at.unwrap_or_else(|| panic!("{what} never came, node 3 speaks {speaks:?}"));
                assert!(at >= waits, "{what} came at {at:?}, before {waits:?}");
                assert!(
                    at <= waits + asks,
                    "{what} came at {at:?}, long after {waits:?}"
                );
            }
        }
    }

    /// The task of node 1 without a store, on a socket of its own, in the office of term 3.
    async fn in_term_3<E: Environment>(env: E) -> (Rebalancer<E>, Office) {
        let listen = SocketAddr::from(([10, 0, 0, 1], 7_000));
        let office = Office::default();
        let mut task = Rebalancer {
            env: env.clone(),
            id: ServerId(1),
            sock: Arc::new(crate::identity::Named::plain(
                env.clone(),
                env.net().bind(listen).await.expect("a socket"),
            )),
            stores: Arc::default(),
            descriptors: Arc::default(),
            office: office.clone(),
            answers: Queue::new(),
            config: RebalanceConfig::default(),
            timeout: LIMIT,
            settings: Settings::default(),
            never_retried: false,
            seq: 0,
            memory: None,
        };
        office.set(Some(3));
        assert_eq!(task.in_office(), Some(3));
        (task, office)
    }

    /// The same, and it has asked for a move of the range from node 2 to node 4, and has sent nothing
    /// yet.
    async fn with_a_move<E: Environment>(env: E) -> (Rebalancer<E>, Office) {
        let (mut task, office) = in_term_3(env.clone()).await;
        let described = RangeDescriptor {
            range: RANGE,
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"b"),
            generation: 1,
            voters: [1, 2, 3].map(ServerId).to_vec(),
            state: RangeState::Live,
            since: 0,
        };
        let memory = task.memory.as_mut().expect("an office");
        let now = env.clock().now();
        memory.moves.ask(&described, ServerId(2), ServerId(4), now);
        (task, office)
    }

    /// The task looks at its office before a request goes out again, as before each thing that it
    /// sends. The number of its last request says how many have gone out.
    #[test]
    fn a_move_is_not_asked_for_again_once_the_office_has_ended() {
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("rebalancer", async move {
            let (mut task, office) = with_a_move(env).await;
            let record = NodeRecord {
                address: SocketAddr::from(([10, 0, 0, 3], 7_000)),
                draining: false,
                changes: 1,
                store: None,
            };
            let nodes = BTreeMap::from([(ServerId(3), record)]);
            let again = Next::Again {
                range: RANGE,
                leader: ServerId(3),
                generation: 1,
                from: ServerId(2),
                to: ServerId(4),
            };
            for (term, sent) in [(Some(3), 1), (Some(4), 1), (None, 1)] {
                office.set(term);
                assert_eq!(task.carry_on(3, &nodes, again).await, Some(()));
                assert_eq!(task.seq, sent, "in the office of {term:?}");
            }
        });
        sim.run_for(Duration::from_secs(1));
        let ends =
            |event: &TraceEvent| matches!(event, TraceEvent::RebalancerOffice { began: false, .. });
        let ended = sim
            .trace()
            .iter()
            .filter(|record| ends(&record.event))
            .count();
        assert_eq!(ended, 2, "the task ran to its end");
    }

    /// A node that loses range 0 with a move open says that it gives the move up, and then that its
    /// office has ended, also where it leads again at once in a later term. The next office knows
    /// nothing of the move and does not name it.
    #[test]
    fn an_office_that_ends_gives_up_aloud_the_moves_that_are_open() {
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("rebalancer", async move {
            let (mut task, office) = with_a_move(env).await;
            for term in [Some(4), None] {
                office.set(term);
                assert_eq!(task.in_office(), term);
            }
        });
        sim.run_for(Duration::from_secs(1));
        let said: Vec<String> = sim
            .trace()
            .into_iter()
            .filter_map(|record| match record.event {
                TraceEvent::RebalancerOffice { term, began } => Some(format!("{term} {began}")),
                TraceEvent::RebalanceMove {
                    range,
                    from,
                    to,
                    phase,
                } => Some(format!("{range} from {from} to {to} {phase:?}")),
                _ => None,
            })
            .collect();
        let expected = [
            "3 true",
            "2 from 2 to 4 Abandoned",
            "3 false",
            "4 true",
            "4 false",
        ];
        assert_eq!(said, expected);
    }

    /// A hand-over that this task asked for is under way for its limit, then its range is left
    /// alone for [`PASSED_OVER`] rounds, and then the leader's word of that term counts for
    /// nothing. A later office of the range ends all of it.
    // D-257
    #[test]
    fn a_hand_over_that_comes_to_nothing_ends_after_its_limit() {
        let mut memory = Memory::new(0, Instant::ZERO);
        let asked = HandOver {
            leader: ServerId(1),
            term: 4,
            to: Some(ServerId(2)),
            since: at(0),
            left_alone: None,
        };
        memory.asked(RANGE, asked);
        let transfer = Some(Pending::Transfer { to: ServerId(2) });
        assert_eq!(pending(&mut memory, 100, 4, false), transfer);
        assert_eq!(pending(&mut memory, 299, 4, true), transfer);
        for round in 0..u64::from(PASSED_OVER) {
            let left = pending(&mut memory, 300 + 100 * round, 4, true);
            assert_eq!(left, Some(Pending::HandOver), "round {round}");
        }
        for now in [900, 5_000] {
            assert_eq!(pending(&mut memory, now, 4, true), None);
        }
        // The leader was elected again: its word is about another hand-over.
        assert_eq!(
            pending(&mut memory, 5_100, 5, true),
            Some(Pending::HandOver)
        );
        assert_eq!(pending(&mut memory, 5_200, 6, false), None);
        assert!(memory.hand_overs.is_empty());
    }

    /// The replicas that begin to move at `now`, on five nodes. Range 2 is on nodes 1 to 3. Node 1
    /// leads it and says whether a change of its voters is in flight, or gives no word if `changing`
    /// is `None`. Ranges 3 to 6 are on nodes 1, 2 and 5, so that the balance has replicas to take to
    /// node 4. `lost` is a node that lost its store.
    fn begins(
        memory: &mut Memory,
        now: Instant,
        lost: Option<ServerId>,
        changing: Option<bool>,
    ) -> Vec<Action> {
        let (mut view, mut answers) = seen(7, false);
        for id in (1..=5).map(ServerId) {
            let reseeded = lost == Some(id);
            let known = NodeView {
                reseeded,
                ..NodeView::default()
            };
            view.nodes.insert(id, known);
        }
        for id in (3..=6).map(RangeId) {
            let range = RangeView {
                voters: BTreeSet::from([1, 2, 5].map(ServerId)),
                leader: Some(ServerId(2)),
                ..view.ranges[&RANGE].clone()
            };
            view.ranges.insert(id, range);
        }
        let range = view.ranges.get_mut(&RANGE).expect("range 2");
        if let Some(changing) = changing {
            let said = answers.get_mut(&ServerId(1)).expect("node 1's answer");
            said.replicas[0].changing = changing;
            range.pending = changing.then_some(Pending::Change);
        } else {
            range.leader = None;
            answers.clear();
        }
        memory.settle(&mut view, &answers, now, LIMIT);
        let known = (&BTreeMap::new(), &BTreeSet::new());
        memory.moves.settle(&mut view, &answers, known, now, false);
        let mut step = step(&view, &Settings::default());
        step.retain(|action| matches!(action, Action::Move { .. }));
        step
    }

    /// A task that asked at time zero for the move of range 2 from node 3 to node 4.
    fn asked_to_move() -> Memory {
        let mut memory = Memory::new(0, Instant::ZERO);
        let described = RangeDescriptor {
            range: RANGE,
            start: Bytes::from_static(b"a"),
            end: Bytes::from_static(b"b"),
            generation: 1,
            voters: [1, 2, 3].map(ServerId).to_vec(),
            state: RangeState::Live,
            since: 0,
        };
        let (from, to) = (ServerId(3), ServerId(4));
        memory.moves.ask(&described, from, to, Instant::ZERO);
        memory
    }

    /// A task that asked at time zero for a hand-over of range 2 from node 1 to node 2.
    fn asked_to_hand_over() -> Memory {
        let mut memory = Memory::new(0, Instant::ZERO);
        let asked = HandOver {
            leader: ServerId(1),
            term: 7,
            to: Some(ServerId(2)),
            since: Instant::ZERO,
            left_alone: None,
        };
        memory.asked(RANGE, asked);
        memory
    }

    /// Node 3 lost its store, and what the task asked for in range 2 came to nothing. The balance
    /// waits in the rounds in which range 2 is left alone, and the quarantined replica goes in the
    /// next one. A move of the balance would take the place that it needs then.
    // D-277
    #[test]
    fn the_balance_waits_while_a_quarantined_replica_is_left_alone() {
        let lost = Some(ServerId(3));
        let goes = Action::Move {
            range: RANGE,
            from: ServerId(3),
            to: ServerId(4),
        };
        for (what, mut memory, limit) in [
            ("a move", asked_to_move(), PATIENCE),
            ("a hand-over", asked_to_hand_over(), LIMIT),
        ] {
            for round in 0..PASSED_OVER {
                let now = Instant::ZERO + limit + Duration::from_millis(100) * round;
                let begun = begins(&mut memory, now, lost, Some(false));
                assert_eq!(begun, [], "round {round} after {what} that was given up");
            }
            let now = Instant::ZERO + limit * 2;
            let begun = begins(&mut memory, now, lost, Some(false));
            assert_eq!(begun.first(), Some(&goes), "after {what}");
        }
    }

    /// The task gave up the move of the quarantined replica, and range 2's leader calls its change
    /// under way for good, or is silent. Nobody knows when that ends, so the balance goes on.
    // D-277
    #[test]
    fn the_balance_goes_on_while_the_move_of_a_quarantined_replica_hangs() {
        for word in [Some(true), None] {
            let mut memory = asked_to_move();
            for round in 0..PASSED_OVER * 2 {
                let now = Instant::ZERO + PATIENCE + Duration::from_millis(100) * round;
                let begun = begins(&mut memory, now, Some(ServerId(3)), word);
                assert_ne!(begun, [], "round {round}, the leader says {word:?}");
            }
        }
    }

    /// A range without a quarantined replica holds nothing back in the rounds in which it is left
    /// alone, whatever came to nothing there.
    // D-277
    #[test]
    fn the_balance_goes_on_while_any_other_range_is_left_alone() {
        for (what, mut memory, limit) in [
            ("a move", asked_to_move(), PATIENCE),
            ("a hand-over", asked_to_hand_over(), LIMIT),
        ] {
            for round in 0..PASSED_OVER {
                let now = Instant::ZERO + limit + Duration::from_millis(100) * round;
                let begun = begins(&mut memory, now, None, Some(false));
                assert_ne!(begun, [], "round {round} after {what} that was given up");
            }
        }
    }

    /// The word of a hand-over that another rebalancer asked for is under way from the round in
    /// which this task first saw it, and has the same limit.
    // D-257
    #[test]
    fn a_word_that_this_task_did_not_ask_for_has_the_same_limit() {
        let mut memory = Memory::new(0, Instant::ZERO);
        for now in [0, 299] {
            let word = pending(&mut memory, now, 7, true);
            assert_eq!(word, Some(Pending::HandOver));
        }
        for now in 0..u64::from(PASSED_OVER) {
            let word = pending(&mut memory, 300 + now, 7, true);
            assert_eq!(word, Some(Pending::HandOver));
        }
        assert_eq!(pending(&mut memory, 400, 7, true), None);
    }

    /// A range whose leader says that its voters are changing is left alone, whatever the task
    /// remembers of a hand-over of it: before the limit, at it and long after it.
    // D-257
    #[test]
    fn a_change_of_voters_stands_before_a_hand_over() {
        let mut memory = Memory::new(0, Instant::ZERO);
        let asked = HandOver {
            leader: ServerId(1),
            term: 4,
            to: Some(ServerId(2)),
            since: at(0),
            left_alone: None,
        };
        memory.asked(RANGE, asked);
        let change = Some(Pending::Change);
        for now in [100, 300, 5_000] {
            let (mut view, answers) = seen(4, true);
            view.ranges.get_mut(&RANGE).expect("it is there").pending = change;
            memory.settle(&mut view, &answers, at(now), LIMIT);
            assert_eq!(view.ranges[&RANGE].pending, change, "after {now} ms");
        }
    }

    /// The task's number is its node's alone, and none of the node's other tasks has it.
    // D-257
    #[test]
    fn the_rebalancer_asks_under_a_number_of_its_own() {
        for id in [ServerId(1), ServerId(5)] {
            let own = rebalance_client(id);
            let others = [
                meta_client(id),
                crate::server::lookup_client(id),
                crate::server::joining_client(id),
                crate::server::collection_client(id),
                rebalance_client(ServerId(id.0 + 1)),
            ];
            assert!(!others.contains(&own));
        }
    }
}
