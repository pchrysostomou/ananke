//! Q41's round: the order one `raft` task keeps over every core on the node
//! (SHARD.md §4).
//!
//! The node holds every range's core and drives them all from one ticker. *A round is
//! a tick's steps, or the messages drained since the last round.* In each round the
//! task
//!
//! - flushes, before the round's sync, every send RAFT.md §3 already lets leave early:
//!   the sends that precede a core's `Persist`, and all sends of a core that persisted
//!   nothing;
//! - submits the round's persists together, so the WAL writer's group commit syncs
//!   them once (wal.rs:16-20, D-018);
//! - flushes each persisting core's later outputs when that core's own persist
//!   resolves, and steps that core no further until then.
//!
//! The order covers every output, not only sends: a core's `Apply`, `ReadReady`,
//! `ReadDropped`, snapshot actions and the step's trace events all wait on that core's
//! own persist, as `execute` waits on `store.persist(..)` today
//! (ananke-raft node.rs:2432-2562). An `Apply` handed out early would let the `apply`
//! task make an applied index durable above the durable log; a trace event handed out
//! early would put a `RaftAppend` in the trace before it is durable, which D-026 keeps
//! from happening (DECISIONS.md:831-834).
//!
//! This module is the discipline and nothing else: no clock, no socket, no disk. It
//! takes a step's inputs and hands back a [`Round`] — what runs now, what is submitted
//! together, and what waits — so the order can be asserted without a simulation.
//! [`crate::node`] drives it.
//!
//! **What is held.** A message for a core whose persist is outstanding is still taken
//! from the inbox and held for that core; a tick that falls due meanwhile is held as
//! one tick. Once the persist resolves the held work is stepped in the order it
//! arrived or fell due, *every missed tick stepped, none collapsed*, as today's loop
//! steps each tick it missed while `execute` awaited a persist
//! (ananke-raft node.rs:1032-1041).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;

use ananke_env::{Clock, Decision, Environment};
use ananke_raft::core::{Role, SnapshotAction};
use ananke_raft::ticker::Ticker;
use ananke_raft::types::Configuration;
use ananke_raft::{Index, Input, Message, Output, Persist, Raft, ServerId, Term};

use crate::RangeId;
use crate::offices::Offices;
use crate::registry::{PeerLookup, Question};
use crate::returned::Asked;
use crate::room::{Kept, Space, brings, bytes_of};
use crate::server::JoinLookup;
use crate::variant::{NodeVariant, NodeVariants};

/// The stamps a step's outputs carry.
///
/// `decided` is the step's decision time (D-047): its trace events are recorded when
/// they become durable and carry this as the time the step took them. `received` is
/// when the peer's message the step took reached the node, which a term change
/// records and every other input leaves empty (D-050).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamps {
    /// When the step was decided (D-047).
    pub decided: Decision,
    /// When the message the step took was received, if it took one (D-050).
    pub received: Option<Decision>,
}

/// How an input reached the node: the `net` task's stamp for its frame, and that frame's
/// transport sender. Both are absent for a tick and for the node's own inputs, which came
/// in no frame.
///
/// Work held for a core keeps both ([`Held`]). The sender is where the answer to a request
/// goes back to if the node has no route to the server that asked (SHARD.md §5; D-230), and
/// a held request is answered when it is stepped.
// D-180
// D-230: an answer without a route goes back to its request's sender.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Receipt {
    pub(crate) at: Option<Decision>,
    pub(crate) sender: Option<SocketAddr>,
}

impl Receipt {
    /// An input whose sender is not known, or no longer: `at` is its stamp, if it had one.
    fn stamped(at: Option<Decision>) -> Self {
        Self { at, sender: None }
    }
}

/// One output of one core, with the range it belongs to and its step's stamps.
#[derive(Clone, Debug)]
pub struct Act {
    /// The range whose core produced it.
    pub range: RangeId,
    /// The step's stamps.
    pub stamps: Stamps,
    /// What to do.
    pub output: Output,
    /// For an [`Output::Send`] that answers the request the step took, the transport sender
    /// of that request's frame: where the answer goes back to if this node has no route to
    /// the server that asked (SHARD.md §5; D-230). It belongs to the output and goes with it,
    /// so an answer that waits for its core's persist still goes to the sender of its own
    /// request, whatever the node takes in the meantime. `None` for every other output, a
    /// request of this core's own among them.
    // D-230: an answer without a route goes back to its request's sender.
    pub back: Option<SocketAddr>,
    /// For an [`Output::Apply`], the entries the `apply` task's job carries, read
    /// from the core **at the step that produced the output** and not when the node
    /// comes to execute it.
    ///
    /// The one-group server builds the job from a core that cannot step meanwhile —
    /// one task, one core, `execute` between two steps. Here an `Apply` that follows a
    /// core's `Persist` is executed after [`Cores::resolved`] has replayed every held
    /// message and tick into that core, so the core has taken arbitrarily many further
    /// steps by then; a step that compacted the log (an InstallSnapshot the node steps
    /// straight into the core) would leave the entries the `Apply` names no longer
    /// there. Reading them at the step is what keeps the job the job the core asked
    /// for.
    ///
    /// `Err(index)` is the first index the core did not hold *even at the step*: a gap
    /// in the applied stream, which the node fails on rather than passing over
    /// (SHARD.md §4). `None` for every other output.
    pub entries: Option<Result<Vec<ananke_raft::Entry>, Index>>,
}

/// A persist the round submits.
#[derive(Clone, Debug)]
pub struct Submission {
    /// The range whose core asked for it.
    pub range: RangeId,
    /// The step's stamps: the events that follow this persist carry them, so they are
    /// kept beside it only for the debug view.
    pub stamps: Stamps,
    /// What must be durable.
    pub persist: Persist,
}

/// A message for a range this node holds no core of, with the stamps its step would
/// have carried (SHARD.md §5, Q22).
///
/// The round has no core to step it into. It hands it to the node, whose host keeps a
/// *placeholder* for the range — no descriptor, no span, no Raft state — and answers
/// for it as a refused server answers, so the leader that sent it feeds the node the
/// range's snapshot (`Host::unheld`).
// D-109: a message for a range not held is the placeholder's.
#[derive(Clone, Debug)]
pub struct Unheld {
    /// The range the message names, which the node does not hold.
    pub range: RangeId,
    /// Who sent it, as its Raft frame names it.
    pub from: ServerId,
    /// The transport sender of the frame it came in, if one brought it: where the
    /// placeholder's answer to it goes back to if the node has no route to `from`
    /// (SHARD.md §5; D-180, D-230).
    // D-180
    pub sender: Option<SocketAddr>,
    /// The message.
    pub message: Message,
    /// The stamps its step would have carried: when it was decided and received.
    pub stamps: Stamps,
}

/// What one round asks of the node.
///
/// `early` is executed and flushed **before** the round's sync; `persists` is
/// submitted together after it, and each core's later outputs wait for that core's own
/// persist to resolve, which is [`Cores::resolved`].
#[derive(Clone, Debug, Default)]
pub struct Round {
    /// The outputs that leave before the round's sync, in the order they were
    /// produced: the outputs that precede a core's `Persist`, and all outputs of a
    /// core that persisted nothing.
    pub early: Vec<Act>,
    /// The persists this round submits together, in the order the round's cores
    /// persisted: range order for a tick's round, which steps every core in range
    /// order, and arrival order for a round of messages. Submission order is the WAL
    /// group's write order, so it is not decorative.
    pub persists: Vec<Submission>,
    /// The round's messages for ranges this node holds no core of, in the order they
    /// arrived: each a placeholder's to answer before the round's sync, since a
    /// placeholder has nothing to persist (SHARD.md §5, Q22).
    // D-109: a message for a range not held is the placeholder's.
    pub unheld: Vec<Unheld>,
}

impl Round {
    /// Whether the round asks nothing at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.early.is_empty() && self.persists.is_empty() && self.unheld.is_empty()
    }

    /// Whether any of the round's early outputs is a send, and so whether flushing
    /// before the sync puts a frame on the wire.
    #[must_use]
    pub fn sends_early(&self) -> bool {
        self.early
            .iter()
            .any(|act| matches!(act.output, Output::Send { .. }))
    }
}

/// Work a core was handed while its own persist was outstanding.
#[derive(Clone, Debug)]
struct Held {
    input: Input,
    receipt: Receipt,
    /// What the message cost the node's inbox, still charged against the node's byte
    /// bound while it is held (Q14); zero for a tick, which arrived on no socket.
    bytes: usize,
}

/// One core on the node, with what it is waiting for.
struct Slot {
    core: Raft,
    /// A persist of this core is outstanding: it steps nothing until it resolves.
    persisting: bool,
    /// A live install of this range is between its decision and its manifest switch:
    /// it steps nothing until the switch is durable and the replica is replaced
    /// ([`Cores::hold_for_install`]).
    ///
    /// A server ends its whole run-loop incarnation across an install and comes back
    /// on the store the switch built (RAFT.md §1); a node cannot, because that would
    /// restart every range on it (SHARD.md §11, storage 5). This flag is the node's
    /// answer: the hold is one range's, and it is the *same* hold a persisting core
    /// takes, so the messages and node-local inputs of that range queue where they
    /// already queue and every other range on the node goes on stepping.
    // PROPOSED(D-083): a range is held across its live install as it is held across a
    // persist, so no step of the replaced core writes above the installed state.
    /// Why the core is held, where it is.
    // D-260: a hold has a reason.
    held_for: Option<HeldFor>,
    /// The outputs that follow this core's `Persist`, in order, to be executed when
    /// that persist resolves.
    deferred: Vec<Act>,
    /// The messages and ticks handed to this core while its persist was outstanding,
    /// in the order they arrived or fell due.
    held: VecDeque<Held>,
    /// What this leader has asked range 0 about the servers that its change in flight adds.
    /// They go with the change, so the next one asks for itself.
    // D-223: a configuration carries its voters' addresses.
    questions: BTreeMap<ServerId, Question>,
    /// The appends that wait until the engine has room, in the order in which they came.
    // D-334
    kept: VecDeque<Kept<Held>>,
}

impl Slot {
    fn new(core: Raft) -> Self {
        Self {
            core,
            persisting: false,
            held_for: None,
            deferred: Vec::new(),
            held: VecDeque::new(),
            questions: BTreeMap::new(),
            kept: VecDeque::new(),
        }
    }
}

/// What the node measures about its own rounds: the figures Stage B owes
/// (SHARD.md §12).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Meters {
    /// The most cores persisting at one moment: the cores a slow sync holds.
    pub cores_held_most: usize,
    /// The most ticks one core replayed at one resolution: the replay burst's first
    /// factor (SHARD.md §12).
    pub ticks_replayed_most: u64,
    /// Every tick replayed, over the run.
    pub ticks_replayed: u64,
    /// The most work held for one core at one moment, messages and ticks together.
    pub held_most: usize,
    /// The bytes held for cores whose persists are outstanding, at their highest.
    pub held_bytes_most: usize,
    /// Messages for a range this node does not hold, dropped.
    ///
    /// With four ranges to a node and a rebalancer moving them, a frame routed to the
    /// wrong node or routed by a stale map must not be indistinguishable from no frame
    /// at all. The trace event for it goes with the outbox's drops, in the slice that
    /// puts the node under the sweeps (PROPOSED D-073); the counter is here now.
    pub messages_for_ranges_not_held: u64,
    /// Node-local inputs — a client's request, an index the `apply` task made
    /// durable — held for a core whose persist was outstanding (SHARD.md §4).
    ///
    /// It says the holding path was *reached*, which nothing else does: a held input
    /// is stepped a moment later and leaves no other mark, so a node that threw every
    /// one of them away would look like this one to any check downstream of it.
    // PROPOSED(D-076): a node-local input is held for a persisting core as a message
    // of its range is.
    pub locals_held: u64,
    /// Ranges held across a live install of their own ([`Cores::hold_for_install`]).
    ///
    /// It says the hold was *taken*, which nothing downstream of it does: an install
    /// that skipped the hold and got away with it — no message of that range arrived
    /// in its window — leaves a trace identical to a held one's. The figure is what
    /// [`NodeVariant::InstallHoldsEveryRange`] is caught by — it reads 4 where the
    /// correct node reads 1 — and what would catch a node that took no hold at all if
    /// the window it skipped happened to be empty.
    // PROPOSED(D-083): a range is held across its live install.
    pub ranges_held_for_install: u64,
}

/// Why a core is held, which is to say why nothing is stepped into it ([`Cores::hold_for`]). Its
/// messages and its node's own inputs wait meanwhile, as they do behind a persist. One that has
/// the hold ends it, and nobody else does.
// D-260: a hold has a reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeldFor {
    /// A snapshot that is complete is being installed over its replica (D-083).
    Install,
    /// Its replica here is being deleted, since the range has left the node (D-166).
    Removal,
    /// The range on its left is about to take the range in (SHARD.md §6, step 3), or a snapshot of
    /// one that has the range's keys now is about to replace it (Q27).
    Merge,
}

/// Every core on the node, keyed by range, and the order they are stepped in
/// (SHARD.md §4).
pub struct Cores {
    slots: BTreeMap<RangeId, Slot>,
    variants: NodeVariants,
    held_bytes: usize,
    /// The highest index handed to the `apply` task for each range: the `after` of the
    /// next job. It lives here, beside the cores, because the entries an `Apply` names
    /// are read at the step that produced it, where `after` has to be known.
    applied: BTreeMap<RangeId, Index>,
    meters: Meters,
    /// The addresses this node has been told, which its tasks look their routes up in. A
    /// core's configuration adds to them the moment the core has it, and a leader's change
    /// takes from them the ones its entries carry ([`Cores::share_addresses`]).
    // D-223: a configuration carries its voters' addresses.
    addresses: Option<PeerLookup>,
    /// The ranges that these cores lead, for the node's `snapshot` task.
    // D-270: a stream outlives the office that opened it.
    offices: Offices,
    /// What the servers that join a range say of its last merge.
    // D-276
    joins: Option<JoinLookup>,
    /// The node's engine, which has room for new work or not, and how many bytes may wait for it here
    /// ([`crate::room`]).
    // D-334
    space: Option<(Arc<dyn Space>, usize)>,
    /// What the steps of this round bring, until the engine counts it itself.
    let_on: Vec<Box<dyn Send + Sync>>,
    /// The ranges with appends that wait, and the bytes of those.
    keeps: BTreeSet<RangeId>,
    kept_bytes: usize,
    /// How many have got a place among those who wait.
    places: u64,
}

impl Cores {
    /// An empty node: no range yet.
    #[must_use]
    pub fn new(variants: NodeVariants) -> Self {
        Self {
            slots: BTreeMap::new(),
            variants,
            held_bytes: 0,
            applied: BTreeMap::new(),
            meters: Meters::default(),
            addresses: None,
            offices: Offices::default(),
            joins: None,
            space: None,
            let_on: Vec::new(),
            keeps: BTreeSet::new(),
            kept_bytes: 0,
            places: 0,
        }
    }

    /// The highest index this node has handed `range`'s state machine, which is the
    /// `after` of the next job it hands it.
    #[must_use]
    pub fn applied_sent(&self, range: RangeId) -> Index {
        self.applied.get(&range).copied().unwrap_or(0)
    }

    /// Puts `core` on the node as `range`'s, replacing whatever was there, and takes
    /// the applied watermark from it.
    ///
    /// The watermark is `core.applied()` and not zero, for the same reason
    /// [`Cores::installed`] moves it: the entries an `Apply` names are read at the step
    /// that named them, from `applied_sent` to `through`, and a core whose log begins
    /// above index 1 does not hold what a watermark of zero would ask for.
    ///
    /// **This is the start path, and it was zero until PROPOSED D-086.** D-083 found
    /// the same fault on the install path and fixed it there; the start path was not
    /// reached by any scenario in the tree, because a node whose log is never compacted
    /// restarts on a log that still begins at index 1 and a watermark of zero is
    /// correct for it. The raft sweep's arms crash and restart a node, this slice gives
    /// that node a `snapshot_threshold` its clients pass, and the first restart after a
    /// compaction asked for index 1 and stopped the node: "an apply through 41 names
    /// index 1, which the core does not hold", on 17 of the gate's 20 seeds. A sweep
    /// that reaches a path is what finds this; an argument that the install path's fix
    /// covered the start path would have been wrong.
    ///
    /// The highest index handed to the `apply` task starts where the replica does,
    /// for the same reason it moves with the replica a switch builds
    /// ([`Cores::installed`]): the watermark is the node's, the applied index is the
    /// store's, and a node that started its watermark at zero would have the first
    /// `Apply` after a restart name every index from 1. Where the log still holds
    /// them that re-applies the whole log — the state machine's work done twice,
    /// which is what [`NodeVariant::AppliedNotAdvanced`] does one job at a time — and
    /// where the log was compacted past them, which is every replica a snapshot has
    /// filled, the entries are not there to name and the node fails that range and
    /// stops.
    ///
    /// The directed re-seed shape is what found it: the node is crashed on a
    /// replica's refused mark and restarted, and the replica its install had already
    /// filled came back at applied 61 against a log starting at 62, so the first
    /// commit after the restart reported "an apply through 67 names index 1, which
    /// the core does not hold". Nothing before that scenario restarted a node holding
    /// a compacted replica. [`NodeVariant::RestartAppliesFromZero`] is the hole kept
    /// beside the fix.
    ///
    /// A replaced slot's held work goes with it, and **its bytes are released**: what
    /// the node holds is charged against the inbox's bound (D-074), and `held_bytes`
    /// is only ever decreased by a resolution, so a slot dropped with work still held
    /// would shrink the node's bound by those bytes for the rest of the node's life —
    /// and under D-074 a bound the node can never re-open. The replaced slot's
    /// deferred outputs go too: they belong to a core that is no longer on the node,
    /// and a persist for it can no longer resolve.
    ///
    /// Today the only caller is the node's construction, where there is nothing to
    /// release. Adoption and rebalancing are the next slices, and this is the
    /// bookkeeping they need to be able to rely on.
    // PROPOSED(D-081): the applied watermark starts where the replica does.
    // PROPOSED(D-086): the applied watermark is the core's at every start, not zero —
    // the same fix, found under `sim/raft.rs`'s arms.
    pub fn insert(&mut self, range: RangeId, core: Raft) {
        self.read_addresses(core.membership());
        self.offices.note(range, &core);
        if !self.variants.contains(NodeVariant::RestartAppliesFromZero) {
            self.applied.insert(range, core.applied());
        }
        if let Some(replaced) = self.slots.insert(range, Slot::new(core)) {
            let held: usize = replaced.held.iter().map(|held| held.bytes).sum();
            self.held_bytes = self.held_bytes.saturating_sub(held);
        }
    }

    /// The ranges that these cores lead, now and after each step to come.
    // D-270: a stream outlives the office that opened it.
    pub(crate) fn offices(&self) -> Offices {
        self.offices.clone()
    }

    /// Gives the cores what the servers that join a range say of its last merge.
    // D-276
    pub(crate) fn share_joins(&mut self, joins: JoinLookup) {
        self.joins = Some(joins);
    }

    /// Has the cores ask `space` for room, and lets `bytes` of the clients' writes wait for it, and half as many of
    /// appends. Without this there is always room.
    // D-334
    pub(crate) fn share_space(&mut self, space: Arc<dyn Space>, bytes: usize) {
        self.space = Some((space, bytes));
    }

    /// Whether the engine has room for new work.
    // D-334
    pub(crate) fn has_room(&self) -> bool {
        self.space
            .as_ref()
            .is_none_or(|(space, _)| space.has_room())
    }

    /// The engine, and how many bytes may wait for its room.
    // D-334
    pub(crate) fn space(&self) -> Option<&(Arc<dyn Space>, usize)> {
        self.space.as_ref()
    }

    /// A place behind everybody who waits for room.
    // D-334
    pub(crate) fn place(&mut self) -> u64 {
        self.places += 1;
        self.places
    }

    /// The engine has the writes of every step so far, and counts them itself.
    // D-334
    pub(crate) fn armed(&mut self) {
        self.let_on.clear();
    }

    /// Whether `range`'s core leads.
    pub(crate) fn leads(&self, range: RangeId) -> bool {
        self.core(range)
            .is_some_and(|core| core.role() == Role::Leader)
    }

    /// The first append that waits of each range whose core takes a step now: whether it needs room still, its place
    /// and its range. One needs none that its core would refuse by now.
    // D-334
    pub(crate) fn kept(&self) -> impl Iterator<Item = (bool, u64, RangeId)> + '_ {
        let ready = self.keeps.iter().filter(|range| !self.holds_back(**range));
        ready.filter_map(|range| {
            let slot = self.slots.get(range)?;
            let first = slot.kept.front()?;
            let needs = match &first.held {
                Some(Held {
                    input:
                        Input::Message {
                            message: Message::AppendEntries { entries, .. },
                            ..
                        },
                    ..
                }) => brings(&slot.core, first.term, first.prev, entries),
                _ => first.term >= slot.core.term(),
            };
            Some((needs, first.place, *range))
        })
    }

    /// The round of the first append of `range` that waited, which goes on.
    // D-334
    pub(crate) fn go_on<E: Environment>(&mut self, env: &E, range: RangeId) -> Round {
        let mut round = Round::default();
        let Some(slot) = self.slots.get_mut(&range) else {
            return round;
        };
        let first = slot.kept.pop_front();
        if slot.kept.is_empty() {
            self.keeps.remove(&range);
        }
        if let Some(held) = first.and_then(|first| first.held) {
            self.kept_bytes -= held.bytes;
            self.step(env, range, held.input, held.receipt, &mut round);
        }
        round
    }

    /// Steps an input into a core that takes one now, or what the core hears of it ([`Cores::hears`]).
    // D-334: new work waits before it gets a number.
    fn take<E: Environment>(&mut self, env: &E, range: RangeId, held: Held, round: &mut Round) {
        let receipt = held.receipt;
        let input = self.hears(range, held);
        self.step(env, range, input, receipt, round);
    }

    /// What `range`'s core hears of an input now, which is the input, but for what comes of its leader while the engine
    /// has no room. An append that brings entries is kept then, and so is each one behind it, whatever it brings. The
    /// core hears of it that its leader is there, and of a heartbeat no more than that ([`crate::room`]).
    // D-334
    fn hears(&mut self, range: RangeId, mut held: Held) -> Input {
        let room = self.has_room();
        let (Some(slot), Some((_, most))) = (self.slots.get_mut(&range), &self.space) else {
            return held.input;
        };
        let Input::Message {
            from,
            message:
                Message::AppendEntries {
                    term,
                    prev_index,
                    prev_term,
                    entries,
                    commit,
                    sent,
                    settled,
                },
            now,
        } = &mut held.input
        else {
            return held.input;
        };
        let own = (*prev_index, *prev_term);
        let first = slot.kept.front().filter(|first| first.term == *term);
        // The core has what its leader's log holds up to here, and the rest is kept.
        let has = first.map_or(own, |first| first.prev.min(own));
        if entries.is_empty() {
            (*prev_index, *prev_term) = has;
            return held.input;
        }
        if slot.kept.is_empty() && (room || !brings(&slot.core, *term, own, entries)) {
            return held.input;
        }
        let hears = Input::Message {
            from: *from,
            message: Message::AppendEntries {
                term: *term,
                prev_index: has.0,
                prev_term: has.1,
                entries: Vec::new(),
                commit: *commit,
                sent: *sent,
                settled: *settled,
            },
            now: *now,
        };
        let (term, bytes) = (*term, held.bytes);
        let fits = self.kept_bytes + bytes <= *most / 2;
        if fits || slot.kept.is_empty() {
            self.places += 1;
            self.keeps.insert(range);
            self.kept_bytes += if fits { bytes } else { 0 };
            slot.kept.push_back(Kept {
                place: self.places,
                term,
                prev: own,
                held: fits.then_some(held),
            });
        }
        hears
    }

    /// Has the cores put what they learn of their voters' addresses into `addresses`, and
    /// take from there what a change's entries carry. The configurations of the cores that
    /// are on the node are read at once, so a node that starts has them before it asks for
    /// its first vote, whether range 0 can answer it or not. `read_those_held` is false for
    /// [`RangeVariant::StartIgnoresAddresses`](crate::RangeVariant::StartIgnoresAddresses).
    // D-223: a configuration carries its voters' addresses.
    pub(crate) fn share_addresses(&mut self, addresses: PeerLookup, read_those_held: bool) {
        self.addresses = Some(addresses);
        if read_those_held {
            for slot in self.slots.values() {
                self.read_addresses(slot.core.membership());
            }
        }
    }

    /// Keeps the addresses that `config` carries, where there is something to keep them in.
    // D-223: a configuration carries its voters' addresses.
    fn read_addresses(&self, config: &Configuration) {
        if let Some(addresses) = &self.addresses {
            addresses.read(config);
        }
    }

    /// The ranges on the node, in order.
    pub fn ranges(&self) -> impl Iterator<Item = RangeId> + '_ {
        self.slots.keys().copied()
    }

    /// Retire the held core after the storage switch. Its outstanding inputs
    /// and applied watermark belong to the old incarnation.
    ///
    /// A peer's message held across the switch goes with the core, unanswered, as a lost
    /// packet does. The sender's next append finds no core here and is the placeholder's to
    /// answer ([`Unheld`]).
    pub(crate) fn remove(&mut self, range: RangeId) {
        self.offices.left(range);
        if let Some(slot) = self.slots.remove(&range) {
            debug_assert!(
                matches!(slot.held_for, Some(HeldFor::Removal | HeldFor::Merge))
                    && !slot.persisting
            );
            self.held_bytes = self
                .held_bytes
                .saturating_sub(slot.held.iter().map(|message| message.bytes).sum());
            self.keeps.remove(&range);
            let kept = slot.kept.iter().filter_map(|kept| kept.held.as_ref());
            self.kept_bytes -= kept.map(|held| held.bytes).sum::<usize>();
        }
        self.applied.remove(&range);
    }

    /// How many cores the node holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Whether the node holds no core.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// `range`'s core, for what a step needs to read of it: the entries an `Apply`
    /// names, the index a proposal took.
    #[must_use]
    pub fn core(&self, range: RangeId) -> Option<&Raft> {
        self.slots.get(&range).map(|slot| &slot.core)
    }

    /// Whether a persist of `range`'s core is outstanding.
    #[must_use]
    pub fn persisting(&self, range: RangeId) -> bool {
        self.slots.get(&range).is_some_and(|slot| slot.persisting)
    }

    /// Whether `range` is held across a live install of its own (D-066): between the
    /// stream's completion and the replica the switch builds.
    #[must_use]
    pub fn installing(&self, range: RangeId) -> bool {
        self.held_for(range) == Some(HeldFor::Install)
    }

    /// Why `range`'s core is held, where it is held at all. A persist that is under way is no
    /// such hold ([`persisting`](Self::persisting)).
    // D-260: a hold has a reason.
    #[must_use]
    pub fn held_for(&self, range: RangeId) -> Option<HeldFor> {
        self.slots.get(&range).and_then(|slot| slot.held_for)
    }

    /// Whether a hold keeps the inputs of `range` from its core now. Every hold does.
    /// [`NodeVariant::StepWhileInstalling`] steps through an install's.
    // D-260: a hold has a reason.
    pub(crate) fn stands_still(&self, range: RangeId) -> bool {
        self.held_for(range).is_some_and(|reason| {
            reason != HeldFor::Install || !self.variants.contains(NodeVariant::StepWhileInstalling)
        })
    }

    /// Whether `range`'s core steps nothing now: its persist is outstanding, or it is held for
    /// its live install, its removal or a merge. All hold the same way and queue the same work.
    #[must_use]
    pub fn held(&self, range: RangeId) -> bool {
        self.slots
            .get(&range)
            .is_some_and(|slot| slot.persisting || slot.held_for.is_some())
    }

    /// Holds `range` across a live install: from here its messages and its node-local
    /// inputs queue as a persisting core's do, and nothing steps that core until
    /// [`installed`](Self::installed) replaces it.
    ///
    /// The hold is what keeps the window between the install's decision and its
    /// manifest switch from being a hole: the replica being replaced is behind its
    /// leader by definition, so a step of it in that window appends entries at
    /// indices the switch has just compacted past, and the store comes back with a
    /// log below its own snapshot. Every *other* range on the node keeps stepping,
    /// which is the whole reason a node does not end an incarnation for this
    /// (SHARD.md §11, storage 5).
    // PROPOSED(D-083): a range is held across its live install.
    pub fn hold_for_install(&mut self, range: RangeId) {
        self.hold_for(range, HeldFor::Install);
    }

    /// Holds `range`'s core for `reason`, until the one that asked for it lets it go. A hold is
    /// asked for in the core's own queue of inputs, so it comes when no persist is under way and
    /// no other hold stands. Where one does, which is [`NodeVariant::InstallHoldsEveryRange`]
    /// alone, it stays the hold that it is.
    // D-260: a hold has a reason.
    pub fn hold_for(&mut self, range: RangeId, reason: HeldFor) {
        let Some(slot) = self.slots.get_mut(&range) else {
            self.meters.messages_for_ranges_not_held += 1;
            return;
        };
        if *slot.held_for.get_or_insert(reason) == HeldFor::Install {
            self.meters.ranges_held_for_install += 1;
        }
    }

    /// Lets `range` go without replacing its core: the hold was taken on a range that
    /// was not the one installing, which is [`NodeVariant::InstallHoldsEveryRange`]
    /// alone. The work held meanwhile is stepped into the core that was there all
    /// along, so the variant costs that range the install's length and nothing else.
    // PROPOSED(D-083): the hold is one range's.
    pub fn release_install<E: Environment>(&mut self, env: &E, range: RangeId) -> Round {
        self.release(env, range, HeldFor::Install)
    }

    /// Ends the hold that `range`'s core has for `reason`, and steps into the core what was held
    /// meanwhile. A core that is held for something else stays held: the end of an install never
    /// lets go of a core that is being deleted, nor of one that a merge has.
    // D-260: a hold has a reason.
    pub fn release<E: Environment>(&mut self, env: &E, range: RangeId, reason: HeldFor) -> Round {
        let mut round = Round::default();
        let Some(slot) = self.slots.get_mut(&range) else {
            return round;
        };
        slot.held_for.take_if(|held| *held == reason);
        while let Some(slot) = self.slots.get_mut(&range) {
            if slot.persisting || slot.held_for.is_some() {
                break;
            }
            let Some(held) = slot.held.pop_front() else {
                break;
            };
            self.held_bytes = self.held_bytes.saturating_sub(held.bytes);
            self.take(env, range, held, &mut round);
        }
        self.remember();
        round
    }

    /// `range`'s live install switched: `core` is the replica the switch built, and
    /// the work held while it ran is stepped into it, in the order it arrived.
    ///
    /// The held work is *not* thrown away. A message of this range that arrived
    /// during the install is an ordinary message to the installed replica — an
    /// AppendEntries the new core answers from its new log, a vote request it answers
    /// from its new term — and dropping them would make an install look like a
    /// partition to every peer that spoke during it.
    // PROPOSED(D-083): the replica a switch builds takes the range's held work.
    pub fn installed<E: Environment>(&mut self, env: &E, range: RangeId, core: Raft) -> Round {
        let mut round = Round::default();
        let Some(slot) = self.slots.get_mut(&range) else {
            self.meters.messages_for_ranges_not_held += 1;
            return round;
        };
        // The highest index handed to the `apply` task moves with the replica. It is
        // kept here, beside the cores, because the entries an `Apply` names are read
        // at the step that named them (`applied_sent`) — and a switch that left it
        // where the *replaced* core stood would have the next `Apply` name an index
        // below the installed snapshot, which the new core does not hold. The node
        // then fails that range and stops, which is how this was found: the directed
        // scenario's second install on a node reported "an apply through 81 names
        // index 1, which the core does not hold".
        // PROPOSED(D-083): the applied watermark moves with the replica a switch
        // builds.
        self.applied.insert(range, core.applied());
        // D-223: the snapshot's configuration carries its voters' addresses.
        if let Some(addresses) = &self.addresses {
            addresses.read(core.membership());
        }
        // D-270: the core that is replaced may have led. This one has not.
        self.offices.note(range, &core);
        slot.core = core;
        // The core is replaced in any case, since the store has the snapshot. A hold that is not
        // the install's stays, on the new core.
        // D-260: a hold has a reason.
        slot.held_for.take_if(|held| *held == HeldFor::Install);
        // The outputs of the replaced core's last persist are not the new core's:
        // that core is gone, and what it was waiting to do with a log the switch has
        // replaced cannot be executed against the replica that replaced it.
        slot.deferred.clear();
        slot.persisting = false;
        while let Some(slot) = self.slots.get_mut(&range) {
            if slot.persisting || slot.held_for.is_some() {
                break;
            }
            let Some(held) = slot.held.pop_front() else {
                break;
            };
            self.held_bytes = self.held_bytes.saturating_sub(held.bytes);
            self.take(env, range, held, &mut round);
        }
        self.remember();
        round
    }

    /// How many cores are waiting on a persist.
    #[must_use]
    pub fn held_cores(&self) -> usize {
        self.slots.values().filter(|slot| slot.persisting).count()
    }

    /// The bytes of held messages and of the appends that wait for room, still counted against the node's byte bound
    /// (Q14).
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.held_bytes + self.kept_bytes
    }

    /// Counts a node-local input — a client's request, an applied index — for a
    /// range this node does not hold. The node's own inputs are counted where its
    /// peers' messages are, so neither is ever silently lost.
    // PROPOSED(D-076): a local input for a range not held is counted, never silent.
    pub fn count_input_for_a_range_not_held(&mut self) {
        self.meters.messages_for_ranges_not_held += 1;
    }

    /// Counts a node-local input held for a core whose persist is outstanding: the
    /// only mark that path leaves ([`Meters::locals_held`]).
    pub fn count_local_held(&mut self) {
        self.meters.locals_held += 1;
    }

    /// What the node measured about its rounds.
    #[must_use]
    pub fn meters(&self) -> Meters {
        self.meters
    }

    /// The round of one tick: a `Tick` stepped into every core, in range order, and
    /// held for every core whose persist is outstanding.
    ///
    /// The ticker is the node's, not a core's: a tick falls due for every range at
    /// once, so a core behind a slow sync collects one held tick per tick it missed
    /// and steps every one of them when its persist resolves.
    pub fn tick<E: Environment>(&mut self, env: &E) -> Round {
        self.tick_behind(env, |_, _| None)
    }

    /// [`Cores::tick`], with the answers that wait for a range's leader stepped before a tick
    /// that would end its office for want of them ([`ananke_raft::ticker`]). `waiting` takes the
    /// oldest answer to the office of that range in that term out of what the node has not
    /// stepped yet. It is asked again until the tick would not end the office, or until there is
    /// none.
    ///
    /// Nothing is taken for a range that is held. Its inputs are held in the order in which they
    /// came, ticks among them, and are stepped in that order. If the step of an answer asks for a
    /// persist, the core cannot say any more what the tick will find. So the other answers that
    /// wait are held behind that persist, and the tick behind them.
    // D-279: the answers that wait count before an office ends.
    pub(crate) fn tick_behind<E, W>(&mut self, env: &E, mut waiting: W) -> Round
    where
        E: Environment,
        W: FnMut(RangeId, Term) -> Option<(Input, Receipt, usize)>,
    {
        let mut round = Round::default();
        for range in self.slots.keys().copied().collect::<Vec<_>>() {
            if !self.holds_back(range) {
                while let Some(core) = self.core(range)
                    && Ticker::answers_first(core)
                    && let Some((input, receipt, bytes)) = waiting(range, core.term())
                {
                    self.drive(env, range, input, receipt, bytes, &mut round);
                }
            }
            self.drive(env, range, Input::Tick, Receipt::default(), 0, &mut round);
        }
        self.remember();
        round
    }

    /// A round of inputs, each stepped into its range's core in the order given. The
    /// node steps what it drained from its inbox through `drained` instead, which knows
    /// each message's transport sender as well.
    ///
    /// `bytes` is what the message cost the node's inbox; it is charged against the
    /// node's bound again if the message has to be held (Q14).
    pub fn messages<E, I>(&mut self, env: &E, inputs: I) -> Round
    where
        E: Environment,
        I: IntoIterator<Item = (RangeId, Input, Option<Decision>, usize)>,
    {
        let inputs = inputs
            .into_iter()
            .map(|(range, input, at, bytes)| (range, input, Receipt::stamped(at), bytes));
        self.drained(env, inputs)
    }

    /// The round of the messages drained since the last round: each stepped into its
    /// range's core, in the order it arrived. A message for a range with no core here
    /// goes to the node with the transport sender of its frame ([`Unheld`]).
    // D-180
    pub(crate) fn drained<E, I>(&mut self, env: &E, inputs: I) -> Round
    where
        E: Environment,
        I: IntoIterator<Item = (RangeId, Input, Receipt, usize)>,
    {
        let mut round = Round::default();
        for (range, input, receipt, bytes) in inputs {
            self.drive(env, range, input, receipt, bytes, &mut round);
        }
        self.remember();
        round
    }

    /// Whether an input for `range` is held now and not stepped: its core's persist is
    /// outstanding, or it stands still.
    fn holds_back(&self, range: RangeId) -> bool {
        let steps_on = self.variants.contains(NodeVariant::StepWhilePersisting);
        (self.persisting(range) && !steps_on) || self.stands_still(range)
    }

    /// One input for one core: stepped now, or held because that core's persist is
    /// outstanding.
    fn drive<E: Environment>(
        &mut self,
        env: &E,
        range: RangeId,
        input: Input,
        receipt: Receipt,
        bytes: usize,
        round: &mut Round,
    ) {
        let variants = self.variants;
        if !self.holds_back(range) {
            let held = Held {
                input,
                receipt,
                bytes,
            };
            self.take(env, range, held, round);
            return;
        }
        let collapse =
            variants.contains(NodeVariant::CollapseHeldTicks) && matches!(input, Input::Tick);
        // A range with no slot is never held back, so the slot is here. A message for a range the
        // node does not hold takes the other arm and is counted in `step`, which is the one path
        // that can meet one.
        let slot = self
            .slots
            .get_mut(&range)
            .expect("a range is held while its persist is outstanding");
        if collapse
            && slot
                .held
                .iter()
                .any(|held| matches!(held.input, Input::Tick))
        {
            // The variant: the ticks a core missed become one.
            return;
        }
        slot.held.push_back(Held {
            input,
            receipt,
            bytes,
        });
        if !variants.contains(NodeVariant::HeldNotCounted) {
            self.held_bytes += bytes;
        }
    }

    /// Steps `range`'s core and splits the outputs at its `Persist` (SHARD.md §4).
    fn step<E: Environment>(
        &mut self,
        env: &E,
        range: RangeId,
        input: Input,
        receipt: Receipt,
        round: &mut Round,
    ) {
        // D-047: the step's decision time, taken at the step, whether the step is of
        // work that just arrived or of work that was held.
        let decided = env.decision();
        let stamps = Stamps {
            decided,
            received: receipt.at,
        };
        let variants = self.variants;
        let early = variants.contains(NodeVariant::DeferredFlushedEarly);
        let mut applied = self.applied.get(&range).copied().unwrap_or(0);
        let Some(slot) = self.slots.get_mut(&range) else {
            // A message for a range this node does not hold: counted, never silent, and
            // handed to the node, whose placeholder for the range answers it (SHARD.md
            // §5, Q22).
            // D-109: a message for a range not held is the placeholder's.
            self.meters.messages_for_ranges_not_held += 1;
            if let Input::Message { from, message, .. } = input {
                round.unheld.push(Unheld {
                    range,
                    from,
                    sender: receipt.sender,
                    message,
                    stamps,
                });
            }
            return;
        };
        // Phase 2's `SendBeforePersist` on the node (SHARD.md §10, §12). §10 calls it
        // the variant that matters most against Q41's round: a send that follows a
        // core's `Persist` leaves when that persist resolves, and the variant sends it
        // first. It is the *core's* variant, read off the core's own configuration, so
        // a node whose cores carry it is a node whose cores' sends leave early and
        // nothing else about the node changes.
        //
        // It is not [`NodeVariant::DeferredFlushedEarly`], and the difference is the
        // one D-026 turns on: this sends early and still executes the `Apply`, the
        // reads and the step's trace events when the persist resolves, "so the trace
        // says what is durable"; `DeferredFlushedEarly` hands out all of them early and
        // is caught by checks about the trace rather than by commit-by-majority. Both
        // are here because they are different bugs.
        // PROPOSED(D-082): Phase 2's `SendBeforePersist` re-asserted on the node.
        let sends_early = slot
            .core
            .config()
            .variants
            .contains(ananke_raft::core::Variant::SendBeforePersist);
        let prefix_before = slot.core.snapshot().0;
        // D-223: a configuration carries its voters' addresses. The joint entry waits until
        // the core has been told of each server that the change adds.
        if let Some(addresses) = &self.addresses {
            let wanted: Vec<ServerId> = slot.core.addresses_wanted().collect();
            slot.questions.retain(|server, _| wanted.contains(server));
            for server in wanted {
                let question = slot.questions.entry(server).or_default();
                let answer = addresses.joining(server, question, env.clock().now());
                if let Some(address) = answer {
                    slot.core.tell_address(server, address);
                }
            }
        }
        // D-276: and in a range that has merged until each of them has applied the last merge.
        if let Some(joins) = &self.joins {
            joins.tell(range, &mut slot.core);
        }
        // D-230: an answer without a route goes back to its request's sender.
        let asked = match &input {
            Input::Message { from, message, .. } => Asked::of(*from, receipt.sender, message),
            _ => None,
        };
        let outputs = slot.core.step(input);
        self.offices.note(range, &slot.core);
        // D-223: a configuration is in force from its append, and so are its addresses.
        if let Some(addresses) = &self.addresses {
            for output in &outputs {
                if let Output::Persist(Persist {
                    config: Some((_, config)),
                    ..
                }) = output
                {
                    addresses.read(config);
                }
            }
        }
        // A compaction the step took carries the watermark up with it. The indices it
        // drops were applied — a take or a record is written at the `apply` task's own
        // applied index, the rule `RaftStore::open` reads as `applied.max(snap_index)` —
        // and an `Apply` names every index from the watermark up, which a log that now
        // begins above the watermark does not hold.
        //
        // On every path the sweeps reach this changes nothing: the task's index is at or
        // below what was handed to it, so a compaction never passes the watermark. The
        // one path where it does is a record the *replaced* core asked for (issue
        // #113). The node holds a range's core across its live install and not its
        // `apply` task, so a job the old core queued before the hold can land after the
        // switch: its entries above the snapshot apply, a record queued behind them is
        // written at that higher index, and its `SnapshotTaken`, held with the range's
        // other local inputs, is stepped into the replica the switch built
        // (`Node::restore`, then its replay). That core compacts past the watermark the
        // switch set to the snapshot, and its next `Apply` named the first index it had
        // compacted away. The entries are not lost — the task applied them — so the
        // watermark moves to the prefix and nothing is handed out twice. Since D-220 such a
        // job waits until the host has stepped `Switched`, so its `SnapshotTaken` comes to the
        // new replica by itself and not among the held inputs. The rest is as it was.
        //
        // Only a compaction *this step took*: a core put on the node already compacted
        // brings its watermark with it (`insert`, `installed`), and raising it here on
        // every step would hide [`NodeVariant::RestartAppliesFromZero`]'s gap behind
        // this rule. [`NodeVariant::SwitchForgetsLateApplies`] leaves it where it was.
        // PROPOSED(D-126): a compaction carries the applied watermark with it.
        let prefix = slot.core.snapshot().0;
        if prefix > prefix_before && !variants.contains(NodeVariant::SwitchForgetsLateApplies) {
            applied = applied.max(prefix);
        }
        let mut persisted = false;
        for output in outputs {
            match output {
                Output::Persist(persist) => {
                    debug_assert!(!persisted, "a step asks for one persist");
                    persisted = true;
                    // D-334: the round sends its messages before the engine has this.
                    if let Some((space, _)) = &self.space
                        && !persist.append.is_empty()
                    {
                        let bytes = persist.append.iter().map(bytes_of).sum();
                        self.let_on.push(space.let_on(bytes));
                    }
                    round.persists.push(Submission {
                        range,
                        stamps,
                        persist,
                    });
                }
                output => {
                    // The entries an `Apply` names are read here, at the step that
                    // named them, because the node executes a deferred `Apply` only
                    // after the replay has stepped this core further (see `Act`).
                    let entries = match output {
                        Output::Apply { through } => {
                            let job = entries_to_apply(&slot.core, applied, through);
                            if job.is_ok()
                                && through > applied
                                && !variants.contains(NodeVariant::AppliedNotAdvanced)
                            {
                                // The variant leaves it where it was, so the next
                                // `Apply` hands the task the whole log again.
                                applied = through;
                            }
                            Some(job)
                        }
                        _ => None,
                    };
                    let back = match &output {
                        Output::Send { to, message } => asked
                            .as_ref()
                            .filter(|asked| asked.is_answered_by(*to, message))
                            .map(|asked| asked.sender),
                        _ => None,
                    };
                    let act = Act {
                        range,
                        stamps,
                        output,
                        back,
                        entries,
                    };
                    let sent_early = sends_early && matches!(act.output, Output::Send { .. });
                    if persisted && !early && !sent_early {
                        slot.deferred.push(act);
                    } else {
                        round.early.push(act);
                    }
                }
            }
        }
        self.applied.insert(range, applied);
        if persisted {
            // Steps that core no further until its persist resolves.
            slot.persisting = true;
        }
    }

    /// `range`'s persist resolved: the outputs that waited on it, then the work held
    /// while it was outstanding, stepped in the order it arrived or fell due.
    ///
    /// The result is a round of its own: its early outputs are executed and flushed
    /// together with the deferred ones, and a persist the replay asks for is submitted
    /// as that round's. A replay stops at the first step that persists, because that
    /// core steps no further until *that* persist resolves.
    pub fn resolved<E: Environment>(&mut self, env: &E, range: RangeId) -> Round {
        self.resolved_first(env, range, None)
    }

    /// [`Cores::resolved`], with one input that is stepped before the work held meanwhile.
    // D-301
    pub(crate) fn resolved_first<E: Environment>(
        &mut self,
        env: &E,
        range: RangeId,
        first: Option<Input>,
    ) -> Round {
        let mut round = Round::default();
        let Some(slot) = self.slots.get_mut(&range) else {
            return round;
        };
        slot.persisting = false;
        round.early.append(&mut slot.deferred);
        if let Some(input) = first {
            self.step(env, range, input, Receipt::default(), &mut round);
        }
        let mut ticks = 0;
        while let Some(slot) = self.slots.get_mut(&range) {
            // The replay stops where the core does: at a step that persisted again,
            // or when there is nothing left it was handed.
            if slot.persisting {
                break;
            }
            let Some(held) = slot.held.pop_front() else {
                break;
            };
            self.held_bytes = self.held_bytes.saturating_sub(held.bytes);
            if matches!(held.input, Input::Tick) {
                ticks += 1;
            }
            self.take(env, range, held, &mut round);
        }
        self.meters.ticks_replayed += ticks;
        self.meters.ticks_replayed_most = self.meters.ticks_replayed_most.max(ticks);
        self.remember();
        round
    }

    /// Takes the highest water marks the measurements want.
    fn remember(&mut self) {
        self.meters.cores_held_most = self.meters.cores_held_most.max(self.held_cores());
        self.meters.held_bytes_most = self.meters.held_bytes_most.max(self.held_bytes);
        let held = self.slots.values().map(|slot| slot.held.len()).max();
        self.meters.held_most = self.meters.held_most.max(held.unwrap_or(0));
    }
}

/// Where one of a step's outputs goes, for a check that wants to name it.
#[must_use]
pub fn describe(output: &Output) -> &'static str {
    match output {
        Output::Persist(_) => "persist",
        Output::Send { .. } => "send",
        Output::Apply { .. } => "apply",
        Output::Rejected { .. } => "rejected",
        Output::TooLarge => "too-large",
        Output::ReadReady { .. } => "read-ready",
        Output::ReadDropped { .. } => "read-dropped",
        Output::Trace(_) => "trace",
        Output::Snapshot(SnapshotAction::Take) => "snapshot-take",
        Output::Snapshot(SnapshotAction::Stop { .. }) => "snapshot-stop",
        Output::Snapshot(_) => "snapshot-stream",
    }
}

/// The entries an `Apply { through }` names, for the `apply` task: the core's log from
/// `after` to `through`, every index of it.
///
/// `Err(index)` is the first index the core did not hold. Dropping it and going on
/// would hand the state machine a job with a hole in it while the node's `applied_sent`
/// advanced past the hole — a gap in the applied stream with no error — so the gap is
/// returned and the node fails on it (SHARD.md §4).
pub fn entries_to_apply(
    core: &Raft,
    after: Index,
    through: Index,
) -> Result<Vec<ananke_raft::Entry>, Index> {
    if through <= after {
        return Ok(Vec::new());
    }
    (after + 1..=through)
        .map(|index| core.entry(index).cloned().ok_or(index))
        .collect()
}

/// The peer a send is for, for the outbox.
#[must_use]
pub fn send_to(output: &Output) -> Option<ServerId> {
    match output {
        Output::Send { to, .. } => Some(*to),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use ananke_env::sim::{Sim, SimConfig, SimEnv};
    use ananke_raft::core::Role;
    use ananke_raft::message::Message;
    use ananke_raft::queue::Queue;
    use ananke_raft::types::{Configuration, Entry, Payload};
    use ananke_raft::{Index, RaftConfig};
    use bytes::Bytes;

    use super::*;
    use crate::offices::Office;
    use crate::server::MetaJob;
    use crate::variant::NodeVariants;

    const R1: RangeId = RangeId(1);
    const R2: RangeId = RangeId(2);
    const ME: ServerId = ServerId(1);
    const LEADER: ServerId = ServerId(2);

    fn env() -> SimEnv {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        sim.env(node)
    }

    fn core(range: RangeId) -> Raft {
        let config = RaftConfig {
            range: range.get(),
            ..RaftConfig::default()
        };
        Raft::new(ME, Configuration::of(&[ME, LEADER, ServerId(3)]), config, 7)
    }

    fn append(index: Index, term: u64) -> Input {
        Input::Message {
            from: LEADER,
            message: Message::AppendEntries {
                term,
                prev_index: index - 1,
                prev_term: if index > 1 { term } else { 0 },
                entries: vec![Entry {
                    index,
                    term,
                    payload: Payload::Command(Bytes::from_static(b"x")),
                }],
                commit: 0,
                sent: 0,
                settled: false,
            },
            now: 0,
        }
    }

    fn cores(variants: NodeVariants) -> Cores {
        let mut cores = Cores::new(variants);
        cores.insert(R1, core(R1));
        cores.insert(R2, core(R2));
        cores
    }

    /// A replica put on the node at its start brings its own applied index with it,
    /// and the watermark starts there rather than at zero.
    ///
    /// The pair for [`NodeVariant::RestartAppliesFromZero`], and the unit the directed
    /// re-seed shape found the hole with: a node restarted holding a replica an
    /// install had filled came back with a log starting above its applied index, named
    /// every index from 1 in its first `Apply`, and failed that range on the first one
    /// the core no longer held. It is asserted here rather than in the shape's sweep
    /// because the situation is a *restart over a compacted replica*, which is one
    /// line of state, not an interleaving to search for: the shape reaches it only
    /// when an install happens to land before its crash.
    // PROPOSED(D-081): the applied watermark starts where the replica does.
    #[test]
    fn a_replica_put_on_the_node_brings_its_applied_index_with_it() {
        // A replica restored on a snapshot at index 40: its log starts at 41 and it
        // has applied everything the snapshot covers (RAFT.md §1).
        let compacted = |range: RangeId| {
            Raft::restore_compacted(
                ME,
                Configuration::of(&[ME, LEADER, ServerId(3)]),
                RaftConfig {
                    range: range.get(),
                    ..RaftConfig::default()
                },
                7,
                2,
                None,
                40,
                2,
                None,
                Vec::new(),
                false,
            )
        };
        let mut correct = Cores::new(NodeVariants::correct());
        correct.insert(R1, compacted(R1));
        assert_eq!(
            correct.applied_sent(R1),
            40,
            "the watermark starts where the replica does, so the next job the `apply` \
             task is handed is the entry after the snapshot"
        );

        let mut buggy =
            Cores::new(NodeVariants::correct().with(NodeVariant::RestartAppliesFromZero));
        buggy.insert(R1, compacted(R1));
        assert_eq!(
            buggy.applied_sent(R1),
            0,
            "RestartAppliesFromZero leaves it at zero"
        );
        // And that is not a difference of bookkeeping: the entries an `Apply` names
        // from zero are indices this core does not hold, which the node fails on.
        let core = buggy.core(R1).expect("r1");
        assert_eq!(
            entries_to_apply(core, buggy.applied_sent(R1), 41),
            Err(1),
            "from zero the job names index 1, which the compacted core does not hold"
        );
        let core = correct.core(R1).expect("r1");
        assert!(
            entries_to_apply(core, correct.applied_sent(R1), 40).is_ok(),
            "from the replica's own index there is nothing owed and no gap"
        );
    }

    /// A record the replaced core asked for, answered into the replica a live install
    /// built, raises the watermark with the compaction it makes (issue #113).
    ///
    /// The steps are the ones the node takes, in its order. The range is held across its
    /// install and the switch builds a replica on a snapshot at 383 that keeps the tail
    /// to 395 its log agreed on (`Cores::installed`). A job the old core queued before
    /// the hold lands after the switch: the `apply` task applies 384 to 386 from it and
    /// a record queued behind it is written at 386, and their answers, held with the
    /// range's other local inputs, are stepped into the new replica after the switch
    /// (`Node::restore`, then its replay): `Applied(386)`, then `SnapshotTaken` at 386,
    /// which compacts that core past the watermark the switch set to 383. Then the
    /// leader's next heartbeat commits 389.
    ///
    /// The correct node's `Apply` hands the task 387 to 389. Under
    /// [`NodeVariant::SwitchForgetsLateApplies`] it names 384, which the core no longer
    /// holds — the issue's own numbers, "an apply through 389 names index 384", and
    /// the node stops on it (`a_gap_in_the_applied_stream_fails_the_node_and_an_empty
    /// _job_is_not_a_job`). No sweep reaches the late job at its tiers (PROPOSED D-126
    /// measures it; seed 13283 of the sharded sweep, past the nightly's range, reached it on
    /// D-126's own tree and failed on #225's window on the correct node too, and on the
    /// Stage C integration's tree reaches it on neither schedule, D-126 sections 6 and 7),
    /// so this is the variant's pair, beside the restatement's in `server`.
    // PROPOSED(D-126)
    #[test]
    fn a_record_the_replaced_core_asked_for_raises_the_watermark_with_its_compaction() {
        let run = |variants: NodeVariants| {
            let env = env();
            let mut cores = Cores::new(variants);
            cores.insert(R1, core(R1));
            cores.hold_for_install(R1);
            let tail: Vec<Entry> = (384..=395)
                .map(|index| Entry {
                    index,
                    term: 2,
                    payload: Payload::Command(Bytes::from_static(b"x")),
                })
                .collect();
            let switched = Raft::restore_compacted(
                ME,
                Configuration::of(&[ME, LEADER, ServerId(3)]),
                RaftConfig {
                    range: R1.get(),
                    ..RaftConfig::default()
                },
                7,
                2,
                None,
                383,
                2,
                None,
                tail,
                false,
            );
            let _ = cores.installed(&env, R1, switched);
            assert_eq!(
                cores.applied_sent(R1),
                383,
                "the switch sets it to the snapshot"
            );
            // The late job's answers, in the order the `apply` task pushed them.
            let _ = cores.messages(&env, [(R1, Input::Applied(386), None, 0)]);
            let round = cores.messages(
                &env,
                [(
                    R1,
                    Input::SnapshotTaken {
                        index: 386,
                        term: 2,
                    },
                    None,
                    0,
                )],
            );
            assert_eq!(round.persists.len(), 1, "the compaction persists");
            let _ = cores.resolved(&env, R1);
            assert_eq!(
                cores.core(R1).expect("r1").snapshot().0,
                386,
                "the replica compacts to the record"
            );
            let heartbeat = Input::Message {
                from: LEADER,
                message: Message::AppendEntries {
                    term: 2,
                    prev_index: 395,
                    prev_term: 2,
                    entries: Vec::new(),
                    commit: 389,
                    sent: 0,
                    settled: false,
                },
                now: 0,
            };
            let round = cores.messages(&env, [(R1, heartbeat, None, 0)]);
            let applies: Vec<(Index, Result<Vec<Index>, Index>)> = round
                .early
                .iter()
                .filter_map(|act| match (&act.output, &act.entries) {
                    (Output::Apply { through }, Some(job)) => Some((
                        *through,
                        job.as_ref()
                            .map(|entries| entries.iter().map(|entry| entry.index).collect())
                            .map_err(|index| *index),
                    )),
                    _ => None,
                })
                .collect();
            (applies, cores.applied_sent(R1))
        };

        let (applies, sent) = run(NodeVariants::correct());
        assert_eq!(
            applies,
            vec![(389, Ok(vec![387, 388, 389]))],
            "the correct node hands out what the task has not applied, and no gap"
        );
        assert_eq!(sent, 389);

        let (applies, sent) =
            run(NodeVariants::correct().with(NodeVariant::SwitchForgetsLateApplies));
        assert_eq!(
            applies,
            vec![(389, Err(384))],
            "the variant names the first index the compaction took: the issue's numbers"
        );
        assert_eq!(sent, 383, "and the watermark stays below the prefix");
    }

    /// A step's `Persist` is the first of its outputs (`finish`, core.rs:1277-1300),
    /// so everything the step produced after it waits for that core's own persist and
    /// the round carries none of it.
    #[test]
    fn the_outputs_after_a_cores_persist_are_not_the_rounds_early_ones() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        let round = cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        assert_eq!(round.persists.len(), 1, "a follower that appends persists");
        assert_eq!(round.persists[0].range, R1);
        assert!(
            round.early.is_empty(),
            "a step whose first output is its persist has no early output: {:?}",
            round.early
        );
        assert!(cores.persisting(R1));
        assert!(
            !cores.persisting(R2),
            "r2 stepped nothing and waits on nothing"
        );

        // The response was held for r1 and leaves when r1's persist resolves.
        let later = cores.resolved(&env, R1);
        assert!(
            later
                .early
                .iter()
                .any(|act| matches!(act.output, Output::Send { .. })),
            "the response follows the persist: {:?}",
            later.early
        );
        assert!(!cores.persisting(R1));
    }

    /// A core steps no further in the round it persisted in, and the work handed to
    /// it meanwhile is held, not dropped and not stepped.
    #[test]
    fn a_core_that_persisted_steps_no_further_until_its_persist_resolves() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        let round = cores.messages(
            &env,
            [
                (R1, append(1, 1), None, 64),
                // The same range again, in the same round.
                (R1, append(2, 1), None, 64),
                // And another range, which persists on its own account.
                (R2, append(1, 1), None, 64),
            ],
        );
        assert_eq!(
            round.persists.len(),
            2,
            "one persist per core, not one per message: {:?}",
            round.persists
        );
        assert_eq!(cores.held_bytes(), 64, "r1's second append is held");
        assert_eq!(cores.meters().held_most, 1);

        // A tick falling due meanwhile is held for both cores and steps neither.
        let tick = cores.tick(&env);
        assert!(tick.is_empty(), "both cores are waiting: {tick:?}");
        assert_eq!(cores.meters().cores_held_most, 2);

        // r2's disk answers first: only r2 steps.
        let later = cores.resolved(&env, R2);
        assert!(!later.is_empty());
        assert!(
            later.early.iter().all(|act| act.range == R2),
            "a core's resolution stepped another core: {:?}",
            later.early
        );
        assert!(cores.persisting(R1), "r1 still waits on its own disk");
        assert_eq!(cores.meters().ticks_replayed_most, 1);
    }

    /// The replay stops at the step that persists again: that core steps no further
    /// until *that* persist resolves, and the rest of its held work waits.
    #[test]
    fn a_replay_stops_at_the_step_that_persists_again() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        // Two more appends and a tick, all held behind the outstanding persist.
        cores.messages(
            &env,
            [(R1, append(2, 1), None, 64), (R1, append(3, 1), None, 64)],
        );
        cores.tick(&env);
        assert_eq!(cores.held_bytes(), 128, "the two appends, not the tick");

        let later = cores.resolved(&env, R1);
        assert_eq!(
            later.persists.len(),
            1,
            "the first replayed append persists: {:?}",
            later.persists
        );
        assert!(cores.persisting(R1));
        assert_eq!(
            cores.held_bytes(),
            64,
            "the append behind the new persist is still held"
        );
        assert_eq!(
            cores.meters().ticks_replayed,
            0,
            "the held tick is behind the appends and has not been reached"
        );
    }

    /// What follower `of` answers in term 1: it has the log up to `index`.
    fn has(of: u64, index: Index) -> Input {
        Input::Message {
            from: ServerId(of),
            message: Message::AppendEntriesResponse {
                term: 1,
                success: true,
                prev_index: index - 1,
                match_index: index,
                hint: 0,
                echo: 1,
                local: 1,
                incarnation: 1,
                refused: false,
                reseeded: false,
            },
            now: 0,
        }
    }

    /// The step of an answer can ask for a persist itself. The leader of five voters takes voter 5
    /// out. In the window of check quorum that ends with the next tick it has heard nobody, and two
    /// answers wait. The first one commits the joint configuration, and the leader appends the
    /// final one. So the range is held before a majority has answered in that window. The second
    /// answer is taken before the tick all the same, and held behind that persist with the tick
    /// behind it: it still counts, and the office goes on. With the first answer alone the held
    /// tick ends the office.
    // D-279: the answers that wait count before an office ends.
    #[test]
    fn an_answer_behind_an_early_one_that_persists_is_held_before_the_tick() {
        let env = env();
        for (waiting, goes_on) in [(vec![3, 4], true), (vec![3], false)] {
            let config = RaftConfig {
                range: R1.get(),
                ..RaftConfig::default()
            };
            let five: Vec<ServerId> = (1..=5).map(ServerId).collect();
            let mut cores = Cores::new(NodeVariants::correct());
            cores.insert(R1, Raft::new(ME, Configuration::of(&five), config, 7));
            let step = |cores: &mut Cores, input: Input| {
                cores.messages(&env, [(R1, input, None, 64)]);
                while cores.persisting(R1) {
                    cores.resolved(&env, R1);
                }
            };
            let role = |cores: &Cores| cores.core(R1).expect("the range is held").role();
            for _ in 0..20 {
                if role(&cores) == Role::Follower {
                    step(&mut cores, Input::Tick);
                }
            }
            let (term, granted) = (1, true);
            for message in [
                Message::PreVoteResponse { term, granted },
                Message::RequestVoteResponse {
                    term,
                    granted,
                    asker: None,
                },
            ] {
                for from in [2, 3].map(ServerId) {
                    let (message, now) = (message.clone(), 0);
                    step(&mut cores, Input::Message { from, message, now });
                }
            }
            assert_eq!(role(&cores), Role::Leader, "it is elected in term 1");
            // Its first entry is committed and applied, and then the change is asked. Follower 2
            // has both.
            step(&mut cores, has(2, 1));
            step(&mut cores, has(3, 1));
            step(&mut cores, Input::Applied(1));
            step(&mut cores, Input::Change(five[..4].to_vec()));
            step(&mut cores, has(2, 2));
            let ends = |cores: &Cores| cores.core(R1).is_some_and(Raft::next_tick_ends_office);
            for _ in 0..20 {
                if !ends(&cores) {
                    step(&mut cores, Input::Tick);
                }
            }
            assert!(ends(&cores), "a window in which nobody answered");

            let mut left: VecDeque<u64> = waiting.into();
            let taken = left.len();
            let round = cores.tick_behind(&env, |range, term| {
                assert_eq!((range, term), (R1, 1));
                let of = left.pop_front()?;
                Some((has(of, 2), Receipt::default(), 64))
            });
            assert!(left.is_empty(), "every answer that waits is taken");
            assert_eq!(round.persists.len(), 1, "the final configuration");
            assert!(cores.persisting(R1));
            assert_eq!(cores.held_bytes(), 64 * (taken - 1), "what is held");
            assert_eq!(role(&cores), Role::Leader, "the tick is held too");
            cores.resolved(&env, R1);
            assert_eq!(cores.meters().ticks_replayed, 1);
            assert_eq!(role(&cores) == Role::Leader, goes_on);
        }
    }

    /// Every missed tick is stepped, none collapsed, and they are stepped in the
    /// order they fell due among the messages that arrived beside them.
    #[test]
    fn the_held_work_is_stepped_in_the_order_it_arrived_or_fell_due() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        for _ in 0..4 {
            cores.tick(&env);
        }
        assert_eq!(cores.meters().held_most, 4, "four ticks held for r1");
        let later = cores.resolved(&env, R1);
        assert_eq!(
            cores.meters().ticks_replayed,
            4,
            "every one of them stepped"
        );
        assert!(
            later.persists.is_empty(),
            "a follower's ticks persist nothing"
        );
        assert_eq!(cores.held_bytes(), 0);
        assert!(!cores.persisting(R1));
    }

    /// The variant beside it: the ticks a core missed become one, which is a core
    /// whose election and heartbeat timers run slow by however long the sync took.
    #[test]
    fn the_variant_collapses_the_missed_ticks_into_one() {
        let env = env();
        let mut cores = cores(NodeVariants::correct().with(NodeVariant::CollapseHeldTicks));
        cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        for _ in 0..4 {
            cores.tick(&env);
        }
        assert_eq!(cores.meters().held_most, 1, "the variant holds one tick");
        cores.resolved(&env, R1);
        assert_eq!(cores.meters().ticks_replayed, 1);
    }

    #[test]
    fn a_node_names_the_ranges_it_holds() {
        let cores = cores(NodeVariants::correct());
        assert_eq!(cores.ranges().collect::<Vec<_>>(), vec![R1, R2]);
        assert_eq!(cores.len(), 2);
        assert!(!cores.is_empty());
        assert!(cores.core(R1).is_some());
        assert!(cores.core(RangeId(9)).is_none());
        assert_eq!(cores.held_cores(), 0);
    }

    #[test]
    fn an_output_is_named_by_what_it_asks_for() {
        assert_eq!(describe(&Output::Apply { through: 1 }), "apply");
        assert_eq!(
            describe(&Output::Snapshot(SnapshotAction::Take)),
            "snapshot-take"
        );
        assert_eq!(send_to(&Output::Apply { through: 1 }), None);
        assert_eq!(
            send_to(&Output::Send {
                to: LEADER,
                message: Message::TimeoutNow { term: 1 },
            }),
            Some(LEADER)
        );
    }

    #[test]
    fn the_entries_an_apply_names_are_the_ones_not_handed_out_yet() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        cores.resolved(&env, R1);
        let core = cores.core(R1).expect("r1");
        assert_eq!(
            entries_to_apply(core, 0, 1)
                .expect("the entry is there")
                .len(),
            1
        );
        assert!(
            entries_to_apply(core, 1, 1)
                .expect("nothing to hand out")
                .is_empty()
        );
        // An index the core does not hold is a gap, named, never passed over: the
        // node fails on it rather than handing the state machine a job with a hole in
        // it while its applied index advances past the hole (SHARD.md §4).
        assert_eq!(
            entries_to_apply(core, 0, 3),
            Err(2),
            "the first index the core does not hold is the gap"
        );
    }

    /// A deferred `Apply` carries the entries the core held *at the step that named
    /// them*, not the ones it holds once the replay has stepped it further.
    ///
    /// This is the seam the one-group server does not have: there `execute` runs
    /// between two steps of the one core, so the log cannot move under the job. Here
    /// [`Cores::resolved`] replays every held message and tick before the node comes
    /// to execute the deferred `Apply`, so the job is fixed here instead.
    #[test]
    fn a_deferred_apply_carries_the_entries_of_the_step_that_named_it() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        // An append that commits what it carries: the core appends (a `Persist`) and
        // names an `Apply` after it, so the `Apply` is deferred.
        let mut message = append(1, 1);
        if let Input::Message {
            message: Message::AppendEntries { commit, .. },
            ..
        } = &mut message
        {
            *commit = 1;
        }
        let round = cores.messages(&env, [(R1, message, None, 64)]);
        assert_eq!(round.persists.len(), 1, "the append asks for a persist");
        assert!(
            round.early.is_empty(),
            "the apply follows the persist: {:?}",
            round.early
        );
        // The second append is held behind the persist and stepped in the replay, so
        // the core has moved on by the time the node executes the deferred `Apply`.
        cores.messages(&env, [(R1, append(2, 1), None, 64)]);
        let resolved = cores.resolved(&env, R1);
        let apply = resolved
            .early
            .iter()
            .find(|act| matches!(act.output, Output::Apply { .. }))
            .expect("the deferred apply");
        assert_eq!(
            apply.entries,
            Some(Ok(vec![Entry {
                index: 1,
                term: 1,
                payload: Payload::Command(Bytes::from_static(b"x")),
            }])),
            "the job is the one the step named, read at that step"
        );
        assert_eq!(
            cores.applied_sent(R1),
            1,
            "and the node's applied index moved with it, once"
        );
    }

    /// A message for a range this node does not hold is counted, not dropped in
    /// silence: with four ranges to a node and a rebalancer moving them, a frame
    /// routed by a stale map must not look like no frame at all. And it is handed on,
    /// whole, for the placeholder that answers it (SHARD.md §5, Q22).
    // D-109: a message for a range not held is the placeholder's.
    #[test]
    fn a_message_for_a_range_the_node_does_not_hold_is_counted() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        // With the transport sender of its frame, which is where the placeholder's
        // rejection of it goes back to if the node has no route (D-180).
        let sender = SocketAddr::from(([10, 0, 0, 2], 7000));
        let receipt = Receipt {
            at: Some(env.decision()),
            sender: Some(sender),
        };
        let round = cores.drained(&env, [(RangeId(9), append(1, 1), receipt, 64)]);
        assert!(
            round.early.is_empty() && round.persists.is_empty(),
            "no core stepped: {round:?}"
        );
        assert_eq!(round.unheld.len(), 1, "the message is handed on: {round:?}");
        assert_eq!(round.unheld[0].range, RangeId(9));
        assert_eq!(round.unheld[0].sender, Some(sender));
        assert_eq!(round.unheld[0].stamps.received, receipt.at);
        assert!(matches!(
            round.unheld[0].message,
            Message::AppendEntries { prev_index: 0, .. }
        ));
        assert!(
            !round.is_empty(),
            "a round with a placeholder's work is not empty"
        );
        assert_eq!(cores.meters().messages_for_ranges_not_held, 1);
        // And one that arrives for a range the node holds but cannot step yet is
        // held, not counted as unrouted.
        cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        cores.messages(&env, [(R1, append(2, 1), None, 64)]);
        assert_eq!(cores.meters().messages_for_ranges_not_held, 1);
        assert_eq!(cores.meters().held_most, 1);
    }

    /// A core replaced on a running node releases what it held.
    ///
    /// `held_bytes` is what the node charges against its inbox's bound (D-074), and it
    /// is otherwise only ever decreased by a resolution. A slot dropped with work still
    /// held would take those bytes out of the node's bound for good — and under D-074's
    /// admission rule a byte the node can never re-open is a byte of the bound gone.
    /// Today `insert` is only called at construction; adoption and rebalancing are the
    /// next slices, and this is what they rely on.
    #[test]
    fn a_core_replaced_on_a_running_node_releases_what_it_held() {
        let env = env();
        let mut cores = cores(NodeVariants::correct());
        // r1 persists, then two more arrivals for r1 are held behind its sync.
        cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        cores.messages(&env, [(R1, append(2, 1), None, 64)]);
        cores.messages(&env, [(R1, append(3, 1), None, 128)]);
        assert_eq!(
            cores.held_bytes(),
            192,
            "both arrivals are held and charged"
        );

        cores.insert(R1, core(R1));
        assert_eq!(
            cores.held_bytes(),
            0,
            "the replaced core's held bytes were never released: the node's bound is \
             short of them for the rest of its life"
        );
        // And the fresh core is a fresh core: it is not waiting on the persist the
        // one it replaced asked for, and it holds none of its work.
        assert!(!cores.persisting(R1));
        let round = cores.messages(&env, [(R1, append(1, 1), None, 64)]);
        assert_eq!(round.persists.len(), 1, "the fresh core steps: {round:?}");
        assert_eq!(cores.held_bytes(), 0);
    }

    /// The server that joined, and where it is.
    // D-223: a configuration carries its voters' addresses.
    const JOINED: ServerId = ServerId(4);
    const JOINED_AT: &[u8] = b"10.0.0.4:7000";

    /// A node's cores, R1's and R2's on it, and the addresses that the node has been told: none.
    // D-223: a configuration carries its voters' addresses.
    fn cores_that_share() -> (Cores, PeerLookup) {
        let (told, _) = PeerLookup::new(Queue::new(), Duration::from_millis(100));
        let mut cores = cores(NodeVariants::correct());
        cores.share_addresses(told.clone(), true);
        assert_eq!(told.told(JOINED), None);
        (cores, told)
    }

    /// `range`'s core as a snapshot at 40 makes it, whose configuration says where
    /// [`JOINED`] is. Its log is empty past the snapshot, so nothing else says it.
    // D-223: a configuration carries its voters' addresses.
    fn of_a_snapshot(range: RangeId) -> Raft {
        let voters = Configuration::of(&[ME, LEADER, JOINED]);
        let config = RaftConfig {
            range: range.get(),
            ..RaftConfig::default()
        };
        Raft::restore_compacted(
            ME,
            voters.with_addresses(&BTreeMap::from([(JOINED, Bytes::from_static(JOINED_AT))])),
            config,
            7,
            2,
            None,
            40,
            2,
            None,
            Vec::new(),
            false,
        )
    }

    /// A replica that is put on the running node brings the addresses of its voters: one that a
    /// placeholder's snapshot made, or a split. No step of the core has to bring them.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_replica_put_on_the_node_brings_its_voters_addresses() {
        let (mut cores, told) = cores_that_share();
        cores.insert(RangeId(3), of_a_snapshot(RangeId(3)));
        assert_eq!(told.told(JOINED).as_deref(), Some(JOINED_AT));
    }

    /// A live install brings the addresses that the snapshot's configuration carries: the core
    /// that it replaces had none of them. The node has them before it steps what it held.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_live_install_brings_its_voters_addresses() {
        let (mut cores, told) = cores_that_share();
        cores.hold_for_install(R1);
        assert_eq!(told.told(JOINED), None, "the snapshot is not switched to");
        cores.installed(&env(), R1, of_a_snapshot(R1));
        assert_eq!(told.told(JOINED).as_deref(), Some(JOINED_AT));
    }

    /// The end of an install ends an install's hold and no other, and so do the ends of a removal and
    /// of a merge. Where a switch comes for a core that is held for something else, the core is
    /// replaced all the same, since the store has the snapshot, and the new one stays held.
    // D-260: a hold has a reason.
    #[test]
    fn a_hold_ends_for_its_own_reason_alone() {
        const REASONS: [HeldFor; 3] = [HeldFor::Install, HeldFor::Removal, HeldFor::Merge];
        for reason in REASONS {
            let (mut cores, told) = cores_that_share();
            cores.hold_for(R1, reason);
            for other in REASONS.into_iter().filter(|other| *other != reason) {
                let round = cores.release(&env(), R1, other);
                assert!(round.is_empty());
                assert_eq!(
                    cores.held_for(R1),
                    Some(reason),
                    "the end of {other:?} let go of a core that is held for {reason:?}"
                );
            }
            if reason != HeldFor::Install {
                cores.installed(&env(), R1, of_a_snapshot(R1));
                assert_eq!(told.told(JOINED).as_deref(), Some(JOINED_AT), "it is new");
                assert_eq!(cores.held_for(R1), Some(reason), "a switch let go of it");
            }
            assert!(cores.held(R1));
            cores.release(&env(), R1, reason);
            assert_eq!(cores.held_for(R1), None);
        }
    }

    /// The table of the ranges that this node leads says what the cores say, and at once: an office
    /// that a step begins lasts, and one that a step ends is over and keeps its term. So is one whose
    /// core an install replaces. A range whose core has left the node is not in the table. The
    /// `snapshot` task has no other word of it.
    // D-270: a stream outlives the office that opened it.
    #[test]
    fn the_table_of_offices_is_as_new_as_the_cores() {
        let env = env();
        let mut cores = Cores::new(NodeVariants::correct());
        let config = RaftConfig {
            range: R1.get(),
            ..RaftConfig::default()
        };
        let core = || Raft::new(ME, Configuration::of(&[ME]), config.clone(), 7);
        cores.insert(R1, core());
        let step = |cores: &mut Cores, input: Input| {
            cores.messages(&env, [(R1, input, None, 0)]);
            while cores.persisting(R1) {
                cores.resolved(&env, R1);
            }
        };
        let offices = cores.offices();
        assert_eq!(offices.of(R1), None, "it has not led");
        let mut before = 0;
        for _ in 0..2 {
            while cores.core(R1).expect("r1").role() != Role::Leader {
                step(&mut cores, Input::Tick);
            }
            let term = cores.core(R1).expect("r1").term();
            assert!(term > before);
            assert_eq!(offices.of(R1), Some(Office { term, lasts: true }));
            before = term;
            // The heartbeat of another leader, in a later term, ends the office.
            let heartbeat = Message::AppendEntries {
                term: term + 1,
                prev_index: 0,
                prev_term: 0,
                entries: Vec::new(),
                commit: 0,
                sent: 0,
                settled: false,
            };
            let input = Input::Message {
                from: LEADER,
                message: heartbeat,
                now: 0,
            };
            step(&mut cores, input);
            assert_eq!(offices.of(R1), Some(Office { term, lasts: false }));
        }
        while cores.core(R1).expect("r1").role() != Role::Leader {
            step(&mut cores, Input::Tick);
        }
        let term = cores.core(R1).expect("r1").term();
        assert_eq!(offices.of(R1), Some(Office { term, lasts: true }));
        cores.hold_for(R1, HeldFor::Install);
        cores.installed(&env, R1, core());
        assert_eq!(offices.of(R1), Some(Office { term, lasts: false }));
        cores.hold_for(R1, HeldFor::Removal);
        cores.remove(R1);
        assert_eq!(offices.of(R1), None, "the replica has left the node");
    }

    /// That range 0 has no record of a server stands for the change that asked, and no longer.
    /// The next change that adds the server asks for itself: the operator may have registered it
    /// since.
    ///
    /// The node leads a range alone, and twice it is asked to take in a server that its own file
    /// names. The first change ends with the lead, as an answer of a later term deposes the node.
    /// It wins the next election.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn no_record_of_a_joining_server_stands_for_one_change() {
        let env = env();
        let jobs = Queue::new();
        let (told, _) = PeerLookup::new(jobs.clone(), Duration::from_millis(100));
        let mut cores = Cores::new(NodeVariants::correct());
        let config = RaftConfig {
            range: R1.get(),
            host_tells_addresses: true,
            ..RaftConfig::default()
        };
        cores.insert(R1, Raft::new(ME, Configuration::of(&[ME]), config, 7));
        cores.share_addresses(told.naming([ME], [ME, JOINED]), true);
        let step = |cores: &mut Cores, input: Input| {
            cores.messages(&env, [(R1, input, None, 0)]);
            while cores.persisting(R1) {
                cores.resolved(&env, R1);
            }
        };
        let asks = |cores: &mut Cores| {
            while cores.core(R1).expect("r1").role() != Role::Leader {
                step(cores, Input::Tick);
            }
            let last = cores.core(R1).expect("r1").last_index();
            step(cores, Input::Applied(last));
            step(cores, Input::Change(vec![ME, JOINED]));
            let core = cores.core(R1).expect("r1");
            assert!(core.change_in_flight().is_some(), "the change is let in");
            step(cores, Input::Tick);
            match jobs.remove_first(|_| true) {
                Some(MetaJob::LookupJoining { node, no_record }) if node == JOINED => no_record,
                _ => panic!("the change did not ask range 0 for the server that joins"),
            }
        };

        asks(&mut cores).store(true, Ordering::Relaxed);
        step(&mut cores, Input::Tick);
        // The answer ends the question, and not the end of the lead: the same leader may be asked
        // to take the server out and in again, once range 0 has a record of it.
        step(&mut cores, Input::Tick);
        assert!(
            cores.slots[&R1].questions.is_empty(),
            "it goes with its answer"
        );
        let core = cores.core(R1).expect("r1");
        assert_eq!(core.addresses_wanted().count(), 0, "it waits for no word");
        let deposes = Message::AppendEntriesResponse {
            term: core.term() + 1,
            success: false,
            prev_index: 0,
            match_index: 0,
            hint: 0,
            echo: 0,
            local: 0,
            incarnation: 1,
            refused: false,
            reseeded: false,
        };
        let from = Input::Message {
            from: JOINED,
            message: deposes,
            now: 0,
        };
        step(&mut cores, from);
        let core = cores.core(R1).expect("r1");
        assert!(core.change_in_flight().is_none(), "it ends with the lead");
        assert!(!asks(&mut cores).load(Ordering::Relaxed));
    }

    /// An engine with room for so many bytes of new work, of which so many were let on.
    struct Disk(AtomicU64, Arc<AtomicU64>);

    struct Counts(Arc<AtomicU64>, u64);

    impl Drop for Counts {
        fn drop(&mut self) {
            self.0.fetch_sub(self.1, Ordering::Relaxed);
        }
    }

    impl Space for Disk {
        fn has_room(&self) -> bool {
            self.1.load(Ordering::Relaxed) < self.0.load(Ordering::Relaxed)
        }

        fn room(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            unreachable!("the cores wait for nothing")
        }

        fn let_on(&self, bytes: u64) -> Box<dyn Send + Sync> {
            self.1.fetch_add(bytes, Ordering::Relaxed);
            Box::new(Counts(self.1.clone(), bytes))
        }
    }

    /// Two ranges whose logs hold one entry of term 1 each, on a disk with no room, where 256 bytes may wait.
    fn on_a_full_disk(env: &SimEnv) -> (Cores, Arc<Disk>) {
        let disk = Arc::new(Disk(AtomicU64::new(u64::MAX), Arc::default()));
        let mut cores = cores(NodeVariants::correct());
        cores.share_space(disk.clone(), 256);
        cores.messages(env, [R1, R2].map(|range| (range, append(1, 1), None, 64)));
        cores.armed();
        for range in [R1, R2] {
            cores.resolved(env, range);
        }
        disk.0.store(0, Ordering::Relaxed);
        (cores, disk)
    }

    /// A heartbeat of `term` that names the entry at `prev` as the last one sent.
    fn heartbeat(prev: Index, term: u64) -> Input {
        let Input::Message {
            from,
            mut message,
            now,
        } = append(prev + 1, term)
        else {
            unreachable!("an append is a message")
        };
        if let Message::AppendEntries { entries, .. } = &mut message {
            entries.clear();
        }
        Input::Message { from, message, now }
    }

    /// What `range` said to its leader in `round`: yes or no, and up to which entry.
    fn said(round: &Round, range: RangeId) -> Vec<(bool, Index)> {
        let of = |act: &Act| match &act.output {
            Output::Send {
                message:
                    Message::AppendEntriesResponse {
                        success,
                        match_index,
                        ..
                    },
                ..
            } if act.range == range => Some((*success, *match_index)),
            _ => None,
        };
        round.early.iter().filter_map(of).collect()
    }

    /// Without room an append waits before its step, and so does the one behind it. The leader hears yes to each and to
    /// its heartbeat, for what the log has. With room the first one goes on, and the next once that is on the disk.
    // D-334
    #[test]
    fn an_append_waits_for_room_and_its_leader_hears_yes() {
        let env = env();
        let (mut cores, disk) = on_a_full_disk(&env);
        let came = [append(2, 1), append(3, 1), heartbeat(3, 1)];
        let round = cores.messages(&env, came.map(|input| (R1, input, None, 40)));
        assert!(round.persists.is_empty(), "written without room: {round:?}");
        assert_eq!(said(&round, R1), [(true, 1); 3]);
        assert_eq!(cores.held_bytes(), 80, "the two appends count");
        disk.0.store(u64::MAX, Ordering::Relaxed);
        assert_eq!(cores.kept().collect::<Vec<_>>(), [(true, 1, R1)]);
        for (at, left) in [(2, 40), (3, 0)] {
            let round = cores.go_on(&env, R1);
            assert_eq!(round.persists[0].persist.append[0].index, at);
            assert_eq!(cores.held_bytes(), left);
            assert_eq!(cores.kept().count(), 0, "the core waits for its disk");
            cores.armed();
            assert_eq!(said(&cores.resolved(&env, R1), R1), [(true, at)]);
        }
        let round = cores.messages(&env, [(R1, heartbeat(3, 1), None, 40)]);
        assert_eq!(said(&round, R1), [(true, 3)]);
    }

    /// An append that waits says that its leader is there. So a follower that hears of it by appends alone calls no
    /// election, however long the first one waits.
    // D-334
    #[test]
    fn an_append_that_waits_keeps_the_follower_from_an_election() {
        let env = env();
        let (mut cores, _) = on_a_full_disk(&env);
        let longest = cores.core(R1).expect("a core").config().election_ticks.1;
        for tick in 0..3 * longest {
            cores.messages(&env, [(R1, append(2, 1), None, 0)]);
            let round = cores.tick(&env);
            let of_r1 = round.early.iter().any(|act| act.range == R1);
            assert!(!of_r1, "an election at tick {tick}: {round:?}");
        }
        assert_eq!(cores.core(R1).expect("a core").leader(), Some(LEADER));
    }

    /// What one range brings in a round counts for the next range of the same round, before the engine has it.
    // D-334
    #[test]
    fn what_a_round_brings_counts_before_it_is_written() {
        let env = env();
        let (mut cores, disk) = on_a_full_disk(&env);
        disk.0.store(1, Ordering::Relaxed);
        let round = cores.messages(&env, [R1, R2].map(|range| (range, append(2, 1), None, 40)));
        let wrote: Vec<_> = round.persists.iter().map(|one| one.range).collect();
        assert_eq!(wrote, [R1], "there was room for one");
        cores.armed();
        assert!(cores.has_room(), "the engine counts it from here on");
        assert_eq!(cores.kept().collect::<Vec<_>>(), [(true, 1, R2)]);
    }

    /// What is kept stays within half of what may wait. For a range with nothing kept a mark stays all the same, so its
    /// leader hears yes and sends nothing again. When the mark goes, the leader hears no, and sends it then.
    // D-334
    #[test]
    fn appends_past_the_bound_are_not_kept_and_the_leader_hears_yes_all_the_same() {
        let env = env();
        let (mut cores, disk) = on_a_full_disk(&env);
        let came = [(R1, 2), (R1, 3), (R2, 2)];
        let round = cores.messages(
            &env,
            came.map(|(range, at)| (range, append(at, 1), None, 100)),
        );
        assert_eq!(cores.held_bytes(), 100, "two are more than 128 bytes");
        assert_eq!(
            (said(&round, R1), said(&round, R2)),
            (vec![(true, 1); 2], vec![(true, 1)])
        );
        let round = cores.messages(&env, [(R2, heartbeat(2, 1), None, 0)]);
        assert_eq!(said(&round, R2), [(true, 1)]);
        disk.0.store(u64::MAX, Ordering::Relaxed);
        assert!(
            cores.go_on(&env, R2).is_empty(),
            "there is nothing to write"
        );
        let round = cores.messages(&env, [(R2, heartbeat(2, 1), None, 0)]);
        assert_eq!(said(&round, R2), [(false, 0)]);
    }

    /// An append of a leader that is none any more waits for nothing: it is refused, and frees what it took.
    // D-334
    #[test]
    fn an_append_of_an_earlier_term_needs_no_room() {
        let env = env();
        let (mut cores, _) = on_a_full_disk(&env);
        cores.messages(&env, [(R1, append(2, 1), None, 40)]);
        let round = cores.messages(&env, [(R1, heartbeat(1, 2), None, 0)]);
        assert_eq!(round.persists.len(), 1, "the new term goes to the disk");
        cores.resolved(&env, R1);
        assert_eq!(cores.kept().collect::<Vec<_>>(), [(false, 1, R1)]);
        let round = cores.go_on(&env, R1);
        assert_eq!(
            (said(&round, R1), cores.held_bytes()),
            (vec![(false, 0)], 0)
        );
    }
}
