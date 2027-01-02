//! One group's Raft cores, stepped by hand (RAFT.md §1; #348, D-212).
//!
//! Every other scenario here runs whole servers, and a seed draws what happens to them. Here
//! the test says what happens, message by message. The defect of #348 takes two leaders, a
//! lost store and a late append in one order, and no sweep of the servers has met it.
//!
//! The cores are the real ones. What stands around them does what a server does with a core:
//! a step's batch is durable before anything after it leaves, an answer carries the
//! incarnation of the store that gives it (D-042), and a restart restores the core from its
//! store. A tick passes when the test says so. No log is compacted here, so no snapshot is
//! streamed: the scenarios with servers have those.
//!
//! A run is asked whether two entries were committed at one index, whether a read missed a
//! commit that came before it or waited although it was confirmed, what every scenario's trace
//! is asked, whether a joint entry went in beside an open fence or brought in a server that had
//! not been told of its fence, and check 13: whether each server that a joint entry brought in
//! had caught up (`Group::verdict`).
//!
//! The directed schedules are this module's tests. [`schedules`] draws schedules from a
//! number, and `sim/tests/cores.rs` sweeps them.
// D-212: a re-seeded follower counts behind a fence.
// D-231: what the moves of a replica ask of the core.

use std::collections::BTreeMap;

use ananke_env::{RecoveredAs, TraceEvent};
use ananke_raft::core::{Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variants};
use ananke_raft::invariants::{self, Answer};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

pub mod schedules;
#[cfg(test)]
mod tests;

/// Check quorum looks every this many ticks of a leader, and for as many after it heard its
/// leader a server votes for nobody else.
const WINDOW: u64 = 10;
/// A tick, in nanoseconds of the clock that every message is stamped with.
const TICK: u64 = 10_000_000;

fn ids(servers: &[u64]) -> Vec<ServerId> {
    servers.iter().copied().map(ServerId).collect()
}

/// What a server's disk holds of the group.
#[derive(Clone, Debug)]
struct Store {
    term: Term,
    vote: Option<ServerId>,
    log: Vec<Entry>,
    /// Whether a re-seed built it (D-035).
    quarantined: bool,
    /// Whether a leader has told it that its loss is settled.
    settled: bool,
    /// Whether that word gave it its vote back (D-315), and the index that it keeps with the word (D-316).
    votes_again: Option<Index>,
    /// Its incarnation (D-042). A store that was made fresh has the first.
    incarnation: u64,
    /// The voters that a server starts with where its log names none.
    initial: Vec<u64>,
}

impl Store {
    fn fresh(initial: &[u64]) -> Self {
        Self {
            term: 0,
            vote: None,
            log: Vec::new(),
            quarantined: false,
            settled: false,
            votes_again: None,
            incarnation: 1,
            initial: initial.to_vec(),
        }
    }

    fn persist(&mut self, persist: &Persist) {
        self.term = persist.term;
        self.vote = persist.vote;
        self.settled |= persist.settled;
        self.votes_again = self.votes_again.max(persist.votes_again);
        assert!(persist.compact_to.is_none(), "no log here is compacted");
        if let Some(from) = persist.truncate_from {
            self.log.retain(|entry| entry.index < from);
        }
        self.log.extend(persist.append.iter().cloned());
    }
}

/// A read that a server answered.
#[derive(Clone, Copy, Debug)]
struct Served {
    server: u64,
    read: u64,
    /// The index it was served at.
    index: Index,
    /// Whether the lease confirmed it, and not a round of the followers.
    lease: bool,
}

/// A read that a leader has not answered yet.
#[derive(Clone, Debug)]
struct Waiting {
    server: u64,
    read: u64,
    /// The leader's term when it was asked. A leader of a later term knows nothing of it.
    term: Term,
    /// When it was asked. An answer to an append that was sent then or later confirms it. Where
    /// reads share rounds the clock can have stood still, so there it is later than every reading
    /// that an append carries which had left by then.
    at: u64,
    /// The servers whose answers have confirmed it.
    acks: Vec<ServerId>,
}

/// The servers of one group and what is under way between them.
struct Group {
    variants: Variants,
    /// Whether no lease answers a read and reads share their rounds (D-297).
    shares: bool,
    /// Whether the messages name the store that they are for (D-312). A core reads it at its start.
    names: bool,
    /// Whether a store that a re-seed built votes again (D-315), which takes `names` too. Read at a start as well.
    again: bool,
    /// How many voters the group starts with: servers 1 to this.
    voters: usize,
    cores: BTreeMap<u64, Raft>,
    stores: BTreeMap<u64, Store>,
    /// Sent and not arrived: from whom, to whom, and what.
    wire: Vec<(u64, u64, Message)>,
    events: Vec<TraceEvent>,
    /// The server that traced each of them.
    tracers: Vec<u64>,
    /// The answers that were delivered: before which event, to whom, and what they say. A core
    /// steps with the delivery.
    // D-237
    answers: Vec<(usize, u64, Answer)>,
    /// The entry at each index that a server learned first to be committed, with the server.
    committed: BTreeMap<Index, (u64, Entry)>,
    /// The first index at which another server learned of another entry.
    twice: Option<String>,
    /// How far each server's commits have been compared with the others'.
    compared: BTreeMap<u64, Index>,
    /// For each read, by its number, the last index that anyone knew to be committed when it
    /// was asked.
    asked: Vec<Index>,
    served: Vec<Served>,
    waiting: Vec<Waiting>,
    /// The first read that a leader left waiting after the answer that confirmed it.
    kept_waiting: Option<String>,
    /// For a leader, its term and a server: the last store of that server whose answer with
    /// the re-seeded mark the leader has had in that term.
    marked: BTreeMap<(u64, Term, u64), u64>,
    /// The first joint entry that a leader appended beside an open fence of its own, or by which
    /// it brought in a server that had given it the mark and had not been told since.
    hasty: Option<String>,
    clock: u64,
    /// Whether the clock stands still, as that of a machine does which is suspended. Ticks go by all
    /// the same.
    // D-297
    stands: bool,
    /// The latest reading with which each server's process has stamped an append.
    // D-297
    stamped: BTreeMap<u64, u64>,
    /// The first message by which a store stood, promised or confirmed a read though it was built after a loss and has no
    /// vote. The trace has no event for these.
    // D-315
    early: Option<String>,
    /// How many answers without the mark a leader took from a store after it had heard the mark of the next one.
    // D-315
    overheard: u64,
    /// The servers that answer without a store, each with the time of its last answer.
    bare: BTreeMap<u64, u64>,
    /// The voters of the last change that each server took as a leader.
    // D-317
    wanted: BTreeMap<u64, Vec<ServerId>>,
    /// How many joint entries took a server out that answers without a store, how many kept one, and how many changes were
    /// given up for a voter in force.
    // D-317
    let_go: u64,
    went_past: u64,
    given_up: u64,
    /// Counts the starts and the rebuilt stores, which gives each a number of its own.
    numbers: u64,
    /// A server that crashes before its next batch is durable.
    crashes: Option<u64>,
}

impl Group {
    /// A group of voters 1 to n on fresh stores, and `spares`, which run and belong to no
    /// configuration yet. The election timeouts follow from `numbers`.
    fn numbered(
        voters: &[u64],
        spares: &[u64],
        variants: Variants,
        shares: bool,
        numbers: u64,
    ) -> Self {
        let mut group = Self {
            variants,
            shares,
            names: false,
            again: false,
            voters: voters.len(),
            cores: BTreeMap::new(),
            stores: BTreeMap::new(),
            wire: Vec::new(),
            events: Vec::new(),
            tracers: Vec::new(),
            answers: Vec::new(),
            committed: BTreeMap::new(),
            twice: None,
            compared: BTreeMap::new(),
            asked: Vec::new(),
            served: Vec::new(),
            waiting: Vec::new(),
            kept_waiting: None,
            marked: BTreeMap::new(),
            hasty: None,
            early: None,
            overheard: 0,
            bare: BTreeMap::new(),
            wanted: BTreeMap::new(),
            let_go: 0,
            went_past: 0,
            given_up: 0,
            clock: 1_000_000_000,
            stands: false,
            stamped: BTreeMap::new(),
            numbers,
            crashes: None,
        };
        for &id in voters {
            group.stores.insert(id, Store::fresh(voters));
        }
        for &id in spares {
            group.stores.insert(id, Store::fresh(&[]));
        }
        for &id in voters.iter().chain(spares) {
            group.start(id);
        }
        group
    }

    /// A core over what the disk of `id` holds. The server says what it starts on, and with that
    /// the number of its store. By that number check 13 tells an answer that a lost store left on
    /// the way from one of the next store.
    // D-237
    fn start(&mut self, id: u64) {
        let store = self.stores[&id].clone();
        // A new process serves no read that the last one was asked for.
        self.waiting.retain(|waiting| waiting.server != id);
        self.stamped.remove(&id);
        self.numbers += 1;
        let mut core = Raft::restore_compacted(
            ServerId(id),
            Configuration::of(&ids(&store.initial)),
            RaftConfig {
                variants: self.variants,
                reads_share_rounds: self.shares,
                names_stores: self.names,
                rebuilt_stores_vote: self.again,
                ..RaftConfig::default()
            },
            id * 7919 + self.numbers,
            store.term,
            store.vote,
            0,
            0,
            None,
            store.log,
            store.quarantined,
        );
        if let Some(told_at) = store.votes_again {
            core.vote_again(told_at);
        } else if store.settled {
            core.settle();
        }
        let recovered = TraceEvent::RaftRecovered {
            server: id,
            range: core.config().range,
            term: core.term(),
            applied: 0,
            last_index: core.last_index(),
            incarnation: store.incarnation,
            state: if core.quarantined() {
                RecoveredAs::Quarantined
            } else {
                RecoveredAs::Neither
            },
        };
        self.cores.insert(id, core);
        self.compared.insert(id, 0);
        self.trace(id, recovered);
    }

    /// The process of `id` ends and starts again on its store. What was under way to it is
    /// lost.
    fn restart(&mut self, id: u64) {
        self.wire.retain(|&(_, to, _)| to != id);
        self.start(id);
    }

    /// The store of `id` is lost: the server is refused and runs on a store that its re-seed
    /// built, empty, marked, and with an incarnation of its own. What it sent before stays
    /// under way.
    fn lose(&mut self, id: u64) {
        let range = self.core(id).config().range;
        self.trace(
            id,
            TraceEvent::RaftRefused {
                server: id,
                reason: "the store lost its state".to_owned(),
            },
        );
        self.emptied(id);
        self.trace(id, TraceEvent::RaftReseeded { server: id, range });
        self.numbers += 1;
        let initial = self.stores[&id].initial.clone();
        self.stores.insert(
            id,
            Store {
                quarantined: true,
                incarnation: 1_000 + self.numbers,
                ..Store::fresh(&initial)
            },
        );
        self.restart(id);
    }

    /// The store of `id` is lost, and the server answers without one until it gets the next.
    fn without_a_store(&mut self, id: u64) {
        self.lose(id);
        self.bare.insert(id, 0);
    }

    fn gets_a_store(&mut self, id: u64) {
        self.bare.remove(&id);
        self.restart(id);
    }

    fn trace(&mut self, id: u64, event: TraceEvent) {
        self.events.push(event);
        self.tracers.push(id);
    }

    /// What the trace says of a log that is gone.
    fn emptied(&mut self, id: u64) {
        let range = self.core(id).config().range;
        self.trace(
            id,
            TraceEvent::RaftTruncate {
                server: id,
                range,
                from_index: 1,
            },
        );
    }

    fn core(&self, id: u64) -> &Raft {
        &self.cores[&id]
    }

    /// Whether the store of `id` was built after a loss and does not vote.
    // D-315
    fn silent(&self, id: u64) -> bool {
        let store = &self.stores[&id];
        store.quarantined && store.votes_again.is_none()
    }

    fn leads(&self, id: u64) -> bool {
        self.core(id).role() == Role::Leader
    }

    /// One step of `id`'s core and what its server does with the outputs, in their order.
    fn step(&mut self, id: u64, input: Input) {
        let asks = match &input {
            Input::Read { id: read, .. } => Some(*read),
            _ => None,
        };
        let outputs = self.cores.get_mut(&id).expect("a server").step(input);
        let persists = |output: &Output| matches!(output, Output::Persist(_));
        if self.crashes == Some(id) && outputs.iter().any(persists) {
            // The batch is a step's first output, so nothing of this step has happened.
            self.crashes = None;
            self.restart(id);
            return;
        }
        let mut applied = Vec::new();
        for output in outputs {
            match output {
                Output::Persist(persist) => {
                    self.stores.get_mut(&id).expect("a store").persist(&persist);
                }
                Output::Send { to, message } => self.send(id, to.0, message),
                Output::Apply { through } => {
                    self.compare(id, through);
                    applied.push(through);
                }
                Output::Trace(event) => {
                    self.look_at_a_joint_entry(id, &event);
                    self.note_a_change(id, &event);
                    self.trace(id, event);
                }
                Output::Snapshot(SnapshotAction::Take | SnapshotAction::Record) => {}
                Output::Snapshot(SnapshotAction::Install { .. } | SnapshotAction::Stop { .. }) => {
                    panic!("no log here is compacted, so none is streamed")
                }
                Output::ReadReady {
                    id: read,
                    index,
                    lease,
                } => {
                    self.waiting.retain(|waiting| waiting.read != read);
                    self.served.push(Served {
                        server: id,
                        read,
                        index,
                        lease,
                    });
                }
                Output::ReadDropped { id: read } => {
                    self.waiting.retain(|waiting| waiting.read != read);
                }
                Output::Rejected { .. } | Output::TooLarge => {
                    self.waiting.retain(|waiting| Some(waiting.read) != asks);
                }
            }
        }
        for through in applied {
            self.step(id, Input::Applied(through));
        }
    }

    /// Puts a message on the wire with the stamps that a server gives it.
    fn send(&mut self, from: u64, to: u64, mut message: Message) {
        let does = match &message {
            Message::RequestVote { .. } | Message::PreVote { .. } => "stands",
            Message::AppendEntriesResponse { echo, .. } if *echo != 0 => {
                "makes a promise to its leader"
            }
            _ => "",
        };
        if !does.is_empty() && self.silent(from) {
            self.early.get_or_insert(format!(
                "a lost store: server {from} {does}, and its store has no vote yet"
            ));
        }
        match &mut message {
            Message::AppendEntries { sent, .. } | Message::SettledAppend { sent, .. } => {
                *sent = self.clock.max(*sent);
                let last = self.stamped.entry(from).or_default();
                *last = (*last).max(*sent);
            }
            Message::AppendEntriesResponse {
                incarnation, local, ..
            } => {
                *incarnation = self.stores[&from].incarnation;
                *local = self.clock;
            }
            // D-312: as both servers do it, and `deliver` is their other half.
            Message::RequestVote {
                asker: Some(asker), ..
            } => asker.0 = self.stores[&from].incarnation,
            _ => {}
        }
        self.wire.push((from, to, message));
    }

    /// Compares what `id` learned to be committed with what anyone learned before.
    fn compare(&mut self, id: u64, through: Index) {
        for index in self.compared[&id] + 1..=through {
            let entry = self.core(id).entry(index).expect("a committed entry");
            let Some((first, known)) = self.committed.get(&index) else {
                self.committed.insert(index, (id, entry.clone()));
                continue;
            };
            if known != entry && self.twice.is_none() {
                self.twice = Some(format!(
                    "index {index} is committed twice: {} by server {first} and {} by server \
                     {id}",
                    brief(known),
                    brief(entry)
                ));
            }
        }
        let compared = self.compared.get_mut(&id).expect("a server");
        *compared = (*compared).max(through);
    }

    /// Keeps which voters `id` was asked for, and counts what became of a change that met a server without a store or a
    /// silent one.
    // D-317
    fn note_a_change(&mut self, id: u64, event: &TraceEvent) {
        match event {
            TraceEvent::RaftChangeAccepted { voters, .. } => {
                self.wanted.insert(id, ids(voters));
            }
            TraceEvent::RaftChangeGivenUp { silent, .. } => {
                let voters = &self.core(id).membership().voters;
                self.given_up += u64::from(voters.contains(&ServerId(*silent)));
            }
            TraceEvent::RaftConfig {
                old,
                new,
                joint: true,
                ..
            } if self.leads(id) => {
                let bare = |server: &&u64| self.bare.contains_key(server);
                self.let_go += u64::from(old.iter().filter(bare).any(|id| !new.contains(id)));
                self.went_past += u64::from(new.iter().any(|id| self.bare.contains_key(id)));
            }
            _ => {}
        }
    }

    /// A leader appends no joint entry while a fence of its own is not committed: from then on
    /// that fence would need a majority of the new voters too (RAFT.md §1, D-231). Nor does the
    /// entry bring in a store that gave this leader the mark and has not been told since: a
    /// later leader would need a fence of its own for that one.
    fn look_at_a_joint_entry(&mut self, id: u64, event: &TraceEvent) {
        let TraceEvent::RaftConfig {
            old,
            new,
            joint: true,
            ..
        } = event
        else {
            return;
        };
        let core = self.core(id);
        if core.role() != Role::Leader || self.hasty.is_some() {
            return;
        }
        let open = self.events.iter().find_map(|event| match event {
            TraceEvent::RaftFenced {
                server,
                term,
                follower,
                index,
                ..
            } if (*server, *term) == (id, core.term()) && *index > core.commit() => Some(format!(
                "a hasty joint entry: server {id} takes the voters from {old:?} to {new:?} in \
                 term {term}, and its fence behind server {follower} at {index} is not committed"
            )),
            _ => None,
        });
        let untold = |arriving: u64| {
            let store = &self.stores[&arriving];
            let term = core.term();
            let marked = self.marked.get(&(id, term, arriving));
            (marked == Some(&store.incarnation) && !store.settled).then(|| {
                format!(
                    "a hasty joint entry: server {id} brings in server {arriving} in term {term}, \
                     and server {arriving} has not been told that its loss is settled"
                )
            })
        };
        let mut arriving = new.iter().filter(|server| !old.contains(server));
        let hasty = open.or_else(|| arriving.find_map(|&server| untold(server)));
        self.hasty = hasty;
    }

    /// The answer of `from` that `to` has just taken, to an append of `echo`, confirms the reads
    /// that leader `to` was asked before the append was sent. The leader serves each read that a
    /// majority has confirmed on that step, whatever the answer says of the log (RAFT.md §1).
    /// Everything that is committed is applied here at once, so no read waits for its state once
    /// the leader has committed an entry of its term.
    // D-231: a leader serves the reads that a rejection has confirmed.
    fn look_at_the_reads(&mut self, from: u64, to: u64, echo: u64) {
        let core = &self.cores[&to];
        let term = core.term();
        let of_its_term = core.term_at(core.commit()) == Some(term);
        for waiting in &mut self.waiting {
            if (waiting.server, waiting.term) != (to, term) || echo < waiting.at || echo == 0 {
                continue;
            }
            waiting.acks.push(ServerId(from));
            let on = [&waiting.acks[..], &[ServerId(to)]].concat();
            if of_its_term && core.membership().has_majority(&on) && self.kept_waiting.is_none() {
                self.kept_waiting = Some(format!(
                    "a confirmed read waits: server {to} was asked for read {} in term {term}, \
                     and has not served it on the answer of server {from}, which confirms it",
                    waiting.read
                ));
            }
        }
    }

    fn deliver(&mut self, from: u64, to: u64, message: Message) {
        // The loop of a re-seed that has no store yet answers an append so, and nothing else (`node.rs`). It answers one
        // for each moment here, since the leader asks again at once.
        if let Some(last) = self.bare.get_mut(&to) {
            if let Message::AppendEntries {
                term, prev_index, ..
            }
            | Message::SettledAppend {
                term, prev_index, ..
            } = message
                && *last < self.clock
            {
                *last = self.clock;
                let answer = Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: self.clock,
                    incarnation: 0,
                    refused: true,
                    reseeded: true,
                };
                self.wire.push((to, from, answer));
            }
            return;
        }
        // D-312
        let mine = self.stores[&to].incarnation;
        let Some(message) = message.heard_by(self.core(to).config(), || mine) else {
            return;
        };
        // D-215: a leader takes nothing from an answer to an append of an earlier term, and so
        // it does not hear a mark in it either.
        if !message.answers_an_earlier_term()
            && let Message::AppendEntriesResponse {
                term,
                incarnation,
                reseeded: true,
                ..
            } = message
            && self.leads(to)
            && self.core(to).term() == term
        {
            // The stores of a server are numbered in their order.
            let last = self.marked.entry((to, term, from)).or_default();
            *last = (*last).max(incarnation);
        }
        // D-315
        if let Message::AppendEntriesResponse {
            term,
            incarnation,
            reseeded: false,
            ..
        } = &message
            && !message.answers_an_earlier_term()
            && self.leads(to)
            && self.core(to).term() == *term
            && self.marked.get(&(to, *term, from)) > Some(incarnation)
        {
            self.overheard += 1;
        }
        let echo = match &message {
            Message::AppendEntriesResponse { term, echo, .. }
                if !message.answers_an_earlier_term()
                    && self.leads(to)
                    && self.core(to).term() == *term =>
            {
                Some(*echo)
            }
            _ => None,
        };
        let answer = Answer::of(self.core(to).config().range, from, &message);
        let before = self.events.len();
        self.answers
            .extend(answer.map(|answer| (before, to, answer)));
        let now = self.clock;
        self.step(
            to,
            Input::Message {
                from: ServerId(from),
                message,
                now,
            },
        );
        if let Some(echo) = echo
            && self.leads(to)
        {
            self.look_at_the_reads(from, to, echo);
        }
    }

    /// The clock goes on by so much, unless it stands still.
    fn time(&mut self, nanos: u64) {
        self.clock += if self.stands { 0 } else { nanos };
    }

    fn tick(&mut self, id: u64, ticks: u64) {
        for _ in 0..ticks {
            self.step(id, Input::Tick);
        }
    }

    fn propose(&mut self, id: u64, command: &str) {
        self.step(id, Input::Propose(Bytes::from(command.to_owned())));
    }

    /// Asks `id` for a read, with what is known to be committed at that moment.
    fn read(&mut self, id: u64) {
        let read = self.asked.len() as u64;
        self.asked
            .push(self.committed.keys().next_back().copied().unwrap_or(0));
        let now = self.clock;
        // D-297: an answer to an append that had left by now says nothing about this read.
        let left = self.stamped.get(&id).filter(|_| self.shares);
        let at = left.map_or(now, |&last| now.max(last + 1));
        if self.leads(id) {
            self.waiting.push(Waiting {
                server: id,
                read,
                term: self.core(id).term(),
                at,
                acks: Vec::new(),
            });
        }
        self.step(
            id,
            Input::Read {
                id: read,
                now,
                by_lease: !self.shares,
            },
        );
    }

    /// What check 13 says of the run: no joint entry brings in a server whose log its leader
    /// knows to be short of the round's target (SHARD.md §8, D-216). It goes by the answers that
    /// were delivered (D-237). Stores are lost here, so a loss that no leader has heard of is not
    /// held against it.
    fn check_13(&self) -> Result<(), String> {
        let minimum = self.cores.values().next().expect("a server");
        let minimum = minimum.config().election_ticks.0;
        let mut checker =
            invariants::Checker::for_membership(self.voters, minimum).with_deliveries();
        let mut answers = self.answers.iter().peekable();
        for (at, (&id, event)) in self.tracers.iter().zip(&self.events).enumerate() {
            while let Some((_, to, answer)) = answers.next_if(|(before, ..)| *before <= at) {
                checker.delivered(*to, *answer);
            }
            checker.push(invariants::Traced::new(Some(id), event));
        }
        checker.incoming_voters()
    }

    /// The first thing that is wrong with the run: two entries committed at one index, a read
    /// served without a commit that came before it, one that waited although it was confirmed,
    /// a violation of a check that every scenario's trace is asked, a joint entry that came too
    /// early, or one that brought in a server which had not caught up.
    fn verdict(&self) -> Result<(), String> {
        if let Some(twice) = &self.twice {
            return Err(twice.clone());
        }
        for served in &self.served {
            let floor = self.asked[usize::try_from(served.read).expect("small")];
            if served.index < floor {
                return Err(format!(
                    "a stale read: server {} served read {} at index {}, by the lease: {}, and \
                     index {floor} was committed when it was asked",
                    served.server, served.read, served.index, served.lease
                ));
            }
        }
        invariants::all(&self.events)?;
        invariants::commit_majority(&self.events, self.voters)?;
        invariants::settled_once(&self.events)?;
        invariants::no_vote_after_a_loss(&self.events)?;
        invariants::votes_again_behind_a_fence(&self.events)?;
        let wrong = [&self.early, &self.kept_waiting, &self.hasty];
        if let Some(wrong) = wrong.into_iter().flatten().next() {
            return Err(wrong.clone());
        }
        self.check_13()
    }

    /// How many fences the leaders raised.
    fn fences(&self) -> usize {
        let fenced = |event: &&TraceEvent| matches!(event, TraceEvent::RaftFenced { .. });
        self.events.iter().filter(fenced).count()
    }

    /// How many times a store was told that its loss is settled.
    fn words(&self) -> usize {
        let told = |event: &&TraceEvent| matches!(event, TraceEvent::RaftReseedSettled { .. });
        self.events.iter().filter(told).count()
    }

    /// Every server on a line, for a failure's output.
    fn show(&self) -> String {
        self.cores
            .iter()
            .map(|(id, core)| {
                let log: Vec<String> = core.log().iter().map(brief).collect();
                format!(
                    "server {id}: {:?} in term {}, vote {:?}, quarantined {}, told {}, commit \
                     {}, log {}\n",
                    core.role(),
                    core.term(),
                    core.vote().map(|vote| vote.0),
                    core.quarantined(),
                    core.settled(),
                    core.commit(),
                    log.join(" ")
                )
            })
            .collect()
    }
}

/// An entry as index, payload and term: `3:old@1`, or `4:123>124@2` for a joint
/// configuration.
fn brief(entry: &Entry) -> String {
    let what = match &entry.payload {
        Payload::Noop => "noop".to_owned(),
        Payload::Command(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Payload::Config(config) => {
            let list =
                |set: &[ServerId]| -> String { set.iter().map(|id| id.0.to_string()).collect() };
            match &config.new_voters {
                Some(new) => format!("{}>{}", list(&config.voters), list(new)),
                None => list(&config.voters),
            }
        }
    };
    format!("{}:{what}@{}", entry.index, entry.term)
}
