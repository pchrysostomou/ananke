//! The paper's scenarios against the pure core, no simulator: a handful of cores
//! stepped by hand with messages delivered in the order each scenario needs. Figure 7
//! for the election restriction and log repair, Figure 8 for committing entries of
//! older terms, and moirae's rules for the mistakes everyone makes. Each buggy
//! variant is shown breaking its rule and the correct core holding it.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Output, Persist, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::invariants;
use ananke_raft::message::Message;
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

fn s(n: u64) -> ServerId {
    ServerId(n)
}

/// A log whose entries have these terms, indexed from 1, each a distinct command.
fn log_of(terms: &[Term]) -> Vec<Entry> {
    terms
        .iter()
        .enumerate()
        .map(|(i, &term)| Entry {
            term,
            index: i as Index + 1,
            payload: Payload::Command(Bytes::from(format!("t{term}i{}", i + 1))),
        })
        .collect()
}

fn terms_of(log: &[Entry]) -> Vec<Term> {
    log.iter().map(|e| e.term).collect()
}

/// The cores of a group, their persisted state, the messages in flight, and the
/// trace they produced: enough to drive the paper's figures step by step.
struct Cluster {
    cores: BTreeMap<ServerId, Raft>,
    persisted: BTreeMap<ServerId, (Term, Option<ServerId>, Vec<Entry>)>,
    inbox: Vec<(ServerId, ServerId, Message)>,
    events: Vec<TraceEvent>,
    /// Links cut, as (from, to).
    cut: Vec<(ServerId, ServerId)>,
    /// Links on which AppendEntries are dropped while votes pass, as (from, to).
    no_appends: Vec<(ServerId, ServerId)>,
    /// Servers taken down: their messages are dropped and they are not stepped.
    down: Vec<ServerId>,
    /// The harness clock, in nanoseconds: advanced by `tick`, stamped on messages
    /// where a server would stamp its own clock.
    now: u64,
    /// Each server's clock rate error in parts per million, for the guard tests.
    drift_ppm: BTreeMap<ServerId, i64>,
    /// Reads the cores declared ready: (server, read id, read index, whether the
    /// lease confirmed it rather than a heartbeat round).
    // PROPOSED(D-069): the core no longer traces `RaftRead` — the server that
    // serves the read does (SHARD.md §8) — so `lease` is read from the output the
    // core hands the server, where the trace read it before.
    reads: Vec<(ServerId, u64, Index, bool)>,
    /// Reads the cores dropped: (server, read id).
    dropped: Vec<(ServerId, u64)>,
}

impl Cluster {
    fn new(
        members: &[ServerId],
        config: &RaftConfig,
        logs: &[(ServerId, Term, Vec<Entry>)],
    ) -> Self {
        let membership = Configuration::of(members);
        let mut cores = BTreeMap::new();
        let mut persisted = BTreeMap::new();
        for &id in members {
            let (term, log) = logs
                .iter()
                .find(|(s, _, _)| *s == id)
                .map_or((0, Vec::new()), |(_, t, l)| (*t, l.clone()));
            cores.insert(
                id,
                Raft::restore(
                    id,
                    membership.clone(),
                    config.clone(),
                    id.0 * 7919,
                    term,
                    None,
                    log.clone(),
                ),
            );
            persisted.insert(id, (term, None, log));
        }
        // The initial logs as the trace would have shown them being written.
        let mut events = Vec::new();
        for (id, (_, _, log)) in &persisted {
            for entry in log {
                events.push(TraceEvent::RaftAppend {
                    server: id.0,
                    range: SINGLE_GROUP,
                    index: entry.index,
                    entry_term: entry.term,
                    hash: entry.payload.hash(),
                });
            }
        }
        Self {
            cores,
            persisted,
            inbox: Vec::new(),
            events,
            cut: Vec::new(),
            no_appends: Vec::new(),
            down: Vec::new(),
            now: 0,
            drift_ppm: BTreeMap::new(),
            reads: Vec::new(),
            dropped: Vec::new(),
        }
    }

    /// A server's own clock at the harness time `now`.
    fn local_clock(&self, id: ServerId) -> u64 {
        let ppm = self.drift_ppm.get(&id).copied().unwrap_or(0);
        let now = i128::from(self.now);
        u64::try_from(now + now * i128::from(ppm) / 1_000_000).expect("positive")
    }

    fn step(&mut self, id: ServerId, input: Input) -> Vec<Output> {
        if self.down.contains(&id) {
            return Vec::new();
        }
        let outputs = self.cores.get_mut(&id).expect("a member").step(input);
        let mut sends_before_persist = false;
        let mut persisted = false;
        for output in &outputs {
            match output {
                Output::Persist(p) => {
                    persisted = true;
                    self.apply_persist(id, p);
                }
                Output::Send { to, message } => {
                    if !persisted && outputs.iter().any(|o| matches!(o, Output::Persist(_))) {
                        sends_before_persist = true;
                    }
                    let mut message = message.clone();
                    match &mut message {
                        Message::AppendEntries { sent, .. } => *sent = self.local_clock(id),
                        Message::AppendEntriesResponse { local, .. } => {
                            *local = self.local_clock(id);
                        }
                        _ => {}
                    }
                    self.inbox.push((id, *to, message));
                }
                Output::Trace(event) => self.events.push(event.clone()),
                Output::ReadReady {
                    id: read,
                    index,
                    lease,
                } => self.reads.push((id, *read, *index, *lease)),
                Output::ReadDropped { id: read } => self.dropped.push((id, *read)),
                Output::Apply { .. }
                | Output::Rejected { .. }
                | Output::TooLarge
                | Output::Snapshot(_) => {}
            }
        }
        assert!(
            !sends_before_persist,
            "a send came before the step's persist"
        );
        outputs
    }

    fn apply_persist(&mut self, id: ServerId, persist: &Persist) {
        let state = self.persisted.get_mut(&id).expect("a member");
        state.0 = persist.term;
        state.1 = persist.vote;
        if let Some(to) = persist.compact_to {
            state.2.retain(|e| e.index > to);
        }
        if let Some(from) = persist.truncate_from {
            state.2.retain(|e| e.index < from);
        }
        for entry in &persist.append {
            assert_eq!(
                entry.index,
                state.2.last().map_or(0, |e| e.index) + 1,
                "appends are consecutive"
            );
            state.2.push(entry.clone());
        }
    }

    /// Delivers every message in flight, in order, until nothing is in flight.
    fn settle(&mut self) {
        while !self.inbox.is_empty() {
            let batch = std::mem::take(&mut self.inbox);
            for (from, to, message) in batch {
                self.deliver(from, to, message);
            }
        }
    }

    fn deliver(&mut self, from: ServerId, to: ServerId, message: Message) {
        if self.cut.contains(&(from, to)) || self.down.contains(&from) || self.down.contains(&to) {
            return;
        }
        if matches!(message, Message::AppendEntries { .. }) && self.no_appends.contains(&(from, to))
        {
            return;
        }
        let now = self.local_clock(to);
        self.step(to, Input::Message { from, message, now });
    }

    fn tick(&mut self, id: ServerId, ticks: u64) {
        for _ in 0..ticks {
            self.now += self.cores[&id].config().tick_nanos;
            self.step(id, Input::Tick);
        }
    }

    /// Makes `id` the leader: first the other servers' timers age past the minimum
    /// timeout, as they would with the old leader gone, with whatever campaigns
    /// they start going nowhere; then `id` is ticked until its own election fires
    /// and settles. Asserts it leads.
    fn elect(&mut self, id: ServerId) {
        let min = self.cores[&id].config().election_ticks.0;
        let others: Vec<ServerId> = self.cores.keys().copied().filter(|&o| o != id).collect();
        for other in others {
            self.tick(other, min);
        }
        self.inbox.clear();
        for _ in 0..200 {
            self.tick(id, 1);
            self.settle();
            if self.role(id) == Role::Leader {
                return;
            }
        }
        panic!("{id} was not elected");
    }

    fn role(&self, id: ServerId) -> Role {
        self.cores[&id].role()
    }

    fn term(&self, id: ServerId) -> Term {
        self.cores[&id].term()
    }

    fn log(&self, id: ServerId) -> Vec<Entry> {
        self.cores[&id].log().to_vec()
    }

    fn commit(&self, id: ServerId) -> Index {
        self.cores[&id].commit()
    }

    fn isolate(&mut self, id: ServerId, members: &[ServerId]) {
        for &other in members {
            if other != id {
                self.cut.push((id, other));
                self.cut.push((other, id));
            }
        }
    }

    fn heal(&mut self) {
        self.cut.clear();
        self.no_appends.clear();
        self.down.clear();
    }

    /// Brings `id` back from its persisted state, as a follower with no memory of
    /// its role, the way a restart does.
    fn restart(&mut self, id: ServerId, config: &RaftConfig) {
        let (term, vote, log) = self.persisted[&id].clone();
        let membership = self.cores[&id].membership().clone();
        self.cores.insert(
            id,
            Raft::restore(
                id,
                membership,
                config.clone(),
                id.0 * 7919 + term,
                term,
                vote,
                log,
            ),
        );
        self.down.retain(|&d| d != id);
    }

    /// Lets votes through from `from` to `to` but no AppendEntries.
    fn block_appends(&mut self, from: ServerId, to: &[ServerId]) {
        for &t in to {
            self.no_appends.push((from, t));
        }
    }

    fn propose(&mut self, id: ServerId, command: &str) {
        self.step(id, Input::Propose(Bytes::from(command.to_owned())));
    }
}

fn five() -> Vec<ServerId> {
    (1..=5).map(s).collect()
}

fn config(variants: impl Into<Variants>) -> RaftConfig {
    RaftConfig {
        election_ticks: (10, 20),
        heartbeat_ticks: 2,
        max_batch: 64,
        max_inflight: 8,
        variants: variants.into(),
        ..RaftConfig::default()
    }
}

/// Figure 7's logs: the leader's, and followers a to f.
fn figure_7() -> Vec<(char, Vec<Term>)> {
    vec![
        ('L', vec![1, 1, 1, 4, 4, 5, 5, 6, 6, 6]),
        ('a', vec![1, 1, 1, 4, 4, 5, 5, 6, 6]),
        ('b', vec![1, 1, 1, 4]),
        ('c', vec![1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6]),
        ('d', vec![1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7]),
        ('e', vec![1, 1, 1, 4, 4, 4, 4]),
        ('f', vec![1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3]),
    ]
}

/// The election restriction (§5.4.1) over Figure 7: a candidate with the leader's log
/// gets votes from a, b, e and f, whose logs are no more up to date, and not from c
/// and d, whose logs are. The buggy core that compares lengths first refuses f, and,
/// worse, grants a candidate with f's stale but longer log a vote over the leader's.
#[test]
fn figure_7_votes_follow_last_term_then_length() {
    let logs = figure_7();
    let leader_terms = logs[0].1.clone();
    for variant in [Variant::Correct, Variant::IndexFirstElectionRestriction] {
        let mut granted = Vec::new();
        for (name, terms) in logs.iter().skip(1) {
            // A server of the figure and not one that has just started, so it has no
            // promise from before its start to keep (D-215).
            let mut voter = Raft::restore(
                s(2),
                Configuration::of(&[s(1), s(2)]),
                config(variant),
                1,
                7,
                None,
                log_of(terms),
            )
            .promised_nothing();
            let out = voter.step(Input::Message {
                now: 0,
                from: s(1),
                message: Message::RequestVote {
                    term: 8,
                    last_index: leader_terms.len() as Index,
                    last_term: *leader_terms.last().unwrap(),
                    transfer: false,
                    asker: None,
                },
            });
            let grant = out.iter().any(|o| {
                matches!(
                    o,
                    Output::Send {
                        message: Message::RequestVoteResponse { granted: true, .. },
                        ..
                    }
                )
            });
            if grant {
                granted.push(*name);
            }
        }
        match variant {
            Variant::Correct => assert_eq!(granted, ['a', 'b', 'e', 'f']),
            _ => assert_eq!(
                granted,
                ['a', 'b', 'e'],
                "length first refuses f's shorter log"
            ),
        }
        // A candidate with f's log asks a server holding the leader's log.
        let mut voter = Raft::restore(
            s(2),
            Configuration::of(&[s(1), s(2)]),
            config(variant),
            1,
            7,
            None,
            log_of(&leader_terms),
        )
        .promised_nothing();
        let f = &logs[6].1;
        let out = voter.step(Input::Message {
            now: 0,
            from: s(1),
            message: Message::RequestVote {
                term: 8,
                last_index: f.len() as Index,
                last_term: *f.last().unwrap(),
                transfer: false,
                asker: None,
            },
        });
        let grant = out.iter().any(|o| {
            matches!(
                o,
                Output::Send {
                    message: Message::RequestVoteResponse { granted: true, .. },
                    ..
                }
            )
        });
        match variant {
            Variant::Correct => assert!(!grant, "a stale log does not win by being longer"),
            _ => assert!(grant, "the buggy core lets the stale longer log win"),
        }
    }
}

/// Log repair over Figure 7: the leader of term 8 brings every follower to its own
/// log plus its no-op, walking back with the conflict hints, and log matching holds
/// throughout.
#[test]
fn figure_7_append_entries_repairs_every_follower() {
    let logs = figure_7();
    let members: Vec<ServerId> = (1..=7).map(s).collect();
    let initial: Vec<(ServerId, Term, Vec<Entry>)> = logs
        .iter()
        .enumerate()
        .map(|(i, (_, terms))| (s(i as u64 + 1), 7, log_of(terms)))
        .collect();
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &initial);
    cluster.elect(s(1));
    assert_eq!(cluster.term(s(1)), 8);
    // Heartbeats carry the repairs; a few rounds settle every follower.
    for _ in 0..40 {
        cluster.tick(s(1), 2);
        cluster.settle();
    }
    let leader_log = cluster.log(s(1));
    assert_eq!(terms_of(&leader_log), [1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 8]);
    for id in members.iter().skip(1) {
        assert_eq!(cluster.log(*id), leader_log, "{id}");
        assert_eq!(cluster.persisted[id].2, leader_log, "{id} on disk");
    }
    assert_eq!(cluster.commit(s(1)), 11, "the no-op commits the whole log");
    invariants::all(&cluster.events).unwrap();
}

/// Figure 8: an entry replicated on a majority under an older term is not committed
/// by counting replicas; the buggy core commits it, a later leader overwrites it,
/// and leader completeness is broken.
#[test]
fn figure_8_an_older_terms_entry_is_not_committed_by_count() {
    for variant in [Variant::Correct, Variant::CountOlderTermForCommit] {
        let members = five();
        let c = RaftConfig {
            max_batch: 1,
            max_inflight: 1,
            ..config(variant)
        };
        // Every server starts with an entry of term 1.
        let initial: Vec<(ServerId, Term, Vec<Entry>)> =
            members.iter().map(|&id| (id, 1, log_of(&[1]))).collect();
        let mut cluster = Cluster::new(&members, &c, &initial);

        // (a) S1 leads term 2; its no-op at index 2 reaches S2 only.
        cluster.block_appends(s(1), &[s(3), s(4), s(5)]);
        cluster.elect(s(1));
        assert_eq!(cluster.term(s(1)), 2);
        assert_eq!(terms_of(&cluster.log(s(2))), [1, 2]);
        for id in [s(3), s(4), s(5)] {
            assert_eq!(terms_of(&cluster.log(id)), [1], "{id} did not get index 2");
        }

        // (b) S1 goes down; S5 leads term 3 with votes from S3 and S4 and appends its
        // no-op at index 2, which reaches nobody: S5 goes down at once.
        cluster.down.push(s(1));
        cluster.block_appends(s(5), &[s(2), s(3), s(4)]);
        cluster.elect(s(5));
        assert_eq!(cluster.term(s(5)), 3);
        assert_eq!(terms_of(&cluster.log(s(5))), [1, 3]);
        cluster.down.push(s(5));
        cluster.inbox.clear();

        // (c) S1 comes back and leads term 4 with votes from S2, S3 and S4. It
        // replicates index 2 (term 2) to S3, a majority with S2, and S4 gets nothing.
        // One deviation from the figure: a restarted leader learns what S2 holds only
        // from a successful AppendEntries (deviation D1), and the first one that can
        // succeed carries S1's term-4 no-op, so S2 ends with [1, 2, 4] rather than
        // [1, 2]. Index 2 is on a majority either way, with a term that is not the
        // leader's, which is the figure's point; S2's extra entry only makes it refuse
        // S5 its vote in (d), where S3 and S4 still make a majority.
        cluster.restart(s(1), &c);
        cluster.no_appends.clear();
        cluster.block_appends(s(1), &[s(3), s(4)]);
        cluster.elect(s(1));
        assert_eq!(cluster.term(s(1)), 4);
        assert_eq!(terms_of(&cluster.log(s(1))), [1, 2, 4]);
        // Now S3 may receive index 2 and nothing past it, while S2 and S1 talk freely.
        cluster.no_appends.retain(|&link| link != (s(1), s(3)));
        for _ in 0..8 {
            cluster.tick(s(1), 2);
            cluster.deliver_where(|from, to, message| match message {
                Message::AppendEntries { entries, .. } if from == s(1) && to == s(3) => {
                    entries.iter().all(|e| e.index <= 2)
                }
                _ => {
                    from == s(1) && to == s(2)
                        || from == s(2) && to == s(1)
                        || from == s(3) && to == s(1)
                }
            });
        }
        assert_eq!(terms_of(&cluster.log(s(3))), [1, 2]);
        assert_eq!(terms_of(&cluster.log(s(2))), [1, 2, 4]);
        assert_eq!(terms_of(&cluster.log(s(4))), [1]);
        let committed_index_2 = cluster.commit(s(1)) >= 2;
        match variant {
            Variant::Correct => assert!(!committed_index_2, "index 2 is of term 2, not 4"),
            _ => assert!(
                committed_index_2,
                "the buggy core counts replicas of any term"
            ),
        }
        cluster.down.push(s(1));
        cluster.inbox.clear();

        // (d) S5 comes back and leads term 5 with votes from S2, S3 and S4, whose last
        // terms are at most 3; its log overwrites index 2 everywhere reachable.
        cluster.no_appends.clear();
        cluster.restart(s(5), &c);
        cluster.elect(s(5));
        assert_eq!(cluster.term(s(5)), 5);
        for _ in 0..10 {
            cluster.tick(s(5), 2);
            cluster.settle();
        }
        for id in [s(2), s(3), s(4)] {
            assert_eq!(terms_of(&cluster.log(id)), [1, 3, 5], "{id} follows S5");
        }
        let verdict = invariants::leader_completeness(&cluster.events);
        match variant {
            Variant::Correct => verdict.unwrap(),
            _ => {
                let violation = verdict.unwrap_err();
                assert!(violation.contains("index 2"), "{violation}");
            }
        }
        invariants::election_safety(&cluster.events).unwrap();
        invariants::log_matching(&cluster.events).unwrap();
    }
}

/// Figure 8 with batching (issue #22, D-031): the window needs a new leader
/// holding a backlog of uncommitted older-term entries longer than one batch,
/// since the no-op otherwise rides in the same AppendEntries as the older
/// entries it re-sends and a follower matches both at once. A leader elected on
/// such a log, its commit index at zero the way a restart leaves it, catches a
/// behind follower up in batches; the buggy core advances its commit onto an
/// older term's entry at the first acknowledgement below its no-op, and the
/// correct core commits nothing until the batch carrying the no-op is
/// acknowledged.
#[test]
fn figure_8_with_batching_commits_only_at_the_no_ops_batch() {
    for variant in [Variant::Correct, Variant::CountOlderTermForCommit] {
        let members: Vec<ServerId> = (1..=3).map(s).collect();
        let c = RaftConfig {
            max_batch: 4,
            max_inflight: 2,
            ..config(variant)
        };
        // S1 holds ten entries of term 1 to S3's one, and its commit index is
        // what a restart leaves, zero. S2 holds the same ten but is down: the
        // majority is S1 and S3, and every acknowledgement is S3's.
        let initial = vec![
            (s(1), 1, log_of(&[1; 10])),
            (s(2), 1, log_of(&[1; 10])),
            (s(3), 1, log_of(&[1])),
        ];
        let mut cluster = Cluster::new(&members, &c, &initial);
        cluster.down.push(s(2));
        cluster.elect(s(1));
        assert_eq!(cluster.term(s(1)), 2);
        // The election settled the whole exchange: the probe found S3's log and
        // batches of four caught it up through the no-op at index 11.
        assert_eq!(terms_of(&cluster.log(s(3))), terms_of(&cluster.log(s(1))));
        assert_eq!(cluster.commit(s(1)), 11);
        // The first commit tells the cores apart: the correct leader's lands on
        // its own no-op, the buggy one's on the first batch acknowledged below it.
        let first_commit = cluster.events.iter().find_map(|e| match e {
            TraceEvent::RaftCommit {
                server: 1, index, ..
            } => Some(*index),
            _ => None,
        });
        let verdict = invariants::all(&cluster.events);
        match variant {
            Variant::Correct => {
                assert_eq!(first_commit, Some(11), "nothing commits below the no-op");
                verdict.unwrap();
            }
            _ => {
                let first = first_commit.expect("the buggy leader committed");
                assert!(
                    first < 11,
                    "an older term's entry commits by count: {first}"
                );
                let violation = verdict.unwrap_err();
                assert!(violation.contains("commit by current term"), "{violation}");
            }
        }
    }
}

impl Cluster {
    /// Delivers what is in flight and `allow` lets through; the rest is dropped.
    fn deliver_where(&mut self, allow: impl Fn(ServerId, ServerId, &Message) -> bool) {
        let batch = std::mem::take(&mut self.inbox);
        for (f, t, message) in batch {
            if allow(f, t, &message) {
                self.deliver(f, t, message);
            }
        }
    }
}

/// moirae rule 3: a duplicated older AppendEntries must not delete entries; the buggy
/// core truncates on every request and loses a committed entry to the duplicate.
#[test]
fn a_duplicated_older_append_does_not_truncate() {
    for variant in [Variant::Correct, Variant::TruncateOnEveryAppend] {
        let members = vec![s(1), s(2), s(3)];
        let c = RaftConfig {
            max_batch: 1,
            ..config(variant)
        };
        let mut cluster = Cluster::new(&members, &c, &[]);
        cluster.elect(s(1));
        cluster.propose(s(1), "a");
        cluster.propose(s(1), "b");
        // The first AppendEntries to S2 carries index 2; keep a copy of it.
        let first = cluster
            .inbox
            .iter()
            .find(|(f, t, m)| *f == s(1) && *t == s(2) && matches!(m, Message::AppendEntries { entries, .. } if entries.first().is_some_and(|e| e.index == 2)))
            .cloned()
            .expect("index 2 in flight to S2");
        for _ in 0..6 {
            cluster.tick(s(1), 2);
            cluster.settle();
        }
        assert_eq!(terms_of(&cluster.log(s(2))), [1, 1, 1]);
        assert_eq!(cluster.commit(s(1)), 3);
        // The duplicate arrives late.
        cluster.deliver(first.0, first.1, first.2);
        match variant {
            Variant::Correct => assert_eq!(cluster.log(s(2)).len(), 3, "nothing lost"),
            _ => assert_eq!(cluster.log(s(2)).len(), 2, "the buggy core dropped index 3"),
        }
    }
}

/// moirae rule 5: only the leader of the current term, a granted vote and starting an
/// election reset the timer. A follower fed stale requests still times out; the buggy
/// core never does.
#[test]
fn stale_requests_do_not_reset_the_election_timer() {
    for variant in [Variant::Correct, Variant::ResetTimerOnAnyRpc] {
        // One that keeps a promise ignores even a stale request, and this one keeps none.
        let mut follower = Raft::restore(
            s(2),
            Configuration::of(&[s(1), s(2), s(3)]),
            config(variant),
            3,
            5,
            None,
            Vec::new(),
        )
        .promised_nothing();
        let mut started = false;
        for _ in 0..100 {
            let out = follower.step(Input::Message {
                now: 0,
                from: s(3),
                message: Message::RequestVote {
                    term: 2,
                    last_index: 0,
                    last_term: 0,
                    transfer: false,
                    asker: None,
                },
            });
            assert!(
                out.iter().any(|o| matches!(
                    o,
                    Output::Send {
                        message: Message::RequestVoteResponse {
                            term: 5,
                            granted: false,
                            ..
                        },
                        ..
                    }
                )),
                "a stale request gets our term back"
            );
            let out = follower.step(Input::Tick);
            if out.iter().any(|o| {
                matches!(
                    o,
                    Output::Send {
                        message: Message::PreVote { .. },
                        ..
                    }
                )
            }) {
                started = true;
                break;
            }
        }
        match variant {
            Variant::Correct => assert!(started, "the timer fired within a hundred ticks"),
            _ => assert!(!started, "the buggy core reset it on every stale request"),
        }
    }
}

/// A leader counts no answer that says more than its own log holds. Such an answer is about
/// another log: a leader only appends, and its followers have the log from it. It comes where one
/// range id was given to two ranges, as a follower's answer or as the end of a snapshot's stream.
/// Nothing of it counts: no entry commits by it, and the leader goes on. Counted, it committed
/// here what no other server had, and the leader's next tick took the follower's match from
/// its own last index and went below zero.
// D-251: a leader counts no answer that says more than its own log holds.
#[test]
fn a_leader_counts_no_answer_that_says_more_than_its_own_log_holds() {
    for stream in [false, true] {
        let members = vec![s(1), s(2), s(3)];
        let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
        cluster.elect(s(1));
        let (term, committed) = (cluster.term(s(1)), cluster.commit(s(1)));
        cluster.step(
            s(1),
            Input::Propose(Bytes::from_static(b"not on a majority")),
        );
        let last = committed + 1;
        let beyond = if stream {
            Input::SnapshotInstalled {
                to: s(2),
                index: last + 31,
                incarnation: 0,
            }
        } else {
            Input::Message {
                now: 0,
                from: s(2),
                message: Message::AppendEntriesResponse {
                    term,
                    success: true,
                    prev_index: last,
                    match_index: last + 31,
                    hint: 0,
                    echo: 0,
                    local: 0,
                    incarnation: 0,
                    refused: false,
                    reseeded: false,
                },
            }
        };
        cluster.step(s(1), beyond);
        assert_eq!(
            cluster.commit(s(1)),
            committed,
            "stream {stream}: nothing commits by it"
        );
        cluster.step(s(1), Input::Tick);
        assert_eq!(cluster.role(s(1)), Role::Leader, "stream {stream}");
        let said = TraceEvent::RaftAnswerBeyondLog {
            server: 1,
            range: SINGLE_GROUP,
            term,
            follower: 2,
            matched: last + 31,
            last,
        };
        let times = cluster
            .events
            .iter()
            .filter(|event| **event == said)
            .count();
        assert_eq!(times, 1, "stream {stream}: {:?}", cluster.events);
    }
}

/// moirae rule 1 and rule 6: a higher term makes a follower of a leader, and a stale
/// response changes nothing.
#[test]
fn a_higher_term_steps_a_leader_down_and_a_stale_response_is_ignored() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    let term = cluster.term(s(1));
    // A stale response from an old term.
    cluster.step(
        s(1),
        Input::Message {
            now: 0,
            from: s(2),
            message: Message::AppendEntriesResponse {
                term: term - 1,
                success: true,
                prev_index: 0,
                match_index: 99,
                hint: 0,
                echo: 0,
                local: 0,
                incarnation: 0,
                refused: false,
                reseeded: false,
            },
        },
    );
    assert_eq!(cluster.role(s(1)), Role::Leader);
    assert_eq!(cluster.commit(s(1)), 1, "a stale success moved nothing");
    // A vote request from a higher term: ignored while this server leads (RAFT.md
    // §1), term and all, since its followers promised it their votes.
    cluster.step(
        s(1),
        Input::Message {
            now: 0,
            from: s(3),
            message: Message::RequestVote {
                term: term + 5,
                last_index: 1,
                last_term: term,
                transfer: false,
                asker: None,
            },
        },
    );
    assert_eq!(cluster.role(s(1)), Role::Leader);
    assert_eq!(cluster.term(s(1)), term);
    // An AppendEntries from a higher term: a leader of that term exists, so this one
    // steps down (moirae rule 1).
    cluster.step(
        s(1),
        Input::Message {
            now: 0,
            from: s(3),
            message: Message::AppendEntries {
                term: term + 5,
                prev_index: 0,
                prev_term: 0,
                entries: Vec::new(),
                commit: 0,
                sent: 0,
                settled: false,
            },
        },
    );
    assert_eq!(cluster.role(s(1)), Role::Follower);
    assert_eq!(cluster.term(s(1)), term + 5);
    assert_eq!(
        cluster.persisted[&s(1)].0,
        term + 5,
        "the new term was persisted"
    );
}

/// Deviation D1: the leader's match index comes from the response and never moves
/// backwards, so a replayed old success response is harmless.
#[test]
fn a_replayed_success_response_does_not_move_match_index_back() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    for i in 0..5 {
        cluster.propose(s(1), &format!("c{i}"));
    }
    for _ in 0..6 {
        cluster.tick(s(1), 2);
        cluster.settle();
    }
    assert_eq!(cluster.commit(s(1)), 6);
    let term = cluster.term(s(1));
    // An old success for index 1 arrives again: the commit index stays.
    cluster.step(
        s(1),
        Input::Message {
            now: 0,
            from: s(2),
            message: Message::AppendEntriesResponse {
                term,
                success: true,
                prev_index: 0,
                match_index: 1,
                hint: 0,
                echo: 0,
                local: 0,
                incarnation: 0,
                refused: false,
                reseeded: false,
            },
        },
    );
    assert_eq!(cluster.commit(s(1)), 6);
    cluster.propose(s(1), "after");
    for _ in 0..4 {
        cluster.tick(s(1), 2);
        cluster.settle();
    }
    assert_eq!(
        cluster.commit(s(1)),
        7,
        "replication goes on from where it was"
    );
    invariants::all(&cluster.events).unwrap();
}

/// Store incarnations (RAFT.md §3, D-042): a follower that answers
/// with an incarnation other than the one the leader recorded runs on a rebuilt
/// store, whose log may have lost entries it once acknowledged. The leader
/// forgets what it knew of the follower and the probe resumes from the answer's
/// hint, below the stale match index; the commit index, already earned, stays.
/// The leader as built keeps the match, and since a probe never reaches below
/// it, sends nothing the rebuilt log could accept.
#[test]
fn a_follower_with_a_new_incarnation_is_probed_from_its_hint() {
    for variant in [Variant::Correct, Variant::IgnoreIncarnation] {
        let members = vec![s(1), s(2), s(3)];
        let mut cluster = Cluster::new(&members, &config(variant), &[]);
        cluster.elect(s(1));
        for i in 0..5 {
            cluster.propose(s(1), &format!("c{i}"));
        }
        for _ in 0..6 {
            cluster.tick(s(1), 2);
            cluster.settle();
        }
        assert_eq!(cluster.commit(s(1)), 6);
        let term = cluster.term(s(1));
        // Server 2 acknowledged everything through 6 on the incarnation the
        // harness stamps, 0. It now answers as a re-seeded store whose log ends
        // at 2: a rejection of the probe at 6, hint 3, a new incarnation and the
        // re-seeded mark (D-212).
        let outputs = cluster.step(
            s(1),
            Input::Message {
                now: 0,
                from: s(2),
                message: Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index: 6,
                    match_index: 0,
                    hint: 3,
                    echo: 0,
                    local: 0,
                    incarnation: 7,
                    refused: false,
                    reseeded: true,
                },
            },
        );
        let probes: Vec<Index> = outputs
            .iter()
            .filter_map(|output| match output {
                Output::Send {
                    to,
                    message: Message::AppendEntries { prev_index, .. },
                } if *to == s(2) => Some(*prev_index),
                _ => None,
            })
            .collect();
        let reset = cluster.events.iter().any(|event| {
            matches!(
                event,
                TraceEvent::RaftProgressReset {
                    server: 1,
                    follower: 2,
                    incarnation: 7,
                    ..
                }
            )
        });
        assert_eq!(
            cluster.commit(s(1)),
            6,
            "what was committed stays committed"
        );
        if variant == Variant::Correct {
            assert!(reset, "the leader forgot the follower's progress");
            assert_eq!(
                probes,
                vec![2],
                "the probe resumes from the hint, not the stale match: {outputs:?}"
            );
        } else {
            assert!(!reset, "the leader as built forgets nothing");
            // What it sends is the fence it has just appended, from its stale match on.
            assert_eq!(
                probes,
                vec![6],
                "the leader as built probes only above its stale match: {outputs:?}"
            );
        }
        // Replication goes on: the harness's server 2 still holds the log and
        // answers the probe on its own incarnation, so the leader settles again.
        // Entry 7 is the no-op it appended when it heard of the lost store (D-212).
        cluster.propose(s(1), "after");
        for _ in 0..4 {
            cluster.tick(s(1), 2);
            cluster.settle();
        }
        assert_eq!(cluster.commit(s(1)), 8);
        invariants::all(&cluster.events).unwrap();
    }
}

/// Pre-vote (thesis §9.6): a server cut off from a working leader does not raise its
/// term, and on rejoining does not depose the leader; the core without pre-vote does
/// both.
#[test]
fn a_partitioned_server_does_not_disrupt_a_leader_when_it_rejoins() {
    for variant in [Variant::Correct, Variant::NoPreVote] {
        let members = vec![s(1), s(2), s(3)];
        let mut cluster = Cluster::new(&members, &config(variant), &[]);
        cluster.elect(s(1));
        let term = cluster.term(s(1));
        cluster.isolate(s(3), &members);
        // The leader keeps heartbeating S2; S3 times out again and again.
        for _ in 0..100 {
            cluster.tick(s(1), 1);
            cluster.tick(s(2), 1);
            cluster.tick(s(3), 1);
            cluster.settle();
        }
        match variant {
            Variant::Correct => assert_eq!(cluster.term(s(3)), term, "no term rose in isolation"),
            _ => assert!(cluster.term(s(3)) > term, "the buggy core raised its term"),
        }
        cluster.heal();
        for _ in 0..30 {
            cluster.tick(s(1), 1);
            cluster.tick(s(2), 1);
            cluster.tick(s(3), 1);
            cluster.settle();
        }
        let leaders = cluster
            .events
            .iter()
            .filter(|e| matches!(e, TraceEvent::RaftLeader { .. }))
            .count();
        match variant {
            Variant::Correct => {
                assert_eq!(cluster.role(s(1)), Role::Leader);
                assert_eq!(cluster.term(s(1)), term);
                assert_eq!(leaders, 1, "one election in the whole run");
            }
            _ => assert!(cluster.term(s(1)) > term, "the leader was deposed"),
        }
        invariants::all(&cluster.events).unwrap();
    }
}

/// Ticks the leader through `rounds` heartbeat rounds, settling each, so the guard
/// sees a window of steady responses per `guard_window_nanos` of harness time.
fn heartbeat_rounds(cluster: &mut Cluster, leader: ServerId, rounds: u64) {
    let beat = cluster.cores[&leader].config().heartbeat_ticks;
    for _ in 0..rounds {
        cluster.tick(leader, beat);
        cluster.settle();
    }
}

/// A leader with a committed, applied entry of its term and every follower's
/// promise observed steady through two guard windows: the state a lease starts from.
fn leader_with_lease(cluster: &mut Cluster, leader: ServerId) {
    cluster.elect(leader);
    cluster.propose(leader, "x");
    cluster.settle();
    let commit = cluster.commit(leader);
    cluster.step(leader, Input::Applied(commit));
    // Two windows of 400ms at 20ms a round, and a round to close the second.
    heartbeat_rounds(cluster, leader, 45);
}

/// Read-index (thesis §6.4): a read is confirmed only by acknowledgements of
/// requests sent after it arrived, and served once its index is applied.
#[test]
fn a_read_index_read_needs_acknowledgements_sent_after_it() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    cluster.propose(s(1), "x");
    cluster.settle();
    let commit = cluster.commit(s(1));
    cluster.step(s(1), Input::Applied(commit));
    // A heartbeat round whose requests are sent now, then time passes before the
    // read arrives: their acknowledgements are older than the read.
    let beat = cluster.cores[&s(1)].config().heartbeat_ticks;
    cluster.tick(s(1), beat);
    let old: Vec<(ServerId, ServerId, Message)> = std::mem::take(&mut cluster.inbox);
    cluster.now += 5_000_000;
    let out = cluster.step(
        s(1),
        Input::Read {
            id: 7,
            now: cluster.now,
            by_lease: true,
        },
    );
    assert!(
        !out.iter().any(|o| matches!(o, Output::ReadReady { .. })),
        "no lease yet: the read waits for a round"
    );
    let fresh: Vec<(ServerId, ServerId, Message)> = std::mem::take(&mut cluster.inbox);
    assert!(
        fresh
            .iter()
            .any(|(_, _, m)| matches!(m, Message::AppendEntries { .. })),
        "the read sent a heartbeat round"
    );
    // The old round's acknowledgements arrive first: not enough.
    cluster.inbox = old;
    cluster.settle();
    assert!(
        cluster.reads.is_empty(),
        "acknowledgements from before the read confirmed it"
    );
    // The fresh round's do.
    cluster.inbox = fresh;
    cluster.settle();
    // PROPOSED(D-069): `lease` is on the output now, not on a trace event of the
    // core's; the read's `false` is what the `RaftRead` the core used to trace
    // carried, asserted per read rather than as a count of zero.
    assert_eq!(
        cluster.reads,
        vec![(s(1), 7, commit, false)],
        "served by a round, not a lease"
    );
}

/// A lease read (RAFT.md §1): served at once within the promise of a majority,
/// and not after it, when only a round can confirm the leader.
#[test]
fn a_lease_read_is_served_within_the_promise_and_not_after() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    leader_with_lease(&mut cluster, s(1));
    let commit = cluster.commit(s(1));
    let lease_end = cluster.cores[&s(1)].lease_end();
    assert!(lease_end > cluster.now, "a lease holds after steady rounds");
    let out = cluster.step(
        s(1),
        Input::Read {
            id: 1,
            now: cluster.now,
            by_lease: true,
        },
    );
    // PROPOSED(D-069): `lease: true` is on the output the core hands the server,
    // which traces it; the core traces no `RaftRead` any more (SHARD.md §8).
    assert!(
        out.iter().any(
            |o| matches!(o, Output::ReadReady { id: 1, index, lease: true } if *index == commit)
        ),
        "served at once by the lease: {out:?}"
    );
    // Time passes past the lease with nothing heard: the next read needs a round.
    cluster.cut = vec![(s(2), s(1)), (s(3), s(1))];
    while cluster.now < lease_end {
        cluster.tick(s(2), 1);
    }
    cluster.inbox.clear();
    let out = cluster.step(
        s(1),
        Input::Read {
            id: 2,
            now: cluster.now,
            by_lease: true,
        },
    );
    assert!(
        !out.iter().any(|o| matches!(o, Output::ReadReady { .. })),
        "past the promise the lease is gone: {out:?}"
    );
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Send {
                message: Message::AppendEntries { .. },
                ..
            }
        )),
        "a round was started instead"
    );
}

/// A read that the lease may not answer, at `now` by the leader's clock.
// D-211
fn ask_for_a_round(cluster: &mut Cluster, leader: ServerId, id: u64, now: u64) -> Vec<Output> {
    cluster.step(
        leader,
        Input::Read {
            id,
            now,
            by_lease: false,
        },
    )
}

/// A read that the lease may not answer waits for a round of its own, though the lease
/// holds (RAFT.md §1).
// D-211: only a majority may tell a node that it is out.
#[test]
fn a_read_that_asks_for_a_round_is_not_served_by_the_lease() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    leader_with_lease(&mut cluster, s(1));
    let commit = cluster.commit(s(1));
    let now = cluster.now;
    assert!(cluster.cores[&s(1)].lease_holds(now), "the lease holds");
    let out = ask_for_a_round(&mut cluster, s(1), 3, now);
    assert!(
        !out.iter().any(|o| matches!(o, Output::ReadReady { .. })),
        "the lease answered it: {out:?}"
    );
    cluster.settle();
    assert_eq!(
        cluster.reads,
        vec![(s(1), 3, commit, false)],
        "the round answers it, once"
    );
}

/// The only voter of a group is a majority by itself. Nobody acknowledges anything to it, so
/// it confirms such a read at once (RAFT.md §1).
// D-211: only a majority may tell a node that it is out.
#[test]
fn a_group_of_one_answers_a_read_that_asks_for_a_round_at_once() {
    let mut cluster = Cluster::new(&[s(1)], &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    cluster.settle();
    let commit = cluster.commit(s(1));
    cluster.step(s(1), Input::Applied(commit));
    let now = cluster.now;
    ask_for_a_round(&mut cluster, s(1), 4, now);
    assert_eq!(cluster.reads, vec![(s(1), 4, commit, false)]);
}

/// The same for any read, once the leader has handed over in its term. Server 2 never hears that
/// it was asked, and a change leaves the leader alone, once the time is up in which a leader that
/// hands over takes none. As the only voter it has its lease again (D-215), so the read needs no
/// round, for which there would be nobody to answer.
// D-211, D-215, D-250
#[test]
fn a_group_of_one_answers_every_read_at_once_after_a_hand_over() {
    let members = [s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    leader_with_lease(&mut cluster, s(1));
    cluster.isolate(s(2), &members);
    cluster.step(s(1), Input::Transfer(s(2)));
    cluster.settle();
    cluster.heal();
    for _ in 0..config(Variant::Correct).election_ticks.0 {
        cluster.tick(s(1), 1);
        cluster.settle();
    }
    cluster.step(s(1), Input::Change(vec![s(1)]));
    cluster.settle();
    let core = &cluster.cores[&s(1)];
    assert_eq!(core.membership(), &Configuration::of(&[s(1)]));
    assert_eq!((core.role(), core.lease_end()), (Role::Leader, u64::MAX));
    let commit = cluster.commit(s(1));
    cluster.step(s(1), Input::Applied(commit));
    let now = cluster.now;
    cluster.step(
        s(1),
        Input::Read {
            id: 5,
            now,
            by_lease: true,
        },
    );
    assert_eq!(cluster.reads, vec![(s(1), 5, commit, true)]);
}

/// A leader of `{1, 2, 3}` with a lease goes to sleep, as a suspended machine does, and the
/// other two elect a new leader that commits. Returns when it fell asleep, by its own clock,
/// and what it had committed. Nothing reaches it and nothing leaves it until `heal`.
// D-211
fn asleep_while_the_others_commit(cluster: &mut Cluster, members: &[ServerId]) -> (u64, Index) {
    let old_commit = cluster.commit(s(1));
    let asleep = cluster.now;
    assert!(
        cluster.cores[&s(1)].lease_end() > asleep + 1,
        "it falls asleep with a lease"
    );
    cluster.isolate(s(1), members);
    for _ in 0..400 {
        cluster.tick(s(2), 1);
        cluster.tick(s(3), 1);
        cluster.settle();
        if [s(2), s(3)]
            .map(|id| cluster.role(id))
            .contains(&Role::Leader)
        {
            break;
        }
    }
    let new = if cluster.role(s(2)) == Role::Leader {
        s(2)
    } else {
        s(3)
    };
    assert_eq!(cluster.role(new), Role::Leader, "the others have a leader");
    assert!(cluster.term(new) > cluster.term(s(1)));
    cluster.propose(new, "written while the old leader slept");
    cluster.settle();
    assert!(cluster.commit(new) > old_commit, "and it commits");
    assert_eq!(cluster.role(s(1)), Role::Leader, "server 1 knows nothing");
    (asleep, old_commit)
}

/// The harm that a round prevents (RAFT.md §1). A leader whose clock stood still while its
/// machine was suspended finds its lease good when it wakes, whatever the others committed
/// since. By the lease it answers from its old state. A read that asks for a round is never
/// answered: the first word that reaches it says that it leads no more.
// D-211: only a majority may tell a node that it is out.
#[test]
fn a_leader_whose_clock_stood_still_answers_by_its_lease_and_not_by_a_round() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    leader_with_lease(&mut cluster, s(1));
    let (asleep, old_commit) = asleep_while_the_others_commit(&mut cluster, &members);
    // It wakes a nanosecond later, by its own clock.
    cluster.reads.clear();
    cluster.step(
        s(1),
        Input::Read {
            id: 1,
            now: asleep + 1,
            by_lease: true,
        },
    );
    ask_for_a_round(&mut cluster, s(1), 2, asleep + 1);
    assert_eq!(
        cluster.reads,
        vec![(s(1), 1, old_commit, true)],
        "the lease answers from the old state, and the round has not been heard"
    );
    cluster.heal();
    cluster.settle();
    for _ in 0..50 {
        for id in [s(1), s(2), s(3)] {
            cluster.tick(id, 1);
        }
        cluster.settle();
    }
    assert_ne!(cluster.role(s(1)), Role::Leader, "it has heard");
    assert_eq!(
        cluster.reads,
        vec![(s(1), 1, old_commit, true)],
        "the read that asked for a round was served"
    );
}

/// The round is judged by the leader's own clock: sent at or after the read's reading (RAFT.md
/// §1). Answers to a heartbeat from before the leader slept do not confirm a read that comes a
/// nanosecond later. They do confirm one that comes at the same reading, so a clock that has
/// not moved by the time the read arrives is the one thing a round does not see through.
// D-211: only a majority may tell a node that it is out.
#[test]
fn answers_from_before_the_sleep_confirm_only_a_read_at_the_same_reading() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    leader_with_lease(&mut cluster, s(1));
    // One more heartbeat, whose answers stay on the wire.
    cluster.inbox.clear();
    while cluster.inbox.is_empty() {
        cluster.tick(s(1), 1);
    }
    for (from, to, message) in std::mem::take(&mut cluster.inbox) {
        cluster.deliver(from, to, message);
    }
    let late = std::mem::take(&mut cluster.inbox);
    assert_eq!(late.len(), 2, "both followers have answered");
    let (asleep, old_commit) = asleep_while_the_others_commit(&mut cluster, &members);
    // It wakes. The read's own round reaches nobody, and the old answers arrive.
    let mut served = Vec::new();
    for (id, now) in [(1, asleep + 1), (2, asleep)] {
        cluster.reads.clear();
        ask_for_a_round(&mut cluster, s(1), id, now);
        cluster.inbox.clear();
        for (from, to, message) in late.clone() {
            cluster.step(to, Input::Message { from, message, now });
        }
        served.push(cluster.reads.clone());
    }
    assert_eq!(
        served,
        vec![Vec::new(), vec![(s(1), 2, old_commit, false)]],
        "a nanosecond later the read waits for its own round"
    );
}

/// The drift guard (RAFT.md §1): a follower whose clock runs fast against the
/// leader's is revoked once a window's fastest response has moved beyond the bound,
/// and the lease then rests on the others; with every follower moving there is no
/// lease at all.
#[test]
fn the_guard_revokes_a_follower_whose_clock_moves() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.drift_ppm.insert(s(2), 300_000);
    leader_with_lease(&mut cluster, s(1));
    let revoked: Vec<u64> = cluster
        .events
        .iter()
        .filter_map(|e| match e {
            TraceEvent::RaftLeaseRevoked {
                server: 1,
                follower,
                ..
            } => Some(*follower),
            _ => None,
        })
        .collect();
    assert!(
        revoked.contains(&2),
        "the fast follower was revoked: {revoked:?}"
    );
    assert!(
        !revoked.contains(&3),
        "the steady follower was not: {revoked:?}"
    );
    assert!(
        cluster.cores[&s(1)].lease_holds(cluster.now),
        "the lease rests on server 3"
    );
    // Every follower moving: no majority of promises to trust.
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.drift_ppm.insert(s(2), 300_000);
    cluster.drift_ppm.insert(s(3), -200_000);
    leader_with_lease(&mut cluster, s(1));
    assert!(
        !cluster.cores[&s(1)].lease_holds(cluster.now),
        "no lease with every promise in doubt"
    );
    // The buggy leader trusts them all.
    let mut cluster = Cluster::new(&members, &config(Variant::LeaseTrustsTheClock), &[]);
    cluster.drift_ppm.insert(s(2), 300_000);
    cluster.drift_ppm.insert(s(3), -200_000);
    leader_with_lease(&mut cluster, s(1));
    assert!(
        cluster.cores[&s(1)].lease_holds(cluster.now),
        "the buggy leader holds a lease anyway"
    );
}

/// Check quorum (RAFT.md §1): a leader that hears from no majority for the minimum
/// election timeout steps down, and drops the reads it was holding.
#[test]
fn check_quorum_steps_a_leader_down_that_hears_from_no_majority() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    cluster.settle();
    cluster.cut = vec![(s(2), s(1)), (s(3), s(1))];
    cluster.step(
        s(1),
        Input::Read {
            id: 9,
            now: cluster.now,
            by_lease: true,
        },
    );
    let min = cluster.cores[&s(1)].config().election_ticks.0;
    for _ in 0..2 * min {
        cluster.tick(s(1), 1);
        cluster.settle();
        cluster.inbox.clear();
    }
    assert_eq!(cluster.role(s(1)), Role::Follower);
    assert!(
        cluster
            .events
            .iter()
            .any(|e| matches!(e, TraceEvent::RaftQuorumLost { server: 1, .. }))
    );
    assert_eq!(
        cluster.dropped,
        vec![(s(1), 9)],
        "the read was dropped, not served"
    );
}

/// A leader of three whose server 3 is away and whose server 2 answers every
/// heartbeat with a rejection carrying hint 1, echo 0, the store `incarnation` and
/// the refused mark `refused` (RAFT.md §3); ticked for `ticks` ticks or until it
/// stops leading, with the snapshot stream to server 2 acknowledged at the ticks
/// `acked` says. The harness stands in for server 2, so nothing else answers.
///
/// Whatever the answer is, it comes from a store that lost its state, so it carries the
/// re-seeded mark (D-212). The leader hears the first one while server 3 is still there and
/// commits its fence with it. Server 3 goes away after that. A cut before the commit is
/// `Half::Early` of `sim/quorum.rs`.
///
/// The two are independent, which is the whole of PROPOSED D-087. The one-group
/// server's store-less re-seed loop sends `(0, true)` and a quarantined follower on
/// its own store sends `(n, false)`; **a node's re-seeded replica sends `(n, true)`**
/// — a store of its own and nothing of the log in it — and under the key this test
/// was written against, incarnation 0, that answer was indistinguishable from the
/// quarantined one and D-049's rule never saw it.
// PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
fn leader_beside_a_follower_answering_as(
    variants: impl Into<Variants>,
    incarnation: u64,
    refused: bool,
    answers: bool,
    acked: impl Fn(u64) -> bool,
    ticks: u64,
) -> Cluster {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(variants), &[]);
    cluster.elect(s(1));
    cluster.settle();
    let rejection = |cluster: &mut Cluster, prev_index: Index| {
        let term = cluster.term(s(1));
        let now = cluster.local_clock(s(1));
        cluster.step(
            s(1),
            Input::Message {
                from: s(2),
                message: Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index,
                    match_index: 0,
                    hint: 1,
                    echo: 0,
                    local: 0,
                    incarnation,
                    refused,
                    reseeded: true,
                },
                now,
            },
        );
    };
    let last = cluster.log(s(1)).last().map_or(0, |entry| entry.index);
    rejection(&mut cluster, last);
    cluster.down.push(s(2));
    cluster.settle();
    assert_eq!(
        cluster.commit(s(1)),
        last + 1,
        "the fence is committed with server 3"
    );
    cluster.isolate(s(3), &members);
    for tick in 0..ticks {
        cluster.tick(s(1), 1);
        for (from, to, message) in std::mem::take(&mut cluster.inbox) {
            if let (true, Message::AppendEntries { prev_index, .. }) =
                (answers && from == s(1) && to == s(2), message)
            {
                rejection(&mut cluster, prev_index);
            }
        }
        cluster.inbox.clear();
        if acked(tick) {
            cluster.step(s(1), Input::SnapshotAcked { to: s(2) });
        }
        if cluster.role(s(1)) != Role::Leader {
            break;
        }
    }
    cluster
}

/// The `uncounted` of server 1's check-quorum step-down, if it stepped down.
fn quorum_lost(cluster: &Cluster) -> Option<Vec<u64>> {
    cluster.events.iter().find_map(|event| match event {
        TraceEvent::RaftQuorumLost {
            server: 1,
            uncounted,
            ..
        } => Some(uncounted.clone()),
        _ => None,
    })
}

/// What a core says of its next tick is what that tick does. A leader of three voters, of five or of
/// two sets at once goes through windows in which nobody answers, one server does, or all may, with
/// answers of its own term and of an earlier one, of followers that hold the log, that are refused
/// or that run on a re-seeded store. It gives its office up at those ticks alone of which it said
/// so before, and each time for want of answers.
// D-279: the answers that wait count before an office ends.
#[test]
fn a_core_says_before_a_tick_whether_it_ends_the_office() {
    let mut ended = 0;
    for seed in 0..60_u64 {
        let mut state = seed + 1;
        let mut draw = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let of = |servers: std::ops::RangeInclusive<u64>| servers.map(s).collect::<Vec<_>>();
        let (voters, new_voters) = match seed % 3 {
            0 => (of(1..=3), None),
            1 => (of(1..=5), None),
            _ => (of(1..=3), Some([1, 4, 5].map(s).to_vec())),
        };
        let membership = Configuration {
            voters,
            new_voters,
            ..Configuration::default()
        };
        let peers: Vec<ServerId> = membership
            .members()
            .into_iter()
            .filter(|&of| of != s(1))
            .collect();
        let config = config(Variant::Correct);
        let mut core = Raft::restore(s(1), membership, config, seed + 7, 1, None, Vec::new());
        let mut talk = 2;
        for step in 0..3_000_u64 {
            while core.role() != Role::Leader {
                core.step(Input::Tick);
                let (term, granted) = (core.term(), true);
                for &from in &peers {
                    for message in [
                        Message::PreVoteResponse {
                            term: term + 1,
                            granted,
                        },
                        Message::RequestVoteResponse {
                            term: core.term(),
                            granted,
                            asker: None,
                        },
                    ] {
                        core.step(Input::Message {
                            from,
                            message,
                            now: step,
                        });
                    }
                }
            }
            let from = peers[usize::try_from(draw(peers.len() as u64)).unwrap()];
            if draw(20) == 0 {
                talk = draw(3);
            }
            if draw(2) == 0 {
                let says = core.next_tick_ends_office();
                let out = core.step(Input::Tick);
                let lost = |output: &Output| {
                    matches!(output, Output::Trace(TraceEvent::RaftQuorumLost { .. }))
                };
                let lost = out.iter().any(lost);
                assert_eq!(says, lost, "seed {seed}, step {step}: the core said {says}");
                assert_eq!(
                    lost,
                    core.role() != Role::Leader,
                    "seed {seed}, step {step}"
                );
                ended += u64::from(lost);
            } else if draw(8) == 0 {
                core.step(Input::SnapshotAcked { to: from });
            } else if talk == 2 || (talk == 1 && from == peers[0]) {
                let kind = draw(6);
                let message = Message::AppendEntriesResponse {
                    term: core.term() - u64::from(kind == 0),
                    success: kind < 3,
                    prev_index: core.last_index(),
                    match_index: if kind < 3 { core.last_index() } else { 0 },
                    hint: u64::from(kind != 3),
                    echo: 1,
                    local: 1,
                    incarnation: 1 + u64::from(kind == 5),
                    refused: kind == 4,
                    reseeded: kind == 5,
                };
                core.step(Input::Message {
                    from,
                    message,
                    now: step,
                });
            }
        }
    }
    assert!(ended > 100, "only {ended} offices ended");
}

/// Check quorum beside a refused follower (RAFT.md §1 and §3, D-049): a refused
/// follower's rejection counts only in a window in which the leader's re-seed
/// stream to it had a chunk acknowledged. With the other follower away, a leader
/// whose stream makes progress every window keeps its office; one whose stream
/// makes none steps down within two windows, naming the follower it did not
/// count; progress in one window does not carry into the next; and progress with
/// no answer is no answer. A quarantined follower, echo 0 on its own store, is
/// not a refused one and counts as any follower does, once its fence is committed
/// (D-212) — **and a refused one on a store of its own, which is what a node's
/// re-seed builds, is refused and does not** (PROPOSED D-087). The leader as built
/// (`RefusedCountsForQuorum`) keeps its office on the rejections alone; the
/// rejected alternative (`RefusedNeverCounts`) steps down though the stream
/// progresses.
#[test]
fn a_refused_followers_rejections_count_for_check_quorum_only_beside_reseed_progress() {
    let windows = config(Variant::Correct).election_ticks.0;
    let every = |_: u64| true;
    let never = |_: u64| false;

    let progressing =
        leader_beside_a_follower_answering_as(Variant::Correct, 0, true, true, every, 5 * windows);
    assert_eq!(
        progressing.role(s(1)),
        Role::Leader,
        "the stream progresses every window"
    );
    assert_eq!(quorum_lost(&progressing), None);

    let stalled =
        leader_beside_a_follower_answering_as(Variant::Correct, 0, true, true, never, 5 * windows);
    assert_eq!(stalled.role(s(1)), Role::Follower, "no progress, no count");
    assert_eq!(
        quorum_lost(&stalled),
        Some(vec![2]),
        "the step-down names the uncounted follower"
    );

    let first_window_only = leader_beside_a_follower_answering_as(
        Variant::Correct,
        0,
        true,
        true,
        |tick| tick < windows / 2,
        5 * windows,
    );
    assert_eq!(
        first_window_only.role(s(1)),
        Role::Follower,
        "progress does not carry over"
    );
    assert_eq!(quorum_lost(&first_window_only), Some(vec![2]));

    let silent =
        leader_beside_a_follower_answering_as(Variant::Correct, 0, true, false, every, 5 * windows);
    assert_eq!(
        silent.role(s(1)),
        Role::Follower,
        "progress alone is no answer"
    );
    assert_eq!(
        quorum_lost(&silent),
        Some(Vec::new()),
        "nothing answered, so nothing went uncounted"
    );

    let quarantined =
        leader_beside_a_follower_answering_as(Variant::Correct, 5, false, true, never, 5 * windows);
    assert_eq!(
        quarantined.role(s(1)),
        Role::Leader,
        "a quarantined follower answers from its store"
    );

    // The node's refused replica: a store of its own — so D-042's leader forgets
    // what it knew of the lost log — and nothing of this log in it, so D-049's rule
    // must see it. The two answers above differ from this one in exactly one field
    // each, and under the key this rule was written with, incarnation 0, this one
    // was the quarantined answer: counted, office kept, the hazard D-049 closed
    // reopened wherever a re-seed rebuilds a store before the replica serves.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    let refused_on_its_own_store =
        leader_beside_a_follower_answering_as(Variant::Correct, 5, true, true, never, 5 * windows);
    assert_eq!(
        refused_on_its_own_store.role(s(1)),
        Role::Follower,
        "a refused follower is refused whatever store it answers from"
    );
    assert_eq!(
        quorum_lost(&refused_on_its_own_store),
        Some(vec![2]),
        "the step-down names the follower whose rejection went uncounted"
    );
    let progressing_on_its_own_store =
        leader_beside_a_follower_answering_as(Variant::Correct, 5, true, true, every, 5 * windows);
    assert_eq!(
        progressing_on_its_own_store.role(s(1)),
        Role::Leader,
        "and counts beside re-seed progress, exactly as a store-less one does"
    );

    let as_built = leader_beside_a_follower_answering_as(
        Variant::RefusedCountsForQuorum,
        0,
        true,
        true,
        never,
        5 * windows,
    );
    assert_eq!(
        as_built.role(s(1)),
        Role::Leader,
        "the leader as built counts the rejections alone"
    );

    let never_counts = leader_beside_a_follower_answering_as(
        Variant::RefusedNeverCounts,
        0,
        true,
        true,
        every,
        5 * windows,
    );
    assert_eq!(
        never_counts.role(s(1)),
        Role::Follower,
        "the rejected alternative counts nothing"
    );
    assert_eq!(quorum_lost(&never_counts), Some(vec![2]));

    for cluster in [
        &progressing,
        &stalled,
        &first_window_only,
        &silent,
        &quarantined,
        &refused_on_its_own_store,
        &progressing_on_its_own_store,
        &as_built,
        &never_counts,
    ] {
        invariants::all(&cluster.events).unwrap();
    }
}

/// What the mark on the answer **is** (PROPOSED D-087): a quarantined server with
/// nothing of this log in it — and neither conjunct alone.
///
/// The test above steps the mark in by hand, as a parameter of the harness, so it
/// asserts what a *leader* does with an answer that carries it and nothing about
/// where such an answer comes from. [`Raft::refused`] is the other half, and it is
/// the half the node's re-seeded replicas actually run. Its entry claims both
/// conjuncts are necessary and neither sufficient; this is that claim, asserted.
///
/// - **The quarantine alone is not enough.** It is permanent (D-035, and durable),
///   and D-049 says in as many words that a re-seeded follower that has since been
///   caught up "counts as any follower does". So a quarantined server that has
///   landed something is not refused, whether it landed by an append or by an
///   install — the two ways the window closes, and the two last cases here.
/// - **The empty log alone is not enough.** A server with an empty log that was
///   never re-seeded is a fresh member, or one its leader has not yet reached: a
///   re-seed *ask* (RAFT.md §3), not a refusal. Marking its rejections would tell
///   every leader adding a member that the member holds nothing to commit with,
///   which is true and is not what the mark means.
/// - **And the mark is what the answer carries**, so the last part steps a
///   quarantined core with an empty log and reads the bit off its rejections: set
///   while it holds nothing, clear on the next rejection once one entry has landed.
///   That is [`Raft::refused`] reaching the wire, which the harness above cannot
///   see because it writes the bit itself.
///
/// Gate tier and no seeds: the predicate is a function of two fields, so a sweep
/// would add nothing to reading them.
// PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
#[test]
fn a_refused_server_is_a_quarantined_one_with_nothing_of_this_log_in_it() {
    let members = Configuration::of(&[s(1), s(2), s(3)]);
    let restored = |snap: (Index, Term), log: Vec<Entry>, quarantined: bool| {
        Raft::restore_compacted(
            s(2),
            members.clone(),
            config(Variant::Correct),
            3,
            7,
            None,
            snap.0,
            snap.1,
            None,
            log,
            quarantined,
        )
    };

    let fresh = Raft::new(s(2), members.clone(), config(Variant::Correct), 3);
    assert!(!fresh.quarantined());
    assert!(
        !fresh.refused(),
        "an empty log alone is a fresh server, not a refused one"
    );

    let lost_it_all = restored((0, 0), Vec::new(), true);
    assert!(
        lost_it_all.refused(),
        "a re-seeded store with nothing of this log in it is what the mark means"
    );

    let appended_to = restored((0, 0), log_of(&[7]), true);
    assert!(appended_to.quarantined());
    assert!(
        !appended_to.refused(),
        "one entry landed: the quarantine outlives the refusal, and D-049 counts \
         this follower as any follower"
    );

    let installed_into = restored((5, 7), Vec::new(), true);
    assert!(installed_into.quarantined());
    assert!(
        !installed_into.refused(),
        "an install landed: the window closes the same way, with an empty log"
    );

    // The bit on the wire, off the same core: a rejection while it holds nothing
    // carries the mark, and the next rejection after an entry lands does not.
    let mut core = restored((0, 0), Vec::new(), true);
    let answer = |core: &mut Raft, prev_index: Index, entries: Vec<Entry>| {
        core.step(Input::Message {
            now: 0,
            from: s(1),
            message: Message::AppendEntries {
                term: 7,
                prev_index,
                // The consistency check reads the entry before `entries`, and an
                // empty log's is (0, 0).
                prev_term: if prev_index == 0 { 0 } else { 7 },
                entries,
                commit: 0,
                sent: 0,
                settled: false,
            },
        })
        .iter()
        .find_map(|o| match o {
            Output::Send {
                message:
                    Message::AppendEntriesResponse {
                        success, refused, ..
                    },
                ..
            } => Some((*success, *refused)),
            _ => None,
        })
        .expect("a follower answers every AppendEntries")
    };
    assert_eq!(
        answer(&mut core, 3, Vec::new()),
        (false, true),
        "the rejection of a server holding nothing of the log carries the mark"
    );
    assert_eq!(
        answer(&mut core, 0, log_of(&[7])),
        (true, false),
        "and the entry the leader reached back to fits"
    );
    assert!(!core.refused(), "which closes the window");
    assert_eq!(
        answer(&mut core, 3, Vec::new()),
        (false, false),
        "so the next rejection carries no mark, though the quarantine stands"
    );
    assert!(core.quarantined());
}

/// The vote rule behind the lease (RAFT.md §1, thesis §6.4.1): a follower that has
/// heard from its leader within the minimum election timeout ignores a vote
/// request, term and all; once it has not, it grants one.
#[test]
fn a_follower_that_heard_from_its_leader_ignores_a_vote_request() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    cluster.settle();
    let term = cluster.term(s(2));
    let request = Message::RequestVote {
        term: term + 1,
        last_index: cluster.log(s(2)).len() as Index,
        last_term: term,
        transfer: false,
        asker: None,
    };
    cluster.step(
        s(2),
        Input::Message {
            now: 0,
            from: s(3),
            message: request.clone(),
        },
    );
    assert_eq!(cluster.term(s(2)), term, "the term did not move");
    assert!(cluster.inbox.is_empty(), "nothing was answered");
    assert!(cluster.events.iter().any(|e| matches!(
        e,
        TraceEvent::RaftVote {
            server: 2,
            granted: false,
            pre: false,
            ..
        }
    )));
    // The leader goes quiet for the minimum timeout.
    cluster.cut = vec![(s(1), s(2))];
    let min = cluster.cores[&s(2)].config().election_ticks.0;
    cluster.tick(s(2), min);
    cluster.inbox.clear();
    cluster.step(
        s(2),
        Input::Message {
            now: 0,
            from: s(3),
            message: request,
        },
    );
    assert_eq!(cluster.term(s(2)), term + 1);
    assert!(cluster.events.iter().any(|e| matches!(
        e,
        TraceEvent::RaftVote {
            server: 2,
            granted: true,
            pre: false,
            ..
        }
    )));
}

/// Leadership transfer (thesis §3.10): the leader sends TimeoutNow to a follower
/// whose log matches its own, the follower starts an election without a pre-vote,
/// its vote requests carry the leader's wish, and followers that heard from the
/// old leader vote anyway; the old leader steps down on the higher term.
#[test]
fn leadership_transfer_makes_the_target_leader_without_a_pre_vote() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    cluster.propose(s(1), "x");
    cluster.settle();
    let term = cluster.term(s(1));
    let out = cluster.step(s(1), Input::Transfer(s(2)));
    assert!(
        out.iter().any(
            |o| matches!(o, Output::Send { to, message: Message::TimeoutNow { .. } } if *to == s(2))
        ),
        "TimeoutNow went to the caught-up follower: {out:?}"
    );
    cluster.settle();
    assert_eq!(cluster.role(s(2)), Role::Leader);
    assert_eq!(cluster.term(s(2)), term + 1);
    assert_eq!(cluster.role(s(1)), Role::Follower);
    let pre_votes = cluster
        .events
        .iter()
        .filter(|e| matches!(e, TraceEvent::RaftVote { pre: true, term: t, .. } if *t == term + 1))
        .count();
    assert_eq!(pre_votes, 0, "no pre-vote round for a transfer");
    assert!(cluster.events.iter().any(|e| matches!(
        e,
        TraceEvent::RaftTransfer {
            server: 1,
            to: 2,
            ..
        }
    )));
    assert!(
        cluster.events.iter().any(|e| matches!(e, TraceEvent::RaftVote { server: 3, granted: true, pre: false, term: t, .. } if *t == term + 1)),
        "server 3 voted although it had heard from server 1"
    );
}

/// A leader says that it hands over from the moment it is asked until its term ends. It says so
/// while the server that is to lead lacks an entry. Once `TimeoutNow` has left it goes on saying
/// so, since nothing tells it that nobody took over. In a later term it says so no more.
// D-246
#[test]
fn a_leader_says_that_it_hands_over_until_its_term_ends() {
    let members = [s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    let term = cluster.term(s(1));
    let says = |cluster: &Cluster| cluster.cores[&s(1)].handing_over();
    let asked = |cluster: &Cluster| {
        let to_two = |e: &TraceEvent| matches!(e, TraceEvent::RaftTransfer { to: 2, .. });
        cluster.events.iter().any(to_two)
    };
    cluster.isolate(s(2), &members);
    cluster.propose(s(1), "x");
    cluster.settle();
    assert!(!says(&cluster), "nobody has asked it");
    cluster.step(s(1), Input::Transfer(s(2)));
    cluster.settle();
    assert!(!asked(&cluster), "server 2 lacks the entry");
    assert!(says(&cluster), "it waits for server 2");

    // Server 2 gets the entry, and `TimeoutNow` is lost on its way.
    cluster.heal();
    let beat = cluster.cores[&s(1)].config().heartbeat_ticks;
    for _ in 0..3 {
        cluster.tick(s(1), beat);
        while !cluster.inbox.is_empty() {
            cluster.deliver_where(|_, _, message| !matches!(message, Message::TimeoutNow { .. }));
        }
    }
    assert!(asked(&cluster), "server 2 has the entry");
    assert_eq!(cluster.role(s(1)), Role::Leader);
    assert_eq!(cluster.term(s(1)), term);
    assert!(says(&cluster), "nothing tells it that nobody took over");

    cluster.elect(s(2));
    assert_eq!(cluster.role(s(1)), Role::Follower);
    assert!(!says(&cluster), "it leads no more");
    cluster.elect(s(1));
    assert!(cluster.term(s(1)) > term);
    assert!(!says(&cluster), "nobody has asked it in this term");
}

// A leader refuses a read it can never confirm (RAFT.md §1, the owner's ruling in D-129).
// Each answer below is written by hand, as the check-quorum tests above write theirs,
// because each differs from the next in the one field the rule reads.

/// A leader of three with its no-op and a write committed and applied, no message in
/// flight and no lease: the guard trusts a follower only from its second window.
// D-129
fn reading_leader(variants: impl Into<Variants>) -> Cluster {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(variants), &[]);
    cluster.elect(s(1));
    cluster.propose(s(1), "x");
    cluster.settle();
    let commit = cluster.commit(s(1));
    cluster.step(s(1), Input::Applied(commit));
    assert!(!cluster.cores[&s(1)].lease_holds(cluster.now));
    cluster
}

/// What a follower says of an AppendEntries that left it holding everything the
/// leader has: a success from `incarnation`'s store with `echo`. A follower that echoes 0
/// is a quarantined one, on a store that a re-seed built, and here nobody has told that
/// store yet that its loss is settled (D-212).
// D-129
fn answered(cluster: &mut Cluster, from: ServerId, echo: u64, incarnation: u64) -> Vec<Output> {
    holds_all(cluster, from, echo, incarnation, echo == 0)
}

/// [`answered`], with the re-seeded mark as the caller says.
// D-212
fn holds_all(
    cluster: &mut Cluster,
    from: ServerId,
    echo: u64,
    incarnation: u64,
    reseeded: bool,
) -> Vec<Output> {
    let term = cluster.term(s(1));
    let now = cluster.local_clock(s(1));
    let match_index = cluster.log(s(1)).last().map_or(0, |entry| entry.index);
    cluster.step(
        s(1),
        Input::Message {
            from,
            now,
            message: Message::AppendEntriesResponse {
                term,
                success: true,
                prev_index: match_index,
                match_index,
                hint: 0,
                echo,
                local: 0,
                incarnation,
                refused: false,
                reseeded,
            },
        },
    )
}

/// What a refused server says of every AppendEntries (RAFT.md §3): a rejection, an echo of
/// 0, a hint of 1, the refused mark, and the re-seeded one (D-212). A placeholder says the
/// same, the last mark only where its node's engine is a re-seed's.
// D-129
fn answered_refused(cluster: &mut Cluster, from: ServerId) -> Vec<Output> {
    let term = cluster.term(s(1));
    let now = cluster.local_clock(s(1));
    let prev_index = cluster.log(s(1)).last().map_or(0, |entry| entry.index);
    cluster.step(
        s(1),
        Input::Message {
            from,
            now,
            message: Message::AppendEntriesResponse {
                term,
                success: false,
                prev_index,
                match_index: 0,
                hint: 1,
                echo: 0,
                local: 0,
                incarnation: 0,
                refused: true,
                reseeded: true,
            },
        },
    )
}

/// A read at the harness's clock.
// D-129
fn read(cluster: &mut Cluster, id: u64) -> Vec<Output> {
    let now = cluster.local_clock(s(1));
    cluster.step(
        s(1),
        Input::Read {
            id,
            now,
            by_lease: true,
        },
    )
}

/// Whether the step refused the read, naming nobody.
// D-129
fn refused(outputs: &[Output]) -> bool {
    outputs
        .iter()
        .any(|output| matches!(output, Output::Rejected { leader: None }))
}

/// The leader's changes of side, as the trace says them: confirmable, follower, dropped.
// D-129
fn sides(cluster: &Cluster) -> Vec<(bool, u64, u64)> {
    cluster
        .events
        .iter()
        .filter_map(|event| match event {
            TraceEvent::RaftReadsConfirmable {
                server: 1,
                confirmable,
                follower,
                dropped,
                ..
            } => Some((*confirmable, *follower, *dropped)),
            _ => None,
        })
        .collect()
}

/// The ruling itself, on the shape seeds 128 and 643 of `sim/shard.rs` reached: both
/// followers' latest answers echo 0. The read is refused with **no** leader, at the step:
/// no registration, no round. Naming itself would send a hint-following client straight
/// back with no sleep. Writes still commit and check quorum still holds, which is what
/// D-035's asymmetry leaves standing, and that is the state nothing else ends.
///
/// The two stores went one after the other, with each loss settled before the next (D-212):
/// server 3 holds server 2's fence when its own store goes, and server 2, which counts from
/// then on, takes server 3's. Two losses that no leader has settled leave a group which
/// commits nothing either.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn a_leader_refuses_a_read_it_can_never_confirm_and_names_nobody() {
    let mut cluster = reading_leader(Variant::Correct);
    answered(&mut cluster, s(2), 0, 0);
    assert_eq!(
        sides(&cluster),
        Vec::new(),
        "one follower left is a majority"
    );
    let echo = cluster.local_clock(s(1));
    answered(&mut cluster, s(3), echo, 0);
    answered(&mut cluster, s(3), 0, 0);
    assert_eq!(
        sides(&cluster),
        vec![(false, 3, 0)],
        "the second one shows it"
    );
    answered(&mut cluster, s(2), 0, 0);
    let last = cluster.log(s(1)).last().map_or(0, |entry| entry.index);
    assert_eq!(cluster.commit(s(1)), last, "both fences are committed");

    cluster.inbox.clear();
    let out = read(&mut cluster, 1);
    assert!(refused(&out), "the read is refused, naming nobody: {out:?}");
    assert!(
        !out.iter().any(|o| matches!(o, Output::Send { .. })),
        "a read no round can confirm starts no round: {out:?}"
    );
    assert!(
        cluster
            .events
            .iter()
            .any(|event| matches!(event, TraceEvent::RaftReadRefused { server: 1, .. })),
        "the refusal is traced: it is the only thing a client of the node sees of it"
    );

    // Writes commit through the same two followers.
    let before = cluster.commit(s(1));
    cluster.propose(s(1), "y");
    cluster.inbox.clear();
    answered(&mut cluster, s(2), 0, 0);
    assert!(
        cluster.commit(s(1)) > before,
        "quarantined acks still commit"
    );

    // And nothing ends it: check quorum counts them, for as many windows as we care to
    // run, and every read in it is refused the same way.
    let windows = 5 * cluster.cores[&s(1)].config().election_ticks.0;
    for tick in 0..windows {
        cluster.tick(s(1), 1);
        cluster.inbox.clear();
        answered(&mut cluster, s(2), 0, 0);
        answered(&mut cluster, s(3), 0, 0);
        assert!(refused(&read(&mut cluster, 100 + tick)), "tick {tick}");
    }
    assert_eq!(cluster.role(s(1)), Role::Leader);
    assert_eq!(sides(&cluster).len(), 1, "one change of side, traced once");
    assert!(cluster.reads.is_empty(), "nothing was served");
    assert!(
        cluster.dropped.is_empty(),
        "nothing was ever registered to drop"
    );
    invariants::all(&cluster.events).unwrap();
}

/// A crashed, partitioned or silent follower counts as able: that transient is what D-076
/// measured its bound over, and a follower that has said nothing has not said it never
/// will. The read waits on it. The moment its first answer says otherwise the read is
/// dropped, which is what stops the reads registered between the second follower's crash
/// and its first answer after it from waiting for ever (three of them on `sim/shard.rs`'s
/// seed 128).
// D-129: a leader refuses a read it can never confirm.
#[test]
fn a_silent_follower_counts_as_able_until_an_answer_says_otherwise() {
    let mut cluster = reading_leader(Variant::Correct);
    answered(&mut cluster, s(2), 0, 0);
    // Server 3 is down. It answered before, without an echo of 0, and it answers no more.
    cluster.down.push(s(3));
    cluster.inbox.clear();
    let out = read(&mut cluster, 1);
    assert!(
        !refused(&out),
        "the silent follower may yet answer: {out:?}"
    );
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::Send {
                message: Message::AppendEntries { .. },
                ..
            }
        )),
        "a round starts as for any read: {out:?}"
    );
    cluster.inbox.clear();
    let out = read(&mut cluster, 2);
    assert!(!refused(&out));
    assert!(cluster.dropped.is_empty());

    // It comes back quarantined.
    cluster.down.clear();
    answered(&mut cluster, s(3), 0, 0);
    assert_eq!(
        cluster.dropped,
        vec![(s(1), 1), (s(1), 2)],
        "both reads waiting on it are dropped at the answer that shows it"
    );
    assert_eq!(sides(&cluster), vec![(false, 3, 2)]);
    assert!(refused(&read(&mut cluster, 3)), "and the next is refused");
}

/// The flag is about the latest answer. Any other echo clears it, whoever sends it and
/// however it answered, and the leader confirms again by that follower's round.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn an_echo_that_is_not_zero_makes_a_follower_able_again() {
    let mut cluster = reading_leader(Variant::Correct);
    answered(&mut cluster, s(2), 0, 0);
    answered(&mut cluster, s(3), 0, 0);
    assert!(refused(&read(&mut cluster, 1)));
    cluster.inbox.clear();

    let echo = cluster.local_clock(s(1));
    answered(&mut cluster, s(3), echo, 0);
    assert_eq!(sides(&cluster), vec![(false, 3, 0), (true, 3, 0)]);
    cluster.now += 1_000_000;

    let out = read(&mut cluster, 2);
    assert!(!refused(&out), "it can confirm again: {out:?}");
    cluster.inbox.clear();
    cluster.now += 1_000_000;
    let echo = cluster.local_clock(s(1));
    answered(&mut cluster, s(3), echo, 0);
    assert!(
        cluster
            .reads
            .iter()
            .any(|(_, id, _, lease)| *id == 2 && !*lease),
        "served by that follower's round: {:?}",
        cluster.reads
    );
}

/// A new store forgets what the old one said (D-042). On an AppendEntries answer the answer
/// itself decides straight after, so an install's answer is the case the reset is for: it
/// carries an incarnation and no echo, and the follower counts as able until it next answers.
///
/// The install is a change of side like an answer's and is traced like one (#198's
/// review, B1): `sides()` below is the whole sequence, and the install's `true` is the
/// third assertion's second element. Without the call in `on_snapshot_installed` the
/// able window is invisible in both directions — the `true` goes untraced, and because
/// `reads_confirmable` is then left stale at `false` the next echo of 0 can find
/// `confirmable == self.reads_confirmable` and return early too, so neither edge of the
/// window is in the trace. The install drops nothing, which is the other half of the
/// claim: it only ever clears `echoed_zero`, so the able set only widens.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn a_new_incarnation_forgets_what_the_old_store_said() {
    let mut cluster = reading_leader(Variant::Correct);
    answered(&mut cluster, s(2), 0, 0);
    answered(&mut cluster, s(3), 0, 0);
    assert!(refused(&read(&mut cluster, 1)));
    assert_eq!(
        sides(&cluster),
        vec![(false, 3, 0)],
        "server 2's answer left a majority, server 3's did not; the refused read \
         registered nothing to drop"
    );

    let index = cluster.commit(s(1));
    cluster.step(
        s(1),
        Input::SnapshotInstalled {
            to: s(3),
            index,
            incarnation: 9,
        },
    );
    assert_eq!(
        sides(&cluster),
        vec![(false, 3, 0), (true, 3, 0)],
        "the install is traced as the answer was: it can confirm again, and the able \
         window is visible in the trace"
    );
    assert!(
        cluster.dropped.is_empty(),
        "an install only widens what can confirm, so it drops nothing: {:?}",
        cluster.dropped
    );
    cluster.inbox.clear();
    let out = read(&mut cluster, 2);
    assert!(!refused(&out), "a store nobody has heard from yet: {out:?}");

    // A re-seed's store answers quarantined, so it is back where it was.
    answered(&mut cluster, s(3), 0, 9);
    assert_eq!(cluster.dropped, vec![(s(1), 2)]);
    assert!(refused(&read(&mut cluster, 3)));

    // A store with a new number answers, and promises.
    cluster.inbox.clear();
    let echo = cluster.local_clock(s(1));
    answered(&mut cluster, s(3), echo, 11);
    let out = read(&mut cluster, 4);
    assert!(
        !refused(&out),
        "the store with a new number can confirm: {out:?}"
    );
    assert_eq!(
        sides(&cluster),
        vec![(false, 3, 0), (true, 3, 0), (false, 3, 1), (true, 3, 0)],
        "every edge of the window is traced: refused, the install, quarantined again \
         with read 2 dropped, and the store with a new number"
    );
}

/// A refused server's answer counts the same as a quarantined one's, which is the decision
/// D-129 records: its store is on its way to the quarantine, which is for good, so
/// the read was never going to be confirmed through it; a stream to it can stall for as
/// long as the leader's other follower keeps it in office; and a registration that waits
/// out a re-seed is the leak over again. A placeholder answers the same bytes. It alone can
/// later confirm, and an install's answer and its next echo say so when it does.
// D-129: a refused follower's echo of 0 counts as a quarantined one's.
#[test]
fn a_refused_followers_echo_of_zero_counts_as_a_quarantined_ones() {
    let mut both = reading_leader(Variant::Correct);
    answered_refused(&mut both, s(2));
    answered_refused(&mut both, s(3));
    assert!(refused(&read(&mut both, 1)), "two refused");

    let mut mixed = reading_leader(Variant::Correct);
    answered(&mut mixed, s(2), 0, 0);
    answered_refused(&mut mixed, s(3));
    assert!(
        refused(&read(&mut mixed, 1)),
        "one of each: D-035's seed 60"
    );

    let mut one = reading_leader(Variant::Correct);
    answered_refused(&mut one, s(2));
    assert!(
        !refused(&read(&mut one, 1)),
        "one refused leaves a majority"
    );
}

/// What the drop leaves: a read the lease or a majority confirmed waits only for its
/// state, and a read whose acknowledgements still make a majority was sent back while it
/// was this leader's to confirm. Only a read no round can confirm goes.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn the_drop_takes_only_a_read_no_round_can_confirm() {
    // Unapplied, so a confirmed read has something to wait for.
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.elect(s(1));
    cluster.propose(s(1), "x");
    cluster.settle();
    cluster.inbox.clear();

    // Read 1 is confirmed by server 2's round and waits to be applied.
    cluster.now += 1_000_000;
    read(&mut cluster, 1);
    cluster.inbox.clear();
    cluster.now += 1_000_000;
    let echo = cluster.local_clock(s(1));
    answered(&mut cluster, s(2), echo, 0);

    // Read 2 has nothing behind it.
    cluster.now += 1_000_000;
    read(&mut cluster, 2);
    cluster.inbox.clear();

    // Both followers now say they never will.
    answered(&mut cluster, s(2), 0, 0);
    assert!(cluster.dropped.is_empty(), "server 3 may yet answer");
    answered(&mut cluster, s(3), 0, 0);
    assert_eq!(
        cluster.dropped,
        vec![(s(1), 2)],
        "only the read with nothing behind it"
    );
    assert!(
        cluster.reads.is_empty(),
        "the confirmed read waits for its state"
    );
    let commit = cluster.commit(s(1));
    cluster.step(s(1), Input::Applied(commit));
    assert_eq!(
        cluster.reads.len(),
        1,
        "and has it now: {:?}",
        cluster.reads
    );
    assert_eq!(cluster.reads[0].1, 1);

    // A read with an acknowledgement behind it and its leader's no-op not committed yet,
    // so nothing has confirmed it: a leader nothing else has answered.
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.block_appends(s(1), &members);
    cluster.elect(s(1));
    cluster.inbox.clear();
    read(&mut cluster, 1);
    cluster.inbox.clear();
    cluster.now += 1_000_000;
    // Server 3 answers as a node that never had the range, and lost no store. Server 2 loses
    // its own after it has confirmed read 1.
    let rejection = |cluster: &mut Cluster, from: ServerId, echo: u64| {
        let term = cluster.term(s(1));
        let now = cluster.local_clock(s(1));
        cluster.step(
            s(1),
            Input::Message {
                from,
                now,
                message: Message::AppendEntriesResponse {
                    term,
                    success: false,
                    prev_index: 0,
                    match_index: 0,
                    hint: 1,
                    echo,
                    local: 0,
                    incarnation: 0,
                    refused: false,
                    reseeded: echo == 0 && from == s(2),
                },
            },
        );
    };
    let echo = cluster.local_clock(s(1));
    rejection(&mut cluster, s(2), echo);
    read(&mut cluster, 2);
    cluster.inbox.clear();
    rejection(&mut cluster, s(2), 0);
    rejection(&mut cluster, s(3), 0);
    assert_eq!(
        cluster.dropped,
        vec![(s(1), 2)],
        "server 2 confirmed read 1 while it could, and only the no-op stands in its way"
    );
    // Commit the no-op, and server 2's fence with it, through server 3 (D-212).
    holds_all(&mut cluster, s(3), 0, 0, false);
    let commit = cluster.commit(s(1));
    assert!(commit >= 1);
    cluster.step(s(1), Input::Applied(commit));
    assert_eq!(cluster.reads.len(), 1, "served: {:?}", cluster.reads);
    assert_eq!(cluster.reads[0].1, 1);
    assert!(!cluster.reads[0].3, "by the round it had, and not a lease");
}

/// While a change is joint each voter set is counted, as for every other majority (thesis
/// §4.3): one merged majority of the union would keep a read neither set can confirm.
/// A leader outside `C_new` counts nothing for itself there.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn while_joint_each_voter_set_must_be_able_to_confirm() {
    let joint = |new: &[u64]| {
        let cfg = config(Variant::Correct);
        let members = five();
        let mut cluster = Cluster::new(&members, &cfg, &[]);
        let membership = Configuration {
            voters: vec![s(1), s(2), s(3)],
            new_voters: Some(new.iter().map(|&n| s(n)).collect()),
            ..Configuration::default()
        };
        for &id in &members {
            cluster.cores.insert(
                id,
                Raft::restore(
                    id,
                    membership.clone(),
                    cfg.clone(),
                    id.0 * 7919,
                    0,
                    None,
                    Vec::new(),
                ),
            );
        }
        cluster.elect(s(1));
        cluster.inbox.clear();
        cluster
    };
    let with = |cluster: &mut Cluster, quiet: &[u64]| {
        for &n in quiet {
            answered(cluster, s(n), 0, 0);
        }
        cluster.inbox.clear();
        refused(&read(cluster, 1))
    };

    // C_old's two others: three of the five remain, and a merged count would keep the
    // read, with no majority of C_old behind it.
    assert!(with(&mut joint(&[1, 4, 5]), &[2, 3]));
    // C_new's two others.
    assert!(with(&mut joint(&[1, 4, 5]), &[4, 5]));
    // One of each leaves a majority of both.
    assert!(!with(&mut joint(&[1, 4, 5]), &[2, 4]));
    // The leader outside C_new: {2, 3, 4} with server 1 leading. Server 2 alone of it
    // is one of three, and the leader is no help.
    assert!(with(&mut joint(&[2, 3, 4]), &[3, 4]));
    assert!(!with(&mut joint(&[2, 3, 4]), &[4]));
}

/// A lease read is confirmed by promises already made, whatever a follower has said since:
/// the rule refuses non-lease reads, and a read the lease covers is served. Once the lease
/// has run out, it is refused like any other.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn a_lease_still_serves_until_it_runs_out() {
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    leader_with_lease(&mut cluster, s(1));
    let lease_end = cluster.cores[&s(1)].lease_end();
    assert!(lease_end > cluster.now);
    answered(&mut cluster, s(2), 0, 0);
    answered(&mut cluster, s(3), 0, 0);
    let out = read(&mut cluster, 1);
    assert!(
        out.iter().any(|o| matches!(
            o,
            Output::ReadReady {
                id: 1,
                lease: true,
                ..
            }
        )),
        "served by the lease: {out:?}"
    );
    cluster.down = vec![s(2), s(3)];
    while cluster.now < lease_end {
        cluster.tick(s(1), 1);
    }
    assert!(refused(&read(&mut cluster, 2)), "and then refused");
}

/// A new term starts over: no follower has said anything to this leader yet, so all count
/// as able until they answer it (RAFT.md §1), and its first answers settle it.
// D-129: a leader refuses a read it can never confirm.
#[test]
fn a_new_leader_starts_with_every_follower_able() {
    // A leader nothing has answered: its AppendEntries go nowhere and its votes came in.
    let members = vec![s(1), s(2), s(3)];
    let mut cluster = Cluster::new(&members, &config(Variant::Correct), &[]);
    cluster.block_appends(s(1), &members);
    cluster.elect(s(1));
    cluster.inbox.clear();
    let out = read(&mut cluster, 1);
    assert!(!refused(&out), "nobody has said they never will: {out:?}");
    answered(&mut cluster, s(2), 0, 0);
    answered(&mut cluster, s(3), 0, 0);
    assert_eq!(cluster.dropped, vec![(s(1), 1)]);

    let mut cluster = reading_leader(Variant::Correct);
    answered(&mut cluster, s(2), 0, 0);
    answered(&mut cluster, s(3), 0, 0);
    assert!(refused(&read(&mut cluster, 1)));

    // Deposed and elected again by servers that answer properly.
    let term = cluster.term(s(1));
    let now = cluster.local_clock(s(1));
    cluster.step(
        s(1),
        Input::Message {
            from: s(2),
            now,
            message: Message::RequestVoteResponse {
                term: term + 1,
                granted: false,
                asker: None,
            },
        },
    );
    assert_eq!(cluster.role(s(1)), Role::Follower);
    cluster.inbox.clear();
    cluster.elect(s(1));
    assert_eq!(
        sides(&cluster),
        vec![(false, 3, 0)],
        "taking office is no change of side to trace"
    );
    cluster.inbox.clear();
    assert!(
        !refused(&read(&mut cluster, 2)),
        "every follower able again"
    );
}

/// The variant is the leader as it was: the same state, traced, and the read kept. It is
/// what the bound on the node has to catch (`sim/tests/reseed.rs`).
// D-129: a leader refuses a read it can never confirm.
#[test]
fn the_variant_keeps_the_read_it_can_never_confirm() {
    let mut cluster = reading_leader(Variant::UnconfirmableReadKept);
    answered(&mut cluster, s(2), 0, 0);
    answered(&mut cluster, s(3), 0, 0);
    assert_eq!(
        sides(&cluster),
        vec![(false, 3, 0)],
        "the state is the same"
    );
    for id in 0..20 {
        cluster.inbox.clear();
        assert!(!refused(&read(&mut cluster, id)), "read {id} is kept");
        answered(&mut cluster, s(2), 0, 0);
        answered(&mut cluster, s(3), 0, 0);
    }
    assert!(cluster.dropped.is_empty(), "and never dropped");
    assert!(cluster.reads.is_empty(), "and never served");
}
