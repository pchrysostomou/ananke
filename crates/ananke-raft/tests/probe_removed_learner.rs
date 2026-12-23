//! A verifier's probe on real cores: a leader that is suspended with a learner's true answer
//! on the wire, the learner's replica removed meanwhile and made again by the next leader's
//! move, and check 13 on what they trace. No core has a bug. No node of this tree removes a
//! replica, so the removal and the creation are written by hand, as SHARD.md §8 has them.

use std::collections::BTreeMap;

use ananke_env::{RangeCause, RangeRemovedCause, RecoveredAs, TraceEvent};
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, ServerId};
use bytes::Bytes;

fn s(n: u64) -> ServerId {
    ServerId(n)
}

fn ids(ns: &[u64]) -> Vec<ServerId> {
    ns.iter().copied().map(ServerId).collect()
}

fn config() -> RaftConfig {
    RaftConfig {
        election_ticks: (10, 20),
        heartbeat_ticks: 2,
        max_batch: 1,
        max_inflight: 8,
        ..RaftConfig::default()
    }
}

struct Group {
    cores: BTreeMap<u64, Raft>,
    wire: Vec<(u64, u64, Message)>,
    traced: Vec<(u64, TraceEvent)>,
}

impl Group {
    fn new() -> Self {
        let core = |id: u64, voters: &[u64]| {
            let membership = if voters.is_empty() {
                Configuration::default()
            } else {
                Configuration::of(&ids(voters))
            };
            Raft::restore(s(id), membership, config(), id * 7919, 0, None, vec![])
        };
        Self {
            cores: [
                (1, core(1, &[1, 2, 3])),
                (2, core(2, &[1, 2, 3])),
                (3, core(3, &[1, 2, 3])),
                (4, core(4, &[])),
            ]
            .into(),
            wire: Vec::new(),
            traced: Vec::new(),
        }
    }

    fn step(&mut self, id: u64, input: Input) -> bool {
        let outputs = self.cores.get_mut(&id).expect("a member").step(input);
        let mut refused = false;
        for output in outputs {
            match output {
                Output::Send { to, message } => self.wire.push((id, to.0, message)),
                Output::Trace(event) => self.traced.push((id, event)),
                Output::Rejected { .. } => refused = true,
                _ => {}
            }
        }
        !refused
    }

    /// Delivers what `allow` lets through until nothing of it is in flight; the rest waits, in
    /// the order it was sent.
    fn settle(&mut self, allow: impl Fn(u64, u64, &Message) -> bool) {
        loop {
            let Some(at) = self
                .wire
                .iter()
                .position(|(from, to, m)| allow(*from, *to, m))
            else {
                return;
            };
            let (from, to, message) = self.wire.remove(at);
            let input = Input::Message {
                from: s(from),
                message,
                now: 0,
            };
            self.step(to, input);
        }
    }

    fn elect(&mut self, id: u64, others: &[u64], allow: impl Fn(u64, u64, &Message) -> bool) {
        // Their timers age past the minimum, and what they send meanwhile is lost.
        let before = self.wire.len();
        for other in others {
            for _ in 0..config().election_ticks.0 {
                self.step(*other, Input::Tick);
            }
        }
        self.wire.truncate(before);
        for _ in 0..200 {
            self.step(id, Input::Tick);
            self.settle(&allow);
            if self.cores[&id].role() == Role::Leader {
                return;
            }
        }
        panic!("{id} was not elected");
    }

    fn applied(&mut self, id: u64) {
        let commit = self.cores[&id].commit();
        self.step(id, Input::Applied(commit));
    }

    fn verdict(&self) -> (Result<(), String>, Result<(), String>) {
        let mut checker = Checker::for_membership(3, config().election_ticks.0);
        checker.extend(self.traced.iter().map(|(on, e)| Traced::new(Some(*on), e)));
        (checker.incoming_voters(), checker.verdict())
    }
}

/// Node 1 takes node 4 on as a learner. Node 4 takes the whole log and answers. The last
/// answers stay on the wire, behind a node 1 that stands still from here on: no tick and no
/// message reaches it. Returns the round's target.
fn an_answer_on_the_wire(group: &mut Group) -> u64 {
    group.elect(1, &[2, 3], |_, _, _| true);
    group.settle(|_, _, _| true);
    for id in 1..=3 {
        group.applied(id);
    }
    assert!(group.step(1, Input::Change(ids(&[1, 2, 4]))));
    let target = group.cores[&1].last_index();
    group.settle(|from, to, message| {
        let last = matches!(message, Message::AppendEntriesResponse {
            success: true, match_index, .. } if *match_index >= target);
        !(from == 4 && to == 1 && last)
    });
    assert!(group.cores[&4].last_index() >= target, "node 4 holds it");
    assert!(
        group
            .wire
            .iter()
            .any(|(from, to, _)| (*from, *to) == (4, 1))
    );
    target
}

/// Node 1 goes on. The first thing in its queue is node 4's answer.
fn node_1_goes_on(group: &mut Group) {
    assert_eq!(group.cores[&1].role(), Role::Leader);
    let at = group
        .wire
        .iter()
        .position(|(from, to, _)| (*from, *to) == (4, 1))
        .expect("the answer");
    let (_, _, message) = group.wire.remove(at);
    let input = Input::Message {
        from: s(4),
        message,
        now: 0,
    };
    group.step(1, input);
    let joint = group.traced.iter().any(|(on, event)| {
        *on == 1
            && matches!(event, TraceEvent::RaftConfig { joint: true, new, .. } if new == &[1, 2, 4])
    });
    assert!(joint, "node 1 ended the round and appended its joint entry");
}

#[test]
fn probe_the_learner_heard_the_later_term() {
    let mut group = Group::new();
    let target = an_answer_on_the_wire(&mut group);
    let among = |from: u64, to: u64, _: &Message| from != 1 && to != 1;
    group.elect(2, &[3], among);
    group.settle(among);
    group.applied(2);
    assert!(group.step(2, Input::Change(ids(&[1, 2, 4]))));
    group.settle(among);
    println!(
        "PROBE node 4 went from term 1, where it held {target}, to term {}",
        group.cores[&4].term()
    );
    node_1_goes_on(&mut group);
    println!("PROBE it went on: check 13 says {:?}", group.verdict());
}

#[test]
fn probe_the_learners_replica_was_removed_and_made_again() {
    let mut group = Group::new();
    let target = an_answer_on_the_wire(&mut group);
    let among = |from: u64, to: u64, _: &Message| from != 1 && to != 1;
    group.elect(2, &[3], among);
    group.settle(among);
    group.applied(2);
    let range = group.cores[&4].config().range;
    println!(
        "PROBE node 2 leads term {}; node 4 is at term {} and holds {} of the target {target}",
        group.cores[&2].term(),
        group.cores[&4].term(),
        group.cores[&4].last_index()
    );
    // Node 2's configuration leaves node 4 out and always did, so node 4 hears nothing, asks,
    // and lets its replica go.
    let gone = TraceEvent::RangeRemoved {
        range,
        generation: 1,
        incarnation: 7,
        cause: RangeRemovedCause::Collected,
    };
    group.traced.push((4, gone));
    // The next move puts one there again, from node 2's snapshot.
    assert!(group.step(2, Input::Change(ids(&[1, 2, 4]))));
    let (floor, term) = (group.cores[&2].commit(), group.cores[&2].term());
    let voters = Configuration::of(&ids(&[1, 2, 3]));
    let floor_term = group.cores[&2].term_at(floor).expect("node 2 holds it");
    let made = Raft::restore_compacted(
        s(4),
        Configuration::default(),
        config(),
        4242,
        term,
        None,
        floor,
        floor_term,
        Some(voters),
        vec![],
        false,
    );
    group.cores.insert(4, made);
    for event in [
        TraceEvent::RangeCreated {
            range,
            cause: RangeCause::Snapshot,
            parent: None,
            start: Bytes::from_static(b""),
            end: Bytes::from_static(b"\xff"),
            generation: 1,
            voters: vec![1, 2, 3],
            floor_index: floor,
            floor_term,
            incarnation: 8,
        },
        TraceEvent::RaftRecovered {
            server: 4,
            range,
            term,
            applied: floor,
            last_index: floor,
            incarnation: 8,
            state: RecoveredAs::Neither,
        },
        TraceEvent::RaftTerm {
            server: 4,
            range,
            term,
            role: "follower",
            received: None,
        },
    ] {
        group.traced.push((4, event));
    }
    node_1_goes_on(&mut group);
    println!(
        "PROBE removed and made again: check 13 says {:?}",
        group.verdict()
    );
}
