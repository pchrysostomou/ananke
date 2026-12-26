//! A leader that hands over takes no new write (thesis §3.10, RAFT.md §1), against the core
//! alone: from the operator's request on, for one minimum election timeout by its own ticks.
// D-NNN: a leader takes no new write while it hands over.

use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, Variant};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, ServerId};
use bytes::Bytes;

/// Three servers, of which server 1 leads. The leader applies what it commits.
struct Three {
    servers: BTreeMap<u64, Raft>,
    /// The servers that hear nothing and answer nothing.
    silent: BTreeSet<u64>,
    /// What the leader has traced of its hand-overs.
    traced: Vec<TraceEvent>,
    /// The servers that the leader has asked to take over. The requests are lost.
    asked: Vec<u64>,
    /// What every server's clock reads, in nanoseconds. It moves with the leader's ticks.
    now: u64,
}

impl Three {
    fn new(leader: Variant) -> Self {
        let voters = Configuration::of(&[1, 2, 3].map(ServerId));
        let server = |id: u64| {
            let variant = if id == 1 { leader } else { Variant::Correct };
            let config = RaftConfig {
                variants: variant.into(),
                ..RaftConfig::default()
            };
            (id, Raft::new(ServerId(id), voters.clone(), config, 60 + id))
        };
        let mut three = Self {
            servers: [1, 2, 3].into_iter().map(server).collect(),
            silent: BTreeSet::new(),
            traced: Vec::new(),
            asked: Vec::new(),
            now: 1,
        };
        // The others' promises from before their start run out, and they do not stand.
        for id in [2, 3] {
            for _ in 0..10 {
                let _ = three.servers.get_mut(&id).unwrap().step(Input::Tick);
            }
        }
        while three.leader().role() != Role::Leader {
            three.steps(Input::Tick);
        }
        // A leader has a lease once it has watched the others' clocks for a while.
        for _ in 0..100 {
            three.steps(Input::Tick);
        }
        assert!(three.writes().is_none());
        three
    }

    fn leader(&self) -> &Raft {
        &self.servers[&1]
    }

    /// Steps the leader with `input` and delivers every message. The server that the leader
    /// names where it refuses.
    fn steps(&mut self, input: Input) -> Option<Option<ServerId>> {
        self.steps_at(1, input)
    }

    /// The same, where server `first` is the one that `input` goes to.
    fn steps_at(&mut self, first: u64, input: Input) -> Option<Option<ServerId>> {
        if input == Input::Tick {
            self.now += RaftConfig::default().tick_nanos;
        }
        let now = self.now;
        let mut refused = None;
        let mut left = vec![(first, input)];
        while !left.is_empty() {
            let (id, input) = left.remove(0);
            for output in self.servers.get_mut(&id).unwrap().step(input) {
                match output {
                    Output::Rejected { leader } => refused = Some(leader),
                    Output::Trace(
                        event @ (TraceEvent::RaftHandOver { .. }
                        | TraceEvent::RaftHandOverEnded { .. }),
                    ) => self.traced.push(event),
                    Output::Send { to, mut message } => {
                        // The clocks are the servers' to stamp. Without them no answer is a
                        // promise, and there is no lease to lose.
                        match &mut message {
                            Message::AppendEntries { sent, .. } => *sent = now,
                            Message::AppendEntriesResponse { local, .. } => *local = now,
                            _ => {}
                        }
                        if matches!(message, Message::TimeoutNow { .. }) {
                            self.asked.push(to.0);
                        } else if !self.silent.contains(&to.0) && !self.silent.contains(&id) {
                            let from = ServerId(id);
                            left.push((to.0, Input::Message { from, message, now }));
                        }
                    }
                    Output::Apply { through } if id == 1 => left.push((1, Input::Applied(through))),
                    _ => {}
                }
            }
        }
        refused
    }

    /// Whom the leader names when it refuses a write; none where it takes it.
    fn writes(&mut self) -> Option<Option<ServerId>> {
        self.steps(Input::Propose(Bytes::from("w")))
    }

    fn hands_over(&mut self, to: u64) {
        assert_eq!(self.steps(Input::Transfer(ServerId(to))), None);
    }
}

fn begun(to: u64) -> TraceEvent {
    TraceEvent::RaftHandOver {
        server: 1,
        range: ananke_raft::node::SINGLE_GROUP,
        to,
    }
}

fn ended(to: u64) -> TraceEvent {
    TraceEvent::RaftHandOverEnded {
        server: 1,
        range: ananke_raft::node::SINGLE_GROUP,
        to,
    }
}

/// The time is one minimum election timeout, whether the other server is still behind or has
/// been asked and is not elected. The leader's log is at rest in it, and it names the other one.
/// After it the leader takes writes again, does not hand over any more, and has no lease where
/// it had asked.
#[test]
fn a_leader_takes_no_write_from_the_request_on_for_one_election_timeout() {
    for behind in [true, false] {
        let mut three = Three::new(Variant::Correct);
        assert_ne!(three.leader().lease_end(), 0, "a lease that can be lost");
        if behind {
            three.silent.insert(3);
            assert_eq!(three.writes(), None);
        }
        three.hands_over(3);
        let last = three.leader().last_index();
        for tick in 0..10 {
            let named = Some(Some(ServerId(3)));
            assert_eq!(three.writes(), named, "tick {tick}");
            let voters = [1, 2].map(ServerId).to_vec();
            assert_eq!(three.steps(Input::Change(voters)), named, "tick {tick}");
            assert_eq!(three.leader().last_index(), last);
            assert_eq!(three.traced, [begun(3)]);
            three.steps(Input::Tick);
        }
        assert_eq!(three.traced, [begun(3), ended(3)]);
        assert_eq!(three.writes(), None);
        three.silent.clear();
        for _ in 0..4 {
            three.steps(Input::Tick);
        }
        let all = three.leader().last_index();
        assert_eq!((last + 1, all), (all, three.servers[&3].last_index()));
        let asked: &[u64] = if behind { &[] } else { &[3] };
        assert_eq!(three.asked, asked);
        assert_eq!(three.leader().lease_end() == 0, !behind);
    }
}

/// The core as built before D-NNN takes the write and the change, and traces neither moment.
#[test]
fn a_leader_as_built_takes_writes_while_it_hands_over() {
    let mut three = Three::new(Variant::WritesDuringAHandOver);
    three.hands_over(3);
    assert_eq!(three.writes(), None);
    let voters = [1, 2].map(ServerId).to_vec();
    assert_eq!(three.steps(Input::Change(voters)), None);
    assert_eq!((three.asked, three.traced), (vec![3], vec![]));
}

/// A request that comes twice does not hold the writes back for longer. A request for another
/// server is a hand-over of its own.
#[test]
fn a_request_that_comes_twice_does_not_lengthen_a_hand_over() {
    let mut three = Three::new(Variant::Correct);
    for (second, more) in [(3, 5), (2, 10)] {
        three.traced.clear();
        three.hands_over(3);
        for _ in 0..5 {
            three.steps(Input::Tick);
        }
        three.hands_over(second);
        for _ in 0..more {
            assert_eq!(three.writes(), Some(Some(ServerId(second))));
            three.steps(Input::Tick);
        }
        assert_eq!(three.writes(), None);
        assert_eq!(three.traced.last(), Some(&ended(second)));
    }
}

/// The new configuration after the joint one is the leader's own entry. It goes in when the
/// joint one commits, also while the leader hands over.
#[test]
fn the_leaders_own_entries_go_on_while_it_hands_over() {
    let mut three = Three::new(Variant::Correct);
    three.silent = [2, 3].into();
    assert_eq!(
        three.steps(Input::Change([1, 2].map(ServerId).to_vec())),
        None
    );
    assert!(three.leader().membership().new_voters.is_some(), "joint");
    let joint = three.leader().last_index();
    three.hands_over(2);
    three.silent.clear();
    for _ in 0..4 {
        three.steps(Input::Tick);
    }
    assert_eq!(three.leader().last_index(), joint + 1);
    assert!(three.leader().membership().new_voters.is_none(), "new");
    assert_eq!(three.writes(), Some(Some(ServerId(2))));
}

/// A change that was accepted before leaves out the server that the leader hands over to. Once
/// it is in force nobody would take over, so the leader takes writes again at once. A leader
/// that is the only voter then refuses nothing.
#[test]
fn a_hand_over_ends_when_its_server_is_no_voter_any_more() {
    for voters in [&[1, 3][..], &[1]] {
        let mut three = Three::new(Variant::Correct);
        three.silent = [2, 3].into();
        let voters: Vec<ServerId> = voters.iter().copied().map(ServerId).collect();
        assert_eq!(three.steps(Input::Change(voters.clone())), None);
        three.hands_over(2);
        assert_eq!(three.writes(), Some(Some(ServerId(2))), "it still votes");
        three.silent.clear();
        let mut ticks = 0;
        while three.leader().membership().new_voters.is_some() {
            assert_eq!(three.traced, [begun(2)]);
            three.steps(Input::Tick);
            ticks += 1;
        }
        assert!(ticks < 10, "the time was not up: {ticks} ticks");
        assert_eq!(three.leader().membership(), &Configuration::of(&voters));
        assert_eq!(three.traced, [begun(2), ended(2)]);
        assert_eq!(three.writes(), None);
    }
}

/// The other server is asked only once it has the leader's whole log. Here the answer that says
/// that it has it also commits the joint entry, so the leader appends the new configuration in the
/// same step. The other server has to have that entry too: without it, it asks for votes with the
/// shorter log, and the old leader refuses its own.
#[test]
fn the_other_server_is_asked_with_the_whole_log_also_where_its_answer_adds_an_entry() {
    let mut three = Three::new(Variant::Correct);
    three.silent = [2, 3].into();
    assert_eq!(
        three.steps(Input::Change([1, 2].map(ServerId).to_vec())),
        None
    );
    let joint = three.leader().last_index();
    three.hands_over(2);
    assert_eq!(three.asked, [] as [u64; 0], "it lacks the joint entry");
    three.silent.clear();
    // The leader is stepped here by hand, to look at both logs the moment it asks.
    let mut its = None;
    let mut left = vec![(1, Input::Tick)];
    for _ in 0..8 {
        while !left.is_empty() && its.is_none() {
            let (id, input) = left.remove(0);
            for output in three.servers.get_mut(&id).unwrap().step(input) {
                match output {
                    Output::Send {
                        message: Message::TimeoutNow { .. },
                        ..
                    } => its = Some(three.servers[&2].last_index()),
                    Output::Send { to, message } => {
                        let from = ServerId(id);
                        let now = three.now;
                        left.push((to.0, Input::Message { from, message, now }));
                    }
                    Output::Apply { through } if id == 1 => left.push((1, Input::Applied(through))),
                    _ => {}
                }
            }
        }
        left.push((1, Input::Tick));
    }
    assert_eq!(three.leader().last_index(), joint + 1, "the new one is in");
    assert_eq!(its, Some(joint + 1), "asked, and it has both");
}

/// A hand-over ends with the office in which it was asked for. Server 3 is elected while server 1
/// still hands over to server 2, and hands over to server 1 at once. Server 1 then takes writes
/// from its first moment on.
#[test]
fn a_hand_over_ends_with_its_office() {
    let mut three = Three::new(Variant::Correct);
    three.hands_over(2);
    assert_eq!(three.writes(), Some(Some(ServerId(2))));
    // The others have heard nothing from the leader for one election timeout, and server 3
    // stands. The leader's own ticks stand still meanwhile.
    let ticks = RaftConfig::default().election_ticks;
    for _ in 0..ticks.0 {
        let _ = three.servers.get_mut(&2).unwrap().step(Input::Tick);
    }
    for _ in 0..2 * ticks.1 {
        if three.servers[&3].role() != Role::Leader {
            three.steps_at(3, Input::Tick);
        }
    }
    assert_eq!(three.servers[&3].role(), Role::Leader);
    assert_eq!(three.leader().role(), Role::Follower);
    let term = three.servers[&3].term();
    let from = ServerId(3);
    let now = three.now;
    let message = Message::TimeoutNow { term };
    three.steps(Input::Message { from, message, now });
    assert_eq!(three.leader().role(), Role::Leader);
    assert_eq!(three.leader().hands_over_to(), None);
    assert_eq!(three.writes(), None, "a new office, and no hand-over in it");
}
