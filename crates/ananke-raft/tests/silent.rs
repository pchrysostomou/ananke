//! A leader gives up a change whose new server is silent (RAFT.md §1, thesis §4.2.1, D-245).
//!
//! Server 1 leads servers 2 and 3, which do all that it asks. The servers that a change adds say
//! only what the test has them say. Held here: the change ends after ten maximum election
//! timeouts of silence and not a tick before; every answer that the leader takes starts the
//! silence over, a chunk of a snapshot among them, and nothing else does; each new server has a
//! silence of its own, and a voter in force has none; and what the leader does once it has given
//! the change up. A leader that never gives one up is shown beside it. The last two tests run the
//! rule beside those of D-250, on a hand-over and on the log that waits for a stream.

use ananke_env::TraceEvent;
use ananke_raft::core::{
    Input, Output, Raft, RaftConfig, Role, SILENT_TIMEOUTS, SnapshotAction, Variant, Variants,
};
use ananke_raft::invariants::{Checker, Traced};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Index, Payload, ServerId};
use bytes::Bytes;

/// Ten maximum election timeouts of [`config`], in ticks.
const BOUND: u64 = SILENT_TIMEOUTS * 20;

fn ids(servers: &[u64]) -> Vec<ServerId> {
    servers.iter().map(|&n| ServerId(n)).collect()
}

fn config(variants: impl Into<Variants>) -> RaftConfig {
    RaftConfig {
        election_ticks: (10, 20),
        variants: variants.into(),
        ..RaftConfig::default()
    }
}

/// What a server says to an append.
#[derive(Clone, Copy, Debug)]
struct Answer {
    success: bool,
    /// The index that a success acknowledges, or the one before the append that is refused.
    index: Index,
    refused: bool,
    reseeded: bool,
}

const REFUSES: Answer = Answer {
    success: false,
    index: 7,
    refused: false,
    reseeded: false,
};

/// Server 1, and what it has sent, asked and traced since the last look.
struct Led {
    core: Raft,
    outputs: Vec<Output>,
    events: Vec<TraceEvent>,
    /// The voters that say nothing.
    silent: Vec<u64>,
    /// The voters that refuse every append, and so hold nothing.
    refuse: Vec<u64>,
}

impl Led {
    /// Server 1 leads `voters` with `config`, and its first entry is applied.
    fn new(voters: &[u64], config: RaftConfig) -> Self {
        Self::of(Configuration::of(&ids(voters)), config)
    }

    /// The same with `members`.
    fn of(members: Configuration, config: RaftConfig) -> Self {
        let mut led = Self {
            core: Raft::new(ServerId(1), members, config, 7),
            outputs: Vec::new(),
            events: Vec::new(),
            silent: Vec::new(),
            refuse: Vec::new(),
        };
        while led.core.role() != Role::Leader {
            led.ticks(1);
        }
        led.ticks(2);
        led.step(Input::Applied(led.core.commit()));
        assert!(!led.core.changing());
        led
    }

    /// One input, and then what the voters in force answer to what it had server 1 send.
    fn step(&mut self, input: Input) {
        let mut inputs = vec![input];
        while let Some(input) = inputs.pop() {
            for output in self.core.step(input) {
                match &output {
                    Output::Trace(event) => self.events.push(event.clone()),
                    Output::Send { to, message } => {
                        inputs.extend(self.voter(*to, message).map(|message| Input::Message {
                            from: *to,
                            message,
                            now: 0,
                        }));
                    }
                    _ => {}
                }
                self.outputs.push(output);
            }
        }
    }

    fn voter(&self, to: ServerId, message: &Message) -> Option<Message> {
        let voter = self.core.membership().is_voter(to);
        if !voter || self.silent.contains(&to.0) {
            return None;
        }
        match message {
            Message::PreVote { term, .. } => Some(Message::PreVoteResponse {
                term: *term,
                granted: true,
            }),
            Message::RequestVote { term, .. } => Some(Message::RequestVoteResponse {
                term: *term,
                granted: true,
                asker: None,
            }),
            Message::AppendEntries {
                term,
                prev_index,
                entries,
                ..
            } => {
                let holds = !self.refuse.contains(&to.0);
                // A refusal is answered with the next probe, so one that comes to a probe of an
                // empty append would go on for ever.
                if !holds && !entries.is_empty() {
                    return None;
                }
                let index = prev_index + entries.len() as Index;
                Some(says(*term, holds, index, false, false))
            }
            _ => None,
        }
    }

    fn ticks(&mut self, ticks: u64) {
        for _ in 0..ticks {
            self.step(Input::Tick);
        }
    }

    fn change(&mut self, voters: &[u64]) -> bool {
        self.outputs.clear();
        self.step(Input::Change(ids(voters)));
        let refused = |output: &Output| matches!(output, Output::Rejected { .. });
        !self.outputs.iter().any(refused)
    }

    fn hears(&mut self, from: u64, answer: Answer) {
        let term = self.core.term();
        let message = says(
            term,
            answer.success,
            answer.index,
            answer.refused,
            answer.reseeded,
        );
        self.step(Input::Message {
            from: ServerId(from),
            message,
            now: 0,
        });
    }

    /// The changes given up so far: the voters asked for, and the silent server.
    fn given_up(&self) -> Vec<(Vec<u64>, u64)> {
        let of = |event: &TraceEvent| match event {
            TraceEvent::RaftChangeGivenUp {
                voters,
                silent,
                term,
                ..
            } => {
                assert_eq!(*term, self.core.term());
                Some((voters.clone(), *silent))
            }
            _ => None,
        };
        self.events.iter().filter_map(of).collect()
    }

    /// The change goes on for one tick less than the bound, and the next tick ends it.
    fn ends_at_the_bound(&mut self, what: &str) {
        let before = self.given_up().len();
        self.ticks(BOUND - 1);
        assert!(self.core.change_in_flight().is_some(), "{what}: too early");
        assert_eq!(self.given_up().len(), before, "{what}: too early");
        self.ticks(1);
        assert!(self.core.change_in_flight().is_none(), "{what}: too late");
        assert_eq!(self.given_up().len(), before + 1, "{what}: too late");
        assert_eq!(self.core.role(), Role::Leader, "{what}");
        self.check(what);
    }

    /// Check 13 over all that server 1 has traced. The other checks ask for the other servers.
    fn check(&self, what: &str) {
        let mut checker = Checker::for_membership(3, 10);
        checker.extend(self.events.iter().map(|event| Traced::new(Some(1), event)));
        assert_eq!(checker.incoming_voters(), Ok(()), "{what}");
    }

    /// What server 1 sent to `to` since the last look.
    fn sent_to(&self, to: u64) -> usize {
        let is = |output: &&Output| matches!(output, Output::Send { to: of, .. } if of.0 == to);
        self.outputs.iter().filter(is).count()
    }

    fn asked(&self, wanted: &SnapshotAction) -> bool {
        let is = |output: &Output| matches!(output, Output::Snapshot(action) if action == wanted);
        self.outputs.iter().any(is)
    }
}

fn says(term: u64, success: bool, index: Index, refused: bool, reseeded: bool) -> Message {
    Message::AppendEntriesResponse {
        term,
        success,
        prev_index: index,
        match_index: if success { index } else { 0 },
        hint: 1,
        echo: 0,
        local: 0,
        incarnation: 1,
        refused,
        reseeded,
    }
}

/// The rule itself: the change is gone at the bound, the next one is taken, and nothing of the
/// log or of the configuration is touched. The leader as it was before does neither.
#[test]
fn a_change_whose_new_server_is_silent_is_given_up() {
    let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
    let before = led.core.membership().clone();
    assert!(led.change(&[1, 2, 4]));
    let last = led.core.last_index();
    led.step(Input::Applied(last));
    led.ends_at_the_bound("a server that never answers");
    assert_eq!(led.given_up(), [(vec![1, 2, 4], 4)]);
    assert!(
        !led.core.changing(),
        "a split of the range is accepted again"
    );
    assert_eq!(led.core.membership(), &before);
    assert_eq!(led.core.last_index(), last);
    let entry = led.core.entry(last).expect("the change's entry");
    assert_eq!(entry.payload, Payload::Noop, "the no-op stays");
    assert!(led.change(&[1, 2, 5]), "another change is accepted");
    led.ends_at_the_bound("the second change");

    let mut led = Led::new(&[1, 2, 3], config(Variant::SilentServerHoldsTheChange));
    assert!(led.change(&[1, 2, 4]));
    led.ticks(3 * BOUND);
    assert!(led.core.changing());
    assert_eq!(led.given_up(), []);
    assert!(
        !led.change(&[1, 2, 5]),
        "the leader before the rule refuses"
    );
}

/// Whatever the leader takes from the new server starts the silence over, and nothing else does.
#[test]
fn every_answer_that_the_leader_takes_starts_the_silence_over() {
    let answer = |success, index, refused, reseeded| Answer {
        success,
        index,
        refused,
        reseeded,
    };
    let answers = [
        ("a refusal", REFUSES),
        ("a server with no log", answer(false, 0, true, false)),
        (
            "a store that a re-seed built",
            answer(false, 7, false, true),
        ),
        (
            "a success short of the target",
            answer(true, 0, false, false),
        ),
    ];
    let accepted = || {
        let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
        assert!(led.change(&[1, 2, 4]));
        led.ticks(BOUND - 1);
        led
    };
    for (what, answer) in answers {
        let mut led = accepted();
        led.hears(4, answer);
        led.ends_at_the_bound(what);
    }
    let mut led = accepted();
    led.step(Input::SnapshotAcked { to: ServerId(4) });
    led.ends_at_the_bound("a chunk of a snapshot");
    let mut led = accepted();
    let installed = Input::SnapshotInstalled {
        to: ServerId(4),
        index: 1,
        incarnation: 1,
    };
    led.step(installed);
    led.ends_at_the_bound("an install");

    // No word of server 4: its stream was given up, a chunk that another server took, an answer
    // to an append of an earlier term, of which the leader takes nothing, and the same change
    // asked for again. The leader accepts that one too, since it asks for what is under way. An
    // operator that asks again and again must not hold the change open.
    let mut led = accepted();
    led.step(Input::SnapshotFailed {
        to: ServerId(4),
        retake: false,
    });
    led.step(Input::SnapshotAcked { to: ServerId(3) });
    let mut earlier = says(led.core.term(), false, 7, false, false);
    if let Message::AppendEntriesResponse { hint, .. } = &mut earlier {
        *hint = 0;
    }
    led.step(Input::Message {
        from: ServerId(4),
        message: earlier,
        now: 0,
    });
    assert!(led.change(&[1, 2, 4]), "the same change is accepted");
    led.ticks(1);
    assert_eq!(led.given_up(), [(vec![1, 2, 4], 4)]);
}

/// A stream that lasts many times the bound, and no answer to an append while it does.
#[test]
fn a_server_that_takes_chunks_is_never_cut_off() {
    let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
    assert!(led.change(&[1, 2, 4]));
    for _ in 0..6 {
        led.ticks(BOUND - 1);
        led.step(Input::SnapshotAcked { to: ServerId(4) });
    }
    let last = led.core.last_index();
    let all = Answer {
        success: true,
        index: last,
        ..REFUSES
    };
    led.hears(4, all);
    assert!(
        led.core.change_in_flight().is_some(),
        "the round was a long one"
    );
    led.hears(4, all);
    assert!(
        led.core.membership().is_voter(ServerId(4)),
        "it is admitted"
    );
    assert_eq!(led.given_up(), []);
}

/// Of two new servers one is silent, whichever it is. The change ends for that one, and the
/// leader forgets both.
#[test]
fn each_new_server_has_a_silence_of_its_own() {
    for (silent, speaks) in [(4, 5), (5, 4)] {
        let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
        assert!(led.change(&[1, 2, 4, 5]));
        for _ in 0..BOUND / 10 {
            led.ticks(9);
            led.hears(speaks, REFUSES);
            led.ticks(1);
        }
        assert_eq!(led.given_up(), [(vec![1, 2, 4, 5], silent)], "{silent}");
        led.outputs.clear();
        led.events.clear();
        led.hears(speaks, REFUSES);
        let to = ServerId(speaks);
        led.step(Input::SnapshotAcked { to });
        led.ticks(10);
        assert_eq!((led.sent_to(4), led.sent_to(5)), (0, 0), "neither is fed");
        assert_eq!(led.events, [], "and a late answer is nobody's");
    }
}

/// A server that the configuration names as a learner is a member with and without the change
/// that was to make it a voter. The leader feeds it on.
#[test]
fn a_member_is_fed_on_after_the_change_that_named_it() {
    let members = Configuration {
        learners: ids(&[4]),
        ..Configuration::of(&ids(&[1, 2, 3]))
    };
    let mut led = Led::of(members, config(Variant::Correct));
    assert!(led.change(&[1, 2, 4, 5]));
    led.ends_at_the_bound("two silent servers");
    led.outputs.clear();
    led.ticks(10);
    assert!(led.sent_to(4) > 0, "the member is fed on");
    assert_eq!(led.sent_to(5), 0, "the stranger is not");
}

/// Silence of a voter in force ends nothing, and neither does a new server that answers and
/// never catches up (#382).
#[test]
fn only_the_silence_of_a_new_server_ends_a_change() {
    let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
    led.silent = vec![3];
    assert!(led.change(&[1, 2, 4]));
    for _ in 0..3 * BOUND / 10 {
        led.ticks(10);
        led.hears(4, REFUSES);
    }
    assert!(led.core.change_in_flight().is_some());
    assert_eq!(led.given_up(), []);
    led.ends_at_the_bound("the new server falls silent after all");
}

/// A change that waits for something else is under the same rule: for the host's word where the
/// new server is (D-223), and for a fence that is open (D-231).
#[test]
fn a_change_that_waits_for_something_else_is_under_the_same_rule() {
    let told = RaftConfig {
        host_tells_addresses: true,
        ..config(Variant::Correct)
    };
    let mut led = Led::new(&[1, 2, 3], told);
    assert!(led.change(&[1, 2, 4]));
    let holds = |led: &Led| Answer {
        success: true,
        index: led.core.last_index(),
        ..REFUSES
    };
    for _ in 0..3 * BOUND / 5 {
        led.hears(4, holds(&led));
        led.ticks(5);
    }
    assert_eq!(led.core.addresses_wanted().count(), 1);
    led.hears(4, holds(&led));
    led.ends_at_the_bound("no address");

    // Voter 2 answers and holds nothing, so the fence behind voter 3's loss stays open.
    let fenced = |target: &[u64]| {
        let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
        led.refuse = vec![2, 3];
        let marked = Answer {
            reseeded: true,
            ..REFUSES
        };
        led.hears(3, marked);
        assert!(led.change(target));
        led
    };
    let goes_on = |led: &mut Led, ticks: u64| {
        for _ in 0..ticks {
            led.ticks(1);
            led.hears(2, REFUSES);
        }
        assert_eq!(led.core.role(), Role::Leader);
    };
    let mut led = fenced(&[1, 2, 4]);
    led.hears(4, holds(&led));
    goes_on(&mut led, BOUND - 1);
    assert!(led.core.change_in_flight().is_some(), "an open fence");
    goes_on(&mut led, 1);
    assert_eq!(led.given_up(), [(vec![1, 2, 4], 4)]);
    let mut led = fenced(&[1, 2]);
    goes_on(&mut led, 3 * BOUND);
    assert!(led.core.change_in_flight().is_some(), "it adds nobody");
    assert_eq!(led.given_up(), []);
}

/// The stream to the server ends with the change, and what the server says late does nothing:
/// not to a commit, and not to the round of a change that names it again.
#[test]
fn a_stream_ends_with_the_change_and_late_answers_do_nothing() {
    let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
    let (at, term) = (led.core.commit(), led.core.term());
    led.step(Input::SnapshotTaken { index: at, term });
    assert!(led.change(&[1, 2, 4]));
    let asks = Answer {
        index: 0,
        refused: true,
        ..REFUSES
    };
    led.hears(4, asks);
    let to = ServerId(4);
    let install = SnapshotAction::Install {
        to,
        index: at,
        term,
    };
    assert!(led.asked(&install));
    led.outputs.clear();
    led.ends_at_the_bound("a server that is fed");
    assert!(led.asked(&SnapshotAction::Stop { to }), "the stream ends");

    let all = Answer {
        success: true,
        index: led.core.last_index(),
        ..REFUSES
    };
    led.outputs.clear();
    led.events.clear();
    led.hears(4, all);
    led.step(Input::SnapshotAcked { to });
    led.step(Input::SnapshotInstalled {
        to,
        index: at,
        incarnation: 1,
    });
    assert!(led.outputs.is_empty(), "{:?}", led.outputs);
    assert!(led.change(&[1, 2, 4]), "the same change is another one now");
    led.hears(4, all);
    assert!(
        led.core.change_in_flight().is_some(),
        "a late answer ends no round"
    );
}

/// A silent server's change and a hand-over (D-250) stand side by side in one leader. Each ends
/// by its own clock and leaves the other one as it is.
#[test]
fn a_change_and_a_hand_over_end_each_by_its_own_clock() {
    let to = Some(ServerId(2));
    let asked = |ticks| {
        let mut led = Led::new(&[1, 2, 3], config(Variant::Correct));
        assert!(led.change(&[1, 2, 4]));
        led.ticks(ticks);
        led.step(Input::Transfer(ServerId(2)));
        assert_eq!(led.core.hands_over_to(), to);
        led
    };
    // The change ends in the middle of the ten ticks that a hand-over lasts.
    let mut led = asked(BOUND - 5);
    led.ticks(4);
    assert!(led.core.change_in_flight().is_some(), "too early");
    led.ticks(1);
    assert_eq!(led.given_up(), [(vec![1, 2, 4], 4)]);
    assert_eq!(led.core.hands_over_to(), to, "the hand-over goes on");
    assert!(!led.change(&[1, 2, 5]), "and takes no change");
    led.ticks(4);
    assert_eq!(led.core.hands_over_to(), to);
    led.ticks(1);
    assert_eq!(led.core.hands_over_to(), None);
    assert!(led.change(&[1, 2, 5]), "both are over");
    led.ends_at_the_bound("the next change");

    // The hand-over comes and goes while the change waits, and is no word of the new server.
    let mut led = asked(5);
    led.ticks(10);
    assert_eq!(led.core.hands_over_to(), None);
    led.ticks(BOUND - 16);
    assert!(led.core.change_in_flight().is_some(), "too early");
    led.ticks(1);
    assert_eq!(led.given_up(), [(vec![1, 2, 4], 4)]);
}

/// The log waits for a stream (D-250), and for the stream of a silent server no longer than its
/// change lasts: the snapshot that was held back is asked for in the tick that gives the change
/// up. A leader that never gives it up holds the snapshot back all the while.
#[test]
fn a_silent_server_holds_a_snapshot_back_no_longer_than_its_change() {
    let fed = |variant| {
        let small = RaftConfig {
            snapshot_threshold: 4,
            ..config(variant)
        };
        let mut led = Led::new(&[1, 2, 3], small);
        let (index, term) = (led.core.commit(), led.core.term());
        led.step(Input::SnapshotTaken { index, term });
        assert!(led.change(&[1, 2, 4]));
        let asks = Answer {
            index: 0,
            refused: true,
            ..REFUSES
        };
        led.hears(4, asks);
        let to = ServerId(4);
        assert!(led.asked(&SnapshotAction::Install { to, index, term }));
        // More than one threshold, for which a snapshot is due, and less than the four that a
        // stream may keep.
        for _ in 0..8 {
            led.step(Input::Propose(Bytes::from("w")));
            led.step(Input::Applied(led.core.commit()));
        }
        led.outputs.clear();
        led
    };
    let mut led = fed(Variant::Correct);
    led.ticks(BOUND - 1);
    assert!(
        !led.asked(&SnapshotAction::Take),
        "the stream needs the log"
    );
    led.ticks(1);
    assert_eq!(led.given_up(), [(vec![1, 2, 4], 4)]);
    assert!(led.asked(&SnapshotAction::Take), "nothing needs it now");
    let (index, term) = (led.core.applied(), led.core.term());
    led.step(Input::SnapshotTaken { index, term });
    assert_eq!(led.core.first_index(), index + 1, "and it is cut");

    let mut led = fed(Variant::SilentServerHoldsTheChange);
    led.ticks(3 * BOUND);
    assert!(!led.asked(&SnapshotAction::Take));
}
