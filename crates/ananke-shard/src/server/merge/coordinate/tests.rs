//! The coordinator and what its task sends and hears, on one host and without a network.

use ananke_env::sim::{Sim, SimEnv};
use ananke_raft::apply::user_key;
use ananke_raft::client::Response;
use ananke_raft::types::Configuration;
use ananke_raft::{Input, Message};
use ananke_storage::WriteBatch;

use super::super::super::Replica;
use super::super::super::tests::{asked_of, client_addr, led_host};
use super::*;
use crate::merge::{AbortRecord, MergeAbort};
use crate::node::Host;
use crate::open_splits::OpenSplit;
use crate::variant::NodeVariants;

const WAIT: u64 = 20;
const RIGHT: RangeId = RangeId(3);
const GENERATION: u64 = 7;
const META: [ServerId; 3] = [ServerId(4), ServerId(5), ServerId(6)];

/// A host that leads L alone. L's descriptor names three voters.
struct Led {
    sim: Sim,
    host: ServerHost<SimEnv>,
    core: Raft,
    left: RangeDescriptor,
}

fn led(wait: u64) -> Led {
    let (sim, mut host, mut core, mut left) = led_host();
    left.voters = vec![ServerId(1), ServerId(2), ServerId(3)];
    lock(&host.descriptors).insert(left.range, left.clone());
    host.merges = Merges::new(client_addr(), NonZeroU64::new(wait), None);
    core.step(Input::Applied(core.last_index()));
    Led {
        sim,
        host,
        core,
        left,
    }
}

fn at(millis: u64) -> Instant {
    Instant::from_nanos(millis * 1_000_000)
}

impl Led {
    fn becomes(&mut self, state: RangeState) {
        self.left.state = state;
        lock(&self.host.descriptors).insert(self.left.range, self.left.clone());
    }

    fn merges(&mut self, begun: Index) {
        self.becomes(RangeState::Merging {
            right: RIGHT.get(),
            right_generation: GENERATION,
            begun,
        });
    }

    fn tick(&self) {
        let mut cores = Cores::new(NodeVariants::correct());
        cores.insert(self.left.range, self.core.clone());
        self.host.ticked(&cores);
    }

    /// What the task would send at `millis`.
    fn sent(&self, millis: u64) -> Vec<(u64, RangeId, u64, Command)> {
        let sends =
            lock(&self.host.merges.state).sends(&META, at(millis), Resend::of(&self.host.raft));
        let short = |(to, range, seq, command): (ServerId, RangeId, u64, Command)| {
            (to.0, range, seq, command)
        };
        sends.into_iter().map(short).collect()
    }

    /// The one request that the task would send at `millis`: to whom, about which range, its number.
    fn one(&self, millis: u64, command: &Command) -> (u64, RangeId, u64) {
        let sent = self.sent(millis);
        assert_eq!(sent.len(), 1, "one request in flight: {sent:?}");
        assert_eq!(&sent[0].3, command);
        (sent[0].0, sent[0].1, sent[0].2)
    }

    /// The one request that an answer lets go on, where it does so for any.
    fn answers(&self, server: u64, seq: u64, reply: Reply) -> Option<Local> {
        let mut go_on = self.told(server, seq, reply);
        assert!(go_on.len() < 2, "one request at the most waits here");
        go_on.pop()
    }

    /// All the requests that an answer lets go on.
    fn told(&self, server: u64, seq: u64, reply: Reply) -> Vec<Local> {
        let answer = RangedResponse {
            range: RIGHT,
            response: Response {
                client: merge_client(self.host.id),
                seq,
                reply,
            },
        };
        lock(&self.host.merges.state).heard(&answer, |peer| peer == ServerId(server))
    }

    /// What an operator hears next, and under which number.
    fn heard(&self) -> Option<(u64, Reply)> {
        let (_, bytes) = self.host.answers.remove_first(|_| true)?;
        let answer = RangedResponse::decode(bytes).expect("it decodes");
        Some((answer.response.seq, answer.response.reply))
    }

    /// An operator asks for the merge under `seq` and hears nothing at once.
    fn asks(&self, seq: u64) {
        let request = Command::RequestMerge { right: RIGHT.get() };
        let said = asked_of(&self.host, &self.core, self.left.range, seq, request);
        assert_eq!(said, (false, None), "request {seq}");
    }

    /// How many questions are asked for operators' requests.
    fn questions(&self) -> usize {
        lock(&self.host.merges.state).questions.len()
    }

    /// Hands the core what the tick asked of it, as the node does. Whether it took it.
    fn steps(&mut self, local: Local) -> bool {
        let last = self.core.last_index();
        if let Some(input) = self.host.local_input(local, &self.core) {
            self.core.step(input);
            let decision = self.host.env.decision();
            self.host
                .local_stepped(self.left.range, &self.core, decision);
        }
        self.core.last_index() > last
    }

    /// What the tick asked its own core to append.
    fn proposal(&self) -> Option<(Local, Command)> {
        let local = self.host.local.remove_first(|_| true)?;
        let Local::Request { request, .. } = &local else {
            panic!("only a request is handed to the core");
        };
        let command = request.command.clone();
        Some((local, command))
    }

    /// The records of the proposals that end an attempt.
    fn ends(&self) -> Vec<TraceEvent> {
        let records = self.sim.trace().into_iter().map(|record| record.event);
        let ends = |event: &TraceEvent| matches!(event, TraceEvent::RangeMergeProposed { .. });
        records.filter(ends).collect()
    }

    fn attempts(&self) -> Vec<Index> {
        let state = lock(&self.host.merges.state);
        state.attempts.keys().map(|(_, begun)| *begun).collect()
    }

    fn subsume(&self, begun: Index) -> Subsume {
        Subsume {
            into: self.left.range.get(),
            into_start: self.left.start.clone(),
            begun,
            right_generation: GENERATION,
            voters: self.left.voters.clone(),
        }
    }

    fn status(&self, begun: Index) -> Command {
        Command::MergeStatus {
            left: self.left.range.get(),
            begun,
        }
    }

    fn right(&self, state: RangeState) -> RangeDescriptor {
        RangeDescriptor {
            range: RIGHT,
            start: self.left.end.clone(),
            end: ananke_raft::apply::user_key(b"zz"),
            generation: GENERATION,
            voters: self.left.voters.clone(),
            state,
            since: 0,
        }
    }

    fn frozen(&self, begun: Index, index: Index) -> RangeDescriptor {
        self.right(RangeState::Subsumed {
            into: self.left.range.get(),
            into_start: self.left.start.clone(),
            begun,
            index,
        })
    }
}

fn value(bytes: Bytes) -> Reply {
    Reply::Outcome(Outcome::Value(Some(bytes)))
}

fn stands(right: &RangeDescriptor, changing: bool) -> Reply {
    says(right, changing, false)
}

/// What R's leader says that has a split of R open, or has none.
fn says(right: &RangeDescriptor, changing: bool, open: bool) -> Reply {
    let status = Status {
        frozen: right.state.is_subsumed(),
        changing,
        open,
        right: right.clone(),
    };
    value(
        Standing {
            status,
            given_up: false,
        }
        .encode(),
    )
}

const DONE: Reply = Reply::Outcome(Outcome::Swapped(true));

/// An operator hears at once that no merge begins: of or with a system range, on a node that was given no
/// wait, during a change of L's voters, while a split of L is open, and where L does not stand still. Nobody
/// is asked about R then.
#[test]
fn a_request_is_refused_where_no_merge_can_begin() {
    let mut led = led(WAIT);
    let request = Command::RequestMerge { right: RIGHT.get() };
    let refused = |reason| (false, Some(Reply::Outcome(Outcome::Refused(reason))));
    let ask = |led: &Led, core: &Raft, command: &Command| {
        let answer = asked_of(&led.host, core, led.left.range, 1, command.clone());
        assert!(led.sent(0).is_empty(), "nobody is asked");
        answer
    };
    let system = Command::RequestMerge {
        right: META_RANGE.get(),
    };
    assert_eq!(
        ask(&led, &led.core, &system),
        refused(SplitRefusal::SystemRange)
    );
    let mut changing = led.core.clone();
    changing.step(Input::Change(vec![ServerId(1), ServerId(2)]));
    assert!(changing.changing());
    let busy = refused(SplitRefusal::ConfigurationChanging);
    assert_eq!(ask(&led, &changing, &request), busy);
    let split = OpenSplit {
        right: RangeId(8),
        index: 3,
        term: 1,
    };
    led.host.switching.open.set(led.left.range, vec![split]);
    let open = refused(SplitRefusal::SplitOpen);
    assert_eq!(ask(&led, &led.core, &request), open);
    led.host.switching.open.set(led.left.range, Vec::new());
    let follower = Raft::new(
        ServerId(1),
        Configuration::of(&[ServerId(1)]),
        RaftConfig::default(),
        7,
    );
    let handed = asked_of(&led.host, &follower, led.left.range, 2, request.clone());
    assert_eq!(handed, (true, None), "the core says who leads");
    led.merges(9);
    let own = Reply::RangeMismatch {
        descriptors: vec![led.left.encode()],
    };
    assert_eq!(ask(&led, &led.core, &request), (false, Some(own)));
    led.becomes(RangeState::Live);
    led.host.merges = Merges::new(client_addr(), None, None);
    let none = refused(SplitRefusal::NoMergeWait);
    assert_eq!(ask(&led, &led.core, &request), none);
}

/// A node was given P between a split of P and the right half's first own entry, and it has no replica of
/// that half: nothing ends its record of the split. While it leads P, a merge of P is refused. It hands the
/// lead over all the same, and a leader that has the right half takes the request, with the same record.
// D-267, D-262
#[test]
fn a_leader_with_a_record_that_stays_hands_the_lead_to_one_that_takes_the_request() {
    let request = Command::RequestMerge { right: RIGHT.get() };
    let split = OpenSplit {
        right: RangeId(8),
        index: 3,
        term: 1,
    };
    let mut nodes = [led(WAIT), led(WAIT)];
    let range = nodes[0].left.range;
    for node in &nodes {
        node.host.switching.open.set(range, vec![split]);
    }
    let [stale, next] = &mut nodes;
    let ask = |led: &Led, seq, command: &Command| {
        asked_of(&led.host, &led.core, range, seq, command.clone())
    };
    let open = Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen));
    for seq in [1, 2] {
        assert_eq!(ask(stale, seq, &request), (false, Some(open.clone())));
        assert!(stale.sent(0).is_empty(), "nobody is asked");
    }
    let done = Some(Reply::Outcome(Outcome::Done));
    let handed = ask(stale, 3, &Command::Transfer { to: 2 });
    assert_eq!(handed, (true, done), "the core hands the lead over");

    // One store serves both ranges here: only how far it has applied is read.
    let half = lock(&next.host.stores)[&range].clone();
    lock(&next.host.stores).insert(split.right, half.clone());
    next.host.env.clone().spawn("apply", async move {
        for index in half.applied() + 1..=split.index + 1 {
            let applied = half.apply(index, WriteBatch::new()).await;
            applied.expect("the right half's own entry applies");
        }
    });
    next.sim.run_for(Duration::from_millis(100));
    assert_eq!(ask(next, 1, &request), (false, None), "it is taken");
    assert_eq!(next.sent(100).len(), 1, "and the right range is looked up");
}

/// The node finds R's voters in meta and R's leader among them. What R's leader says goes into
/// `MergeBegin`, and not what meta says. A second copy of the request asks nothing more.
#[test]
fn a_request_reads_the_right_range_from_its_leader() {
    let mut led = led(WAIT);
    let request = Command::RequestMerge { right: RIGHT.get() };
    for _ in 0..2 {
        let asked = asked_of(&led.host, &led.core, led.left.range, 1, request.clone());
        assert_eq!(asked, (false, None));
    }
    let look = Command::Lookup {
        key: Bytes::from_static(b"kz"),
    };
    let (to, range, seq) = led.one(0, &look);
    assert_eq!((to, range), (4, META_RANGE));
    assert!(led.sent(1).is_empty(), "one request until the deadline");
    let old = RangeDescriptor {
        generation: 1,
        voters: vec![ServerId(7), ServerId(8)],
        ..led.right(RangeState::Live)
    };
    assert!(led.answers(4, seq, value(old.encode())).is_none());
    let question = led.status(NO_ATTEMPT);
    let (to, range, asked) = led.one(2, &question);
    assert_eq!((to, range), (7, RIGHT));
    assert_ne!(asked, seq, "a new question has a number of its own");
    let elsewhere = Reply::NotLeader {
        leader: Some(ServerId(2)),
    };
    assert!(led.answers(7, asked, elsewhere).is_none());
    assert!(led.sent(99).is_empty(), "no answer sends at once");
    assert_eq!(
        led.one(100, &question).0,
        2,
        "the deadline of the first request"
    );
    let right = led.right(RangeState::Live);
    assert!(
        led.answers(4, seq, value(old.encode())).is_none(),
        "a late answer"
    );
    let again = led
        .answers(2, asked, stands(&right, false))
        .expect("it goes on");
    assert!(led.steps(again), "MergeBegin is in the log");
    let begin = MergeBegin {
        right: RIGHT.get(),
        right_generation: GENERATION,
        boundary: led.left.end.clone(),
        voters: led.left.voters.clone(),
    };
    let entry = led.core.log().last().expect("an entry");
    assert_eq!(
        format!("{:?}", entry.payload),
        format!(
            "{:?}",
            ananke_raft::types::Payload::Command(Entry::Begin(begin).command().encode())
        )
    );
    let begun = (led.core.last_index(), led.core.term());
    let replica = led.host.replica(led.left.range).expect("L is here");
    assert_eq!(lock(&replica).begin, Some(begun));
    assert!(led.sent(1000).is_empty());
    let copy = asked_of(&led.host, &led.core, led.left.range, 1, request.clone());
    assert_eq!(copy, (false, None), "the entry answers when it applies");
    let second = asked_of(&led.host, &led.core, led.left.range, 2, request);
    let own = Reply::RangeMismatch {
        descriptors: vec![led.left.encode()],
    };
    assert_eq!(second, (false, Some(own)), "one merge at a time");
}

/// While R's leader is asked, L can change. The request hears that when it comes back, once, and the node
/// keeps nothing of it.
#[test]
fn a_request_hears_what_has_changed_while_the_right_range_was_asked() {
    let led = led(3);
    let request = Command::RequestMerge { right: RIGHT.get() };
    asked_of(&led.host, &led.core, led.left.range, 1, request.clone());
    let look = Command::Lookup {
        key: Bytes::from_static(b"kz"),
    };
    let live = led.right(RangeState::Live);
    let (to, _, seq) = led.one(0, &look);
    led.answers(to, seq, value(live.encode()));
    let (to, _, seq) = led.one(1, &led.status(NO_ATTEMPT));
    assert!(led.answers(to, seq, stands(&live, false)).is_some());
    let mut changing = led.core.clone();
    changing.step(Input::Change(vec![ServerId(1), ServerId(2)]));
    let refused = Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging));
    let answer = asked_of(&led.host, &changing, led.left.range, 1, request);
    assert_eq!(answer, (false, Some(refused)));
    for _ in 0..4 {
        led.tick();
        assert!(led.host.answers.is_empty(), "it was answered");
    }
}

/// The node asks meta again for R's voters once all whom it knew have been silent for a deadline each: R can have
/// moved since.
#[test]
fn a_right_range_of_which_nobody_answers_is_looked_up_again() {
    let led = led(WAIT);
    let request = Command::RequestMerge { right: RIGHT.get() };
    asked_of(&led.host, &led.core, led.left.range, 1, request);
    let look = Command::Lookup {
        key: Bytes::from_static(b"kz"),
    };
    let (to, _, seq) = led.one(0, &look);
    led.answers(to, seq, value(led.right(RangeState::Live).encode()));
    let status = led.status(NO_ATTEMPT);
    let asked: Vec<u64> = [1, 100, 200, 300]
        .iter()
        .map(|at| led.one(*at, &status).0)
        .collect();
    assert_eq!(asked, [1, 2, 3, 1], "each of the three in its turn");
    assert_eq!(led.one(400, &look).1, META_RANGE);
}

/// An R that is not frozen is asked to freeze again: another leader of it can have lost the `Subsume`.
#[test]
fn a_right_range_that_is_not_frozen_is_frozen_again() {
    let mut led = led(WAIT);
    led.merges(9);
    led.tick();
    let subsume = Entry::Subsume(led.subsume(9)).command();
    let (to, _, seq) = led.one(0, &subsume);
    led.answers(to, seq, DONE);
    let (to, _, seq) = led.one(1, &led.status(9));
    led.answers(to, seq, stands(&led.right(RangeState::Live), false));
    led.tick();
    assert!(led.sent(19).is_empty());
    led.one(20, &subsume);
}

/// What R's leader said can refuse the merge. The operator sees both ranges as they stand.
#[test]
fn how_the_right_range_stands_can_refuse_a_request() {
    let led = led(WAIT);
    let live = led.right(RangeState::Live);
    let apart = RangeDescriptor {
        start: ananke_raft::apply::user_key(b"m0"),
        ..live.clone()
    };
    let moved = RangeDescriptor {
        voters: vec![ServerId(1), ServerId(2), ServerId(8)],
        ..live.clone()
    };
    let both = |right: &RangeDescriptor| Reply::RangeMismatch {
        descriptors: vec![led.left.encode(), right.encode()],
    };
    let changing = Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging));
    let open = Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen));
    let frozen = led.frozen(4, 5);
    let cases = [
        (stands(&apart, false), both(&apart)),
        (stands(&moved, false), both(&moved)),
        (stands(&frozen, false), both(&frozen)),
        (stands(&live, true), changing),
        (says(&live, false, true), open),
    ];
    for (seq, (said, expected)) in (1..).zip(cases) {
        let request = Command::RequestMerge { right: RIGHT.get() };
        asked_of(&led.host, &led.core, led.left.range, seq, request.clone());
        let (_, _, look) = led.one(
            seq * 1000,
            &Command::Lookup {
                key: Bytes::from_static(b"kz"),
            },
        );
        led.answers(4, look, value(live.encode()));
        let (to, _, number) = led.one(seq * 1000 + 1, &led.status(NO_ATTEMPT));
        assert!(led.answers(to, number, said.clone()).is_some());
        let answer = asked_of(&led.host, &led.core, led.left.range, seq, request);
        assert_eq!(answer, (false, Some(expected)), "{said:?}");
    }
}

/// R can have another leader than the one that answered the operator's request, and its node can have a
/// split of R on its list that has closed elsewhere. That leader refuses the freeze and says why. The next
/// tick gives the attempt up, long before the wait is over. Where R is frozen for the attempt, the same
/// answer changes nothing.
// D-262
#[test]
fn an_attempt_whose_right_range_has_an_open_split_is_given_up_at_once() {
    let abort = MergeAbort {
        right: RIGHT.get(),
        begun: 9,
    };
    let abort = Some(Entry::Abort(abort).command());
    for (freeze, expected) in [(None, abort.clone()), (Some(4), abort), (Some(9), None)] {
        let mut led = led(WAIT);
        led.merges(9);
        led.tick();
        let (to, _, seq) = led.one(0, &Entry::Subsume(led.subsume(9)).command());
        let refused = Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen));
        led.answers(to, seq, refused);
        let (to, _, seq) = led.one(1, &led.status(9));
        let right =
            freeze.map_or_else(|| led.right(RangeState::Live), |begun| led.frozen(begun, 5));
        led.answers(to, seq, says(&right, false, true));
        led.tick();
        let proposed = led.proposal().map(|(_, command)| command);
        assert_eq!(proposed, expected, "{freeze:?}");
    }
}

/// An operator's request has a bound of its own. A node whose coordinators wait for less gives an attempt up
/// after that wait, and goes on with the search that the request began. One that waits longer keeps the
/// request as long. A request whose node has lost its office is forgotten with it.
#[test]
fn a_request_outlives_a_short_wait_and_ends_with_the_office() {
    let request = Command::RequestMerge { right: RIGHT.get() };
    let look = Command::Lookup {
        key: Bytes::from_static(b"kz"),
    };
    let abort = MergeAbort {
        right: RIGHT.get(),
        begun: 9,
    };
    let abort = Entry::Abort(abort).command();
    for (wait, lives) in [(25, 100), (130, 130)] {
        let mut led = led(wait);
        asked_of(&led.host, &led.core, led.left.range, 1, request.clone());
        led.merges(9);
        let mut given_up = None;
        for tick in 1..lives {
            led.tick();
            assert!(led.host.answers.is_empty(), "tick {tick}, a wait of {wait}");
            let looks = led.sent(10 * tick);
            let looks = looks.iter().filter(|sent| sent.3 == look).count();
            assert_eq!(looks, usize::from(tick % 10 == 1), "one in each deadline");
            if let Some((_, command)) = led.proposal() {
                assert_eq!(command, abort);
                given_up.get_or_insert(tick);
            }
        }
        assert_eq!(given_up, (wait < lives).then_some(1 + wait));
        led.tick();
        let (_, bytes) = led.host.answers.remove_first(|_| true).expect("an answer");
        let answer = RangedResponse::decode(bytes).expect("it decodes");
        let own = Reply::RangeMismatch {
            descriptors: vec![led.left.encode()],
        };
        assert_eq!((answer.response.seq, answer.response.reply), (1, own));
        assert!(lock(&led.host.merges.state).requests.is_empty());
    }
    let led = led(WAIT);
    asked_of(&led.host, &led.core, led.left.range, 2, request);
    for asked in lock(&led.host.merges.state).requests.values_mut() {
        asked.term -= 1;
    }
    led.tick();
    assert!(led.host.answers.is_empty());
    assert!(lock(&led.host.merges.state).requests.is_empty());
}

/// **One answer, and nothing after it.** Once R's leader has answered, the request is on its way back to
/// L's core and can wait there for longer than a request lives. The operator hears nothing until its turn,
/// and then the request begins the attempt. It ends with the office as any other.
#[test]
fn a_request_that_is_on_its_way_back_is_not_given_up() {
    for keeps_office in [true, false] {
        let mut led = led(WAIT);
        let request = Command::RequestMerge { right: RIGHT.get() };
        let look = Command::Lookup {
            key: Bytes::from_static(b"kz"),
        };
        let live = led.right(RangeState::Live);
        asked_of(&led.host, &led.core, led.left.range, 1, request);
        let (to, _, seq) = led.one(0, &look);
        led.answers(to, seq, value(live.encode()));
        let (to, _, seq) = led.one(1, &led.status(NO_ATTEMPT));
        let back = led.answers(to, seq, stands(&live, false));
        for tick in 0..=REQUEST_LIVES {
            led.tick();
            assert!(led.host.answers.is_empty(), "answered at tick {tick}");
        }
        if keeps_office {
            assert!(led.steps(back.expect("it goes on")), "it begins");
        } else {
            for asked in lock(&led.host.merges.state).requests.values_mut() {
                asked.term -= 1;
            }
            led.tick();
            assert!(led.host.answers.is_empty(), "another leader answers");
        }
        assert!(lock(&led.host.merges.state).requests.is_empty());
    }
}

/// The question to meta where L ends at `kz`.
fn look() -> Command {
    let key = Bytes::from_static(b"kz");
    Command::Lookup { key }
}

/// The first two steps of a question: meta names R's voters, and R's leader is asked. Whom, and under which number.
fn asks_leader(led: &Led, millis: u64) -> (u64, u64) {
    let live = led.right(RangeState::Live);
    let (to, _, seq) = led.one(millis, &look());
    assert!(led.told(to, seq, value(live.encode())).is_empty());
    let (to, _, seq) = led.one(millis + 1, &led.status(NO_ATTEMPT));
    (to, seq)
}

/// **All who want one merge share one question**, and each hears its own answer. One that comes while the
/// question is out sends nothing. The first to come back begins the attempt and the others hear how L stands.
// ananke#420
#[test]
fn requests_for_one_merge_share_one_question_and_each_is_answered() {
    let mut led = led(WAIT);
    led.asks(1);
    let (to, _, seq) = led.one(0, &look());
    led.asks(2);
    assert!(led.sent(1).is_empty(), "nothing goes out for the second");
    let live = led.right(RangeState::Live);
    assert!(led.answers(to, seq, value(live.encode())).is_none());
    let (to, _, seq) = led.one(2, &led.status(NO_ATTEMPT));
    led.asks(3);
    assert!(led.sent(3).is_empty(), "nor for the third");
    assert_eq!(led.questions(), 1);
    let go_on = led.told(to, seq, stands(&live, false));
    assert_eq!(led.questions(), 0, "it has its answer");
    let began: Vec<bool> = go_on.into_iter().map(|one| led.steps(one)).collect();
    assert_eq!(began, [true, false, false], "one attempt");
    let own = Reply::RangeMismatch {
        descriptors: vec![led.left.encode()],
    };
    assert_eq!(led.heard(), Some((2, own.clone())));
    assert_eq!(led.heard(), Some((3, own)));
    assert_eq!(led.heard(), None, "the entry of the first answers it");
    assert!(lock(&led.host.merges.state).requests.is_empty());
}

/// A refusal rests on nothing that R's leader can have said before the request came. Who came while meta was
/// asked is refused by the answer of R's leader. Who came while that one was asked waits for one more answer,
/// also where a later request has had the next question asked before this one was back.
// ananke#420
#[test]
fn no_request_is_refused_by_an_answer_that_can_be_older() {
    let refused = Reply::Outcome(Outcome::Refused(SplitRefusal::SplitOpen));
    for later in [false, true] {
        let mut led = led(WAIT);
        let live = led.right(RangeState::Live);
        led.asks(1);
        let (to, seq) = asks_leader(&led, 0);
        led.asks(2);
        let go_on = led.told(to, seq, says(&live, false, true));
        assert_eq!(go_on.len(), 2);
        let mut next = None;
        if later {
            led.asks(3);
            next = Some(asks_leader(&led, 10));
        }
        for one in go_on {
            assert!(!led.steps(one));
        }
        assert_eq!(led.heard(), Some((1, refused.clone())));
        assert_eq!(led.heard(), None, "the second waits, and so does a third");
        let (to, seq) = next.unwrap_or_else(|| asks_leader(&led, 10));
        let mut go_on = led.told(to, seq, says(&live, false, true)).into_iter();
        assert!(!led.steps(go_on.next().expect("the second")));
        assert_eq!(led.heard(), Some((2, refused.clone())), "later {later}");
        assert_eq!(go_on.count(), usize::from(later));
    }
}

/// A merge may begin on an answer that can be older than the only request that is left: what it says of R is asked again
/// before R is taken in.
// ananke#420
#[test]
fn a_merge_begins_on_an_answer_that_can_be_older() {
    let mut led = led(WAIT);
    let live = led.right(RangeState::Live);
    led.asks(1);
    let (to, seq) = asks_leader(&led, 0);
    led.tick();
    led.asks(2);
    while led.host.answers.is_empty() {
        led.tick();
    }
    assert_eq!(led.heard().map(|(seq, _)| seq), Some(1));
    assert_eq!(led.questions(), 1);
    let mut go_on = led.told(to, seq, stands(&live, false));
    assert_eq!(go_on.len(), 1);
    assert!(led.steps(go_on.remove(0)), "the second begins the attempt");
}

/// An answer about one right range goes to no request that named another one. The answer names the range that is there,
/// so L would begin to merge with one that nobody asked for.
// ananke#420
#[test]
fn an_answer_about_one_right_range_goes_to_no_request_for_another() {
    let mut led = led(WAIT);
    led.asks(1);
    let right = RIGHT.get() + 40;
    let request = Command::RequestMerge { right };
    let said = asked_of(&led.host, &led.core, led.left.range, 2, request);
    assert_eq!(said, (false, None));
    assert_eq!(led.questions(), 2);
    let live = led.right(RangeState::Live);
    let sent = led.sent(0);
    assert_eq!(sent.len(), 2);
    for (to, _, seq, command) in sent {
        assert_eq!(command, look());
        assert!(led.told(to, seq, value(live.encode())).is_empty());
    }
    let (to, _, seq) = led.one(1, &led.status(NO_ATTEMPT));
    let mut go_on = led.told(to, seq, stands(&live, false));
    assert_eq!(go_on.len(), 1, "only the request that named the range");
    assert!(led.steps(go_on.remove(0)));
}

/// A request that waits for a second answer is given up when it would have been without the first.
// ananke#420
#[test]
fn a_request_that_waits_again_keeps_its_deadline() {
    let mut led = led(WAIT);
    let live = led.right(RangeState::Live);
    led.asks(1);
    let (to, seq) = asks_leader(&led, 0);
    led.asks(2);
    let lives = WAIT.max(REQUEST_LIVES);
    let mut ticks = lives / 2;
    for _ in 0..ticks {
        led.tick();
    }
    for one in led.told(to, seq, says(&live, false, true)) {
        assert!(!led.steps(one));
    }
    assert_eq!(led.heard().map(|(seq, _)| seq), Some(1));
    assert_eq!(led.heard(), None, "the second waits again");
    while led.host.answers.is_empty() {
        led.tick();
        ticks += 1;
    }
    assert_eq!(led.heard().map(|(seq, _)| seq), Some(2));
    assert_eq!(ticks, lives, "at its first deadline");
    assert_eq!(led.questions(), 0);
}

/// A request that has its answer and has not come back with it yet hears nothing of the next question.
// ananke#420
#[test]
fn a_request_on_its_way_back_goes_back_once() {
    let mut led = led(WAIT);
    let live = led.right(RangeState::Live);
    led.asks(1);
    let (to, seq) = asks_leader(&led, 0);
    let first = led.told(to, seq, says(&live, false, true));
    assert_eq!(first.len(), 1);
    led.asks(2);
    let (to, seq) = asks_leader(&led, 10);
    let second = led.told(to, seq, says(&live, false, true));
    assert_eq!(second.len(), 1, "only the second request");
    for one in first.into_iter().chain(second) {
        assert!(!led.steps(one));
    }
    assert_eq!(led.heard().map(|(seq, _)| seq), Some(1));
    assert_eq!(led.heard().map(|(seq, _)| seq), Some(2));
    assert_eq!(led.heard(), None);
}

/// Requests that keep coming put no deadline off, and a question lives as long as somebody waits for it: it goes with
/// the last one, whether that is given up or its office is over.
// ananke#420
#[test]
fn a_question_goes_with_the_last_request_that_waits() {
    for keeps_office in [true, false] {
        let led = led(WAIT);
        let mut numbers = Vec::new();
        for tick in 0..50 {
            led.asks(1 + tick);
            numbers.extend(led.sent(10 * tick).into_iter().map(|sent| sent.2));
            led.tick();
        }
        assert_eq!(
            numbers, [numbers[0]; 5],
            "one question, once in each deadline"
        );
        if keeps_office {
            for given_up in 1..=50 {
                assert_eq!(led.questions(), 1, "request {given_up} waits");
                while led.host.answers.is_empty() {
                    led.tick();
                }
                assert_eq!(led.heard().map(|(seq, _)| seq), Some(given_up));
            }
        } else {
            for asked in lock(&led.host.merges.state).requests.values_mut() {
                asked.term -= 1;
            }
            led.tick();
        }
        assert_eq!(led.questions(), 0);
        assert!(led.sent(2000).is_empty(), "and nobody is asked any more");
    }
}

/// Meta knows R by the key at which L ends. Where that has moved, the next request has R looked up at the new end, for
/// all who wait.
// ananke#420
#[test]
fn a_question_follows_the_end_of_the_left_range() {
    let mut led = led(WAIT);
    led.asks(1);
    let (to, _, old) = led.one(0, &look());
    led.left.end = user_key(b"kp");
    lock(&led.host.descriptors).insert(led.left.range, led.left.clone());
    led.asks(2);
    let key = Bytes::from_static(b"kp");
    let (_, _, new) = led.one(1, &Command::Lookup { key });
    let live = led.right(RangeState::Live);
    assert!(led.answers(to, old, value(live.encode())).is_none());
    assert!(
        led.sent(2).is_empty(),
        "an answer about the old end says nothing"
    );
    assert!(led.answers(to, new, value(live.encode())).is_none());
    let (to, _, seq) = led.one(3, &led.status(NO_ATTEMPT));
    assert_eq!(led.told(to, seq, stands(&live, false)).len(), 2);
}

/// Nothing tells the node to begin a coordinator: an attempt that applies after its leader took office has
/// one at the next tick, each attempt has one, and a leader of a new term has a new one.
#[test]
fn every_tick_looks_for_attempts() {
    let mut led = led(WAIT);
    led.tick();
    assert_eq!(led.attempts(), []);
    led.merges(9);
    led.tick();
    assert_eq!(led.attempts(), [9]);
    let subsume = Entry::Subsume(led.subsume(9)).command();
    let (to, range, seq) = led.one(0, &subsume);
    assert_eq!((to, range), (1, RIGHT));
    // In a new term it knows nothing of what the old one had heard.
    led.answers(1, seq, DONE);
    for attempt in lock(&led.host.merges.state).attempts.values_mut() {
        attempt.term -= 1;
    }
    led.tick();
    assert_eq!(led.attempts(), [9]);
    assert_eq!(led.one(1, &subsume).1, RIGHT, "it begins again");
    let follower = Raft::new(
        ServerId(1),
        Configuration::of(&[ServerId(1)]),
        RaftConfig::default(),
        7,
    );
    led.core = follower;
    led.tick();
    assert_eq!(led.attempts(), [], "the office is over");
}

/// A node whose merges are carried out by hand does nothing for one, however long it waits. It makes no
/// coordinator for the attempt of a range that it leads, and about a frozen range that it leads it asks
/// nobody.
#[test]
fn a_node_whose_merges_go_by_hand_carries_none_on() {
    let mut led = led(WAIT);
    led.host.range_variants = RangeVariants::of(&[RangeVariant::MergesByHand]);
    let waits = |led: &Led| {
        for _ in 0..3 * WAIT {
            led.tick();
        }
        assert!(led.sent(0).is_empty() && led.proposal().is_none());
    };
    led.merges(9);
    waits(&led);
    assert_eq!(led.attempts(), []);
    frozen_at(&mut led);
    waits(&led);
    assert!(lock(&led.host.merges.state).thaws.is_empty());
}

/// An attempt from its freeze to its end, where one replica of R never says that it is frozen for it. R
/// is frozen, then its leader says how it stands, then each replica is asked. Nothing is proposed before
/// the wait is over, then the abort, once, and no `Merge` after it, although the last replica answers
/// then. R is freed only after L's table has the abort, and the coordinator ends when R's leader has
/// answered.
#[test]
fn an_attempt_is_given_up_after_its_wait_and_then_the_right_range_is_freed() {
    let mut led = led(WAIT);
    led.merges(9);
    let replica = led.host.replica(led.left.range).expect("L is here");
    led.tick();
    let (to, _, seq) = led.one(0, &Entry::Subsume(led.subsume(9)).command());
    led.answers(to, seq, DONE);
    let status = led.status(9);
    let (to, _, seq) = led.one(1, &status);
    // R's leader still has a change under way: it is asked again at the deadline, a heartbeat's interval
    // after the first ask, and R stays frozen.
    led.answers(to, seq, stands(&led.frozen(9, 5), true));
    led.tick();
    assert!(led.sent(19).is_empty());
    let (to, _, seq) = led.one(20, &status);
    // An answer of an earlier attempt under an old number, and one under this number.
    led.answers(to, seq + 1, stands(&led.frozen(4, 3), false));
    led.answers(to, seq, stands(&led.frozen(9, 5), false));
    led.tick();
    let sent = led.sent(101);
    assert_eq!(
        sent.iter().map(|sent| sent.0).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert!(sent.iter().all(|sent| sent.3 == Command::ProbeReplica));
    let seq = sent[0].2;
    led.answers(1, seq, value(led.frozen(9, 5).encode()));
    led.answers(2, seq, value(led.right(RangeState::Live).encode()));
    led.answers(3, seq, value(led.frozen(4, 3).encode()));
    led.tick();
    assert!(led.sent(102).is_empty(), "the others have the question");
    let left: Vec<u64> = led.sent(200).iter().map(|sent| sent.0).collect();
    assert_eq!(left, [2, 3]);
    led.answers(2, seq, value(led.frozen(9, 5).encode()));
    // Four ticks are gone, and the first ask was at the first.
    for tick in 4..WAIT {
        led.tick();
        assert!(led.proposal().is_none(), "nothing before the bound");
        let behind: Vec<u64> = led.sent(tick * 100).iter().map(|sent| sent.0).collect();
        assert_eq!(behind, [3], "the others have R frozen");
    }
    led.tick();
    let (local, command) = led.proposal().expect("the abort");
    let abort = MergeAbort {
        right: RIGHT.get(),
        begun: 9,
    };
    assert_eq!(command, Entry::Abort(abort).command());
    // The core had no time for it before the next tick, which asks again. The first one still counts,
    // and with it the later one is done.
    led.tick();
    let (again, _) = led.proposal().expect("the core has not taken it");
    assert!(led.steps(local), "the tick wants the same");
    assert!(!led.steps(again), "one is in the log");
    knows_all_frozen(&led);
    led.tick();
    assert!(
        led.proposal().is_none(),
        "once in a term, and one end alone"
    );
    assert!(
        led.sent(20_000).is_empty(),
        "R stays frozen until the abort has applied"
    );
    lock(&replica).given_up.push(AbortRecord {
        left: led.left.range.get(),
        left_start: led.left.start.clone(),
        begun: 9,
    });
    led.becomes(RangeState::Live);
    led.tick();
    let unfreeze = Unfreeze {
        from: led.left.range.get(),
        begun: 9,
        index: 5,
    };
    let (_, _, seq) = led.one(20_001, &Entry::Unfreeze(unfreeze).command());
    led.tick();
    assert_eq!(led.attempts(), [9], "until R's leader has answered");
    led.answers(1, seq, DONE);
    led.tick();
    assert_eq!(led.attempts(), []);
}

/// R's leader has said that R is frozen for the attempt at 9, and every replica has.
fn knows_all_frozen(led: &Led) {
    let mut state = lock(&led.host.merges.state);
    let attempt = state.attempts.get_mut(&(led.left.range, 9));
    let attempt = attempt.expect("L merges");
    attempt.stands.push(Status {
        right: led.frozen(9, 5),
        frozen: true,
        changing: false,
        open: false,
    });
    attempt.applied = led.left.voters.iter().map(|voter| (*voter, 5)).collect();
}

/// The `Merge` of the attempt at 9, whose freeze stands at 5 in R's log.
fn completes(led: &Led) -> Command {
    let merge = merge::Merge {
        right: led.frozen(9, 5),
        begun: 9,
        right_index: 5,
    };
    Entry::Merge(merge).command()
}

/// L as the attempt at 9 leaves it on this node once its `Merge` has applied.
fn merged(led: &mut Led) {
    led.left = merge::merged(&led.left, &led.frozen(9, 5), Rules::ALL);
    lock(&led.host.descriptors).insert(led.left.range, led.left.clone());
}

/// **An attempt that is completed.** Two replicas of R are frozen for it, and nothing is proposed until the
/// third says so too, whichever that is: the one on the node of L's leader counts like any other. At the next
/// tick L's leader proposes `Merge`, with R as it is frozen. It goes on asking until the core has taken one, and
/// then every older request is done. From then on it proposes nothing, also after the wait. When the entry
/// has applied, the attempt is over: nobody is asked for anything, and R is not freed.
// D-267
#[test]
fn an_attempt_is_completed_once_every_replica_has_the_freeze() {
    for last in [1, 2, 3] {
        let mut led = led(WAIT);
        led.merges(9);
        led.tick();
        let (to, _, seq) = led.one(0, &Entry::Subsume(led.subsume(9)).command());
        led.answers(to, seq, DONE);
        let (to, _, seq) = led.one(1, &led.status(9));
        led.answers(to, seq, stands(&led.frozen(9, 5), false));
        led.tick();
        let seq = led.sent(2)[0].2;
        for server in [1, 2, 3] {
            // The last one is frozen for an older attempt, so it says nothing about this one.
            let begun = if server == last { (4, 3) } else { (9, 5) };
            led.answers(server, seq, value(led.frozen(begun.0, begun.1).encode()));
        }
        led.tick();
        assert!(
            led.proposal().is_none(),
            "{last} has not applied the freeze"
        );
        let behind: Vec<u64> = led.sent(200).iter().map(|sent| sent.0).collect();
        assert_eq!(behind, [last]);
        led.answers(last, seq, value(led.frozen(9, 5).encode()));
        led.tick();
        let (first, command) = led.proposal().expect("`Merge`");
        assert_eq!(command, completes(&led), "{last}");
        led.tick();
        let (again, command) = led.proposal().expect("the core has not taken it");
        assert_eq!(command, completes(&led), "{last}");
        assert!(led.sent(10_000).is_empty(), "every replica has R frozen");
        assert!(led.steps(first), "the tick wants the same");
        assert!(!led.steps(again), "one is in the log");
        let expected = TraceEvent::RangeMergeProposed {
            server: 1,
            range: led.left.range.get(),
            right: RIGHT.get(),
            begun: 9,
            end: MergeEnd::Merge,
            index: led.core.last_index(),
            term: led.core.term(),
            own_term_applied: true,
        };
        assert_eq!(led.ends(), [expected]);
        for _ in 0..2 * WAIT {
            led.tick();
            assert!(led.proposal().is_none(), "an attempt has one end");
        }
        assert_eq!(led.attempts(), [9], "it is open until the entry applies");
        merged(&mut led);
        led.tick();
        assert_eq!(led.attempts(), [], "it is over");
        assert!(led.proposal().is_none());
        assert!(led.sent(20_000).is_empty(), "R is not freed");
    }
}

/// **The coordinator keeps the rules that its node keeps**, and leaves out what a variant leaves out
/// (`rules_under`). With the voters of the two ranges apart, the request is refused, and an attempt whose R
/// was read so is given up at once. Not under `MergeDivergentReplicas`: there the request begins an attempt,
/// and the attempt is completed. While one replica of R has not said that it is frozen, nothing is
/// proposed. Under `MergeBeforeRightApplied` a majority is enough.
// D-267
#[test]
fn a_coordinator_keeps_the_rules_that_its_node_keeps() {
    let divergent = RangeVariants::of(&[RangeVariant::MergeDivergentReplicas]);
    let early = RangeVariants::of(&[RangeVariant::MergeBeforeRightApplied]);
    let low = RangeVariants::of(&[RangeVariant::MergeTakesLeftGeneration]);
    let elsewhere = vec![ServerId(1), ServerId(2), ServerId(8)];
    for variants in [RangeVariants::correct(), divergent, early, low] {
        let mut led = led(WAIT);
        led.host.range_variants = variants;
        let moved = |right: RangeDescriptor| RangeDescriptor {
            voters: elsewhere.clone(),
            ..right
        };
        let request = Command::RequestMerge { right: RIGHT.get() };
        asked_of(&led.host, &led.core, led.left.range, 1, request.clone());
        let look = Command::Lookup {
            key: Bytes::from_static(b"kz"),
        };
        let (_, _, seq) = led.one(0, &look);
        led.answers(4, seq, value(led.right(RangeState::Live).encode()));
        let (to, _, seq) = led.one(1, &led.status(NO_ATTEMPT));
        let live = moved(led.right(RangeState::Live));
        assert!(led.answers(to, seq, stands(&live, false)).is_some());
        let (begins, _) = asked_of(&led.host, &led.core, led.left.range, 1, request);
        assert_eq!(begins, variants == divergent, "{variants}: the request");

        led.merges(9);
        led.tick();
        let named = |led: &Led, right: RangeDescriptor, applied: &[u64]| {
            let mut state = lock(&led.host.merges.state);
            let attempt = state.attempts.get_mut(&(led.left.range, 9));
            let attempt = attempt.expect("L merges");
            attempt.applied = applied.iter().map(|on| (ServerId(*on), 5)).collect();
            attempt.stands.push(Status {
                right,
                frozen: true,
                changing: false,
                open: false,
            });
        };
        named(&led, led.frozen(9, 5), &[1, 3]);
        led.tick();
        let merges = |led: &Led| led.proposal().map(|(_, command)| command == completes(led));
        let expected = (variants == early).then_some(true);
        assert_eq!(merges(&led), expected, "{variants}: a majority");

        led.merges(9);
        lock(&led.host.merges.state).attempts.clear();
        led.tick();
        named(&led, moved(led.frozen(9, 5)), &[1, 2, 8]);
        led.tick();
        let (_, command) = led.proposal().expect("an end of the attempt");
        let gives_up = matches!(command, Command::MergeAbort { .. });
        assert_eq!(gives_up, variants != divergent, "{variants}: {command:?}");
    }
}

/// **A `Merge` that the core has not taken when the wait is over** is not appended any more: the leader gives
/// the attempt up in its place.
// D-267
#[test]
fn a_merge_that_nobody_has_taken_at_the_bound_gives_way_to_the_abort() {
    let mut led = led(WAIT);
    led.merges(9);
    led.tick();
    knows_all_frozen(&led);
    let mut asked = Vec::new();
    for _ in 1..WAIT {
        led.tick();
        let (local, command) = led.proposal().expect("`Merge`");
        assert_eq!(command, completes(&led));
        asked.push(local);
    }
    led.tick();
    let (local, command) = led.proposal().expect("the abort");
    assert!(matches!(command, Command::MergeAbort { .. }), "{command:?}");
    for late in asked {
        assert!(!led.steps(late), "the tick wants the abort");
    }
    assert!(led.steps(local));
    assert_eq!(led.ends().len(), 1);
}

/// **An end that an earlier leader left in the log.** The next one has not applied it, and does not know of it.
/// Until an entry of its own term has applied it proposes neither end, though it knows that every replica of
/// R is frozen, and though its wait passes. Once that entry has applied, so has everything below it. If L is
/// still in the attempt then, no end of it stood there, and the leader proposes one. A leader takes an attempt up
/// only from that entry on (D-NNN), so the coordinator's own look is shown on one that takes it up in its
/// first tick.
// D-267
#[test]
fn a_leader_waits_for_what_an_earlier_one_left_in_the_log() {
    for ended in [true, false] {
        for wait in [WAIT, 1] {
            let mut led = led(wait);
            led.host.range_variants = RangeVariants::of(&[RangeVariant::AttemptTakenUpAtOnce]);
            let applied = std::mem::replace(&mut led.core, just_elected());
            led.merges(9);
            led.tick();
            knows_all_frozen(&led);
            for _ in 0..WAIT / 2 {
                led.tick();
                assert!(
                    led.proposal().is_none(),
                    "its own term's entry is not applied"
                );
            }
            if ended {
                merged(&mut led);
            }
            led.core = applied;
            led.tick();
            let next = led.proposal().map(|(_, command)| command);
            let end = match (ended, wait) {
                (true, _) => None,
                (false, WAIT) => Some(completes(&led)),
                (false, _) => Some(Command::MergeAbort {
                    right: RIGHT.get(),
                    begun: 9,
                }),
            };
            assert_eq!(next, end, "ended {ended}, a wait of {wait}");
        }
    }
}

/// **Two attempts of L at once.** The first is over, and the answer that R is free has not come yet, when the
/// second begins. At each step of the second every answer that the first had comes once more. None of them
/// counts for the second: it knows what it knew before and sends nothing for it.
#[test]
fn a_late_answer_to_an_older_attempt_says_nothing_about_a_newer_one() {
    let mut led = led(WAIT);
    let replica = led.host.replica(led.left.range).expect("L is here");
    let knows = |led: &Led, begun| {
        let state = lock(&led.host.merges.state);
        let attempt = &state.attempts[&(led.left.range, begun)];
        let (stands, applied) = (attempt.stands.len(), attempt.applied.clone());
        let errand = (attempt.errand.number, attempt.errand.frozen);
        (stands, applied, attempt.freed, errand)
    };
    let (mut late, mut millis) = (Vec::<(u64, u64, Reply)>::new(), 0);
    for (begun, index) in [(9, 5), (20, 15)] {
        led.merges(begun);
        led.tick();
        let frozen = led.frozen(begun, index);
        let ends = Unfreeze {
            from: led.left.range.get(),
            begun,
            index,
        };
        let steps = [
            (Entry::Subsume(led.subsume(begun)).command(), 1, DONE),
            (led.status(begun), 1, stands(&frozen, false)),
            (Command::ProbeReplica, 3, value(frozen.encode())),
            (Entry::Unfreeze(ends).command(), 1, DONE),
        ];
        let mut own = Vec::new();
        for (step, (command, servers, reply)) in steps.into_iter().enumerate() {
            let last = step == 3;
            if last {
                let after_the_wait = (0..=WAIT).find_map(|_| {
                    led.tick();
                    led.proposal()
                });
                let (local, abort) = after_the_wait.expect("the abort");
                assert!(matches!(abort, Command::MergeAbort { .. }), "{abort:?}");
                assert!(led.steps(local));
                lock(&replica).given_up.push(AbortRecord {
                    left: led.left.range.get(),
                    left_start: led.left.start.clone(),
                    begun,
                });
                led.becomes(RangeState::Live);
                led.tick();
            }
            millis += 1;
            let mut asked = led.sent(millis);
            asked.retain(|sent| sent.3 == command);
            assert_eq!(asked.len(), servers, "{command:?}");
            let before = knows(&led, begun);
            for (to, seq, reply) in &late {
                assert!(led.answers(*to, *seq, reply.clone()).is_none());
            }
            assert_eq!(knows(&led, begun), before, "after {command:?}");
            assert!(led.sent(millis).is_empty(), "after {command:?}");
            for (to, _, seq, _) in asked {
                own.push((to, seq, reply.clone()));
                // The answer of one replica is lost, so the attempt is given up. The answer that ends
                // the first attempt comes only once the second stands.
                let lost = command == Command::ProbeReplica && to == 3;
                if !lost && (begun == 20 || !last) {
                    led.answers(to, seq, reply.clone());
                }
            }
            led.tick();
            let left = if begun == 20 && last {
                vec![]
            } else {
                vec![begun]
            };
            assert_eq!(led.attempts(), left, "after {command:?}");
        }
        late = own;
    }
}

/// **A number begins one attempt.** The operator's request, a copy of it and a second request come all at
/// once and begin one attempt, and no other as long as that one stands. It ends early here, since R has
/// changed. From then on a copy of the first request asks nobody, begins nothing and hears how L stands.
/// That stays so once the log has dropped the entry that began the attempt, and once the node leads L no
/// more. A request under a new number begins a second attempt, with R as it stands now.
#[test]
fn a_number_begins_one_attempt_however_late_a_copy_of_the_request_comes() {
    let mut led = led(WAIT);
    let request = Command::RequestMerge { right: RIGHT.get() };
    let ask = |led: &Led, seq| asked_of(&led.host, &led.core, led.left.range, seq, request.clone());
    let standing = |led: &Led| Reply::RangeMismatch {
        descriptors: vec![led.left.encode()],
    };
    // Meta's leader and then R's answer each request that waits.
    let found = |led: &Led, right: &RangeDescriptor, millis| -> Vec<Local> {
        for (to, _, seq, _) in led.sent(millis) {
            led.answers(to, seq, value(right.encode()));
        }
        let asked = led.sent(millis + 1);
        let go_on = |(to, _, seq, _)| led.told(to, seq, stands(right, false));
        asked.into_iter().flat_map(go_on).collect()
    };
    for seq in [1, 1, 2] {
        assert_eq!(ask(&led, seq), (false, None));
    }
    let mut right = led.right(RangeState::Live);
    let mut taken = Vec::new();
    for local in found(&led, &right, 0) {
        taken.push(led.steps(local));
    }
    assert_eq!(taken, [true, false], "one attempt for both");
    let (_, bytes) = led.host.answers.remove_first(|_| true).expect("an answer");
    let answer = RangedResponse::decode(bytes).expect("it decodes").response;
    assert_eq!((answer.seq, answer.reply), (2, standing(&led)));
    assert_eq!(ask(&led, 1), (false, None), "its entry will answer it");
    let begun = led.core.last_index();
    led.core.step(Input::Applied(begun));
    led.merges(begun);
    for seq in [1, 3] {
        assert_eq!(ask(&led, seq), (false, Some(standing(&led))), "it stands");
    }
    led.tick();
    let (to, _, seq) = led.one(10, &Entry::Subsume(led.subsume(begun)).command());
    led.answers(to, seq, DONE);
    let (to, _, seq) = led.one(11, &led.status(begun));
    right.generation += 1;
    led.answers(to, seq, stands(&right, false));
    led.tick();
    let (local, command) = led.proposal().expect("the abort, before the wait is over");
    let abort = MergeAbort {
        right: RIGHT.get(),
        begun,
    };
    assert_eq!(command, Entry::Abort(abort).command());
    assert!(led.steps(local));
    led.core.step(Input::Applied(led.core.last_index()));
    led.becomes(RangeState::Live);
    led.tick();
    assert_eq!(led.attempts(), []);
    let begins_nothing = |led: &Led, copy: &str| {
        assert_eq!(ask(led, 1), (false, Some(standing(led))), "{copy}");
        assert!(lock(&led.host.merges.state).requests.is_empty(), "{copy}");
    };
    begins_nothing(&led, "a copy after the attempt's end");
    led.core.step(Input::SnapshotTaken {
        index: led.core.applied(),
        term: led.core.term(),
    });
    assert!(led.core.first_index() > begun, "the entry has left the log");
    begins_nothing(&led, "a copy after the log has dropped the entry");
    let before = led.left.clone();
    merged(&mut led);
    begins_nothing(&led, "a copy after L has taken R in");
    led.left = before;
    led.becomes(led.left.state.clone());
    assert_eq!(ask(&led, 4), (false, None), "it is searched for anew");
    let again = found(&led, &right, 200).pop().expect("R's leader is found");
    assert!(led.steps(again));
    let begin = MergeBegin {
        right: RIGHT.get(),
        right_generation: GENERATION + 1,
        boundary: led.left.end.clone(),
        voters: led.left.voters.clone(),
    };
    let entry = led.core.log().last().expect("an entry");
    let begin = ananke_raft::types::Payload::Command(Entry::Begin(begin).command().encode());
    assert_eq!(format!("{:?}", entry.payload), format!("{begin:?}"));
    assert!(led.core.last_index() > begun + 1);
    let (last, term) = (led.core.last_index(), led.core.term());
    led.core.step(Input::Message {
        from: ServerId(2),
        message: Message::AppendEntries {
            term: term + 1,
            prev_index: last,
            prev_term: term,
            entries: Vec::new(),
            commit: last,
            sent: 0,
            settled: false,
        },
        now: 0,
    });
    assert_eq!(led.core.role(), Role::Follower);
    begins_nothing(&led, "a copy after the node has lost its office");
}

/// **A frozen range that was taken in.** Its core has left the node with the merge, so its leader is no
/// leader any more, and what it had asked is not asked again.
// D-267
#[test]
fn a_frozen_range_that_was_taken_in_has_nothing_left_to_ask() {
    let mut led = led(0);
    frozen_at(&mut led);
    for _ in 0..=led.host.raft.election_ticks.1 {
        led.tick();
    }
    looks(&led, 0);
    led.host.ticked(&Cores::new(NodeVariants::correct()));
    assert!(lock(&led.host.merges.state).thaws.is_empty());
    assert!(led.sent(10_000).is_empty());
}

/// A leader that has applied no entry of its own term yet.
fn just_elected() -> Raft {
    let mut core = Raft::new(
        ServerId(1),
        Configuration::of(&[ServerId(1)]),
        RaftConfig::default(),
        7,
    );
    core.step(Input::Campaign);
    assert!(core.role() == Role::Leader && !core.applied_own_term());
    core
}

/// **An attempt whose end can be in the log.** A leader that has applied no entry of its own term asks nobody
/// for the freeze: the right range can be free again, on an abort that this leader has not applied. Once it
/// has applied one it takes the attempt up, and its wait counts from there. The variant asks in its first tick.
// D-NNN
#[test]
fn a_leader_takes_an_attempt_up_once_it_has_applied_an_entry_of_its_own_term() {
    for variants in [
        RangeVariants::correct(),
        RangeVariants::of(&[RangeVariant::AttemptTakenUpAtOnce]),
    ] {
        let early = variants != RangeVariants::correct();
        let mut led = led(WAIT);
        led.host.range_variants = variants;
        led.merges(9);
        let later = std::mem::replace(&mut led.core, just_elected());
        assert_eq!(led.core.term(), later.term());
        let asks = |led: &Led, millis| {
            let sent = led.sent(millis);
            (sent.iter()).any(|(.., command)| matches!(command, Command::Subsume { .. }))
        };
        for tick in 0..WAIT / 2 {
            led.tick();
            assert_eq!(asks(&led, tick * 100), early, "tick {tick}");
        }
        led.core = later;
        if early {
            continue;
        }
        led.tick();
        assert!(asks(&led, 100_000), "it takes the attempt up");
        for tick in 1..WAIT {
            assert!(led.proposal().is_none(), "tick {tick}");
            led.tick();
        }
        led.tick();
        assert!(led.proposal().is_some(), "the abort, after the wait");
    }
}

/// Every end of an attempt that the host proposes is in its trace: which attempt it is, where the
/// entry stands, and whether the leader had applied an entry of its own term when the core took it.
/// A proposal that the core did not take has no record.
#[test]
fn the_trace_says_which_attempt_a_proposal_ends() {
    for own_term_applied in [true, false] {
        let mut led = led(0);
        led.merges(9);
        led.tick();
        let (late, _) = led.proposal().expect("the abort");
        led.tick();
        let (local, _) = led.proposal().expect("the abort, which is asked for again");
        if !own_term_applied {
            let early = just_elected();
            assert_eq!(early.term(), led.core.term());
            led.core = early;
        }
        assert_eq!(led.ends(), []);
        assert!(led.steps(late), "the tick wants the same");
        let expected = TraceEvent::RangeMergeProposed {
            server: 1,
            range: led.left.range.get(),
            right: RIGHT.get(),
            begun: 9,
            end: MergeEnd::Abort,
            index: led.core.last_index(),
            term: led.core.term(),
            own_term_applied,
        };
        assert_eq!(led.ends(), std::slice::from_ref(&expected));
        assert!(!led.steps(local), "one is in the log");
        assert_eq!(led.ends(), [expected]);
    }
}

/// The node has applied the abort of the attempt that froze its range.
fn abort_is_here(led: &Led) {
    let replica = Arc::new(Mutex::new(Replica::new()));
    lock(&replica).given_up.push(AbortRecord {
        left: RIGHT.get(),
        left_start: ananke_raft::apply::user_key(b"a"),
        begun: 4,
    });
    lock(&led.host.replicas).insert(RIGHT, replica);
}

/// **A busy core appends it too.** It comes to each request of the tick one tick late, and the tick has
/// asked again by then. That goes for the abort and for the `Unfreeze` of a frozen range. Of all the
/// requests one is appended.
#[test]
fn what_waits_for_longer_than_a_tick_is_appended_once() {
    for frozen in [false, true] {
        let mut led = led(WAIT);
        if frozen {
            frozen_at(&mut led);
            abort_is_here(&led);
        } else {
            led.merges(9);
        }
        for _ in 0..=WAIT {
            led.tick();
        }
        let last = lock(&led.host.merges.state).seq;
        let wants = |number| (led.host.merges).wants(led.left.range, led.core.term(), number);
        assert!(
            wants(last) && !wants(last.wrapping_sub(1)),
            "frozen {frozen}: from the first on"
        );
        let first = led.core.last_index() + 1;
        let taken = (0..200).position(|_| {
            led.tick();
            let (oldest, _) = led.proposal().expect("the tick asks for it");
            led.steps(oldest)
        });
        assert!(taken.is_some(), "frozen {frozen}: none in 200 ticks");
        assert_eq!(led.core.last_index(), first);
        while let Some((later, _)) = led.proposal() {
            assert!(!led.steps(later), "frozen {frozen}: one is in the log");
        }
        led.tick();
        assert!(led.proposal().is_none(), "frozen {frozen}: once in a term");
    }
}

/// Requests for one act do not stand for another. No request for `Merge` is appended once the tick asks for
/// the abort, and none for the abort once the attempt is over.
#[test]
fn a_request_for_what_the_tick_wants_no_more_is_dropped() {
    let mut led = led(WAIT);
    led.merges(9);
    for _ in 0..WAIT {
        led.tick();
    }
    assert!(led.proposal().is_none(), "the bound has not passed");
    let (range, term) = (led.left.range, led.core.term());
    let merge = merge::Merge {
        right: led.frozen(9, 5),
        begun: 9,
        right_index: 5,
    };
    {
        // As the coordinator asks once every replica has answered. Its numbers go past the largest.
        let mut state = lock(&led.host.merges.state);
        let attempt = state.attempts.get_mut(&(range, 9)).expect("L merges");
        let asks = Asks::with(Some(Asks::with(None, u64::MAX - 1)), 1);
        attempt.proposal = Some((asks, Act::Merge(merge)));
        attempt.stands.push(Status {
            right: led.frozen(9, 5),
            frozen: true,
            changing: true,
            open: false,
        });
        state.seq = 1;
    }
    let numbers = [u64::MAX - 2, u64::MAX - 1, u64::MAX, 0, 1, 2, 3, 4];
    let wanted = |led: &Led| -> Vec<u64> {
        let wants = |number: &u64| led.host.merges.wants(range, term, *number);
        numbers.into_iter().filter(wants).collect()
    };
    assert_eq!(wanted(&led), [u64::MAX - 1, u64::MAX, 0, 1]);
    led.tick();
    assert_eq!(wanted(&led), [2], "the abort in the place of `Merge`");
    led.tick();
    assert_eq!(wanted(&led), [2, 3]);
    let (first, _) = led.proposal().expect("the abort");
    let (second, _) = led.proposal().expect("the core has not taken it");
    // The abort of an earlier leader applies in the meantime.
    let replica = led.host.replica(range).expect("L is here");
    lock(&replica).given_up.push(AbortRecord {
        left: range.get(),
        left_start: led.left.start.clone(),
        begun: 9,
    });
    led.becomes(RangeState::Live);
    led.tick();
    assert_eq!(led.attempts(), [9], "R is to be freed");
    assert!(!led.steps(first) && !led.steps(second), "it is over");
    assert_eq!(led.ends(), []);
}

/// A node that was given no wait gives up at once the attempt that it finds, but not before it has
/// applied an entry of its own term.
#[test]
fn a_leader_without_a_wait_gives_an_attempt_up_once_it_may_propose() {
    let mut led = led(0);
    led.merges(9);
    let applied = std::mem::replace(&mut led.core, just_elected());
    led.tick();
    assert!(led.proposal().is_none());
    led.core = applied;
    led.tick();
    let (local, command) = led.proposal().expect("the abort");
    assert!(matches!(command, Command::MergeAbort { begun: 9, .. }));
    let run = lock(&led.host.ids).run();
    assert!(
        matches!(local, Local::Request { request, .. } if request.seq == run + 1),
        "no run of the node uses the number of another"
    );
    assert!(led.sent(0).is_empty(), "R is not frozen for it");
}

/// The led range is frozen now, for an attempt of the range [`RIGHT`].
fn frozen_at(led: &mut Led) {
    led.becomes(RangeState::Subsumed {
        into: RIGHT.get(),
        into_start: ananke_raft::apply::user_key(b"a"),
        begun: 4,
        index: 5,
    });
}

fn thawed() -> Command {
    let unfreeze = Unfreeze {
        from: RIGHT.get(),
        begun: 4,
        index: 5,
    };
    Entry::Unfreeze(unfreeze).command()
}

/// **One node can lead both ranges.** What its task asks of R then comes back to it over the network, under
/// numbers that its tick never gave out. Its core takes that as from any other node. What its tick asked for
/// and does not want any more is dropped.
#[test]
fn a_node_that_leads_both_ranges_takes_what_its_own_task_asks() {
    let mut led = led(WAIT);
    let ask = |led: &Led, client| Local::Request {
        range: led.left.range,
        from: client_addr(),
        request: Request {
            client,
            seq: 1,
            command: thawed(),
        },
    };
    let (task, tick) = (merge_client(led.host.id), merge_tick_client(led.host.id));
    assert!(!led.steps(ask(&led, tick)), "the tick asked for nothing");
    assert!(led.steps(ask(&led, task)));
}

/// The two requests that ask meta for whom to ask, as `(to, number)`: by L's start key and by R's own.
fn looks(led: &Led, millis: u64) -> [(u64, u64); 2] {
    let sent = led.sent(millis);
    let look = |key: &'static [u8]| Command::Lookup {
        key: Bytes::from_static(key),
    };
    let commands: Vec<&Command> = sent.iter().map(|sent| &sent.3).collect();
    assert_eq!(commands, [&look(b"a"), &look(b"k0")]);
    assert!(sent.iter().all(|sent| sent.1 == META_RANGE));
    assert_ne!(sent[0].2, sent[1].2, "each has a number of its own");
    [(sent[0].0, sent[0].2), (sent[1].0, sent[1].2)]
}

/// The leader of a frozen range asks what became of the attempt after its wait, and after each wait again. Each
/// ask begins with meta, since the record moves with L's start key, and whoever holds that key is asked.
/// It proposes the unfreeze on the record alone, and once.
#[test]
fn the_leader_of_a_frozen_range_asks_for_the_abort_until_it_hears_of_one() {
    let mut led = led(WAIT);
    frozen_at(&mut led);
    for _ in 0..WAIT {
        led.tick();
        assert!(led.sent(0).is_empty() && led.proposal().is_none());
    }
    let status = Command::MergeStatus {
        left: RIGHT.get(),
        begun: 4,
    };
    let heir = RangeDescriptor {
        range: RangeId(9),
        voters: vec![ServerId(7), ServerId(8)],
        ..led.right(RangeState::Live)
    };
    let open = Standing {
        status: Status {
            frozen: false,
            changing: false,
            open: false,
            right: heir.clone(),
        },
        given_up: false,
    };
    let given_up = Standing {
        given_up: true,
        ..open.clone()
    };
    for (round, standing) in [open, given_up].into_iter().enumerate() {
        let at = 1000 * (round as u64 + 1);
        led.tick();
        let [(to, seq), _] = looks(&led, at);
        led.answers(to, seq, value(heir.encode()));
        let (to, range, seq) = led.one(at + 1, &status);
        assert_eq!((to, range), (7, RangeId(9)));
        led.answers(to, seq, value(standing.encode()));
        // The other key's request has had no answer, and goes on.
        assert_eq!(led.sent(at + 100).len(), 1);
        for errand in &mut lock(&led.host.merges.state)
            .thaws
            .get_mut(&led.left.range)
            .expect("it is frozen")
            .errands
        {
            errand.turn_to(None);
        }
        if round == 0 {
            for _ in 1..WAIT {
                led.tick();
                assert!(led.sent(at + 500).is_empty() && led.proposal().is_none());
            }
        }
    }
    led.tick();
    let (late, command) = led.proposal().expect("the unfreeze");
    assert_eq!(command, thawed());
    led.tick();
    let (local, _) = led.proposal().expect("the core has not taken it");
    assert!(led.steps(late), "the tick wants the same");
    assert!(!led.steps(local), "one is in the log");
    led.tick();
    assert!(led.proposal().is_none(), "once in a term");
    assert!(led.sent(9000).is_empty(), "nobody is asked any more");
}

/// A node that has applied the abort itself asks nobody. It looks at what it has in its trace, and at no
/// record of another attempt.
#[test]
fn a_node_that_has_applied_the_abort_itself_asks_nobody() {
    let mut led = led(WAIT);
    frozen_at(&mut led);
    let replica = Arc::new(Mutex::new(Replica::new()));
    let record = |begun| AbortRecord {
        left: RIGHT.get(),
        left_start: ananke_raft::apply::user_key(b"a"),
        begun,
    };
    lock(&replica).given_up.push(record(3));
    lock(&led.host.replicas).insert(RIGHT, replica.clone());
    for _ in 0..=WAIT {
        led.tick();
    }
    assert!(led.proposal().is_none(), "another attempt's record");
    looks(&led, 0);
    lock(&replica).given_up.push(record(4));
    for _ in 1..WAIT {
        led.tick();
        assert!(led.proposal().is_none());
    }
    led.tick();
    assert_eq!(led.proposal().expect("the unfreeze").1, thawed());
    assert!(led.sent(9000).is_empty(), "nobody is asked any more");
}

/// The wait of a node that was told none is the longest election timeout. It begins again in each
/// term, and what a leader has heard ends with its office and with the freeze.
#[test]
fn a_frozen_range_is_asked_about_also_by_a_node_without_a_wait_and_in_every_term() {
    let mut led = led(0);
    frozen_at(&mut led);
    let longest = led.host.raft.election_ticks.1;
    for _ in 0..longest {
        led.tick();
        assert!(led.sent(0).is_empty());
    }
    led.tick();
    looks(&led, 0);
    let thaws = |led: &Led| {
        let state = lock(&led.host.merges.state);
        state
            .thaws
            .values()
            .map(|thaw| (thaw.since, thaw.errands.len()))
            .collect::<Vec<_>>()
    };
    for thaw in lock(&led.host.merges.state).thaws.values_mut() {
        thaw.term -= 1;
    }
    led.tick();
    assert_eq!(thaws(&led), [(longest + 2, 0)], "a new office begins again");
    led.becomes(RangeState::Live);
    led.tick();
    assert_eq!(thaws(&led), []);
}
