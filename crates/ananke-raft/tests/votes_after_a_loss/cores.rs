//! The model's shortest courses on real cores. Each is played twice: where the core leaves out the
//! same part of the rule the group breaks as in the model, and where it leaves out nothing it does
//! not.
//!
//! The cores decide all that the rule is about: who votes, what counts, when the word is said and
//! who takes it. What the model has not is done by hand:
//! - *The empty entry of a new leader.* It stands in front of what the model knows. So a place of
//!   the model is looked up, and an append is cut behind the entry that stands for it.
//! - *The fence.* A leader appends it as it hears the mark. The model's act finds it there.
//! - *Pre-votes.* The cores run with [`Variant::NoPreVote`].
//! - *Time.* Only who stands, leads or is about to vote gets ticks. No store owes a promise at its
//!   start, and who is about to vote waits for one election timeout before.
//!
//! Five courses are played by hand in `sim/cores/tests/votes_again.rs` and not here: the server that
//! is taken out, two stores of one server, two of five, the late answer, and the promise.

use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, ServerId};
use bytes::Bytes;

use super::{Act, LEADS, Model, Rule, State, THREE, Wrong, breaks};

/// How long nobody hears a leader before it stands, in ticks: longer than any course lasts.
const ELECTION: (u64, u64) = (100, 200);

/// Three servers. Without `tells` their host does not say that a re-seed built a store.
#[derive(Clone, Default)]
struct Cores {
    variant: Option<Variant>,
    tells: bool,
    cores: Vec<Raft>,
    /// The number of each server's store.
    stores: Vec<u64>,
    /// Every message that was ever sent, with its sender and its receiver.
    sent: Vec<(usize, usize, Message)>,
    /// How many of these each server has let pass, whether they arrived or not.
    passed: Vec<usize>,
    /// Each term that had a leader, that one's store, and the log that it stood with.
    offices: Vec<(u64, u64, Vec<Entry>)>,
    /// What was ever committed, each with the term of the leader that did it.
    committed: Vec<(u64, Entry)>,
    /// The index of the entry at each place of the model.
    places: Vec<u64>,
    now: u64,
    read: bool,
    wrong: Vec<Wrong>,
}

impl Cores {
    fn new(variant: Option<Variant>, tells: bool) -> Self {
        let (stores, passed) = (vec![1, 2, 3], vec![0; 3]);
        let mut all = Self {
            variant,
            tells,
            stores,
            passed,
            ..Self::default()
        };
        all.cores = (0..3).map(|x| all.core(x, false)).collect();
        all
    }

    /// A core on an empty store. The range is the root, since the core's variant that lets a marked
    /// store vote is about that one.
    fn core(&self, x: usize, rebuilt: bool) -> Raft {
        let bare = Variants::from(Variant::NoPreVote);
        let config = RaftConfig {
            variants: self.variant.into_iter().fold(bare, Variants::with),
            range: 0,
            election_ticks: ELECTION,
            heartbeat_ticks: 1,
            names_stores: true,
            rebuilt_stores_vote: true,
            ..RaftConfig::default()
        };
        let voters = Configuration::of(&[1, 2, 3].map(ServerId));
        let (id, seed) = (ServerId(x as u64 + 1), 11 + x as u64);
        let marked = rebuilt && self.tells;
        let log = Vec::new();
        Raft::restore_compacted(id, voters, config, seed, 0, None, 0, 0, None, log, marked)
            .promised_nothing()
    }

    /// One step of a core. What it sends carries its store's number, as the host puts it there.
    fn step(&mut self, x: usize, input: Input) {
        let mut inputs = vec![input];
        while let Some(input) = inputs.pop() {
            for output in self.cores[x].step(input) {
                match output {
                    Output::Send { to, mut message } => {
                        match &mut message {
                            Message::AppendEntries { sent, .. }
                            | Message::SettledAppend { sent, .. } => *sent = self.now,
                            Message::AppendEntriesResponse {
                                incarnation, local, ..
                            } => (*incarnation, *local) = (self.stores[x], self.now),
                            Message::RequestVote {
                                asker: Some(asker), ..
                            } => asker.0 = self.stores[x],
                            _ => {}
                        }
                        self.sent.push((x, to.0 as usize - 1, message));
                    }
                    Output::Apply { through } => inputs.push(Input::Applied(through)),
                    Output::ReadReady { .. } => self.read = true,
                    _ => {}
                }
            }
        }
        self.look(x);
    }

    fn ticks(&mut self, x: usize) {
        self.now += RaftConfig::default().tick_nanos;
        self.step(x, Input::Tick);
    }

    /// Asks of a leader what the model asks: that it is alone in its term, and that every leader of a
    /// later term stood with what it has committed.
    fn look(&mut self, x: usize) {
        let (core, store) = (&self.cores[x], self.stores[x]);
        if core.role() != Role::Leader {
            return;
        }
        let term = core.term();
        match self.offices.iter().find(|office| office.0 == term) {
            None => self.offices.push((term, store, core.log().to_vec())),
            Some(office) if office.1 != store => self.wrong.push(Wrong::TwoLeadersInOneTerm),
            Some(_) => {}
        }
        let upto = core.commit();
        let new = core.log().iter().filter(|entry| entry.index <= upto);
        self.committed
            .extend(new.map(|entry| (term, entry.clone())));
        let lacks = |(by, entry): &(u64, Entry)| {
            let mut offices = self.offices.iter();
            offices.any(|(term, _, log)| term > by && !log.contains(entry))
        };
        if self.committed.iter().any(lacks) {
            self.wrong.push(Wrong::ALeaderLacksACommittedEntry);
        }
    }

    /// A message arrives, if the host lets the store hear it. What the store sends back.
    fn arrives(&mut self, from: usize, to: usize, message: Message) -> Vec<Message> {
        let (first, store) = (self.sent.len(), self.stores[to]);
        let config = self.cores[to].config().clone();
        if let Some(message) = message.heard_by(&config, || store) {
            let (sender, now) = (ServerId(from as u64 + 1), self.now);
            self.step(
                to,
                Input::Message {
                    from: sender,
                    message,
                    now,
                },
            );
        }
        let back = self.sent[first..]
            .iter()
            .filter(|(a, b, _)| (*a, *b) == (to, from));
        back.map(|(_, _, message)| message.clone()).collect()
    }

    /// The same, and the answer to it arrives too.
    fn answered(&mut self, from: usize, to: usize, message: Message) {
        for answer in self.arrives(from, to, message) {
            self.arrives(to, from, answer);
        }
    }

    /// The leader `l` has a tick, and what it has sent to `x` since the last time arrives there, without
    /// what stands behind `upto`.
    fn append(&mut self, l: usize, x: usize, upto: u64) {
        self.ticks(l);
        let first = std::mem::replace(&mut self.passed[x], self.sent.len());
        let new = self.sent[first..]
            .iter()
            .filter(|(a, b, _)| (*a, *b) == (l, x));
        let new: Vec<Message> = new.map(|(_, _, message)| message.clone()).collect();
        for mut message in new {
            if let Message::AppendEntries { entries, .. } | Message::SettledAppend { entries, .. } =
                &mut message
            {
                entries.retain(|e| e.index <= upto);
                self.answered(l, x, message);
            }
        }
    }

    /// The leader `l` sends to `x` until it is as `done` says for the entry at this place of the model.
    fn until(&mut self, l: usize, x: usize, place: u8, done: fn(&Raft, u64) -> bool) {
        let upto = self.places[place as usize - 1];
        let mut tries = 0..10;
        while !done(&self.cores[x], upto) {
            tries.next().expect("it does not come to this");
            self.append(l, x, upto);
        }
    }

    fn play(&mut self, act: Act) {
        println!("  {act}");
        match act {
            // Nobody hears it in the terms before.
            Act::Stand(x, t) => {
                let stands = |core: &Raft| core.role() != Role::Follower && core.term() == t.into();
                while !stands(&self.cores[x]) {
                    self.ticks(x);
                }
            }
            Act::Vote(x, y, t) => {
                (0..ELECTION.0).for_each(|_| self.ticks(x));
                let request = self.sent.iter().rev().find_map(|(a, b, m)| match m {
                    Message::RequestVote { term, .. } if (*a, *b, *term) == (y, x, t.into()) => {
                        Some(m.clone())
                    }
                    _ => None,
                });
                self.answered(y, x, request.expect("it has asked"));
            }
            Act::Take(x, l, _, 0) => self.append(l, x, 0),
            Act::Take(x, l, _, place) => {
                self.until(l, x, place, |core, upto| core.last_index() >= upto)
            }
            Act::Word(x, l, _, place) => self.until(l, x, place, |core, _| core.settled()),
            Act::Entry(l, _) => {
                self.step(l, Input::Propose(Bytes::from_static(b"x")));
                self.places.push(self.cores[l].last_index());
            }
            Act::Fence(l, ..) => {
                let last = self.cores[l].last_index();
                assert!(
                    self.places.iter().all(|&at| at < last),
                    "the fence is not there"
                );
                self.places.push(last);
            }
            Act::Lose(x) => {
                self.stores[x] += 10;
                self.cores[x] = self.core(x, true);
            }
            Act::VoteLate(..) | Act::Config(..) => panic!("{act}: in no course here"),
        }
    }

    /// Whether a leader with a later one beside it can confirm a read now. To each server that is in
    /// no later term all that this leader ever sent arrives again, and two appends more, but no entry
    /// that it does not have. This is asked of a copy, and the course goes on without it.
    fn confirms(&self) -> bool {
        (0..3).any(|l| {
            let (mut all, term) = (self.clone(), self.cores[l].term());
            let replaced = self.offices.iter().any(|office| office.0 > term);
            if self.cores[l].role() != Role::Leader || !replaced {
                return false;
            }
            for x in (0..3).filter(|&x| x != l && self.cores[x].term() <= term) {
                let (has, settled) = (self.cores[x].last_index(), self.cores[x].settled());
                all.passed[x] = 0;
                (0..2).for_each(|_| all.append(l, x, has));
                if all.cores[x].settled() && !settled {
                    println!(
                        "  server {} takes the word with a log that ends at {has}",
                        x + 1
                    );
                }
                let (id, now) = (x as u64, all.now);
                all.step(
                    l,
                    Input::Read {
                        id,
                        now,
                        by_lease: false,
                    },
                );
                (0..2).for_each(|_| all.append(l, x, has));
            }
            all.read
        })
    }

    /// The cores are where the model is: in the same terms, with the same leaders, and with as many of
    /// the model's entries in each log.
    fn is_like(&self, s: &State) {
        for (core, a) in self.cores.iter().zip(&s.server) {
            let held = self
                .places
                .iter()
                .filter(|&&at| at <= core.last_index())
                .count();
            let here = (core.term(), core.role() == Role::Leader, held);
            let there = (u64::from(a.term), a.role == LEADS, a.len as usize);
            assert_eq!(here, there, "server {}: term, leads, entries", core.id().0);
        }
    }
}

/// Plays a course of the model. After how many acts `wrong` was there first, if it ever was.
fn play(model: Model, course: &[Act], wrong: Wrong, mut all: Cores) -> Option<usize> {
    println!(
        "on the cores, {:?}, the host tells: {}",
        all.variant, all.tells
    );
    let mut first = None;
    for (n, act) in (1..).zip(course) {
        all.play(*act);
        let read = wrong == Wrong::AReplacedLeaderCanStillConfirmARead && all.confirms();
        if first.is_none() && (read || all.wrong.contains(&wrong)) {
            first = Some(n);
        }
        if n < course.len() {
            all.is_like(&model.follow(&course[..n]));
        }
    }
    first
}

/// The shortest course to `wrong` without a part of the rule: on cores that leave the same part out it
/// is there `early` acts before the end, and on cores that leave out nothing it never is. Where the
/// core has no variant for the part, it is the host that leaves it out.
fn both(leave_out: fn(&mut Rule), wrong: Wrong, variant: Option<Variant>, early: usize) {
    let mut model = THREE;
    leave_out(&mut model.rule);
    let course = breaks(model, wrong);
    let broken = play(
        model,
        &course,
        wrong,
        Cores::new(variant, variant.is_some()),
    );
    assert_eq!(
        broken,
        Some(course.len() - early),
        "{wrong:?} on cores without the part"
    );
    let whole = play(model, &course, wrong, Cores::new(None, true));
    assert_eq!(whole, None, "{wrong:?} on cores with the whole rule");
}

#[test]
fn cores_without_the_mark() {
    both(
        |rule| rule.mark = false,
        Wrong::TwoLeadersInOneTerm,
        None,
        0,
    );
}

#[test]
fn cores_that_count_a_rebuilt_store_at_once() {
    let variant = Some(Variant::ReseededCountsAtOnce);
    both(
        |rule| rule.fence = false,
        Wrong::ALeaderLacksACommittedEntry,
        variant,
        0,
    );
}

#[test]
fn cores_that_say_the_word_before_the_commit() {
    let variant = Some(Variant::ReseededToldAtOnce);
    both(
        |rule| rule.committed = false,
        Wrong::AReplacedLeaderCanStillConfirmARead,
        variant,
        0,
    );
}

/// Here the cores break one act early. The leader asks whether the store that it names holds the
/// fence, and who takes the word does not look into its own log. So a store that takes the word for
/// another one is told with an empty log, where the model lets it take the fence first.
#[test]
fn cores_that_take_the_word_for_another_store() {
    let variant = Some(Variant::WordForAnotherStoreTaken);
    both(
        |rule| rule.named = false,
        Wrong::AReplacedLeaderCanStillConfirmARead,
        variant,
        1,
    );
}

#[test]
fn cores_on_which_a_marked_store_votes() {
    let variant = Some(Variant::ReseededRootReplicaVotes);
    both(
        |rule| rule.silent = false,
        Wrong::TwoLeadersInOneTerm,
        variant,
        0,
    );
}
