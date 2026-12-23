//! Issue 348: schedules that attack the rules proposed for it. The cores are the real
//! ones; every message is delivered by hand, so a schedule is what the test says and no
//! timer chooses it. Each test asserts the outcome a safe rule must give, or that a range
//! goes on, so that the same file can be run on the leader as built and on each rule.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variants,
};
use ananke_raft::invariants;
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

/// Check quorum looks every this many ticks, and no server votes for a stranger within as
/// many after it heard its leader.
const WINDOW: u64 = 10;
const HEARTBEAT: u64 = 2;

fn ids(ns: &[u64]) -> Vec<ServerId> {
    ns.iter().copied().map(ServerId).collect()
}

/// What a server's disk holds of the group.
#[derive(Clone, Debug)]
struct Store {
    term: Term,
    vote: Option<ServerId>,
    log: Vec<Entry>,
    quarantined: bool,
    /// The incarnation (D-042): 1 on every store that was made fresh.
    number: u64,
    /// The configuration a server starts with when its log names none.
    initial: Vec<u64>,
}

impl Store {
    fn fresh(initial: &[u64]) -> Self {
        Self {
            term: 0,
            vote: None,
            log: Vec::new(),
            quarantined: false,
            number: 1,
            initial: initial.to_vec(),
        }
    }

    fn persist(&mut self, persist: &Persist) {
        self.term = persist.term;
        self.vote = persist.vote;
        assert!(persist.compact_to.is_none(), "no log here is compacted");
        if let Some(from) = persist.truncate_from {
            self.log.retain(|entry| entry.index < from);
        }
        self.log.extend(persist.append.iter().cloned());
    }
}

/// A commit as a server learned of it.
type Commit = (u64, Entry);

struct Group {
    cores: BTreeMap<u64, Raft>,
    stores: BTreeMap<u64, Store>,
    /// Sent and not delivered.
    wire: Vec<(u64, u64, Message)>,
    events: Vec<TraceEvent>,
    /// The first entry anyone knew to be committed at each index, and every other one.
    committed: BTreeMap<Index, Commit>,
    twice: Vec<(Index, Commit, Commit)>,
    noted: BTreeMap<u64, Index>,
    /// The reads that were served: the server, the read, the index, by the lease or not.
    served: Vec<(u64, u64, Index, bool)>,
    clock: u64,
    numbers: u64,
    variants: Variants,
}

impl Group {
    fn new(voters: &[u64], spares: &[u64]) -> Self {
        let mut group = Self {
            cores: BTreeMap::new(),
            stores: BTreeMap::new(),
            wire: Vec::new(),
            events: Vec::new(),
            committed: BTreeMap::new(),
            twice: Vec::new(),
            noted: BTreeMap::new(),
            served: Vec::new(),
            clock: 1_000_000_000,
            numbers: 1,
            variants: Variants::default(),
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

    /// A core over what the disk holds.
    fn start(&mut self, id: u64) {
        let store = self.stores[&id].clone();
        self.numbers += 1;
        let core = Raft::restore_compacted(
            ServerId(id),
            Configuration::of(&ids(&store.initial)),
            RaftConfig {
                variants: self.variants,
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
        self.cores.insert(id, core);
        self.noted.insert(id, 0);
    }

    /// The process ends and starts again on its store.
    fn restart(&mut self, id: u64) {
        self.wire.retain(|&(_, to, _)| to != id);
        self.start(id);
    }

    /// The store is lost, the server refuses it, and it runs on a rebuilt one: marked,
    /// with a number of its own. What it had sent stays on its way.
    fn lose(&mut self, id: u64) {
        self.numbers += 1;
        let initial = self.stores[&id].initial.clone();
        self.stores.insert(
            id,
            Store {
                quarantined: true,
                number: 1_000 + self.numbers,
                ..Store::fresh(&initial)
            },
        );
        self.restart(id);
        self.refused(id);
        self.events.push(TraceEvent::RaftReseeded {
            server: id,
            range: self.core(id).config().range,
        });
    }

    /// What the trace shows of a store that is refused, and of the empty one after it.
    fn refused(&mut self, id: u64) {
        self.events.push(TraceEvent::RaftRefused {
            server: id,
            reason: "the store lost its state".to_owned(),
        });
        self.emptied(id);
    }

    fn emptied(&mut self, id: u64) {
        self.events.push(TraceEvent::RaftTruncate {
            server: id,
            range: self.core(id).config().range,
            from_index: 1,
        });
    }

    /// The store is lost and the re-seed is cut short by a crash after it opened the new
    /// engine and before this replica's mark was durable (issues 99 and 100): the next start
    /// opens that engine as any other.
    fn lose_and_crash_before_the_mark(&mut self, id: u64) {
        let initial = self.stores[&id].initial.clone();
        self.stores.insert(id, Store::fresh(&initial));
        self.restart(id);
        self.refused(id);
    }

    /// An operator empties the disk of a server that the group has removed, and starts it
    /// under its old id, to be added again.
    fn wipe(&mut self, id: u64) {
        self.stores.insert(id, Store::fresh(&[]));
        self.restart(id);
        self.emptied(id);
    }

    fn core(&self, id: u64) -> &Raft {
        &self.cores[&id]
    }

    fn leads(&self, id: u64) -> bool {
        self.core(id).role() == Role::Leader
    }

    fn step(&mut self, id: u64, input: Input) {
        let number = self.stores[&id].number;
        let clock = self.clock;
        let outputs = self.cores.get_mut(&id).expect("a server").step(input);
        let mut then = Vec::new();
        for output in outputs {
            match output {
                Output::Persist(persist) => {
                    self.stores.get_mut(&id).expect("a store").persist(&persist);
                }
                Output::Send { to, mut message } => {
                    match &mut message {
                        Message::AppendEntries { sent, .. } => *sent = clock,
                        Message::AppendEntriesResponse {
                            incarnation, local, ..
                        } => {
                            *incarnation = number;
                            *local = clock;
                        }
                        _ => {}
                    }
                    self.wire.push((id, to.0, message));
                }
                Output::Apply { through } => {
                    self.note(id, through);
                    then.push(Input::Applied(through));
                }
                Output::Trace(event) => self.events.push(event),
                Output::Snapshot(SnapshotAction::Take | SnapshotAction::Record) => {}
                Output::Snapshot(SnapshotAction::Install { .. }) => {
                    panic!("no log here is compacted, so none is streamed")
                }
                Output::ReadReady { id: read, index, lease } => {
                    self.served.push((id, read, index, lease));
                }
                Output::ReadDropped { .. } | Output::Rejected { .. } => {}
            }
        }
        for input in then {
            self.step(id, input);
        }
    }

    /// Compares what `id` learned is committed with what anyone learned before.
    fn note(&mut self, id: u64, through: Index) {
        let from = self.noted[&id] + 1;
        for index in from..=through {
            let entry = self.core(id).entry(index).expect("an entry").clone();
            match self.committed.get(&index) {
                None => {
                    self.committed.insert(index, (id, entry));
                }
                Some(first) if first.1 != entry => {
                    let first = first.clone();
                    self.twice.push((index, first, (id, entry)));
                }
                Some(_) => {}
            }
        }
        self.noted.insert(id, through.max(self.noted[&id]));
    }

    /// Delivers the messages between these servers until none is left. A message to or from
    /// anyone else stays where it is.
    fn settle(&mut self, among: &[u64]) {
        self.settle_where(|from, to, _| among.contains(&from) && among.contains(&to));
    }

    /// Delivers what `lets` lets through until none of it is left. Servers that never stop
    /// answering each other are a mistake of the test, and the panic shows them.
    fn settle_where(&mut self, lets: impl Fn(u64, u64, &Message) -> bool) {
        let mut last = Vec::new();
        for round in 0.. {
            let Some(at) = self
                .wire
                .iter()
                .position(|(from, to, message)| lets(*from, *to, message))
            else {
                return;
            };
            let (from, to, message) = self.wire.remove(at);
            if round >= 5_000 {
                last.push(format!("{from} to {to}: {message:?}"));
            }
            assert!(round < 5_012, "no end: {last:#?}");
            self.deliver(from, to, message);
        }
    }

    /// Delivers at most this many messages between these servers, and says how many it did.
    fn settle_at_most(&mut self, most: usize, among: &[u64]) -> usize {
        for done in 0..most {
            let Some(at) = self
                .wire
                .iter()
                .position(|(from, to, _)| among.contains(from) && among.contains(to))
            else {
                return done;
            };
            let (from, to, message) = self.wire.remove(at);
            self.deliver(from, to, message);
        }
        most
    }

    fn deliver(&mut self, from: u64, to: u64, message: Message) {
        let now = self.clock;
        self.step(
            to,
            Input::Message {
                from: ServerId(from),
                message,
                now,
            },
        );
    }

    /// Everything on its way to or from `id` is lost.
    fn drop_all_of(&mut self, id: u64) {
        self.wire.retain(|&(from, to, _)| from != id && to != id);
    }

    fn tick(&mut self, id: u64, ticks: u64) {
        for _ in 0..ticks {
            self.step(id, Input::Tick);
        }
    }

    /// Time passes for these servers, and they hear each other.
    fn pass(&mut self, among: &[u64], ticks: u64) {
        for _ in 0..ticks {
            self.clock += 10_000_000;
            for &id in among {
                self.tick(id, 1);
            }
            self.settle(among);
        }
    }

    /// `leader` sends a heartbeat, and these servers hear each other.
    fn beat(&mut self, leader: u64, among: &[u64]) {
        self.clock += 10_000_000 * HEARTBEAT;
        self.tick(leader, HEARTBEAT);
        self.settle(among);
    }

    /// `id` is elected by these servers, whose timers run while nobody else is heard.
    fn elect(&mut self, id: u64, by: &[u64]) {
        for &other in by {
            if other != id {
                self.tick(other, WINDOW);
            }
        }
        // A voter whose own timer fired asks in vain: its requests are lost.
        self.wire
            .retain(|(from, _, _)| *from == id || !by.contains(from));
        for _ in 0..100 {
            self.tick(id, 1);
            self.settle(by);
            if self.leads(id) {
                return;
            }
        }
        panic!("server {id} was not elected by {by:?}");
    }

    /// The first election of a group, in which everybody hears everybody.
    fn begin(voters: &[u64], spares: &[u64]) -> Self {
        let mut group = Self::new(voters, spares);
        group.elect(voters[0], voters);
        group.propose(voters[0], "a");
        group.settle(voters);
        group.beat(voters[0], voters);
        assert_eq!(group.core(voters[0]).commit(), 2, "a no-op and a write");
        group
    }

    /// The same, and server 3 gets nothing of it: its messages are lost.
    fn begin_without_three() -> Self {
        let mut group = Self::new(&[1, 2, 3], &[]);
        group.elect(1, &[1, 2]);
        group.propose(1, "a");
        group.settle(&[1, 2]);
        group.beat(1, &[1, 2]);
        group.drop_all_of(3);
        assert_eq!(group.core(1).commit(), 2, "a no-op and a write");
        assert_eq!(group.core(3).last_index(), 0);
        group
    }

    /// The leader hands over: `TimeoutNow`, and an election that no timer waits for.
    fn hand_over(&mut self, from: u64, to: u64, among: &[u64]) {
        self.step(from, Input::Transfer(ServerId(to)));
        self.settle(among);
        assert!(self.leads(to), "server {to} took over");
        self.beat(to, among);
    }

    fn propose(&mut self, id: u64, command: &str) {
        self.step(id, Input::Propose(Bytes::from(command.to_owned())));
    }

    /// A change of the voters, from the request to the commit of `C_new` on the leader.
    fn change(&mut self, leader: u64, voters: &[u64], among: &[u64]) {
        self.step(leader, Input::Change(ids(voters)));
        for _ in 0..10 {
            self.settle(among);
            self.beat(leader, among);
        }
        assert_eq!(
            self.core(leader).membership(),
            &Configuration::of(&ids(voters))
        );
        assert!(!self.core(leader).changing(), "the change is over");
    }

    fn show(&self, title: &str) {
        println!("  {title}:");
        for (id, core) in &self.cores {
            let log: Vec<String> = core.log().iter().map(brief).collect();
            println!(
                "    s{id}: {:?} in term {}, vote {:?}, quarantined {}, commit {}, log {}",
                core.role(),
                core.term(),
                core.vote().map(|vote| vote.0),
                core.quarantined(),
                core.commit(),
                log.join(" ")
            );
        }
    }

    /// What the run came to: the indices with two committed entries.
    fn verdict(&self) -> Result<(), String> {
        let Some((index, first, second)) = self.twice.first() else {
            return Ok(());
        };
        Err(format!(
            "index {index} is committed twice: {} by s{} and {} by s{}",
            brief(&first.1),
            first.0,
            brief(&second.1),
            second.0
        ))
    }

    /// What the checks of the trace say, for the report; the run's own verdict decides.
    fn checks(&self, voters: usize) {
        let say = |name: &str, verdict: Result<(), String>| match verdict {
            Ok(()) => println!("    {name}: holds"),
            Err(why) => println!("    {name}: {why}"),
        };
        say(
            "commit_majority",
            invariants::commit_majority(&self.events, voters),
        );
        say(
            "election_safety",
            invariants::election_safety(&self.events),
        );
        say(
            "leader_completeness",
            invariants::leader_completeness(&self.events),
        );
        say(
            "state_machine_safety",
            invariants::state_machine_safety(&self.events),
        );
    }
}

fn brief(entry: &Entry) -> String {
    let what = match &entry.payload {
        Payload::Noop => "noop".to_owned(),
        Payload::Command(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        Payload::Config(config) => {
            let list = |set: &[ServerId]| {
                let set: Vec<String> = set.iter().map(|server| server.0.to_string()).collect();
                set.join("")
            };
            match &config.new_voters {
                Some(new) => format!("{}>{}", list(&config.voters), list(new)),
                None => list(&config.voters),
            }
        }
    };
    format!("{}:{what}@{}", entry.index, entry.term)
}

/// Server 3 loses its store under leader 1 and is whole again: its fence, where the rule has
/// one, is committed by servers 1 and 2, and it holds the log.
fn settled_by_one() -> Group {
    let mut group = Group::begin(&[1, 2, 3], &[4]);
    group.lose(3);
    for _ in 0..6 {
        group.beat(1, &[1, 2, 3]);
    }
    group.propose(1, "b");
    group.settle(&[1, 2, 3]);
    group.beat(1, &[1, 2, 3]);
    assert!(group.leads(1));
    assert!(group.core(3).quarantined());
    assert_eq!(group.core(3).commit(), group.core(1).last_index());
    assert_eq!(group.core(2).commit(), group.core(1).last_index());
    group
}

/// The issue's own schedule from a leader in office on: `old` appends an entry nobody gets,
/// `new` is elected with server 3's vote and commits its own entry there with it, server 3
/// loses its store by `loss`, and `old`, which nobody has told, reaches it first.
fn the_issues_schedule(group: &mut Group, old: u64, new: u64, loss: fn(&mut Group, u64)) {
    assert!(group.leads(old));
    group.propose(old, "old");
    group.drop_all_of(old);
    group.elect(new, &[new, 3]);
    group.beat(new, &[new, 3]);
    assert!(group.leads(new) && group.leads(old), "two leaders");
    assert!(
        group.core(new).commit() == group.core(new).last_index(),
        "server {new} has committed its entry with server 3's store"
    );
    loss(group, 3);
    group.show("server 3 is back, and the older leader has heard of nothing");
    for _ in 0..3 {
        group.beat(old, &[old, 3]);
    }
    group.show("after the older leader has reached server 3");
}

/// The control: the issue itself, on a group that lost nothing before.
#[test]
fn the_issues_schedule_on_a_group_that_lost_nothing_before() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    the_issues_schedule(&mut group, 1, 2, Group::lose);
    group.checks(3);
    group.verdict().unwrap();
}

/// A leader that settled server 3 in an older term meets the same id on another store. The
/// change removes server 3, an operator empties its disk, and it is added again: it votes, as
/// any new server does. It loses that store too.
#[test]
fn a_leader_remembers_a_server_that_was_replaced_since() {
    let mut group = settled_by_one();
    group.hand_over(1, 2, &[1, 2, 3]);
    group.change(2, &[1, 2, 4], &[1, 2, 3, 4]);
    group.drop_all_of(3);
    group.wipe(3);
    group.change(2, &[1, 2, 3], &[1, 2, 3, 4]);
    assert!(!group.core(3).quarantined(), "a new server votes");
    group.hand_over(2, 1, &[1, 2, 3]);
    the_issues_schedule(&mut group, 1, 2, Group::lose);
    group.checks(3);
    group.verdict().unwrap();
}

/// The same in one term: the leader that settled server 3 replaces it itself.
#[test]
fn a_leader_replaces_the_server_it_has_settled_in_the_same_term() {
    let mut group = settled_by_one();
    group.change(1, &[1, 2, 4], &[1, 2, 3, 4]);
    group.drop_all_of(3);
    group.wipe(3);
    group.change(1, &[1, 2, 3], &[1, 2, 3, 4]);
    assert!(!group.core(3).quarantined(), "a new server votes");
    the_issues_schedule(&mut group, 1, 2, Group::lose);
    group.checks(3);
    group.verdict().unwrap();
}

/// Issues 99 and 100: the re-seed is cut short by a crash before the replica's mark is
/// durable, and the replica comes back unmarked. No leader can know. Server 3 had not
/// answered server 1 yet, so server 1 has no match for it to lose.
#[test]
fn a_reseed_cut_short_leaves_a_replica_without_its_mark() {
    let mut group = Group::begin_without_three();
    the_issues_schedule(&mut group, 1, 2, Group::lose_and_crash_before_the_mark);
    group.checks(3);
    group.verdict().unwrap();
}

/// The same crash under a leader that has a match for server 3. The rebuilt store carries the
/// first incarnation again, so the leader keeps the match and never looks below it: the same
/// probe and the same rejection follow each other without end, and server 3 stays empty.
#[test]
fn a_reseed_cut_short_leaves_a_replica_its_leader_cannot_fill() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    group.lose_and_crash_before_the_mark(3);
    group.propose(1, "b");
    let delivered = group.settle_at_most(2_000, &[1, 2, 3]);
    group.show("server 3 is back without its mark");
    println!("  messages delivered: {delivered} of at most 2000");
    let (has, wants) = (group.core(3).last_index(), group.core(1).last_index());
    assert_eq!(has, wants, "after {delivered} messages server 3 holds {has} of {wants}");
}

/// The control: a marked store carries a number of its own, and is filled at once.
#[test]
fn a_whole_reseed_is_filled() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    group.lose(3);
    group.propose(1, "b");
    let delivered = group.settle_at_most(2_000, &[1, 2, 3]);
    println!("  messages delivered: {delivered} of at most 2000");
    assert!(group.core(3).last_index() >= 3);
    assert_eq!(group.core(3).last_index(), group.core(1).last_index());
}

/// The same crash, and the other half of what D-035 forbids: the replica votes a second time
/// in a term. Server 2 leads term 2 with its first vote.
#[test]
fn a_reseed_cut_short_leaves_a_replica_that_votes_twice() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    group.propose(1, "old");
    group.drop_all_of(1);
    group.elect(2, &[2, 3]);
    let term = group.core(2).term();
    group.beat(2, &[2, 3]);
    group.lose_and_crash_before_the_mark(3);
    group.drop_all_of(2);
    // Server 1 hears nobody for a window, leaves office and asks for votes itself. What it
    // sent as a leader is lost.
    group.tick(1, 2 * WINDOW);
    assert!(!group.leads(1));
    group.wire.clear();
    group.elect(1, &[1, 3]);
    group.show("after server 1's election");
    group.checks(3);
    assert!(
        group.core(1).term() != term,
        "servers 1 and 2 both lead term {term}, each with a vote of server 3"
    );
}

/// The same crash loses a committed write with no deposed leader about: server 2 never got
/// the write, server 3 held it and lost it, and the two elect server 2.
#[test]
fn a_reseed_cut_short_loses_a_committed_write() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    group.drop_all_of(2);
    group.propose(1, "answered");
    group.settle(&[1, 3]);
    group.beat(1, &[1, 3]);
    assert_eq!(group.core(3).commit(), 3, "the write is committed on 1 and 3");
    group.lose_and_crash_before_the_mark(3);
    group.drop_all_of(1);
    group.elect(2, &[2, 3]);
    group.beat(2, &[2, 3]);
    group.show("after server 2's election, server 1 away");
    group.checks(3);
    group.verdict().unwrap();
}

/// The control: with its mark, server 3 votes for nobody, and server 2 waits for server 1.
#[test]
fn a_whole_reseed_loses_no_committed_write() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    group.drop_all_of(2);
    group.propose(1, "answered");
    group.settle(&[1, 3]);
    group.beat(1, &[1, 3]);
    assert_eq!(group.core(3).commit(), 3, "the write is committed on 1 and 3");
    group.lose(3);
    group.drop_all_of(1);
    group.pass(&[2, 3], 30 * WINDOW);
    assert!(!group.leads(2));
    group.verdict().unwrap();
}

/// Whether a message is part of an election: what a new leader sends as it takes office is not.
fn election(message: &Message) -> bool {
    !matches!(
        message,
        Message::AppendEntries { .. } | Message::AppendEntriesResponse { .. }
    )
}

/// A leader is alone with the re-seeded server 3 from here on. Whether it goes on: a write is
/// committed, and it is still in office a hundred windows later.
fn goes_on(group: &mut Group, leader: u64) -> Result<(), String> {
    group.propose(leader, "c");
    let wants = group.core(leader).last_index();
    group.pass(&[leader, 3], 100 * WINDOW);
    group.show("a hundred windows later");
    let core = group.core(leader);
    let commit = core.commit();
    println!("  in office: {}; committed {commit} of {wants}", group.leads(leader));
    if group.leads(leader) && commit >= wants {
        return Ok(());
    }
    Err(format!(
        "server {leader} stands still: in office {}, committed {commit} of {wants}",
        group.leads(leader)
    ))
}

/// Server 3 was re-seeded and settled under leader 1. Server 2 takes over with server 1's
/// vote, and server 1 goes away for good before it hears server 2. No vote that the lost
/// store cast can elect anyone any more, so going on is safe.
#[test]
fn a_new_leader_whose_voter_goes_away_at_once_goes_on() {
    let mut group = settled_by_one();
    group.step(1, Input::Transfer(ServerId(2)));
    group.settle_where(|from, to, message| from != 3 && to != 3 && election(message));
    assert!(group.leads(2), "server 1 voted for it");
    group.drop_all_of(1);
    let went_on = goes_on(&mut group, 2);
    group.verdict().unwrap();
    went_on.unwrap();
}

/// The control: server 1 stays until it holds what server 2 appended as it took office.
#[test]
fn a_new_leader_whose_voter_goes_away_later_goes_on() {
    let mut group = settled_by_one();
    group.hand_over(1, 2, &[1, 2, 3]);
    for _ in 0..3 {
        group.beat(2, &[1, 2, 3]);
    }
    group.drop_all_of(1);
    let went_on = goes_on(&mut group, 2);
    group.verdict().unwrap();
    went_on.unwrap();
}

/// The leader itself restarts, is elected again with server 2's vote, and server 2 goes away
/// at once.
#[test]
fn a_restarted_leader_whose_voter_goes_away_at_once_goes_on() {
    let mut group = settled_by_one();
    group.restart(1);
    group.tick(2, WINDOW);
    group.wire.clear();
    for _ in 0..3 * WINDOW {
        group.tick(1, 1);
        group.settle_where(|from, to, message| from != 3 && to != 3 && election(message));
        if group.leads(1) {
            break;
        }
    }
    assert!(group.leads(1), "server 2 voted for it");
    group.drop_all_of(2);
    let went_on = goes_on(&mut group, 1);
    group.verdict().unwrap();
    went_on.unwrap();
}

/// A change from {1, 2, 3} to {1, 2, 4} is joint on servers 1 and 3 when server 4, which
/// arrives, loses its store, and server 2, which stays, is away. No candidate can do without
/// the old voters, and none of those voted, so going on is safe.
#[test]
fn a_change_goes_on_when_the_new_voter_loses_its_store_while_joint() {
    let mut group = Group::begin(&[1, 2, 3], &[4]);
    group.step(1, Input::Change(ids(&[1, 2, 4])));
    let carries_config = |message: &Message| {
        matches!(message, Message::AppendEntries { entries, .. }
            if entries.iter().any(|entry| matches!(entry.payload, Payload::Config(_))))
    };
    // Server 2 is away, and server 4 has not got the joint entry when its store goes.
    group.settle_where(|from, to, message| {
        from != 2 && to != 2 && !(to == 4 && carries_config(message))
    });
    assert!(
        group.core(1).membership().new_voters.is_some(),
        "the joint entry is in force on server 1"
    );
    group.drop_all_of(2);
    group.drop_all_of(4);
    group.lose(4);
    group.pass(&[1, 3, 4], 30 * WINDOW);
    group.show("thirty windows later");
    assert_eq!(
        group.core(1).membership(),
        &Configuration::of(&ids(&[1, 2, 4])),
        "the change is over"
    );
    group.verdict().unwrap();
}

/// Two voters, one of them re-seeded. The other never voted for anyone else, so no lost vote
/// can elect anybody beside it.
#[test]
fn two_voters_go_on_when_one_loses_its_store() {
    let mut group = Group::begin(&[1, 2], &[]);
    group.lose(2);
    group.propose(1, "c");
    group.pass(&[1, 2], 30 * WINDOW);
    group.show("thirty windows later");
    let core = group.core(1);
    assert!(core.role() == Role::Leader && core.commit() == core.last_index());
    group.verdict().unwrap();
}

/// A side finding, no rule's matter: a leader that has handed its office over still serves
/// reads by its lease. The vote of a transfer does not wait for the promise the lease rests
/// on, so another leader may have committed since.
#[test]
fn a_leader_that_handed_over_serves_no_read_by_its_lease() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    // Two windows of the clock guard, after which the followers' promises count.
    for _ in 0..80 {
        group.beat(1, &[1, 2, 3]);
    }
    assert!(group.core(1).lease_holds(group.clock), "the lease is there");
    group.step(1, Input::Transfer(ServerId(2)));
    // Server 1 hears nothing from here on.
    group.settle_where(|_, to, _| to != 1);
    assert!(group.leads(2), "server 3's vote elects it");
    group.propose(2, "newer");
    group.settle(&[2, 3]);
    let newer = group.core(2).commit();
    assert_eq!(newer, group.core(2).last_index(), "a write is answered");
    let now = group.clock + 1_000_000;
    group.step(1, Input::Read { id: 7, now });
    println!(
        "  server 2 committed through {newer}; server 1 leads term {}, its lease holds: {}; served: {:?}",
        group.core(1).term(),
        group.core(1).lease_holds(now),
        group.served
    );
    assert!(
        group.served.iter().all(|&(_, _, index, _)| index >= newer),
        "a read asked after the write was answered does not see it"
    );
}

/// Another side finding: a follower keeps the promise that its leader's lease rests on in
/// memory only, so one that restarts votes at once. No store is lost here.
#[test]
fn a_follower_that_restarts_keeps_its_promise() {
    let mut group = Group::begin(&[1, 2, 3], &[]);
    for _ in 0..80 {
        group.beat(1, &[1, 2, 3]);
    }
    assert!(group.core(1).lease_holds(group.clock), "the lease is there");
    // From here on server 2 hears nobody, and server 3 answers server 1 as before, until
    // server 2's timer fires.
    let asks = |group: &Group| {
        group.wire.iter().any(|(from, to, message)| {
            *from == 2 && *to == 3 && matches!(message, Message::PreVote { .. })
        })
    };
    for _ in 0..40 {
        group.clock += 10_000_000;
        group.tick(2, 1);
        if asks(&group) {
            break;
        }
        group.tick(1, 1);
        group.tick(3, 1);
        group.settle(&[1, 3]);
    }
    assert!(asks(&group), "server 2 asks for a pre-vote");
    // Its question is under way while server 3's process ends and starts again, in 30 ms, on
    // the store it had. Server 1 hears nothing from here on.
    group
        .wire
        .retain(|(from, to, _)| *from == 2 && *to == 3);
    group.keeping_the_wire(|group| group.restart(3));
    group.clock += 30_000_000;
    group.settle(&[2, 3]);
    if group.leads(2) {
        group.propose(2, "newer");
        group.settle(&[2, 3]);
    }
    let newer = *group.committed.keys().next_back().expect("a commit");
    let now = group.clock + 1_000_000;
    group.step(1, Input::Read { id: 7, now });
    println!(
        "  server 2 leads: {}, {newer} is committed; server 1 leads term {}, its lease holds: {}; served: {:?}",
        group.leads(2),
        group.core(1).term(),
        group.core(1).lease_holds(now),
        group.served
    );
    assert!(
        group.served.iter().all(|&(_, _, index, _)| index >= newer),
        "a read asked after the write was answered does not see it"
    );
}

/// A small generator, so that a schedule is a number and the same everywhere.
struct Dice(u64);

impl Dice {
    fn roll(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.roll() % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn at(&mut self, length: usize) -> usize {
        usize::try_from(self.below(length as u64)).expect("small")
    }

    fn one_of(&mut self, of: &[u64]) -> Option<u64> {
        if of.is_empty() {
            return None;
        }
        let at = self.at(of.len());
        Some(of[at])
    }

    /// Two of these or more.
    fn some(&mut self, of: &[u64]) -> Vec<u64> {
        loop {
            let some: Vec<u64> = of.iter().copied().filter(|_| self.one_in(2)).collect();
            if some.len() > 1 {
                return some;
            }
        }
    }

    /// `n` of these.
    fn pick(&mut self, of: &[u64], n: usize) -> Vec<u64> {
        let mut left = of.to_vec();
        while left.len() > n {
            let at = self.at(left.len());
            left.remove(at);
        }
        left
    }
}

impl Group {
    /// Time passes for these servers. What is under way between them arrives for the most
    /// part, in an order that the dice choose, and some of it twice. Of the rest a third is
    /// lost, and the others stay under way for any later moment.
    fn pass_at_random(&mut self, among: &[u64], ticks: u64, dice: &mut Dice) {
        for _ in 0..ticks {
            self.clock += 10_000_000;
            for &id in among {
                self.tick(id, 1);
            }
            for _ in 0..40 {
                let ready: Vec<usize> = self
                    .wire
                    .iter()
                    .enumerate()
                    .filter(|(_, (from, to, _))| among.contains(from) && among.contains(to))
                    .map(|(at, _)| at)
                    .collect();
                if ready.is_empty() || dice.one_in(60) {
                    break;
                }
                let at = if dice.one_in(4) {
                    ready[dice.at(ready.len())]
                } else {
                    ready[0]
                };
                let (from, to, message) = self.wire.remove(at);
                if dice.one_in(40) {
                    self.wire.push((from, to, message.clone()));
                }
                self.deliver(from, to, message);
            }
        }
        self.wire.retain(|_| !dice.one_in(3));
        let over = self.wire.len().saturating_sub(60);
        self.wire.drain(..over);
    }

    /// Does this to a server, and what is under way to it reaches its new process.
    fn keeping_the_wire(&mut self, act: impl FnOnce(&mut Self)) {
        let wire = std::mem::take(&mut self.wire);
        act(self);
        self.wire = wire;
    }
}

/// What the random schedules of a world may do.
#[derive(Clone, Copy)]
struct World {
    voters: &'static [u64],
    /// Servers that a change may bring in. Without any there are no changes.
    spares: &'static [u64],
    /// How many stores go at most. One server's may go more than once.
    losses: u64,
    restarts: bool,
    transfers: bool,
    reads: bool,
    /// Whether everybody hears everybody for a while at the end.
    calm: bool,
}

const THREE: World = World {
    voters: &[1, 2, 3],
    spares: &[],
    losses: 3,
    restarts: true,
    transfers: true,
    reads: false,
    calm: true,
};
const THREE_CHANGING: World = World {
    spares: &[4, 5],
    ..THREE
};
const FIVE: World = World {
    voters: &[1, 2, 3, 4, 5],
    ..THREE
};
const FIVE_CHANGING: World = World {
    spares: &[6],
    ..FIVE
};
/// A read by the lease can be stale after a restart or a hand-over with no store lost at all,
/// so these have neither.
const THREE_READING: World = World {
    restarts: false,
    transfers: false,
    reads: true,
    ..THREE
};
const FIVE_READING: World = World {
    voters: &[1, 2, 3, 4, 5],
    ..THREE_READING
};

/// What the schedules did, so that a run that did nothing shows.
#[derive(Debug, Default)]
struct Tally {
    schedules: u64,
    losses: u64,
    /// Entries committed after the first loss of their schedule.
    committed_after_a_loss: usize,
    /// Commits of a configuration that is not joint, the first one aside.
    changes: usize,
    reads_served: usize,
    by_the_lease: usize,
}

impl Tally {
    fn add(&mut self, other: &Self) {
        self.schedules += other.schedules;
        self.losses += other.losses;
        self.committed_after_a_loss += other.committed_after_a_loss;
        self.changes += other.changes;
        self.reads_served += other.reads_served;
        self.by_the_lease += other.by_the_lease;
    }
}

/// One schedule, which its number decides.
fn random_schedule(
    world: World,
    variants: Variants,
    number: u64,
    say: bool,
) -> (Group, Tally, Result<(), String>) {
    let mut dice = Dice(number);
    let all: Vec<u64> = world.voters.iter().chain(world.spares).copied().collect();
    let mut group = Group::new(world.voters, world.spares);
    group.variants = variants;
    group.numbers = dice.below(1 << 40);
    for &id in &all {
        group.start(id);
    }
    group.pass_at_random(&all, 45, &mut dice);
    let mut tally = Tally {
        schedules: 1,
        ..Tally::default()
    };
    let mut before = None;
    let mut writes = 0;
    // For each read, the last index that anyone knew to be committed when it was asked.
    let mut asked: Vec<Index> = Vec::new();
    for _ in 0..8 + dice.below(20) {
        let leaders: Vec<u64> = all.iter().copied().filter(|&id| group.leads(id)).collect();
        let leader = dice.one_of(&leaders);
        let any = dice.one_of(&all).expect("a server");
        let what = match (dice.below(20), leader) {
            (0..=9, _) => {
                let among = dice.some(&all);
                let most = if dice.one_in(2) { 5 } else { 45 };
                let ticks = 1 + dice.below(most);
                group.pass_at_random(&among, ticks, &mut dice);
                format!("{ticks} ticks pass among {among:?}")
            }
            (10..=12, Some(leader)) => {
                writes += 1;
                group.propose(leader, &format!("w{writes}"));
                format!("server {leader} appends w{writes}")
            }
            (13..=14, _) if tally.losses < world.losses => {
                before = before.or(Some(group.committed.len()));
                group.keeping_the_wire(|group| group.lose(any));
                tally.losses += 1;
                format!("server {any} loses its store")
            }
            (15, _) if world.restarts => {
                group.keeping_the_wire(|group| group.restart(any));
                format!("server {any} restarts")
            }
            (16, Some(leader)) if !world.spares.is_empty() => {
                let voters = dice.pick(&all, world.voters.len());
                group.step(leader, Input::Change(ids(&voters)));
                format!("server {leader} is asked for the voters {voters:?}")
            }
            (17, Some(leader)) if world.transfers => {
                group.step(leader, Input::Transfer(ServerId(any)));
                format!("server {leader} is asked to hand over to {any}")
            }
            (18..=19, Some(leader)) if world.reads => {
                let floor = group.committed.keys().next_back().copied().unwrap_or(0);
                let id = asked.len() as u64;
                asked.push(floor);
                let now = group.clock;
                group.step(leader, Input::Read { id, now });
                format!("server {leader} is asked for read {id}, with {floor} committed")
            }
            _ => continue,
        };
        if say {
            println!("  {what}");
            group.show("then");
        }
        if !group.twice.is_empty() {
            break;
        }
    }
    // What is still under way may do harm yet.
    if world.calm {
        group.pass_at_random(&all, 45, &mut dice);
    }

    tally.committed_after_a_loss = before.map_or(0, |before| group.committed.len() - before);
    let stable = |(_, entry): &&Commit| {
        matches!(&entry.payload, Payload::Config(config) if config.new_voters.is_none())
    };
    tally.changes = group.committed.values().filter(stable).count();
    tally.reads_served = group.served.len();
    tally.by_the_lease = group.served.iter().filter(|read| read.3).count();
    let floor = |read: u64| asked[usize::try_from(read).expect("small")];
    let stale = group
        .served
        .iter()
        .find(|&&(_, read, index, _)| index < floor(read));
    let reads = match stale {
        Some(&(server, read, index, lease)) => Err(format!(
            "server {server} served read {read} at {index}, by the lease: {lease}; {} was committed when it came",
            floor(read)
        )),
        None => Ok(()),
    };
    let verdict = group
        .verdict()
        .and(reads)
        .and_then(|()| invariants::all(&group.events))
        .and_then(|()| invariants::commit_majority(&group.events, world.voters.len()));
    (group, tally, verdict)
}

/// The schedules with these numbers, and what was wrong in those that broke.
fn random_schedules(
    world: World,
    variants: Variants,
    numbers: std::ops::Range<u64>,
) -> (Tally, Vec<(u64, String)>) {
    let mut sum = Tally::default();
    let mut broken = Vec::new();
    for number in numbers {
        let (_, tally, verdict) = random_schedule(world, variants, number, false);
        sum.add(&tally);
        if let Err(why) = verdict {
            broken.push((number, why));
        }
    }
    (sum, broken)
}

/// How many schedules each world gets: so many for each seed of the run's tier.
fn schedules() -> u64 {
    let seeds: u64 = std::env::var("ANANKE_SEEDS")
        .ok()
        .and_then(|seeds| seeds.parse().ok())
        .unwrap_or(20);
    seeds * 1_500
}

fn none_breaks(world: World) {
    let (tally, broken) = random_schedules(world, Variants::default(), 0..schedules());
    let mut kinds: BTreeMap<&str, u64> = BTreeMap::new();
    for (_, why) in &broken {
        let kind = if why.contains("committed twice") {
            "two entries at one index"
        } else {
            why.split(':').next().unwrap_or_default()
        };
        *kinds.entry(kind).or_default() += 1;
    }
    println!("  {tally:?}; broken: {} {kinds:?}", broken.len());
    for (number, why) in broken.iter().take(5) {
        println!("  schedule {number}: {why}");
    }
    if let Some(&(number, _)) = broken.first() {
        println!("  schedule {number} again, step by step");
        random_schedule(world, Variants::default(), number, true);
    }
    assert!(
        broken.is_empty(),
        "{} of {} schedules break; the first: {:?}",
        broken.len(),
        tally.schedules,
        broken[0]
    );
    assert!(tally.committed_after_a_loss > 0);
}

#[test]
fn random_schedules_of_three_voters() {
    none_breaks(THREE);
}

#[test]
fn random_schedules_of_three_voters_that_change() {
    none_breaks(THREE_CHANGING);
}

#[test]
fn random_schedules_of_five_voters() {
    none_breaks(FIVE);
}

#[test]
fn random_schedules_of_five_voters_that_change() {
    none_breaks(FIVE_CHANGING);
}

#[test]
fn random_schedules_of_three_voters_with_reads() {
    none_breaks(THREE_READING);
}

#[test]
fn random_schedules_of_five_voters_with_reads() {
    none_breaks(FIVE_READING);
}

/// What becomes of a group whose servers hear each other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum End {
    /// A leader commits a new write.
    GoesOn,
    StandsStill,
    /// Two servers answer each other without end.
    Endless,
}

impl Group {
    /// The leader of the highest term.
    fn newest_leader(&self, all: &[u64]) -> Option<u64> {
        all.iter()
            .copied()
            .filter(|&id| self.leads(id))
            .max_by_key(|&id| self.core(id).term())
    }

    /// Time passes for these servers. False if they do not stop to answer each other.
    fn rests(&mut self, among: &[u64], ticks: u64) -> bool {
        for _ in 0..ticks {
            self.clock += 10_000_000;
            for &id in among {
                self.tick(id, 1);
            }
            if self.settle_at_most(2_000, among) == 2_000 {
                return false;
            }
        }
        true
    }

    fn end(&mut self, among: &[u64], tries: u64) -> End {
        self.wire.clear();
        for _ in 0..tries {
            if !self.rests(among, WINDOW) {
                return End::Endless;
            }
            let Some(leader) = self.newest_leader(among) else {
                continue;
            };
            self.propose(leader, "at last");
            let wants = self.core(leader).last_index();
            if !self.rests(among, WINDOW) {
                return End::Endless;
            }
            if self.leads(leader) && self.core(leader).commit() >= wants {
                return End::GoesOn;
            }
        }
        End::StandsStill
    }

    fn quarantined(&self, all: &[u64]) -> Vec<u64> {
        let lost = |id: &u64| self.core(*id).quarantined();
        all.iter().copied().filter(lost).collect()
    }

    /// Issue 349: a server holds a configuration that is not committed and leaves it out, so
    /// it does not campaign, and it refuses the others for their shorter logs.
    fn left_out(&self, all: &[u64]) -> bool {
        all.iter().any(|&id| {
            let core = self.core(id);
            let newest = core
                .log()
                .iter()
                .rev()
                .find(|entry| matches!(entry.payload, Payload::Config(_)));
            newest.is_some_and(|entry| entry.index > core.commit())
                && !core.membership().is_voter(ServerId(id))
        })
    }
}

/// After a random schedule that broke nothing everybody hears everybody again. A group in
/// which a minority of the servers lost their first store commits a new write, but for the
/// stop of issue 349, which is as it is without any of the rules.
#[test]
fn random_schedules_leave_a_group_that_goes_on() {
    let mut wrong = Vec::new();
    for (name, world) in [
        ("three voters", THREE),
        ("three voters that change", THREE_CHANGING),
        ("five voters", FIVE),
        ("five voters that change", FIVE_CHANGING),
    ] {
        let all: Vec<u64> = world.voters.iter().chain(world.spares).copied().collect();
        let minority = (world.voters.len() - 1) / 2;
        let mut ends: BTreeMap<(&str, End), u64> = BTreeMap::new();
        for number in 0..schedules() / 3 {
            let (mut group, _, verdict) = random_schedule(world, Variants::default(), number, false);
            let lost = group.quarantined(&all).len();
            let end = group.end(&all, 40);
            let kind = if verdict.is_err() {
                "broken before"
            } else if lost > minority {
                "more than a minority lost"
            } else if end == End::StandsStill && group.left_out(&all) {
                "a minority lost, issue 349"
            } else {
                "a minority lost"
            };
            *ends.entry((kind, end)).or_default() += 1;
            if end == End::Endless || (kind == "a minority lost" && end != End::GoesOn) {
                wrong.push((name, world, number, kind, end));
            }
        }
        println!("  {name}: {ends:?}");
    }
    for kind in ["broken before", "more than a minority lost", "a minority lost"] {
        let Some(&(name, world, number, _, end)) = wrong.iter().find(|w| w.3 == kind) else {
            continue;
        };
        println!("  {name}, schedule {number}, {kind}, {end:?}, step by step");
        let all: Vec<u64> = world.voters.iter().chain(world.spares).copied().collect();
        let (mut group, _, _) = random_schedule(world, Variants::default(), number, true);
        group.end(&all, 40);
        group.show("and at the end");
        for (from, to, message) in group.wire.iter().take(4) {
            println!("    {from} to {to}: {message:?}");
        }
    }
    let unbroken: Vec<_> = wrong.iter().filter(|w| w.3 != "broken before").collect();
    assert!(unbroken.is_empty(), "{} are wrong", unbroken.len());
}

/// After a random schedule a leader is in office that nobody has deposed, a voter runs on a
/// rebuilt store, and so many others go away for good, at once, that the leader needs that
/// voter. How often it goes on. The leader as built always should. The numbers are for the
/// reader.
#[test]
fn random_schedules_and_then_the_others_go_away() {
    for (name, world) in [("three voters", THREE), ("five voters", FIVE)] {
        for calm in [false, true] {
            let world = World { calm, ..world };
            let all = world.voters;
            let minority = (all.len() - 1) / 2;
            let (mut asked, mut went_on) = (0u64, 0u64);
            for number in 0..schedules() / 3 {
                let (mut group, _, verdict) =
                    random_schedule(world, Variants::default(), number, false);
                let newest = all.iter().map(|&id| group.core(id).term()).max();
                let Some(leader) = group.newest_leader(all) else {
                    continue;
                };
                let lost = group.quarantined(all);
                let whole: Vec<u64> = all
                    .iter()
                    .copied()
                    .filter(|id| *id != leader && !lost.contains(id))
                    .collect();
                if verdict.is_err()
                    || Some(group.core(leader).term()) != newest
                    || lost.is_empty()
                    || whole.len() < minority
                {
                    continue;
                }
                let away = Dice(number).pick(&whole, minority);
                let left: Vec<u64> = all.iter().copied().filter(|id| !away.contains(id)).collect();
                asked += 1;
                went_on += u64::from(group.end(&left, 3) == End::GoesOn);
            }
            println!("  {name}, all calm before: {calm}: {went_on} of {asked} leaders go on");
            assert!(asked > 0);
        }
    }
}
