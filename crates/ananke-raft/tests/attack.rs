//! Issue 348: schedules that attack the rules proposed for it. The cores are the real
//! ones; every message is delivered by hand, so a schedule is what the test says and no
//! timer chooses it. Each test asserts the outcome a safe rule must give, or that a range
//! goes on, so that the same file can be run on the leader as built and on each rule.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, SnapshotAction, Variant, Variants,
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
    /// What a leader told the server about its loss.
    settled: bool,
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
            settled: false,
            number: 1,
            initial: initial.to_vec(),
        }
    }

    fn persist(&mut self, persist: &Persist) {
        self.term = persist.term;
        self.vote = persist.vote;
        self.settled |= persist.settled;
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
        let mut core = Raft::restore_compacted(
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
        if store.settled {
            core.settle();
        }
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

/// `id` asks these servers for votes and is given them, and nothing that it sends as a leader
/// arrives.
fn elected_by_votes_alone(group: &mut Group, id: u64, by: &[u64]) {
    for &other in by {
        group.tick(other, WINDOW);
    }
    group.wire.retain(|(from, _, _)| !by.contains(from));
    for _ in 0..100 {
        group.tick(id, 1);
        group.settle_where(|from, to, message| {
            let between = (from == id && by.contains(&to)) || (to == id && by.contains(&from));
            between && election(message)
        });
        if group.leads(id) {
            return;
        }
    }
    panic!("server {id} was not elected by {by:?}");
}

/// Five servers. Server 4 has asked for votes in term 3 and has the one of server 5's first
/// store. That store is lost, and server 1, still in office in term 1, hears of it first. It
/// is elected again in term 2 by servers 2 and 3, and gives servers 2 and 5 its log. Then
/// server 3's vote makes server 4 the leader of term 3.
fn a_rival_of_a_higher_term_holds_the_lost_vote(variants: Variants) -> Group {
    let all = [1, 2, 3, 4, 5];
    let mut group = Group::new(&all, &[]);
    group.variants = variants;
    for id in all {
        group.start(id);
    }
    group.elect(1, &all);
    group.propose(1, "a");
    group.settle(&all);
    group.beat(1, &all);
    assert_eq!(group.core(5).commit(), 2, "a no-op and a write");
    group.wire.clear();

    // Server 4 asks in vain in term 2, and in term 3 server 5 votes for it.
    group.tick(3, WINDOW);
    group.tick(5, WINDOW);
    group.wire.clear();
    let first = group.core(4).term();
    let pre = |message: &Message| {
        matches!(
            message,
            Message::PreVote { .. } | Message::PreVoteResponse { .. }
        )
    };
    for _ in 0..40 * WINDOW {
        if group.core(4).term() == first + 2 {
            break;
        }
        group
            .wire
            .retain(|(_, _, message)| !matches!(message, Message::RequestVote { .. }));
        group.tick(4, 1);
        group.settle_where(|from, to, message| {
            pre(message) && ((from == 4 && [3, 5].contains(&to)) || (to == 4 && from != 1))
        });
    }
    assert_eq!(group.core(4).term(), first + 2, "server 4 asks in term 3");
    group.settle_where(|from, to, message| {
        let asks = matches!(message, Message::RequestVote { .. }) && from == 4 && to == 5;
        asks || (matches!(message, Message::RequestVoteResponse { .. }) && from == 5)
    });
    assert_eq!(group.core(5).vote(), Some(ServerId(4)));
    // Its request to server 3 is late, and the two others are lost.
    let late: Vec<_> = group
        .wire
        .iter()
        .filter(|(from, to, message)| {
            *from == 4 && *to == 3 && matches!(message, Message::RequestVote { .. })
        })
        .cloned()
        .collect();
    assert_eq!(late.len(), 1);
    group.wire.clear();

    // Server 5 loses its store, and server 1 hears of it.
    group.lose(5);
    assert!(group.leads(1));
    for _ in 0..3 {
        group.beat(1, &[1, 5]);
    }
    group.wire.clear();
    group.show("server 5 lost its store, and server 1 has heard it");

    // Server 1 hears nobody else, leaves office, and is elected again.
    group.tick(1, 2 * WINDOW);
    assert!(!group.leads(1));
    elected_by_votes_alone(&mut group, 1, &[2, 3]);
    assert_eq!(group.core(1).term(), first + 1);
    group.settle(&[1, 2]);
    group.beat(1, &[1, 2, 5]);
    group.beat(1, &[1, 2, 5]);
    group.show("server 1 leads term 2, and servers 2 and 5 hold its log");
    group.wire.clear();

    // The late request arrives.
    group.wire = late;
    group.settle_where(|_, _, message| election(message));
    assert!(group.leads(4), "server 3's vote elects it");
    group.settle(&[3, 4, 5]);
    group.beat(4, &[3, 4, 5]);
    group.show("server 4 leads term 3");
    group
}

/// The word is said once the fence is committed. The leader that says it at once is caught,
/// by the run itself and by the trace check at the later leader's commit.
#[test]
fn a_follower_told_before_its_fence_is_committed_is_counted_too_early() {
    let bad = a_rival_of_a_higher_term_holds_the_lost_vote(Variants::of(&[
        Variant::ReseededToldAtOnce,
    ]));
    bad.checks(5);
    let twice = bad.verdict().unwrap_err();
    println!("  {twice}");
    let caught = invariants::commit_majority(&bad.events, 5).unwrap_err();
    assert!(caught.contains("leader 1 committed"), "{caught}");

    let mut good = a_rival_of_a_higher_term_holds_the_lost_vote(Variants::default());
    good.pass(&[1, 2, 3, 4, 5], 4 * WINDOW);
    good.checks(5);
    good.verdict().unwrap();
    invariants::commit_majority(&good.events, 5).unwrap();
    let leader = (1..=5).find(|&id| good.leads(id)).expect("a leader");
    let core = good.core(leader);
    assert_eq!(core.commit(), core.last_index(), "and the group goes on");
}

/// An empty append of `term` that says the word.
fn word(term: Term) -> Input {
    Input::Message {
        from: ServerId(1),
        message: Message::AppendEntries {
            term,
            prev_index: 0,
            prev_term: 0,
            entries: Vec::new(),
            commit: 0,
            sent: 1,
            settled: true,
        },
        now: 1,
    }
}

/// The word is in one batch with the term it came in, and that batch comes before the answer.
/// A word of an older term is not taken.
#[test]
fn the_word_is_stored_with_its_term_before_the_answer_leaves() {
    let core = |quarantined| {
        Raft::restore_compacted(
            ServerId(3),
            Configuration::of(&ids(&[1, 2, 3])),
            RaftConfig::default(),
            7,
            4,
            None,
            0,
            0,
            None,
            Vec::new(),
            quarantined,
        )
    };
    let marks = |outputs: &[Output]| -> Vec<bool> {
        outputs
            .iter()
            .filter_map(|output| match output {
                Output::Send {
                    message: Message::AppendEntriesResponse { reseeded, .. },
                    ..
                } => Some(*reseeded),
                _ => None,
            })
            .collect()
    };

    let mut told = core(true);
    let outputs = told.step(word(6));
    let Some(Output::Persist(persist)) = outputs.first() else {
        panic!("the batch is first: {outputs:?}");
    };
    assert!(persist.settled && persist.term == 6, "{persist:?}");
    assert_eq!(marks(&outputs), [false]);
    assert!(told.settled() && told.quarantined());
    // It is stored once.
    let again = told.step(word(6));
    assert!(!again.iter().any(|o| matches!(o, Output::Persist(_))));

    let mut older = core(true);
    let outputs = older.step(word(3));
    assert!(!older.settled());
    assert_eq!(marks(&outputs), [true]);

    // A store that lost nothing has nothing to settle.
    let mut whole = core(false);
    let outputs = whole.step(word(6));
    let settled = |o: &Output| matches!(o, Output::Persist(persist) if persist.settled);
    assert!(!outputs.iter().any(settled) && !whole.settled());
}

/// A restart keeps the word, and a new leader appends no second fence. A new loss begins
/// without it, and the next answer raises one.
#[test]
fn the_word_outlives_a_restart_and_not_the_store() {
    let mut group = settled_by_one();
    let fences = |group: &Group| {
        let fenced = |event: &&TraceEvent| matches!(event, TraceEvent::RaftFenced { .. });
        group.events.iter().filter(fenced).count()
    };
    assert!(group.core(3).settled());
    assert_eq!(fences(&group), 1);
    group.restart(3);
    assert!(group.core(3).settled() && group.core(3).quarantined());
    group.hand_over(1, 2, &[1, 2, 3]);
    group.beat(2, &[1, 2, 3]);
    assert_eq!(fences(&group), 1, "no later leader needs one");
    group.lose(3);
    assert!(!group.core(3).settled());
    for _ in 0..6 {
        group.beat(2, &[1, 2, 3]);
    }
    assert_eq!(fences(&group), 2);
    assert!(group.core(3).settled());
    group.verdict().unwrap();
}
