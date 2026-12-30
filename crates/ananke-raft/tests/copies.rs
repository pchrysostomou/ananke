//! A leader copies its range only when a follower needs the copy, and no log outgrows its bounds
//! (RAFT.md §1, D-301). Cores alone, under a host that does at once what they ask for: it writes
//! the record, takes the copy, or streams it and lets the follower begin behind it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use ananke_raft::core::{
    ENTRY_COST, Input, Output, Raft, RaftConfig, Role, STREAM_ROOM, SnapshotAction, Variant,
};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use bytes::Bytes;

/// How many entries a log may hold before it is cut.
const THRESHOLD: u64 = 16;

/// The longest value that a node of the program takes, and the bytes that a log of it may hold.
const LARGE: usize = 128 << 10;
const LOG_BYTES: u64 = 8 << 20;

/// How many inputs may follow from one. No message needs time here, so two servers that ask and
/// answer the same again and again would never come to the next tick.
const FOLLOW: usize = 10_000;

/// The setting, on.
fn on() -> RaftConfig {
    RaftConfig {
        snapshot_threshold: THRESHOLD,
        copies_on_demand: true,
        ..RaftConfig::default()
    }
}

/// The core as it is without the setting.
fn off() -> RaftConfig {
    RaftConfig {
        copies_on_demand: false,
        ..on()
    }
}

/// The setting on, and one of the core's mistakes with it.
fn broken(variant: Variant) -> RaftConfig {
    RaftConfig {
        variants: variant.into(),
        ..on()
    }
}

/// The servers of one group and their host.
struct Group {
    servers: BTreeMap<u64, Raft>,
    /// The servers that hear nothing and are not heard.
    silent: BTreeSet<u64>,
    /// A server that hears every message this many ticks after it was sent.
    late: Option<(u64, u64)>,
    under_way: VecDeque<(u64, Input)>,
    now: u64,
    /// What the clock of every server shows, in nanoseconds. It stands still. An answer to what was
    /// sent at 0 confirms no read (RAFT.md §3), so a test that reads sets it to more.
    clock: u64,
    /// How many of the next takes fail.
    failing: usize,
    /// Whether a stream waits until [`Group::end_streams`].
    slow: bool,
    /// Whether a take waits until [`Group::end_takes`], and those that wait: whose, and at which
    /// index. A server that takes a copy applies nothing.
    slow_takes: bool,
    takes: Vec<(u64, Index, Term)>,
    /// A server that hears from its `apply` task about nothing but its records (SHARD.md §4).
    unheard: Option<u64>,
    /// The reads that were served: whose, and by which id.
    served: Vec<(u64, u64)>,
    /// The takes asked for, and the copies made: whose, and at which index.
    asked: usize,
    copies: Vec<(u64, Index)>,
    /// What each server has on disk beside its log: its last record, and the copy under it, if that
    /// record is a take's. A node keeps no copy whose record was replaced.
    records: BTreeMap<u64, (Index, Term)>,
    on_disk: BTreeMap<u64, Index>,
    /// The streams under way: from whom, to whom, and of which copy.
    streams: Vec<(u64, ServerId, Index, Term)>,
    /// The copies that a follower has installed.
    installs: Vec<(u64, Index)>,
    /// The most that the log of any server has held, in entries and in bytes.
    most: (u64, u64),
    /// What the log of each server held at the end of each tick, in bytes.
    held: BTreeMap<u64, Vec<u64>>,
}

impl Group {
    /// Three servers, with server 1 as their leader.
    fn new(config: &RaftConfig) -> Self {
        Self::of(3, config)
    }

    /// `servers` of them, with server 1 as their leader.
    fn of(servers: u64, config: &RaftConfig) -> Self {
        let voters = Configuration::of(&(1..=servers).map(ServerId).collect::<Vec<_>>());
        let core = |id| Raft::new(ServerId(id), voters.clone(), config.clone(), 40 + id);
        let mut group = Self {
            servers: (1..=servers).map(|id| (id, core(id))).collect(),
            silent: BTreeSet::new(),
            late: None,
            under_way: VecDeque::new(),
            now: 0,
            clock: 0,
            failing: 0,
            slow: false,
            slow_takes: false,
            takes: Vec::new(),
            unheard: None,
            served: Vec::new(),
            asked: 0,
            copies: Vec::new(),
            records: BTreeMap::new(),
            on_disk: BTreeMap::new(),
            streams: Vec::new(),
            installs: Vec::new(),
            most: (0, 0),
            held: BTreeMap::new(),
        };
        // The promise that a server keeps from its start holds nobody back after this (D-215).
        for id in 2..=servers {
            for _ in 0..10 {
                group.step(id, Input::Tick);
            }
        }
        group.elects(1);
        group
    }

    /// Ticks `id` alone until it leads.
    fn elects(&mut self, id: u64) {
        for _ in 0..200 {
            if self.servers[&id].role() == Role::Leader {
                return;
            }
            self.step(id, Input::Tick);
        }
        panic!("server {id} was not elected");
    }

    /// Steps `id`, and then everything that follows from it.
    fn step(&mut self, id: u64, input: Input) {
        let mut todo = VecDeque::from([(id, input)]);
        // What the caller gives has come, also at a server that is late.
        let mut has_come = true;
        let mut inputs = 0;
        while let Some((id, input)) = todo.pop_front() {
            inputs += 1;
            assert!(
                inputs <= FOLLOW,
                "there is no end of what follows from one input"
            );
            let message = matches!(input, Input::Message { .. });
            let has_come = std::mem::take(&mut has_come);
            if message && self.silent.contains(&id) {
                continue;
            }
            let late = self.late.filter(|&(late, _)| late == id && message);
            if let Some((_, ticks)) = late.filter(|_| !has_come) {
                self.under_way.push_back((self.now + ticks, input));
                continue;
            }
            let outputs = self.hears(id, input);
            let core = &self.servers[&id];
            let takes = self.takes.iter().any(|&(taker, ..)| taker == id);
            if core.commit() > core.applied() && !takes && self.unheard != Some(id) {
                todo.push_front((id, Input::Applied(core.commit())));
            }
            for output in outputs {
                match output {
                    Output::Send { to, mut message } if !self.silent.contains(&id) => {
                        let (from, now) = (ServerId(id), self.clock);
                        // The clock is the server's to stamp.
                        if let Message::AppendEntries { sent, .. } = &mut message {
                            *sent = now.max(*sent);
                        }
                        let input = Input::Message { from, message, now };
                        todo.push_back((to.0, input));
                    }
                    Output::Snapshot(action) => {
                        todo.extend(self.does(id, action).map(|answer| (id, answer)));
                    }
                    Output::ReadReady { id: read, .. } => self.served.push((id, read)),
                    _ => {}
                }
            }
        }
    }

    /// Steps the core of `id`, and looks at its log.
    fn hears(&mut self, id: u64, input: Input) -> Vec<Output> {
        let core = self.servers.get_mut(&id).unwrap();
        let outputs = core.step(input);
        self.most.0 = self.most.0.max(core.log().len() as u64);
        self.most.1 = self.most.1.max(core.log_bytes());
        let counted: u64 = core.log().iter().map(weight).sum();
        let says = "a server knows what its log holds";
        assert_eq!(core.log_bytes(), counted, "{says}: {id}");
        outputs
    }

    /// What the host of `id` does for its core, and the answer.
    fn does(&mut self, id: u64, action: SnapshotAction) -> Option<Input> {
        let core = &self.servers[&id];
        let index = core.applied();
        let term = core
            .term_at(index)
            .expect("the log holds what was applied last");
        match action {
            SnapshotAction::Record => {
                self.records.insert(id, (index, term));
                self.on_disk.remove(&id);
                Some(Input::SnapshotRecorded { index, term })
            }
            SnapshotAction::Take => {
                self.asked += 1;
                if self.failing > 0 {
                    self.failing -= 1;
                    let (to, retake) = (ServerId(id), true);
                    return Some(Input::SnapshotFailed { to, retake });
                }
                if self.slow_takes {
                    self.takes.push((id, index, term));
                    return None;
                }
                Some(self.taken(id, index, term))
            }
            SnapshotAction::Install { to, index, term } => {
                if self.on_disk.get(&id) != Some(&index) {
                    let retake = true;
                    return Some(Input::SnapshotFailed { to, retake });
                }
                if self.slow {
                    self.streams.push((id, to, index, term));
                    return None;
                }
                Some(self.installs(to, index, term))
            }
            SnapshotAction::Stop { .. } => None,
        }
    }

    /// The copy of `id` is on its disk.
    fn taken(&mut self, id: u64, index: Index, term: Term) -> Input {
        self.copies.push((id, index));
        self.records.insert(id, (index, term));
        self.on_disk.insert(id, index);
        Input::SnapshotTaken { index, term }
    }

    /// Ends the takes that were held back.
    fn end_takes(&mut self) {
        self.slow_takes = false;
        for (id, index, term) in std::mem::take(&mut self.takes) {
            let answer = self.taken(id, index, term);
            self.step(id, answer);
        }
    }

    /// The end of a stream to `to`: it goes on behind the copy, unless it is away.
    fn installs(&mut self, to: ServerId, index: Index, term: Term) -> Input {
        if self.silent.contains(&to.0) {
            return Input::SnapshotFailed { to, retake: false };
        }
        let old = &self.servers[&to.0];
        let (voters, config) = (old.membership().clone(), old.config().clone());
        let (seed, log) = (90 + to.0, Vec::new());
        let core = Raft::restore_compacted(
            to, voters, config, seed, term, None, index, term, None, log, false,
        );
        self.servers.insert(to.0, core);
        self.records.insert(to.0, (index, term));
        self.installs.push((to.0, index));
        let incarnation = 0;
        Input::SnapshotInstalled {
            to,
            index,
            incarnation,
        }
    }

    /// Starts `id` again from what is on its disk. A store that opens drops the entries that its
    /// last record stands for.
    fn restart(&mut self, id: u64) {
        let old = &self.servers[&id];
        let (index, term) = self.records.get(&id).copied().unwrap_or((0, 0));
        let behind = old.log().iter().filter(|entry| entry.index > index);
        let core = Raft::restore_compacted(
            ServerId(id),
            old.membership().clone(),
            old.config().clone(),
            70 + id,
            old.term(),
            old.vote(),
            index,
            term,
            None,
            behind.cloned().collect(),
            false,
        );
        self.servers.insert(id, core);
    }

    /// Ends the streams that were held back.
    fn end_streams(&mut self) {
        self.slow = false;
        for (from, to, index, term) in std::mem::take(&mut self.streams) {
            let answer = self.installs(to, index, term);
            self.step(from, answer);
        }
    }

    /// `writes` values of `size` bytes at `leader`, and a tick of every server behind each four.
    fn writes(&mut self, leader: u64, writes: u64, size: usize) {
        for write in 1..=writes {
            self.step(leader, Input::Propose(Bytes::from(vec![7; size])));
            if write % 4 == 0 {
                self.ticks(1);
            }
        }
    }

    fn ticks(&mut self, ticks: u64) {
        let ids: Vec<u64> = self.servers.keys().copied().collect();
        for _ in 0..ticks {
            self.now += 1;
            while self
                .under_way
                .front()
                .is_some_and(|&(at, _)| at <= self.now)
            {
                let (_, message) = self.under_way.pop_front().unwrap();
                let (late, _) = self.late.expect("only a late server's messages wait");
                self.step(late, message);
            }
            for &id in &ids {
                self.step(id, Input::Tick);
                let held = self.servers[&id].log_bytes();
                self.held.entry(id).or_default().push(held);
            }
        }
    }

    fn all_have(&self, leader: u64) -> bool {
        self.have(&self.servers.keys().copied().collect::<Vec<_>>(), leader)
    }

    /// Whether these servers have all that `leader` has.
    fn have(&self, servers: &[u64], leader: u64) -> bool {
        let last = self.servers[&leader].last_index();
        servers
            .iter()
            .all(|id| self.servers[id].last_index() == last)
    }

    /// How many ticks it takes until all have what `leader` has, `most` at most.
    fn ticks_until_all_have(&mut self, leader: u64, most: u64) -> Option<u64> {
        (0..=most).find(|&ticks| {
            if ticks > 0 {
                self.ticks(1);
            }
            self.all_have(leader)
        })
    }

    /// Lets 1 fall silent and 2 lead the servers that hear, which are 2 and 3.
    fn two_leads_three(&mut self) {
        self.silent.insert(1);
        self.silent.remove(&3);
        for _ in 0..200 {
            if self.servers[&2].role() == Role::Leader {
                break;
            }
            self.step(2, Input::Tick);
            self.step(3, Input::Tick);
        }
        assert_eq!(self.servers[&2].role(), Role::Leader);
        self.ticks(10);
    }
}

/// What an entry counts for, by the text of [`RaftConfig::log_bytes`].
fn weight(entry: &Entry) -> u64 {
    match &entry.payload {
        Payload::Command(command) => ENTRY_COST + command.len() as u64,
        Payload::Noop | Payload::Config(_) => ENTRY_COST,
    }
}

/// However much is written, a leader whose followers are all there copies nothing, and its log
/// stays at its bound. The core without the setting copies its range at each threshold.
#[test]
fn a_leader_whose_followers_are_all_there_copies_nothing() {
    let run = |config: &RaftConfig| {
        let mut group = Group::new(config);
        group.writes(1, 1_000, 8);
        assert!(group.all_have(1));
        (group.copies.len(), group.most.0)
    };
    let (copies, longest) = run(&on());
    assert_eq!(copies, 0);
    // The bound, and the four writes of one tick.
    assert!(longest <= THRESHOLD + 4, "a log held {longest} entries");
    let (copies, _) = run(&off());
    assert!(copies >= 40, "{copies} copies without the setting");
}

/// While a follower is away nothing is copied for it, however long that is. When it answers again a
/// copy is taken then, one, and it has everything. A leader that takes none leaves it behind for
/// good. Without the setting the copies come at each threshold.
#[test]
fn a_follower_that_was_away_gets_a_copy_when_it_answers() {
    let run = |config: &RaftConfig| {
        let mut group = Group::new(config);
        group.writes(1, 40, 8);
        group.silent.insert(3);
        group.writes(1, 1_000, 8);
        let (while_away, at) = (group.asked, group.servers[&1].applied());
        group.silent.remove(&3);
        let took = group.ticks_until_all_have(1, 100);
        group.writes(1, 8, 8);
        (while_away, at, took, group)
    };
    let (while_away, at, took, group) = run(&on());
    assert_eq!(while_away, 0, "nobody asked for a copy");
    // It answers the next heartbeat, and here a take and a stream need no time.
    let heartbeat = on().heartbeat_ticks;
    let took = took.expect("it comes back");
    assert!(took <= heartbeat, "it took {took} ticks");
    assert_eq!(
        group.copies,
        [(1, at)],
        "one copy, of the moment at which it answered"
    );
    assert_eq!(group.installs, [(3, at)]);
    assert!(group.all_have(1));

    let (while_away, _, took, group) = run(&broken(Variant::CutsAndHasNothingToSend));
    assert_eq!((while_away, took, group.asked), (0, None, 0));
    assert!(!group.all_have(1), "nobody can send server 3 what it lacks");

    let (while_away, _, _, _) = run(&off());
    assert!(while_away >= 40, "{while_away} copies without the setting");
}

/// Two followers that were away get the same copy.
#[test]
fn one_copy_serves_every_follower_that_waits() {
    let mut group = Group::of(5, &on());
    group.silent.extend([4, 5]);
    group.writes(1, 200, 8);
    assert_eq!(group.asked, 0);
    let at = group.servers[&1].applied();
    group.silent.clear();
    group.ticks(10);
    assert_eq!(group.copies, [(1, at)]);
    group.installs.sort_unstable();
    assert_eq!(group.installs, [(4, at), (5, at)]);
    assert!(group.all_have(1));
}

/// A follower whose answers come late lacks more than the bound at every moment. The leader cuts its
/// log to what this follower has, and copies nothing. Without the setting it cuts to its last
/// snapshot or not at all, and by the time the follower has that one there is a later one: the log
/// keeps everything.
#[test]
fn a_follower_that_is_always_a_little_behind_does_not_keep_the_log() {
    let run = |config: &RaftConfig| {
        let mut group = Group::new(config);
        group.late = Some((3, 8));
        group.writes(1, 1_000, 8);
        let behind = group.servers[&1].last_index() - group.servers[&3].last_index();
        assert!(behind > THRESHOLD, "server 3 lacks {behind} entries");
        println!(
            "server 3 lacks {behind} entries, a log held {} at most, {} copies",
            group.most.0,
            group.copies.len()
        );
        (group.most.0, group.copies.len(), group)
    };
    let (most, copies, mut group) = run(&on());
    assert!(most <= STREAM_ROOM * THRESHOLD, "a log held {most} entries");
    assert_eq!(copies, 0);
    group.ticks(20);
    assert!(group.all_have(1));
    let (most, _, _) = run(&off());
    assert!(most > 900, "a log held {most} entries without the setting");
}

/// A server that starts again has a record on disk and no copy that it knows of. When it leads, and
/// a follower needs a copy, it takes one.
#[test]
fn a_leader_with_a_record_alone_takes_a_copy_when_it_is_needed() {
    let run = |config: &RaftConfig| {
        let mut group = Group::new(config);
        group.silent.insert(3);
        group.writes(1, 200, 8);
        assert!(group.records.contains_key(&2) && !group.on_disk.contains_key(&2));
        group.restart(2);
        group.ticks(2);
        assert_eq!(group.asked, 0);
        group.two_leads_three();
        group
    };
    let group = run(&on());
    assert!(group.have(&[3], 2));
    let [(2, at)] = group.copies[..] else {
        panic!("the copies are {:?}", group.copies);
    };
    assert_eq!(group.installs, [(3, at)]);
    let group = run(&broken(Variant::CutsAndHasNothingToSend));
    assert!(!group.have(&[3], 2));
}

/// A take that cannot be made is asked for again each time that the follower answers, until one is
/// made. Its answers are to heartbeats by then and to no probe.
#[test]
fn a_take_that_fails_is_asked_for_again() {
    let mut group = Group::new(&on());
    group.silent.insert(3);
    group.writes(1, 200, 8);
    group.failing = 5;
    group.silent.remove(&3);
    group.ticks(20);
    assert_eq!((group.asked, group.copies.len()), (6, 1));
    assert!(group.all_have(1));
}

/// A take lasts long and the log grows meanwhile past its bound. The copy goes to the follower at
/// once, before a record can cut the log past it. The take ends at each distance from the next
/// heartbeat, which would send the copy too, and in the tick in which it is due still before the cut.
#[test]
fn a_copy_that_took_long_is_sent_before_the_log_is_cut() {
    for later in 0..on().heartbeat_ticks {
        let mut group = Group::new(&on());
        group.silent.insert(3);
        group.writes(1, 200, 8);
        group.slow_takes = true;
        group.silent.remove(&3);
        group.ticks(4);
        assert_eq!((group.asked, group.takes.len()), (1, 1));
        group.writes(1, 100, 8);
        group.ticks(later);
        group.end_takes();
        group.ticks(20);
        let copies = (group.asked, group.copies.len());
        assert_eq!(copies, (1, 1), "the take ends {later} ticks later");
        assert!(group.all_have(1));
    }
}

/// What is cut from a log is gone from the disk too, so a record there has to stand in for all of it.
/// More is committed before the word comes that the record is on the disk, and the log is cut as far
/// as the record reaches and no further, on a leader and on a follower.
#[test]
fn a_log_is_cut_no_further_than_its_record_reaches() {
    for id in [1, 2] {
        let mut group = Group::new(&on());
        // One entry fewer than the bound and then two more, so the next tick asks for the record.
        group.writes(1, THRESHOLD - 1, 8);
        let more = |group: &mut Group, writes: u64| {
            for _ in 0..writes {
                group.step(1, Input::Propose(Bytes::from_static(b"more")));
            }
        };
        more(&mut group, 2);
        let asked = group.hears(id, Input::Tick);
        let record = |output: &Output| matches!(output, Output::Snapshot(SnapshotAction::Record));
        assert!(asked.iter().any(record), "server {id} asks for no record");
        let index = group.servers[&id].applied();
        let term = group.servers[&id].term_at(index).unwrap();
        more(&mut group, 2 * THRESHOLD);
        assert!(group.servers[&id].commit() > index + THRESHOLD);
        group.hears(id, Input::SnapshotRecorded { index, term });
        assert_eq!(group.servers[&id].first_index(), index + 1, "server {id}");
    }
}

/// The word of a record says what the `apply` task had applied when it wrote the record, and nothing of
/// what was committed since. A read waits for the writes that were committed when it came. So that word
/// serves the read that waits for no more than the record has, and none that waits for more.
#[test]
fn the_word_of_a_record_serves_no_read_that_waits_for_more() {
    let mut group = Group::new(&on());
    group.clock = 1;
    group.writes(1, THRESHOLD / 2, 8);
    group.unheard = Some(1);
    // Two writes and a read behind them, twice. The record is written between the two.
    let ask = |group: &mut Group, id: u64| {
        for _ in 0..2 {
            group.step(1, Input::Propose(Bytes::from_static(b"write")));
        }
        let (now, by_lease) = (group.clock, false);
        group.step(1, Input::Read { id, now, by_lease });
        group.ticks(on().heartbeat_ticks);
        group.servers[&1].commit()
    };
    let index = ask(&mut group, 1);
    let committed = ask(&mut group, 2);
    assert_eq!(committed, index + 2);
    assert_eq!(
        group.served,
        [],
        "nobody has said that the writes are applied"
    );
    let term = group.servers[&1].term_at(index).unwrap();
    group.step(1, Input::SnapshotRecorded { index, term });
    assert_eq!(group.served, [(1, 1)], "the record is at {index}");
    // The second one was confirmed long ago, and waited for its writes alone.
    group.step(1, Input::Applied(committed));
    assert_eq!(group.served, [(1, 1), (1, 2)]);
}

/// While the leader streams a copy, its log keeps what the follower needs behind that copy, up to
/// four times the bound (D-250). Past that it is cut, and the follower gets another copy.
#[test]
fn the_log_waits_for_a_copy_that_is_streamed() {
    // Whether the log still joins the copy after `writes` more, and the copies in the end.
    let run = |config: &RaftConfig, writes: u64| {
        let mut group = Group::new(config);
        group.silent.insert(3);
        group.writes(1, 200, 8);
        group.slow = true;
        group.silent.remove(&3);
        group.ticks(10);
        let [(1, to, copy, _)] = group.streams[..] else {
            panic!("the streams are {:?}", group.streams);
        };
        assert_eq!(to, ServerId(3));
        group.writes(1, writes, 8);
        let joins = group.servers[&1].first_index() <= copy + 1;
        group.end_streams();
        group.ticks(10);
        assert!(group.all_have(1));
        (joins, group.copies.len())
    };
    let room = STREAM_ROOM * THRESHOLD;
    assert_eq!(run(&on(), room - 8), (true, 1));
    assert_eq!(run(&on(), room + 40), (false, 2));
    assert_eq!(
        run(&broken(Variant::TakesWhileItStreams), room - 8),
        (false, 2)
    );
}

/// A follower keeps the newest entries when it cuts its log. When it leads next, the other one
/// that lacks a few of them gets those. Without the setting it cuts at the last entry that it has
/// applied, and where that was just before, the other one needs a copy of everything.
#[test]
fn a_new_leader_has_the_entries_that_another_lacks() {
    let run = |config: &RaftConfig, writes: u64| {
        let mut group = Group::new(config);
        group.writes(1, writes, 8);
        group.copies.clear();
        group.silent.insert(3);
        group.writes(1, 4, 8);
        group.two_leads_three();
        assert!(group.have(&[3], 2));
        group.copies.len()
    };
    let copies = |config: &RaftConfig| (40..80).map(|writes| run(config, writes)).sum::<usize>();
    assert_eq!(copies(&on()), 0);
    let without = copies(&off());
    assert!(
        without >= 4,
        "{without} copies in forty runs without the setting"
    );
}

/// A server that led has entries at its end that nobody else got, `alone` of them, and all that
/// its log holds is of one term. So what it answers to the next leader is the start of its own log.
/// Where the leader's log starts behind that, the leader asks for the entry at the start of its log
/// before it copies anything. With one entry of its own the server has that one, and goes on by
/// entries. With a hundred it has another entry there, and gets one copy.
#[test]
fn a_server_that_led_goes_on_by_entries_where_its_end_alone_conflicts() {
    let run = |before: u64, alone: u64, writes: u64| {
        let mut group = Group::new(&on());
        group.writes(1, before, 8);
        // Server 3 lacks the last of these, so it is 2 that leads next.
        group.silent.insert(3);
        group.writes(1, 4, 8);
        group.silent.insert(2);
        let end = group.servers[&1].last_index();
        for _ in 0..alone {
            group.step(1, Input::Propose(Bytes::from_static(b"of nobody else")));
        }
        group.silent.clear();
        group.two_leads_three();
        let terms = |group: &Group, at| [1, 2].map(|id| group.servers[&id].term_at(at));
        let [led, leads] = terms(&group, end + 1);
        assert!(led < leads, "an entry of another term behind {end}");
        group.writes(2, writes, 8);
        assert_eq!(group.asked, 0, "nobody that is there needs a copy");

        let (starts, term) = group.servers[&2].snapshot();
        let led = &group.servers[&1];
        let reaches_further_back = led.snapshot().0 < starts;
        let has_that_entry = led.term_at(starts) == Some(term);
        group.silent.clear();
        group.ticks(20);
        assert!(group.all_have(2));
        let [led, leads] = terms(&group, group.servers[&2].last_index());
        assert_eq!(led, leads);
        (
            reaches_further_back,
            has_that_entry,
            group.asked,
            group.installs.len(),
        )
    };
    let one: Vec<_> = (40..120).map(|before| run(before, 1, 4)).collect();
    let further = one.iter().filter(|run| run.0 && run.1).count();
    assert!(further >= 4, "it reaches further back in {further} runs");
    for (before, run) in (40..).zip(one) {
        assert_eq!(
            (run.2, run.3),
            (0, 0),
            "a copy for one entry, {before} writes"
        );
    }
    for before in 40..60 {
        assert_eq!(run(before, 100, 80), (true, false, 1, 1), "{before} writes");
    }
}

/// A follower whose answers need longer than the time between two heartbeats gets its copy too, when
/// it was away and the leader has cut its log behind it.
#[test]
fn a_late_follower_that_was_away_gets_its_copy() {
    for ticks in 1..=8 {
        let mut group = Group::new(&on());
        group.silent.insert(3);
        group.writes(1, 200, 8);
        group.silent.remove(&3);
        group.late = Some((3, ticks));
        group.ticks(60);
        assert!(group.all_have(1), "it hears {ticks} ticks late");
        assert_eq!((group.asked, group.installs.len()), (1, 1));
    }
}

/// A server that installs a copy answers the heartbeats of that time when it has the copy. The
/// entries behind it are under way by then, and the leader may have cut its log behind them. Those
/// answers say nothing of the entries, so nobody asks for another copy.
#[test]
fn late_answers_of_a_server_that_has_just_got_its_copy_cost_no_other() {
    // One entry fewer than a log keeps for a stream, as many, and one more.
    let room = STREAM_ROOM * THRESHOLD;
    for (written, ticks) in [room - 1, room, room + 1]
        .map(|n| [(n, 10), (n, 11)])
        .concat()
    {
        let mut group = Group::new(&on());
        group.silent.insert(3);
        group.writes(1, 200, 8);
        group.slow = true;
        group.silent.remove(&3);
        // What is sent to server 3 comes one interval between heartbeats later.
        group.late = Some((3, on().heartbeat_ticks));
        group.ticks(ticks);
        let [(1, ServerId(3), copy, _)] = group.streams[..] else {
            panic!("the streams are {:?}", group.streams);
        };
        group.writes(1, room - 2, 8);
        group.writes(1, written - (room - 2), 8);
        assert!(group.servers[&1].first_index() <= copy + 1);
        group.end_streams();
        group.ticks(1);
        let cut = group.servers[&1].first_index() > copy + 1;
        assert_eq!(cut, written > room, "{written} entries behind the copy");
        group.ticks(20);
        assert!(group.all_have(1));
        let copies = (group.asked, group.installs.len());
        assert_eq!(copies, (1, 1), "{written} entries behind the copy");
    }
}

/// For one interval between heartbeats after an install the leader does not listen to that follower's
/// refusals. They are all that it can say where the entries behind its copy were lost. So the interval
/// ends, also if nothing more is written, and the follower gets those entries and no other copy.
#[test]
fn a_server_gets_the_entries_that_were_lost_behind_its_copy() {
    let mut group = Group::new(&on());
    group.silent.insert(3);
    group.writes(1, 200, 8);
    group.slow = true;
    group.silent.remove(&3);
    group.ticks(10);
    let [(1, to, copy, term)] = group.streams[..] else {
        panic!("the streams are {:?}", group.streams);
    };
    group.writes(1, 8, 8);
    let answer = group.installs(to, copy, term);
    // The leader sends what is behind the copy when it hears of the install.
    group.silent.insert(3);
    group.step(1, answer);
    group.silent.remove(&3);
    assert!(!group.all_have(1), "the entries were lost");
    // The interval, and the next heartbeat.
    let most = 2 * on().heartbeat_ticks;
    let took = group.ticks_until_all_have(1, 100);
    let in_time = took.is_some_and(|took| took <= most);
    assert!(in_time, "it lacks them after {took:?} ticks, of {most}");
    assert_eq!((group.asked, group.installs.len()), (1, 1));
}

/// A follower that is sent entries without a pause may hear from its own `apply` task about nothing
/// but its records (SHARD.md §4). It asks for the next one all the same, and what a record says to
/// be applied counts.
#[test]
fn a_follower_that_hears_of_its_records_alone_cuts_its_log() {
    let voters: Vec<ServerId> = (1..=3).map(ServerId).collect();
    let mut follower = Raft::new(ServerId(1), Configuration::of(&voters), on(), 7);
    let mut records = 0;
    for index in 1..=10 * THRESHOLD {
        let entry = Entry {
            index,
            term: 1,
            payload: Payload::Command(Bytes::from_static(b"entry")),
        };
        let append = Message::AppendEntries {
            term: 1,
            prev_index: index - 1,
            prev_term: u64::from(index > 1),
            entries: vec![entry],
            commit: index,
            sent: 0,
            settled: false,
        };
        follower.step(Input::Message {
            from: ServerId(2),
            message: append,
            now: 0,
        });
        let asks = |output: &Output| matches!(output, Output::Snapshot(SnapshotAction::Record));
        if follower.step(Input::Tick).iter().any(asks) {
            follower.step(Input::SnapshotRecorded { index, term: 1 });
            assert_eq!(follower.applied(), index, "what the record says is applied");
            records += 1;
        }
        let (start, _) = follower.snapshot();
        assert!(start <= follower.applied(), "the log starts behind {start}");
        let holds = follower.last_index() - start;
        assert!(
            holds <= THRESHOLD,
            "{holds} entries after {records} records"
        );
    }
    assert!(records > 10, "{records} records");
}

/// What a log holds is known also where a later leader replaces its end. The host counts it in each
/// step ([`Group::hears`]).
#[test]
fn a_log_whose_end_is_replaced_is_counted_right() {
    let mut group = Group::new(&on());
    // Server 3 lacks the last of these, so it is 2 that leads next.
    group.silent.insert(3);
    group.writes(1, 8, 8);
    group.silent.insert(2);
    group.writes(1, 8, 1_000);
    let alone = group.servers[&1].log_bytes();
    group.silent.clear();
    group.two_leads_three();
    group.silent.clear();
    group.writes(2, 4, 8);
    group.ticks(10);
    assert!(group.all_have(2));
    assert!(alone > 8_000 && group.servers[&1].log_bytes() < 8_000);
}

/// With the longest values the log is cut by its bytes, to one bound while all followers are there
/// and to four while one is away. The bound on entries alone lets it grow to all that is written
/// here, sixteen times as much. The test prints what the logs hold on average.
#[test]
fn a_log_of_large_values_stays_within_its_bytes() {
    let run = |log_bytes, away: bool| {
        let config = RaftConfig {
            snapshot_threshold: 1_024,
            log_bytes,
            ..on()
        };
        let mut group = Group::new(&config);
        group.writes(1, 100, LARGE);
        if away {
            group.silent.insert(3);
        }
        group.held.clear();
        group.writes(1, 1_000, LARGE);
        assert!(group.have(&[2], 1));
        assert!(group.copies.is_empty());
        for (id, held) in &group.held {
            let (least, sum) = (held.iter().min().unwrap(), held.iter().sum::<u64>());
            println!(
                "bound {log_bytes}, server 3 away: {away}: the log of server {id} holds {least} \
                 bytes at least and {} on average",
                sum / held.len() as u64
            );
        }
        println!("the longest log held {} bytes", group.most.1);
        group.most.1
    };
    let entry = LARGE as u64 + ENTRY_COST;
    let most = run(LOG_BYTES, false);
    // The bound, and the four writes of one tick.
    assert!(most <= LOG_BYTES + 4 * entry, "a log held {most} bytes");
    let most = run(LOG_BYTES, true);
    let room = STREAM_ROOM * LOG_BYTES;
    assert!(most <= room + 4 * entry, "a log held {most} bytes");
    let without = run(u64::MAX, false);
    assert!(
        without >= 15 * LOG_BYTES,
        "{without} bytes without the bound"
    );
}
