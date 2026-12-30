//! A leader copies its range only when a follower needs the copy, and no log outgrows its bounds
//! (RAFT.md §1, D-301). Cores alone, under a host that does at once what they ask for: it writes the
//! record, takes the copy, or streams it and lets the follower begin behind it.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use ananke_raft::core::{
    ENTRY_COST, Input, Output, Raft, RaftConfig, Role, STREAM_ROOM, SnapshotAction, Variant,
};
use ananke_raft::types::{Configuration, Index, ServerId, Term};
use bytes::Bytes;

/// How many entries a log may hold before it is cut.
const THRESHOLD: u64 = 16;

/// The longest value that a node of the program takes, and the bytes that a log of it may hold.
const LARGE: usize = 128 << 10;
const LOG_BYTES: u64 = 8 << 20;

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

/// Three servers and their host.
struct Group {
    servers: BTreeMap<u64, Raft>,
    /// The servers that hear nothing and are not heard.
    silent: BTreeSet<u64>,
    /// How many of the next takes fail.
    failing: usize,
    /// Whether a stream waits until [`Group::end_streams`].
    slow: bool,
    /// The takes asked for, and the copies made: whose, and at which index.
    asked: usize,
    copies: Vec<(u64, Index)>,
    /// The streams under way: from whom, to whom, and of which copy.
    streams: Vec<(u64, ServerId, Index, Term)>,
    /// The copies that a follower has installed.
    installs: Vec<(u64, Index)>,
    /// The most that the log of any server has held, in entries and in bytes.
    most: (u64, u64),
}

impl Group {
    /// The group, with server 1 as its leader.
    fn new(config: &RaftConfig) -> Self {
        let voters = Configuration::of(&[1, 2, 3].map(ServerId));
        let core = |id| Raft::new(ServerId(id), voters.clone(), config.clone(), 40 + id);
        let mut group = Self {
            servers: (1..=3).map(|id| (id, core(id))).collect(),
            silent: BTreeSet::new(),
            failing: 0,
            slow: false,
            asked: 0,
            copies: Vec::new(),
            streams: Vec::new(),
            installs: Vec::new(),
            most: (0, 0),
        };
        // The promise that a server keeps from its start holds nobody back after this (D-215).
        for id in [2, 3] {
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
        while let Some((id, input)) = todo.pop_front() {
            let unheard = self.silent.contains(&id) && matches!(input, Input::Message { .. });
            if unheard {
                continue;
            }
            let core = self.servers.get_mut(&id).unwrap();
            let outputs = core.step(input);
            self.most.0 = self.most.0.max(core.log().len() as u64);
            self.most.1 = self.most.1.max(core.log_bytes());
            let counted: u64 = core
                .log()
                .iter()
                .map(|entry| match &entry.payload {
                    ananke_raft::types::Payload::Command(command) => {
                        ENTRY_COST + command.len() as u64
                    }
                    _ => ENTRY_COST,
                })
                .sum();
            assert_eq!(
                core.log_bytes(),
                counted,
                "server {id} knows what its log holds"
            );
            if core.commit() > core.applied() {
                todo.push_front((id, Input::Applied(core.commit())));
            }
            for output in outputs {
                match output {
                    Output::Send { to, message } if !self.silent.contains(&id) => {
                        let from = ServerId(id);
                        let input = Input::Message {
                            from,
                            message,
                            now: 0,
                        };
                        todo.push_back((to.0, input));
                    }
                    Output::Snapshot(action) => {
                        todo.extend(self.does(id, action).map(|answer| (id, answer)));
                    }
                    _ => {}
                }
            }
        }
    }

    /// What the host of `id` does for its core, and the answer.
    fn does(&mut self, id: u64, action: SnapshotAction) -> Option<Input> {
        let core = &self.servers[&id];
        let index = core.applied();
        let term = core
            .term_at(index)
            .expect("the log holds what was applied last");
        match action {
            SnapshotAction::Record => Some(Input::SnapshotRecorded { index, term }),
            SnapshotAction::Take => {
                self.asked += 1;
                if self.failing > 0 {
                    self.failing -= 1;
                    let (to, retake) = (ServerId(id), true);
                    return Some(Input::SnapshotFailed { to, retake });
                }
                self.copies.push((id, index));
                Some(Input::SnapshotTaken { index, term })
            }
            SnapshotAction::Install { to, index, term } => {
                if !self.copies.contains(&(id, index)) {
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
        self.installs.push((to.0, index));
        let incarnation = 0;
        Input::SnapshotInstalled {
            to,
            index,
            incarnation,
        }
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
        for _ in 0..ticks {
            for id in 1..=3 {
                self.step(id, Input::Tick);
            }
        }
    }

    fn all_have(&self, leader: u64) -> bool {
        let last = self.servers[&leader].last_index();
        self.servers.values().all(|core| core.last_index() == last)
    }
}

/// However much is written, a leader whose followers are all there copies nothing, and its log stays
/// at its bound. The core without the setting copies its range at each threshold.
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
        let (while_away, at) = (group.copies.len(), group.servers[&1].applied());
        group.silent.remove(&3);
        group.ticks(10);
        group.writes(1, 8, 8);
        (while_away, at, group)
    };
    let (while_away, at, group) = run(&on());
    assert_eq!(while_away, 0);
    assert_eq!(
        group.copies,
        [(1, at)],
        "one copy, of the moment at which it answered"
    );
    assert_eq!(group.installs, [(3, at)]);
    assert!(group.all_have(1));

    let (while_away, _, group) = run(&broken(Variant::CutsAndHasNothingToSend));
    assert_eq!((while_away, group.copies.len()), (0, 0));
    assert!(!group.all_have(1), "nobody can send server 3 what it lacks");

    let (while_away, _, _) = run(&off());
    assert!(while_away >= 40, "{while_away} copies without the setting");
}

/// A take that cannot be made is asked for again when the follower answers next, until one is made.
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
        group.silent.insert(1);
        group.silent.remove(&3);
        for _ in 0..200 {
            if group.servers[&2].role() == Role::Leader {
                break;
            }
            group.step(2, Input::Tick);
            group.step(3, Input::Tick);
        }
        for _ in 0..10 {
            group.step(2, Input::Tick);
            group.step(3, Input::Tick);
        }
        assert_eq!(group.servers[&2].role(), Role::Leader);
        assert_eq!(
            group.servers[&3].last_index(),
            group.servers[&2].last_index()
        );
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

/// With the longest values the log is cut by its bytes. The bound on entries alone lets it grow to
/// all that is written here, sixteen times as much.
#[test]
fn a_log_of_large_values_stays_within_its_bytes() {
    let run = |log_bytes| {
        let config = RaftConfig {
            snapshot_threshold: 1_024,
            log_bytes,
            ..on()
        };
        let mut group = Group::new(&config);
        group.writes(1, 1_000, LARGE);
        assert!(group.all_have(1));
        assert!(group.copies.is_empty());
        group.most.1
    };
    let entry = LARGE as u64 + ENTRY_COST;
    let most = run(LOG_BYTES);
    // The bound, and the four writes of one tick.
    assert!(most <= LOG_BYTES + 4 * entry, "a log held {most} bytes");
    let without = run(u64::MAX);
    assert!(
        without >= 15 * LOG_BYTES,
        "{without} bytes without the bound"
    );
}
