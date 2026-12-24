//! VERIFY ONLY (the third review of D-215). Every schedule of a small group up to a depth, on the
//! real cores: each message that is under way arrives now, later, twice or never, and a timer
//! fires when it likes. No clock and no promise is trusted here, so what is asked is asked of the
//! only voter's lease alone: it must hold beside no other leader, whatever the network does.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, Variant, Variants};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, Index, ServerId, Term};
use bytes::Bytes;

const TICK: u64 = 10_000_000;
const SHARDS: usize = 1024;

fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn fold(words: impl IntoIterator<Item = u64>) -> u64 {
    words
        .into_iter()
        .fold(7, |h, word| mix(h ^ word).rotate_left(5))
}

fn ids(servers: &[u64]) -> Vec<ServerId> {
    servers.iter().copied().map(ServerId).collect()
}

#[derive(Clone, Debug)]
struct Packet {
    from: u64,
    to: u64,
    key: u64,
    message: Message,
}

/// What may still happen on a path.
#[derive(Clone, Copy, Debug, Default)]
struct Left {
    transfers: u8,
    changes: u8,
    timeouts: u8,
    lapses: u8,
    restarts: u8,
    writes: u8,
    beats: u8,
    copies: u8,
}

struct Setup {
    config: RaftConfig,
    /// The voters that a store which holds nothing starts with. Other servers start with none.
    first: Vec<u64>,
    /// What a leader may be asked to change the voters to.
    sets: Vec<Vec<u64>>,
}

#[derive(Clone, Copy, Debug)]
enum Choice {
    Arrives(usize, bool),
    Transfer(u64, u64),
    Change(u64, usize),
    Timeout(u64),
    Lapse(u64),
    Restart(u64),
    Write(u64),
    Beat(u64),
}

#[derive(Clone)]
struct State {
    cores: Vec<Raft>,
    wire: Vec<Packet>,
    clock: u64,
    sends: u64,
    handed: Vec<(u64, Term)>,
    committed: Index,
    served: usize,
    refused: usize,
    left: Left,
}

impl State {
    fn new(setup: &Setup, servers: u64) -> Self {
        let mut state = Self {
            cores: Vec::new(),
            wire: Vec::new(),
            clock: 1_000_000_000,
            sends: 0,
            handed: Vec::new(),
            committed: 0,
            served: 0,
            refused: 0,
            left: Left::default(),
        };
        for id in 1..=servers {
            let core = Self::process(setup, id, 0, None, Vec::new());
            state.cores.push(core);
        }
        state
    }

    fn process(
        setup: &Setup,
        id: u64,
        term: Term,
        vote: Option<ServerId>,
        log: Vec<ananke_raft::types::Entry>,
    ) -> Raft {
        let first = if setup.first.contains(&id) {
            Configuration::of(&ids(&setup.first))
        } else {
            Configuration::default()
        };
        let config = setup.config.clone();
        Raft::restore(ServerId(id), first, config, id * 7919, term, vote, log)
    }

    fn core(&self, id: u64) -> &Raft {
        &self.cores[usize::try_from(id - 1).expect("small")]
    }

    fn all(&self) -> std::ops::RangeInclusive<u64> {
        1..=self.cores.len() as u64
    }

    fn step(&mut self, id: u64, input: Input) {
        let clock = self.clock;
        let at = usize::try_from(id - 1).expect("small");
        let mut inputs = VecDeque::from([input]);
        while let Some(input) = inputs.pop_front() {
            for output in self.cores[at].step(input) {
                match output {
                    Output::Send { to, mut message } => {
                        match &mut message {
                            Message::AppendEntries { sent, .. } => *sent = clock,
                            Message::AppendEntriesResponse {
                                incarnation, local, ..
                            } => (*incarnation, *local) = (1, clock),
                            Message::TimeoutNow { term } => {
                                if !self.handed.contains(&(id, *term)) {
                                    self.handed.push((id, *term));
                                }
                            }
                            _ => {}
                        }
                        self.sends += 1;
                        let said = format!("{message:?}");
                        let words = said.bytes().map(u64::from);
                        let key = fold([id, to.0].into_iter().chain(words));
                        if self.wire.iter().all(|packet| packet.key != key) {
                            let (from, to) = (id, to.0);
                            self.wire.push(Packet {
                                from,
                                to,
                                key,
                                message,
                            });
                        }
                    }
                    Output::Apply { through } => {
                        self.committed = self.committed.max(through);
                        inputs.push_back(Input::Applied(through));
                    }
                    Output::ReadReady { .. } => self.served += 1,
                    Output::Rejected { .. } | Output::ReadDropped { .. } => self.refused += 1,
                    Output::Persist(_) | Output::Trace(_) | Output::Snapshot(_) => {}
                }
            }
        }
    }

    /// Forgets what can change nothing any more, whenever it arrives.
    fn purge(&mut self) {
        let cores = &self.cores;
        self.wire.retain(|packet| {
            let to = &cores[usize::try_from(packet.to - 1).expect("small")];
            let (mine, term) = (to.term(), packet.message.term());
            let leads_no_more = matches!(to.role(), Role::Follower | Role::PreCandidate);
            !match &packet.message {
                Message::PreVoteResponse { .. } => term <= mine,
                Message::RequestVoteResponse { granted, .. } => {
                    term < mine || (term == mine && (!granted || to.role() != Role::Candidate))
                }
                Message::AppendEntriesResponse { .. } => {
                    term < mine || (term == mine && leads_no_more)
                }
                Message::TimeoutNow { .. } => term < mine,
                _ => false,
            }
        });
    }

    fn deliver(&mut self, packet: Packet) {
        let now = self.clock;
        let from = ServerId(packet.from);
        let message = packet.message;
        self.step(packet.to, Input::Message { from, message, now });
    }

    /// Everything arrives in the order in which it was sent, but for what is held.
    fn settle(&mut self, holds: impl Fn(&Packet) -> bool) -> bool {
        for _ in 0..3_000 {
            let Some(at) = self.wire.iter().position(|packet| !holds(packet)) else {
                return true;
            };
            let packet = self.wire.remove(at);
            self.deliver(packet);
        }
        false
    }

    /// Ticks until the timer of `id` makes it stand, or asks again. None for a server that
    /// never stands.
    fn fire(&mut self, id: u64) -> Option<()> {
        for _ in 0..40 {
            let before = (self.core(id).role(), self.core(id).term(), self.sends);
            self.step(id, Input::Tick);
            if before != (self.core(id).role(), self.core(id).term(), self.sends) {
                return Some(());
            }
        }
        None
    }

    fn restart(&mut self, setup: &Setup, id: u64) {
        let core = self.core(id);
        let (term, vote, log) = (core.term(), core.vote(), core.log().to_vec());
        let at = usize::try_from(id - 1).expect("small");
        self.cores[at] = Self::process(setup, id, term, vote, log);
    }

    fn key(&self) -> u64 {
        let cores = self.cores.iter().map(|core| fold(core.verify_key()));
        let mut handed: Vec<u64> = self
            .handed
            .iter()
            .map(|&(id, term)| id * 1000 + term)
            .collect();
        handed.sort_unstable();
        let wire = self
            .wire
            .iter()
            .fold(0u64, |sum, packet| sum.wrapping_add(mix(packet.key)));
        let left = &self.left;
        let budget = [
            left.transfers,
            left.changes,
            left.timeouts,
            left.lapses,
            left.restarts,
            left.writes,
            left.beats,
            left.copies,
        ];
        let budget = u64::from_le_bytes(budget);
        fold(cores.chain(handed).chain([wire, budget, self.committed]))
    }

    fn choices(&self, setup: &Setup) -> Vec<Choice> {
        let mut all = Vec::new();
        let left = &self.left;
        for at in 0..self.wire.len() {
            all.push(Choice::Arrives(at, false));
            if left.copies > 0 {
                all.push(Choice::Arrives(at, true));
            }
        }
        for id in self.all() {
            let core = self.core(id);
            if core.role() == Role::Leader {
                if left.transfers > 0 {
                    let voters = self.all().filter(|&to| to != id);
                    let voters = voters.filter(|&to| core.membership().is_voter(ServerId(to)));
                    all.extend(voters.map(|to| Choice::Transfer(id, to)));
                }
                if left.changes > 0 && !core.changing() {
                    all.extend((0..setup.sets.len()).map(|set| Choice::Change(id, set)));
                }
                if left.writes > 0 {
                    all.push(Choice::Write(id));
                }
                if left.beats > 0 {
                    all.push(Choice::Beat(id));
                }
            } else {
                if left.timeouts > 0 && core.membership().is_voter(core.id()) {
                    all.push(Choice::Timeout(id));
                }
                if left.lapses > 0 && core.role() == Role::Follower && core.verify_heard() {
                    all.push(Choice::Lapse(id));
                }
            }
            if left.restarts > 0 {
                all.push(Choice::Restart(id));
            }
        }
        all
    }

    fn after(&self, setup: &Setup, choice: Choice) -> Option<Self> {
        let mut next = self.clone();
        next.refused = 0;
        match choice {
            Choice::Arrives(at, copy) => {
                let packet = if copy {
                    next.left.copies -= 1;
                    next.wire[at].clone()
                } else {
                    next.wire.remove(at)
                };
                next.deliver(packet);
            }
            Choice::Transfer(id, to) => {
                next.left.transfers -= 1;
                next.step(id, Input::Transfer(ServerId(to)));
            }
            Choice::Change(id, set) => {
                next.left.changes -= 1;
                let set = &setup.sets[set];
                let now = self.core(id).membership().members();
                if now == ids(set) {
                    return None;
                }
                next.step(id, Input::Change(ids(set)));
                if next.refused > 0 {
                    return None;
                }
            }
            Choice::Timeout(id) => {
                next.left.timeouts -= 1;
                next.fire(id)?;
            }
            Choice::Lapse(id) => {
                next.left.lapses -= 1;
                next.cores[usize::try_from(id - 1).expect("small")].verify_lapse();
            }
            Choice::Restart(id) => {
                next.left.restarts -= 1;
                next.restart(setup, id);
            }
            Choice::Write(id) => {
                next.left.writes -= 1;
                next.step(id, Input::Propose(Bytes::from_static(b"w")));
            }
            Choice::Beat(id) => {
                next.left.beats -= 1;
                for _ in 0..2 {
                    next.step(id, Input::Tick);
                }
            }
        }
        next.purge();
        Some(next)
    }

    fn tell(&self) -> String {
        let mut said = String::new();
        for core in &self.cores {
            said += &format!(
                "\n      {}: {:?} in {} voted {:?} follows {:?}, {} of {}, voters {:?} new {:?}, lease \
                 end {}, heard {}",
                core.id().0,
                core.role(),
                core.term(),
                core.vote().map(|id| id.0),
                core.leader().map(|id| id.0),
                core.commit(),
                core.last_index(),
                core.membership().voters,
                core.membership().new_voters,
                core.lease_end(),
                core.verify_heard()
            );
        }
        said
    }
}

const TOLD: [&str; 9] = [
    "states",
    "with a leader that is the only voter",
    "and it has handed over in its term",
    "and a server stands in a later term beside it",
    "and a marked request or TimeoutNow is still under way",
    "with a leader that handed over and is not the only voter",
    "calm ends asked for a read",
    "of them at a leader that is alone after a hand-over",
    "calm ends without a leader",
];

struct Search<'a> {
    setup: &'a Setup,
    root: State,
    seen: Vec<Mutex<HashMap<u64, u8>>>,
    held: AtomicU64,
    steps: AtomicU64,
    tally: [AtomicU64; 9],
    stop: AtomicBool,
    until: Instant,
    wrong: Mutex<BTreeMap<&'static str, (u64, Vec<Choice>)>>,
}

impl Search<'_> {
    fn count(&self, what: usize) {
        self.tally[what].fetch_add(1, Ordering::Relaxed);
    }

    fn blame(&self, why: &'static str, path: &[Choice]) {
        let mut wrong = self.wrong.lock().expect("no panic");
        let entry = wrong.entry(why).or_insert_with(|| (0, path.to_vec()));
        entry.0 += 1;
        if path.len() < entry.1.len() {
            entry.1 = path.to_vec();
        }
    }

    /// Whether the state is new, and whether it was not yet searched as deep as this.
    fn fresh(&self, key: u64, depth: u8) -> (bool, bool) {
        let shard = usize::try_from(key % SHARDS as u64).expect("small");
        let mut seen = self.seen[shard].lock().expect("no panic");
        match seen.get_mut(&key) {
            Some(searched) if *searched >= depth => (false, false),
            Some(searched) => {
                *searched = depth;
                (false, true)
            }
            None => {
                seen.insert(key, depth);
                self.held.fetch_add(1, Ordering::Relaxed);
                (true, true)
            }
        }
    }

    fn look(&self, state: &State, key: u64, path: &[Choice]) {
        self.count(0);
        let leaders: Vec<&Raft> = state
            .cores
            .iter()
            .filter(|core| core.role() == Role::Leader)
            .collect();
        for core in &leaders {
            let voters = core.membership();
            let alone = voters.new_voters.is_none() && voters.voters == [core.id()];
            let handed = state.handed.contains(&(core.id().0, core.term()));
            let end = core.lease_end();
            if alone && end != u64::MAX {
                self.blame("the only voter has no lease", path);
            }
            if !alone && end == u64::MAX {
                self.blame(
                    "an endless lease of a leader that is not the only voter",
                    path,
                );
            }
            if handed && !alone {
                self.count(5);
                if end != 0 {
                    self.blame("a lease after a hand-over, beside other voters", path);
                }
            }
            if leaders
                .iter()
                .any(|other| other.term() == core.term() && other.id() != core.id())
            {
                self.blame("two leaders of one term", path);
            }
            if end != u64::MAX {
                continue;
            }
            self.count(1);
            if handed {
                self.count(2);
            }
            let later =
                |other: &&Raft| other.term() > core.term() && other.role() == Role::Candidate;
            if state.cores.iter().any(|other| later(&other)) {
                self.count(3);
            }
            if state.wire.iter().any(|packet| {
                matches!(
                    packet.message,
                    Message::TimeoutNow { .. } | Message::RequestVote { transfer: true, .. }
                )
            }) {
                self.count(4);
            }
            if leaders.iter().any(|other| other.term() > core.term()) {
                self.blame("a leader is elected beside an endless lease", path);
            }
            if core.lease_holds(state.clock) && core.commit() < state.committed {
                self.blame("an endless lease misses a commit", path);
            }
        }
        if mix(key) % 256 == 0 {
            self.calm(state, path);
        }
    }

    /// The faults are over: every server runs and hears every other one. A leader that is in
    /// office then answers a read.
    fn calm(&self, state: &State, path: &[Choice]) {
        let mut state = state.clone();
        let pass = |state: &mut State, ticks: usize| {
            for _ in 0..ticks {
                state.clock += TICK;
                for id in state.all() {
                    state.step(id, Input::Tick);
                }
                if !state.settle(|_| false) {
                    self.blame("the servers never stop answering", path);
                    return;
                }
            }
        };
        state.settle(|_| false);
        pass(&mut state, 100);
        let leaders = state
            .cores
            .iter()
            .filter(|core| core.role() == Role::Leader);
        let Some(leader) = leaders.max_by_key(|core| core.term()) else {
            self.count(8);
            return;
        };
        let (id, term) = (leader.id().0, leader.term());
        let alone = leader.membership().members() == [leader.id()];
        self.count(6);
        if alone && state.handed.contains(&(id, term)) {
            self.count(7);
        }
        (state.served, state.refused) = (0, 0);
        let now = state.clock;
        state.step(id, Input::Read { id: 1, now });
        state.settle(|_| false);
        pass(&mut state, 5);
        if state.served == 0 && state.refused > 0 {
            self.blame("a read that is refused in the calm", path);
        } else if state.served == 0 {
            self.blame("a read that stands in the calm", path);
        }
    }

    fn go(&self, state: &State, depth: u8, path: &mut Vec<Choice>) {
        for choice in state.choices(self.setup) {
            if self.stop.load(Ordering::Relaxed) {
                return;
            }
            let Some(next) = state.after(self.setup, choice) else {
                continue;
            };
            path.push(choice);
            self.meet(&next, depth - 1, path);
            path.pop();
        }
    }

    fn meet(&self, next: &State, depth: u8, path: &mut Vec<Choice>) {
        let steps = self.steps.fetch_add(1, Ordering::Relaxed);
        if steps % 1024 == 0
            && (Instant::now() > self.until || self.held.load(Ordering::Relaxed) > 220_000_000)
        {
            self.stop.store(true, Ordering::Relaxed);
        }
        let key = next.key();
        let (new, deeper) = self.fresh(key, depth);
        if new {
            self.look(next, key, path);
        }
        if deeper && depth > 0 {
            self.go(next, depth, path);
        }
    }

    /// Every path of `depth` steps from the root, on as many threads as there are processors.
    fn run(&self, depth: u8) {
        let spread = depth.min(3);
        let mut tasks: Vec<(State, Vec<Choice>)> = vec![(self.root.clone(), Vec::new())];
        for level in 1..=spread {
            let mut next_tasks = Vec::new();
            for (state, path) in &tasks {
                for choice in state.choices(self.setup) {
                    let Some(next) = state.after(self.setup, choice) else {
                        continue;
                    };
                    let key = next.key();
                    let (new, deeper) = self.fresh(key, depth - level);
                    let mut path = path.clone();
                    path.push(choice);
                    if new {
                        self.look(&next, key, &path);
                    }
                    if deeper {
                        next_tasks.push((next, path));
                    }
                }
            }
            tasks = next_tasks;
        }
        if depth == spread {
            return;
        }
        let at = AtomicUsize::new(0);
        let threads = std::thread::available_parallelism().map_or(4, usize::from);
        std::thread::scope(|scope| {
            for _ in 0..threads {
                scope.spawn(|| {
                    while let Some((state, path)) = tasks.get(at.fetch_add(1, Ordering::Relaxed)) {
                        self.go(state, depth - spread, &mut path.clone());
                    }
                });
            }
        });
    }
}

/// Searches one step deeper each time, until the time is up. Fails if anything is wrong.
fn every(name: &str, setup: &Setup, root: State, left: Left) {
    let minutes = std::env::var("VERIFY_MINUTES")
        .ok()
        .and_then(|text| text.parse().ok());
    let until = Instant::now() + Duration::from_secs(60 * minutes.unwrap_or(25));
    let mut root = root;
    root.left = left;
    root.purge();
    println!(
        "EVERY {name}: {left:?}, {} under way{}",
        root.wire.len(),
        root.tell()
    );
    let mut found: BTreeMap<&'static str, u64> = BTreeMap::new();
    for depth in 4..60 {
        let search = Search {
            setup,
            root: root.clone(),
            seen: (0..SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
            held: AtomicU64::new(0),
            steps: AtomicU64::new(0),
            tally: Default::default(),
            stop: AtomicBool::new(false),
            until,
            wrong: Mutex::new(BTreeMap::new()),
        };
        let began = Instant::now();
        search.run(depth);
        let stopped = search.stop.load(Ordering::Relaxed);
        let told: Vec<String> = TOLD
            .iter()
            .zip(&search.tally)
            .map(|(what, count)| format!("{what} {}", count.load(Ordering::Relaxed)))
            .collect();
        println!(
            "EVERY {name}: depth {depth} {}, {} steps in {} s: {}",
            if stopped { "NOT FINISHED" } else { "finished" },
            search.steps.load(Ordering::Relaxed),
            began.elapsed().as_secs(),
            told.join("; ")
        );
        let wrong = search.wrong.into_inner().expect("no panic");
        for (why, (count, path)) in &wrong {
            if found.insert(why, *count).is_some() {
                continue;
            }
            println!("EVERY {name}: WRONG, {why}, in {count} states, first after {path:?}");
            let mut state = root.clone();
            for &choice in path {
                if let Choice::Arrives(at, _) = choice {
                    let packet = &state.wire[at];
                    println!("    {} to {}: {:?}", packet.from, packet.to, packet.message);
                }
                state = state.after(setup, choice).expect("it happened");
                println!("    {choice:?}{}", state.tell());
            }
        }
        let harm = |why: &&&str| why.contains("beside an endless") || why.contains("misses");
        if stopped || found.keys().any(|why| harm(&why)) {
            break;
        }
    }
    println!("EVERY {name}: found {found:?}");
    assert!(found.is_empty(), "{name}: {found:?}");
}

fn setup(first: &[u64], variants: impl Into<Variants>, early_joint: bool) -> Setup {
    let config = RaftConfig {
        election_ticks: (10, 20),
        tick_nanos: TICK,
        variants: variants.into(),
        joint_before_caught_up: early_joint,
        ..RaftConfig::default()
    };
    let sets = [&[1][..], &[1, 2], &[1, 3], &[2, 3], &[1, 2, 3], &[2], &[3]];
    Setup {
        config,
        first: first.to_vec(),
        sets: sets.iter().map(|set| set.to_vec()).collect(),
    }
}

/// Server 1 leads, and everybody has and has applied its log.
fn led(setup: &Setup) -> State {
    let mut state = State::new(setup, 3);
    state.fire(1).expect("it stands");
    assert!(state.settle(|_| false));
    for _ in 0..3 {
        state.step(1, Input::Tick);
        state.step(1, Input::Tick);
        assert!(state.settle(|_| false));
    }
    assert_eq!(state.core(1).role(), Role::Leader, "{}", state.tell());
    state
}

fn late(packet: &Packet) -> bool {
    matches!(
        packet.message,
        Message::TimeoutNow { .. } | Message::RequestVote { .. }
    )
}

/// Server 1 has asked server 2 to take over, and is the only voter now. The change was committed
/// through `helper`, and the other one of the two has nothing of it. `TimeoutNow` is under way, or
/// it has arrived and server 2's vote requests are.
fn alone(setup: &Setup, arrived: bool, helper: u64) -> State {
    let mut state = led(setup);
    state.step(1, Input::Transfer(ServerId(2)));
    if arrived {
        let packet = state.wire.remove(0);
        state.deliver(packet);
        assert_eq!(state.core(2).role(), Role::Candidate);
    }
    state.step(1, Input::Change(ids(&[1])));
    let other = 5 - helper;
    assert!(state.settle(|packet| late(packet) || packet.to == other || packet.from == other));
    assert_eq!(state.core(1).membership(), &Configuration::of(&ids(&[1])));
    assert_eq!(state.core(1).lease_end(), u64::MAX, "{}", state.tell());
    state
}

const SOME: Left = Left {
    transfers: 1,
    changes: 1,
    timeouts: 1,
    lapses: 1,
    restarts: 1,
    writes: 1,
    beats: 0,
    copies: 1,
};
const FEW: Left = Left {
    transfers: 1,
    changes: 1,
    timeouts: 1,
    lapses: 1,
    restarts: 0,
    writes: 0,
    beats: 1,
    copies: 0,
};
const CHANGES: Left = Left {
    transfers: 1,
    changes: 3,
    timeouts: 0,
    lapses: 0,
    restarts: 0,
    writes: 0,
    beats: 1,
    copies: 0,
};

/// Each search is a test of its own: from where, under which core, with what it may do.
macro_rules! searches {
    ($($name:ident: $variants:expr, $early:expr, $first:expr, $root:expr, $left:expr;)*) => {
        $(
            #[test]
            fn $name() {
                let setup = setup(&$first, $variants, $early);
                let root: fn(&Setup) -> State = $root;
                let state = root(&setup);
                every(stringify!($name), &setup, state, $left);
            }
        )*
    };
}

searches! {
    verify_three_some: Variant::NoPreVote, false, [1, 2, 3], led, SOME;
    verify_three_few: Variant::NoPreVote, false, [1, 2, 3], led, FEW;
    verify_three_correct: Variants::default(), false, [1, 2, 3], led, FEW;
    verify_three_changes: Variant::NoPreVote, false, [1, 2, 3], led, CHANGES;
    verify_three_changes_early: Variant::NoPreVote, true, [1, 2, 3], led, CHANGES;
    verify_two: Variant::NoPreVote, false, [1, 2], led, SOME;
    verify_one: Variant::NoPreVote, false, [1], led, CHANGES;
    verify_one_early: Variant::NoPreVote, true, [1], led, Left { timeouts: 1, ..CHANGES };
    verify_alone_requests: Variant::NoPreVote, false, [1, 2, 3], |s| alone(s, true, 3), SOME;
    verify_alone_requests_early: Variant::NoPreVote, true, [1, 2, 3], |s| alone(s, true, 3),
        Left { changes: 2, ..FEW };
    verify_alone_timeout: Variant::NoPreVote, false, [1, 2, 3], |s| alone(s, false, 3), SOME;
    verify_alone_timeout_early: Variant::NoPreVote, true, [1, 2, 3], |s| alone(s, false, 3),
        Left { changes: 2, ..FEW };
    verify_alone_through_the_asked: Variant::NoPreVote, false, [1, 2, 3], |s| alone(s, false, 2),
        SOME;
    verify_alone_through_the_asked_early: Variant::NoPreVote, true, [1, 2, 3],
        |s| alone(s, false, 2), Left { changes: 2, ..FEW };
    verify_alone_correct: Variants::default(), true, [1, 2, 3], |s| alone(s, true, 3), FEW;
    verify_back_again: Variant::NoPreVote, true, [1, 2, 3], |s| {
        // The others vote again in the same term, and `TimeoutNow` is still under way.
        let mut state = alone(s, false, 3);
        state.step(1, Input::Change(ids(&[1, 2, 3])));
        for _ in 0..20 {
            assert!(state.settle(late));
            state.step(1, Input::Tick);
        }
        assert!(state.settle(late));
        let voters = Configuration::of(&ids(&[1, 2, 3]));
        assert_eq!(state.core(1).membership(), &voters, "{}", state.tell());
        assert_eq!((state.core(1).lease_end(), state.wire.len()), (0, 1), "{}", state.tell());
        state
    }, Left { transfers: 0, ..SOME };
    verify_lagging: Variant::NoPreVote, false, [1, 2, 3], |s| {
        // Server 1 waits for server 2 before it hands over, and nobody has its last entry.
        let mut state = led(s);
        state.step(1, Input::Propose(Bytes::from_static(b"w")));
        state.step(1, Input::Transfer(ServerId(2)));
        assert!(state.handed.is_empty(), "{}", state.tell());
        state
    }, Left { transfers: 0, writes: 0, copies: 0, ..SOME };
    verify_joint: Variant::NoPreVote, false, [1, 2, 3], |s| {
        // Server 2 made the joint entry for server 1 alone, everybody has it, and nobody knows
        // that it is committed. Then server 1 is elected.
        let mut state = led(s);
        state.step(1, Input::Transfer(ServerId(2)));
        assert!(state.settle(|_| false));
        assert_eq!(state.core(2).role(), Role::Leader, "{}", state.tell());
        state.step(2, Input::Change(ids(&[1])));
        assert!(state.settle(|packet| packet.to == 2));
        state.wire.clear();
        state.restart(s, 2);
        assert_eq!(state.core(1).membership().new_voters, Some(ids(&[1])));
        for id in [2, 3] {
            state.cores[id - 1].verify_lapse();
        }
        state.fire(1).expect("it stands");
        assert!(state.settle(|packet| matches!(packet.message, Message::AppendEntries { .. })));
        assert_eq!(state.core(1).role(), Role::Leader, "{}", state.tell());
        state
    }, SOME;
}
