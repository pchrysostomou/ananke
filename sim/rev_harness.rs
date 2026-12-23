// Review only, never merged: random worlds of real cores, each judged by the majority rule
// and by running the cores on.

#[derive(Clone)]
struct RevRng(u64);

impl RevRng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn pick(&mut self, from: &[u64]) -> u64 {
        from[usize::try_from(self.below(from.len() as u64)).unwrap()]
    }
}

#[derive(Clone, Debug)]
enum RevMail {
    Core(Message),
    Stream {
        index: u64,
        term: u64,
        config: Configuration,
        leader_term: u64,
    },
    Installed {
        index: u64,
        incarnation: u64,
    },
}

const REV_SERVERS: u64 = 6;

#[derive(Clone)]
struct RevWorld {
    rng: RevRng,
    cores: BTreeMap<u64, Raft>,
    off: BTreeMap<u64, Option<Raft>>,
    net: Vec<(u64, u64, RevMail)>,
    cut: BTreeSet<(u64, u64)>,
    events: Vec<(u64, TraceEvent)>,
    snaps: BTreeMap<(u64, u64), Configuration>,
    own: BTreeSet<(u64, u64)>,
    incarnations: BTreeMap<u64, u64>,
    silent: BTreeSet<u64>,
    reseeded: BTreeSet<u64>,
    configured: BTreeSet<u64>,
    placeholders: BTreeSet<u64>,
    next_incarnation: u64,
    threshold: u64,
    now: u64,
    proposed: u64,
    quiet: bool,
    collected: usize,
    readded: usize,
    installs: usize,
    /// Nothing is collected (issue 349's worlds).
    whole: bool,
    /// Issue 346's rule: what a node keeps of a replica it collected, that is the index of the
    /// configuration that left it out, its term and its vote.
    tombs: Option<BTreeMap<u64, (u64, u64, Option<ServerId>)>>,
    /// How often a server that is no voter of its latest configuration stood, and how often it won.
    left_stood: usize,
    left_led: usize,
    /// How many requests for a pre-vote or a vote such servers sent.
    left_asks: usize,
    /// The world traces what a server applies and keeps it over a restart. A server may apply
    /// late, and a crash before it does makes it forget that those entries were committed.
    applying: bool,
    late: BTreeMap<u64, u64>,
    /// How far each server has traced its applies.
    told: BTreeMap<u64, u64>,
}

fn rev_ids(set: &[ServerId]) -> Vec<u64> {
    set.iter().map(|id| id.0).collect()
}

impl RevWorld {
    fn new(seed: u64) -> Self {
        let mut rng = RevRng(seed.wrapping_mul(0x5851_F42D_4C95_7F2D) ^ 0x1405_7B7E_F767_814F);
        let threshold = [4, 9, 30, 1 << 20][usize::try_from(rng.below(4)).unwrap()];
        let mut world = Self {
            rng,
            cores: BTreeMap::new(),
            off: BTreeMap::new(),
            net: Vec::new(),
            cut: BTreeSet::new(),
            events: Vec::new(),
            snaps: BTreeMap::new(),
            own: BTreeSet::new(),
            incarnations: BTreeMap::new(),
            silent: BTreeSet::new(),
            reseeded: BTreeSet::new(),
            configured: BTreeSet::new(),
            placeholders: BTreeSet::new(),
            next_incarnation: 1,
            threshold,
            now: 1_000_000,
            proposed: 0,
            quiet: false,
            collected: 0,
            readded: 0,
            installs: 0,
            whole: false,
            tombs: None,
            left_stood: 0,
            left_led: 0,
            left_asks: 0,
            applying: false,
            late: BTreeMap::new(),
            told: BTreeMap::new(),
        };
        for server in 1..=3 {
            world.configured.insert(server);
            world.created(
                server,
                ananke_env::RangeCause::Bootstrap,
                vec![1, 2, 3],
                (0, 0),
            );
            let core = world.restored(server, 0, None, None, Vec::new(), false);
            world.cores.insert(server, core);
            world.restate(server);
        }
        world
    }

    fn trace(&mut self, server: u64, event: TraceEvent) {
        if !self.quiet {
            self.events.push((server, event));
        }
    }

    fn created(
        &mut self,
        server: u64,
        cause: ananke_env::RangeCause,
        voters: Vec<u64>,
        floor: (u64, u64),
    ) {
        self.next_incarnation += 1;
        let incarnation = self.next_incarnation;
        self.incarnations.insert(server, incarnation);
        self.trace(
            server,
            TraceEvent::RangeCreated {
                range: SINGLE_GROUP,
                cause,
                parent: None,
                start: Bytes::new(),
                end: Bytes::new(),
                generation: 1,
                voters,
                floor_index: floor.0,
                floor_term: floor.1,
                incarnation,
            },
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn restored(
        &mut self,
        server: u64,
        term: u64,
        vote: Option<ServerId>,
        snap: Option<(u64, u64, Configuration)>,
        log: Vec<Entry>,
        quarantined: bool,
    ) -> Raft {
        let (index, snap_term, config) = match snap {
            Some((index, term, config)) => (index, term, Some(config)),
            None => (0, 0, None),
        };
        let initial: Vec<ServerId> = if server <= 3 {
            [1, 2, 3].map(ServerId).to_vec()
        } else {
            Vec::new()
        };
        let raft = RaftConfig {
            snapshot_threshold: self.threshold,
            ..RaftConfig::default()
        };
        Raft::restore_compacted(
            ServerId(server),
            Configuration::of(&initial),
            raft,
            self.rng.next(),
            term,
            vote,
            index,
            snap_term,
            config,
            log,
            quarantined,
        )
    }

    /// What a start and an install both state last.
    fn state(&mut self, server: u64) {
        let core = &self.cores[&server];
        let range = SINGLE_GROUP;
        let membership = core.membership();
        let config = TraceEvent::RaftConfig {
            server,
            range,
            index: core.membership_index(),
            old: rev_ids(&membership.voters),
            new: rev_ids(membership.new_voters.as_deref().unwrap_or_default()),
            joint: membership.new_voters.is_some(),
            learners: Vec::new(),
        };
        let recovered = TraceEvent::RaftRecovered {
            server,
            range,
            term: core.term(),
            applied: core.applied(),
            last_index: core.last_index(),
            incarnation: self.incarnations[&server],
            state: if core.quarantined() {
                ananke_env::RecoveredAs::Quarantined
            } else {
                ananke_env::RecoveredAs::Neither
            },
        };
        let term = term_of(server, range, core.term(), "follower");
        for event in [config, recovered, term] {
            self.trace(server, event);
        }
    }

    fn restate(&mut self, server: u64) {
        let core = self.cores[&server].clone();
        let range = SINGLE_GROUP;
        self.trace(
            server,
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index: core.last_index() + 1,
            },
        );
        let (last_index, last_term) = core.snapshot();
        if last_index > 0 {
            let taken = self.own.contains(&(server, last_index));
            self.trace(
                server,
                TraceEvent::RaftSnapshot {
                    server,
                    range,
                    last_index,
                    last_term,
                    taken,
                },
            );
        }
        if core.quarantined() {
            self.trace(server, TraceEvent::RaftReseeded { server, range });
        }
        for entry in core.log() {
            self.trace(
                server,
                TraceEvent::RaftAppend {
                    server,
                    range,
                    index: entry.index,
                    entry_term: entry.term,
                    hash: entry.payload.hash(),
                },
            );
        }
        self.state(server);
    }

    fn stamped(&self, server: u64, message: Message) -> Message {
        match message {
            Message::AppendEntries {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                ..
            } => Message::AppendEntries {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                sent: self.now,
            },
            Message::AppendEntriesResponse {
                term,
                success,
                prev_index,
                match_index,
                hint,
                echo,
                refused,
                ..
            } => Message::AppendEntriesResponse {
                term,
                success,
                prev_index,
                match_index,
                hint,
                echo,
                local: self.now,
                incarnation: self.incarnations[&server],
                refused,
            },
            other => other,
        }
    }

    fn step(&mut self, server: u64, input: Input) {
        let mut inputs = VecDeque::from([input]);
        if !self.late.is_empty()
            && self.rng.below(3) == 0
            && let Some(through) = self.late.remove(&server)
        {
            self.apply(server, through);
            inputs.push_front(Input::Applied(through));
        }
        while let Some(input) = inputs.pop_front() {
            let Some(core) = self.cores.get_mut(&server) else {
                return;
            };
            let before = core.role();
            let outputs = core.step(input);
            let now = core.role();
            let outside = !core.membership().is_voter(core.id());
            if now != before && outside {
                match now {
                    Role::Leader => self.left_led += 1,
                    Role::PreCandidate | Role::Candidate => self.left_stood += 1,
                    Role::Follower => {}
                }
            }
            for output in outputs {
                match output {
                    Output::Trace(event) => self.trace(server, event),
                    Output::Send { to, message } => {
                        let asks = matches!(
                            message,
                            Message::PreVote { .. } | Message::RequestVote { .. }
                        );
                        self.left_asks += usize::from(asks && outside);
                        let message = self.stamped(server, message);
                        self.net.push((server, to.0, RevMail::Core(message)));
                    }
                    Output::Apply { through } => {
                        if self.applying && self.rng.below(4) == 0 {
                            self.late.insert(server, through);
                            continue;
                        }
                        self.late.remove(&server);
                        self.apply(server, through);
                        inputs.push_back(Input::Applied(through));
                    }
                    Output::Snapshot(
                        ananke_raft::core::SnapshotAction::Take
                        | ananke_raft::core::SnapshotAction::Record,
                    ) => {
                        let core = &self.cores[&server];
                        let index = core.applied();
                        match core.term_at(index) {
                            Some(term) if index > 0 => {
                                let config = core.applied_membership();
                                self.snaps.insert((server, index), config);
                                self.own.insert((server, index));
                                self.trace(
                                    server,
                                    TraceEvent::RaftSnapshot {
                                        server,
                                        range: SINGLE_GROUP,
                                        last_index: index,
                                        last_term: term,
                                        taken: true,
                                    },
                                );
                                inputs.push_back(Input::SnapshotTaken { index, term });
                            }
                            _ => inputs.push_back(Input::SnapshotFailed {
                                to: ServerId(server),
                                retake: true,
                            }),
                        }
                    }
                    Output::Snapshot(ananke_raft::core::SnapshotAction::Install {
                        to,
                        index,
                        term,
                    }) => match self.snaps.get(&(server, index)).cloned() {
                        Some(config) => {
                            let leader_term = self.cores[&server].term();
                            self.net.push((
                                server,
                                to.0,
                                RevMail::Stream {
                                    index,
                                    term,
                                    config,
                                    leader_term,
                                },
                            ));
                        }
                        None => inputs.push_back(Input::SnapshotFailed { to, retake: true }),
                    },
                    _ => {}
                }
            }
        }
    }

    /// What a server traces of the entries it applies.
    fn apply(&mut self, server: u64, through: u64) {
        let Some(core) = self.cores.get(&server) else {
            return;
        };
        let range = SINGLE_GROUP;
        let mut events = Vec::new();
        let mut from = core.applied();
        if self.applying {
            from = from.max(self.told.get(&server).copied().unwrap_or(0));
            self.told.insert(server, from.max(through));
        }
        for index in from + 1..=through {
            let Some(entry) = core.entry(index) else {
                continue;
            };
            if self.applying {
                events.push(TraceEvent::RaftApply {
                    server,
                    range,
                    index,
                    entry_term: entry.term,
                    hash: entry.payload.hash(),
                    key: None,
                    effect: match &entry.payload {
                        Payload::Config(_) | Payload::Noop => ananke_env::ApplyEffect::None,
                        _ => ananke_env::ApplyEffect::Applied,
                    },
                });
            }
            if let Payload::Config(config) = &entry.payload
                && config.new_voters.is_none()
            {
                events.push(TraceEvent::RangeDescriptor {
                    range,
                    index,
                    applied: index,
                    start: Bytes::new(),
                    end: Bytes::new(),
                    generation: index + 1,
                    voters: rev_ids(&config.voters),
                    state: RangeState::Live,
                });
            }
        }
        for event in events {
            self.trace(server, event);
        }
    }

    fn lost(&mut self, from: u64, to: u64, mail: &RevMail) {
        let (server, to) = match mail {
            RevMail::Core(_) => return,
            RevMail::Stream { .. } => (from, to),
            RevMail::Installed { .. } => (to, from),
        };
        self.step(
            server,
            Input::SnapshotFailed {
                to: ServerId(to),
                retake: false,
            },
        );
    }

    fn deliver(&mut self, at: usize) {
        let (from, to, mail) = self.net.swap_remove(at);
        self.now += 100_000;
        if self.cut.contains(&(from, to))
            || self.silent.contains(&to)
            || self.off.contains_key(&to)
        {
            self.lost(from, to, &mail);
            return;
        }
        match mail {
            RevMail::Core(message) => {
                if self.cores.contains_key(&to) {
                    let now = self.now;
                    let from = ServerId(from);
                    self.step(to, Input::Message { from, message, now });
                } else if let Message::AppendEntries {
                    term, prev_index, ..
                } = message
                {
                    if self.placeholders.insert(to) {
                        let range = SINGLE_GROUP;
                        self.trace(to, TraceEvent::RangeReplicaCreated { range });
                    }
                    let answer = Message::AppendEntriesResponse {
                        term,
                        success: false,
                        prev_index,
                        match_index: 0,
                        hint: 1,
                        echo: 0,
                        local: 0,
                        incarnation: 0,
                        refused: true,
                    };
                    self.net.push((to, from, RevMail::Core(answer)));
                }
            }
            RevMail::Stream {
                index,
                term,
                config,
                leader_term,
            } => self.install(from, to, (index, term), config, leader_term),
            RevMail::Installed { index, incarnation } => self.step(
                to,
                Input::SnapshotInstalled {
                    to: ServerId(from),
                    index,
                    incarnation,
                },
            ),
        }
    }

    fn install(
        &mut self,
        from: u64,
        to: u64,
        (index, term): (u64, u64),
        config: Configuration,
        leader_term: u64,
    ) {
        let seen = self.cores.get(&to).cloned();
        if seen.as_ref().is_some_and(|core| core.term() > leader_term) {
            let to = ServerId(to);
            self.step(from, Input::SnapshotFailed { to, retake: false });
            return;
        }
        let holds = |core: &Raft| {
            let applied = if self.applying { core.applied() } else { 0 };
            core.commit().max(applied) >= index
        };
        if seen.as_ref().is_some_and(holds) {
            let incarnation = self.incarnations[&to];
            self.net
                .push((to, from, RevMail::Installed { index, incarnation }));
            return;
        }
        let tomb = self.tombs.as_ref().and_then(|tombs| tombs.get(&to)).copied();
        if seen.is_none() && tomb.is_some_and(|(excluded, ..)| index < excluded) {
            let to = ServerId(to);
            self.step(from, Input::SnapshotFailed { to, retake: true });
            return;
        }
        self.installs += 1;
        self.late.remove(&to);
        let quarantined = seen
            .as_ref()
            .map_or(self.reseeded.contains(&to), Raft::quarantined);
        let tail: Vec<Entry> = seen
            .as_ref()
            .filter(|core| core.term_at(index) == Some(term))
            .map_or_else(Vec::new, |core| {
                let past = core.log().iter().filter(|entry| entry.index > index);
                past.cloned().collect()
            });
        let (own_term, vote) = seen.as_ref().map_or_else(
            || tomb.map_or((0, None), |(_, term, vote)| (term, vote)),
            |core| (core.term(), core.vote()),
        );
        let now_term = own_term.max(leader_term);
        let vote = vote.filter(|_| now_term == own_term);
        if seen.is_none() {
            let voters = rev_ids(&config.voters);
            let cause = ananke_env::RangeCause::Snapshot;
            self.created(to, cause, voters, (index, term));
            self.placeholders.remove(&to);
            if self.collected > 0 {
                self.readded += 1;
            }
        }
        self.snaps.insert((to, index), config.clone());
        self.own.remove(&(to, index));
        let core = self.restored(
            to,
            now_term,
            vote,
            Some((index, term, config)),
            tail,
            quarantined,
        );
        let end = core.last_index();
        self.cores.insert(to, core);
        let range = SINGLE_GROUP;
        if self.applying {
            // What the old log held past the checkpoint is gone unless it was kept.
            self.told.remove(&to);
            let from_index = end + 1;
            self.trace(to, TraceEvent::RaftTruncate { server: to, range, from_index });
        }
        self.trace(
            to,
            TraceEvent::RaftSnapshot {
                server: to,
                range,
                last_index: index,
                last_term: term,
                taken: false,
            },
        );
        if quarantined {
            self.trace(to, TraceEvent::RaftReseeded { server: to, range });
        }
        self.state(to);
        let incarnation = self.incarnations[&to];
        self.net
            .push((to, from, RevMail::Installed { index, incarnation }));
    }

    fn crash(&mut self, server: u64) {
        if self.silent.contains(&server) || self.off.contains_key(&server) {
            return;
        }
        let core = self.cores.remove(&server);
        self.late.remove(&server);
        self.off.insert(server, core);
        self.placeholders.remove(&server);
        let node = NodeId::new(u32::try_from(server).unwrap());
        self.trace(server, TraceEvent::NodeCrashed { node });
    }

    fn restart(&mut self, server: u64) {
        let Some(old) = self.off.remove(&server) else {
            return;
        };
        let mut ranges = Vec::new();
        if let Some(old) = old {
            let (index, term) = old.snapshot();
            let snap = (index > 0).then(|| {
                let config = self.snaps[&(server, index)].clone();
                (index, term, config)
            });
            let log = old.log().to_vec();
            let core = self.restored(server, old.term(), old.vote(), snap, log, old.quarantined());
            self.cores.insert(server, core);
            if self.applying {
                self.step(server, Input::Applied(old.applied()));
            }
            self.restate(server);
            ranges.push(SINGLE_GROUP);
        }
        self.trace(server, TraceEvent::RangesRestated { ranges, run: 1 });
    }

    fn lose(&mut self, server: u64, silent: bool) {
        if self.silent.contains(&server) {
            return;
        }
        self.crash(server);
        self.off.remove(&server);
        let range = SINGLE_GROUP;
        self.trace(server, refused(server));
        if self.configured.contains(&server) {
            self.trace(server, replica_refused(server, range));
        }
        self.reseeded.insert(server);
        if silent {
            self.silent.insert(server);
        } else if self.configured.contains(&server) {
            self.next_incarnation += 1;
            self.incarnations.insert(server, self.next_incarnation);
            let core = self.restored(server, 0, None, None, Vec::new(), true);
            self.cores.insert(server, core);
            self.restate(server);
        }
    }

    /// The leader of the highest term anywhere, where its latest configuration is committed
    /// and plain and no change of it is under way.
    fn settled_leader(&self) -> Option<&Raft> {
        let everyone = self.cores.values().chain(self.off.values().flatten());
        let top = everyone.map(Raft::term).max()?;
        self.cores.values().find(|core| {
            core.role() == Role::Leader
                && core.term() == top
                && core.membership().new_voters.is_none()
                && core.commit() >= core.membership_index()
                && core.term_at(core.commit()) == Some(top)
                && !core.changing()
        })
    }

    fn collect(&mut self) {
        let Some(leader) = self.settled_leader() else {
            return;
        };
        let (id, config) = (leader.id(), leader.membership().clone());
        let excluded = leader.membership_index();
        let out: Vec<u64> = self
            .cores
            .keys()
            .copied()
            .filter(|&server| !config.is_voter(ServerId(server)) && ServerId(server) != id)
            .collect();
        if out.is_empty() {
            return;
        }
        let server = self.rng.pick(&out);
        if let (Some(tombs), Some(core)) = (&mut self.tombs, self.cores.get(&server)) {
            let old = tombs.get(&server).map_or(0, |tomb| tomb.0);
            tombs.insert(server, (excluded.max(old), core.term(), core.vote()));
        }
        self.cores.remove(&server);
        self.late.remove(&server);
        self.told.remove(&server);
        self.configured.remove(&server);
        self.collected += 1;
        let incarnation = self.incarnations[&server];
        self.trace(
            server,
            TraceEvent::RangeRemoved {
                range: SINGLE_GROUP,
                generation: 1,
                incarnation,
                cause: ananke_env::RangeRemovedCause::Collected,
            },
        );
    }

    fn change(&mut self) {
        let leaders: Vec<u64> = self
            .cores
            .iter()
            .filter(|(_, core)| core.role() == Role::Leader)
            .map(|(&server, _)| server)
            .collect();
        if leaders.is_empty() {
            return;
        }
        let leader = self.rng.pick(&leaders);
        let membership = self.cores[&leader].membership().clone();
        let mut voters: BTreeSet<u64> = rev_ids(&membership.voters).into_iter().collect();
        let live: Vec<u64> = (1..=REV_SERVERS)
            .filter(|server| !self.silent.contains(server))
            .collect();
        match self.rng.below(10) {
            0..6 => {
                let all: Vec<u64> = voters.iter().copied().collect();
                let out = self.rng.pick(&all);
                let to = self.rng.pick(&live);
                if voters.insert(to) {
                    voters.remove(&out);
                }
            }
            6..9 => {
                voters.clear();
                while voters.len() < 3.min(live.len()) {
                    voters.insert(self.rng.pick(&live));
                }
            }
            _ => {
                voters.clear();
                for _ in 0..=self.rng.below(5) {
                    voters.insert(self.rng.pick(&live));
                }
            }
        }
        let voters = voters.into_iter().map(ServerId).collect();
        self.step(leader, Input::Change(voters));
    }

    fn propose(&mut self) {
        self.proposed += 1;
        let command = Bytes::from(self.proposed.to_be_bytes().to_vec());
        let leaders: Vec<u64> = self
            .cores
            .iter()
            .filter(|(_, core)| core.role() == Role::Leader)
            .map(|(&server, _)| server)
            .collect();
        for leader in leaders {
            self.step(leader, Input::Propose(command.clone()));
        }
    }

    fn cut_some(&mut self) {
        match self.rng.below(3) {
            0 => self.cut.clear(),
            1 => {
                let side = self.rng.below(1 << REV_SERVERS);
                for from in 1..=REV_SERVERS {
                    for to in 1..=REV_SERVERS {
                        if (side >> (from - 1)) & 1 != (side >> (to - 1)) & 1 {
                            self.cut.insert((from, to));
                        }
                    }
                }
            }
            _ => {
                let from = 1 + self.rng.below(REV_SERVERS);
                let to = 1 + self.rng.below(REV_SERVERS);
                self.cut.insert((from, to));
            }
        }
    }

    /// One tick of every core and every message carried, new ones included.
    fn round(&mut self) {
        self.now += 10_000_000;
        let mut order: Vec<u64> = self.cores.keys().copied().collect();
        while !order.is_empty() {
            let at = usize::try_from(self.rng.below(order.len() as u64)).unwrap();
            let server = order.swap_remove(at);
            self.step(server, Input::Tick);
        }
        for _ in 0..4_000 {
            if self.net.is_empty() {
                break;
            }
            let at = usize::try_from(self.rng.below(self.net.len() as u64)).unwrap();
            self.deliver(at);
        }
    }

    fn wander(&mut self, steps: u64, losses: u64) {
        for _ in 0..steps {
            let up: Vec<u64> = self.cores.keys().copied().collect();
            match self.rng.below(1_000) {
                0..600 if !self.net.is_empty() => {
                    let at = usize::try_from(self.rng.below(self.net.len() as u64)).unwrap();
                    self.deliver(at);
                }
                600..900 if !up.is_empty() => {
                    let server = self.rng.pick(&up);
                    self.now += 2_000_000;
                    self.step(server, Input::Tick);
                }
                900..930 => self.propose(),
                930..950 => self.change(),
                950..956 => {
                    let server = 1 + self.rng.below(REV_SERVERS);
                    self.crash(server);
                }
                956..972 => {
                    let off: Vec<u64> = self.off.keys().copied().collect();
                    if !off.is_empty() {
                        let server = self.rng.pick(&off);
                        self.restart(server);
                    }
                }
                972..980 => self.cut_some(),
                980..990 if !self.whole => self.collect(),
                990..1_000 if self.rng.below(100) < losses => {
                    let server = 1 + self.rng.below(REV_SERVERS);
                    let silent = self.rng.below(2) == 0;
                    self.lose(server, silent);
                }
                _ => {}
            }
        }
    }

    fn all_up(&mut self) {
        self.cut.clear();
        let off: Vec<u64> = self.off.keys().copied().collect();
        for server in off {
            self.restart(server);
        }
    }

    /// Whether the servers left commit an entry proposed from here on.
    fn serves(&self, with_quarantined: bool, with_mail: bool) -> bool {
        let mut world = self.clone();
        world.quiet = true;
        world.events.clear();
        if !with_quarantined {
            let out: Vec<u64> = world
                .cores
                .iter()
                .filter(|(_, core)| core.quarantined())
                .map(|(&server, _)| server)
                .collect();
            for server in out {
                world.cores.remove(&server);
                world.silent.insert(server);
            }
            // A node on a re-seeded engine that holds nothing is given nothing either: what
            // an install made there would be quarantined.
            let empty: Vec<u64> = world
                .reseeded
                .iter()
                .copied()
                .filter(|server| !world.cores.contains_key(server))
                .collect();
            world.silent.extend(empty);
        }
        if !with_mail {
            // A stream that never arrives is given up by the snapshot task, which tells its core.
            let mut dropped = 0;
            while let Some((from, to, mail)) = world.net.pop() {
                world.lost(from, to, &mail);
                dropped += 1;
                if dropped > 20_000 {
                    break;
                }
            }
        }
        let Some(top) = world.cores.values().map(Raft::last_index).max() else {
            return false;
        };
        for _ in 0..40 * RaftConfig::default().election_ticks.1 {
            world.round();
            world.propose();
            if world.cores.values().any(|core| {
                core.commit() > top && core.term_at(core.commit()) == Some(core.term())
            }) {
                return true;
            }
        }
        false
    }
}

/// What the rule says of a world, and what its cores do.
#[derive(Clone, Debug)]
struct RevSeen {
    live: bool,
    old_live: bool,
    able: bool,
    all: bool,
    all_mail: bool,
    leads: bool,
    lost: usize,
    disagree: bool,
    joint: bool,
    impaired: BTreeSet<u64>,
}

fn rev_records(events: &[(u64, TraceEvent)]) -> Vec<TraceRecord> {
    let of = |(i, (node, event)): (usize, &(u64, TraceEvent))| {
        let at = Instant::from_nanos(1_000 * (i as u64 + 1));
        record(at, at, Some(*node), event.clone())
    };
    events.iter().enumerate().map(of).collect()
}

fn rev_judge(seed: u64, when: &str, world: &RevWorld) -> RevSeen {
    let mut run = report(rev_records(&world.events), Vec::new());
    run.schedule.drifts = vec![0; usize::try_from(REV_SERVERS).unwrap()];
    let electorate = run.electorates().remove(&SINGLE_GROUP).expect("the range");
    // The fold of each log's end against the cores themselves.
    let ends = run.log_ends(&BTreeSet::from([SINGLE_GROUP]));
    for (&server, core) in &world.cores {
        let end = ends
            .get(&(SINGLE_GROUP, server))
            .copied()
            .unwrap_or_default();
        assert_eq!(
            end,
            (core.last_term(), core.last_index()),
            "world {seed}, {when}: server {server}'s log end"
        );
    }
    // And whether each may campaign, as the timer check has it, at the last record.
    let last = run.records.len() - 1;
    for (&server, core) in &world.cores {
        let probed = run
            .replay_timers(
                TimerResets::ALL,
                RecordTime::Decided,
                |_| ControlFlow::Continue(()),
                Some((last, SINGLE_GROUP, server)),
            )
            .probed
            .expect("the last record is replayed");
        assert_eq!(
            probed.may_campaign,
            core.membership().is_voter(core.id()),
            "world {seed}, {when}: whether server {server} may campaign"
        );
        assert!(probed.up, "world {seed}, {when}: server {server} is up");
    }
    // No voter it names as impaired is one that could vote.
    for voter in &electorate.impaired {
        assert!(
            world.cores.get(voter).is_none_or(Raft::quarantined),
            "world {seed}, {when}: server {voter} is impaired"
        );
    }
    let configs: BTreeSet<String> = world
        .cores
        .values()
        .filter(|core| !core.quarantined())
        .map(|core| format!("{:?}", core.membership()))
        .collect();
    RevSeen {
        live: electorate.live,
        old_live: run.rev_old().0.contains(&SINGLE_GROUP),
        able: world.serves(false, false),
        all: world.serves(true, false),
        all_mail: world.serves(true, true),
        leads: world.cores.values().any(|core| core.role() == Role::Leader),
        lost: world.silent.len()
            + world
                .cores
                .values()
                .filter(|core| core.quarantined())
                .count(),
        disagree: configs.len() > 1,
        joint: world
            .cores
            .values()
            .any(|core| core.membership().new_voters.is_some()),
        impaired: electorate.impaired,
    }
}

fn rev_env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[test]
fn rev_random_worlds_agree_with_the_rule() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let seen = crate::parallel::sweep(worlds, |seed| {
        let seed = first + seed;
        let mut world = RevWorld::new(seed);
        let steps = 200 + world.rng.below(3_000);
        let losses = [0, 10, 40, 100][usize::try_from(world.rng.below(4)).unwrap()];
        world.wander(steps, losses);
        world.all_up();
        let at_once = rev_judge(seed, "at once", &world);
        for _ in 0..12 * RaftConfig::default().election_ticks.1 {
            world.round();
        }
        let settled = rev_judge(seed, "settled", &world);
        (
            seed,
            at_once,
            settled,
            (world.installs, world.collected, world.readded, rev_taken_back(&world.events)),
        )
    });
    let mut wrong = Vec::new();
    for (name, of) in [("at once", 0), ("settled", 1)] {
        let of = |entry: &(u64, RevSeen, RevSeen, (usize, usize, usize, usize))| {
            (entry.0, if of == 0 { entry.1.clone() } else { entry.2.clone() })
        };
        let all: Vec<(u64, RevSeen)> = seen.iter().map(of).collect();
        let count = |f: &dyn Fn(&RevSeen) -> bool| all.iter().filter(|(_, s)| f(s)).count();
        println!(
            "rev {name}: {} worlds, live {}, cores serve {} (with quarantined {}, and the mail {}), \
             with a loss {}, disagreeing {}, joint {}, led {}; \
             rule live and cores do not serve {}, rule not live and cores serve {}; \
             the old rule: {} and {}",
            all.len(),
            count(&|s| s.live),
            count(&|s| s.able),
            count(&|s| s.all),
            count(&|s| s.all_mail),
            count(&|s| s.lost > 0),
            count(&|s| s.disagree),
            count(&|s| s.joint),
            count(&|s| s.leads),
            count(&|s| s.live && !s.able),
            count(&|s| !s.live && s.able),
            count(&|s| s.old_live && !s.able),
            count(&|s| !s.old_live && s.able),
        );
        for (seed, s) in &all {
            if s.live != s.able {
                wrong.push(format!("{name}: world {seed}: {s:?}"));
            }
        }
    }
    println!(
        "rev reach: installs {}, collected {}, created after a removal {}, configurations taken back by a truncation {}",
        seen.iter().map(|s| s.3.0).sum::<usize>(),
        seen.iter().map(|s| s.3.1).sum::<usize>(),
        seen.iter().map(|s| s.3.2).sum::<usize>(),
        seen.iter().map(|s| s.3.3).sum::<usize>(),
    );
    for line in wrong.iter().take(40) {
        println!("{line}");
    }
    let settled = wrong.iter().filter(|w| w.starts_with("settled")).count();
    assert_eq!(settled, 0, "of {} in all", wrong.len());
}

/// How many `RaftConfig`s follow a truncation that took entries, on a replica that did not
/// restart, and state an older index than the one before.
fn rev_taken_back(events: &[(u64, TraceEvent)]) -> usize {
    let mut last: BTreeMap<u64, u64> = BTreeMap::new();
    let mut back = 0;
    for (server, event) in events {
        match event {
            TraceEvent::RaftConfig { index, .. } => {
                if last.insert(*server, *index).is_some_and(|before| *index < before) {
                    back += 1;
                }
            }
            TraceEvent::NodeCrashed { .. }
            | TraceEvent::RangeRemoved { .. }
            | TraceEvent::RaftRefused { .. } => {
                last.remove(server);
            }
            _ => {}
        }
    }
    back
}

/// One line per core: who is up, its role, term, log end, commit and configuration.
fn rev_state(world: &RevWorld) -> String {
    let mut out = Vec::new();
    for (server, core) in &world.cores {
        let membership = core.membership();
        out.push(format!(
            "{server}:{:?}{} term {} end ({},{}) commit {} voters {:?}{}",
            core.role(),
            if core.quarantined() { " QUARANTINED" } else { "" },
            core.term(),
            core.last_term(),
            core.last_index(),
            core.commit(),
            rev_ids(&membership.voters),
            membership
                .new_voters
                .as_ref()
                .map_or(String::new(), |new| format!("+{:?}", rev_ids(new))),
        ));
    }
    format!("gone {:?}; {}", world.silent, out.join("; "))
}

/// Losses in the middle of a change: a quiet range, a change in its leader's hands, some of
/// its messages carried, and then one or two servers gone.
#[test]
fn rev_random_changes_agree_with_the_rule() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    let seen = crate::parallel::sweep(worlds, |seed| {
        let seed = first + seed;
        let mut world = rev_mid_change(seed);
        world.all_up();
        let state = rev_state(&world);
        let at_once = rev_judge(seed, "at once", &world);
        for _ in 0..12 * timeout {
            world.round();
        }
        let settled = rev_judge(seed, "settled", &world);
        (seed, at_once, settled, state, rev_state(&world))
    });
    for (name, settled) in [("at once", false), ("settled", true)] {
        let of = |s: &(u64, RevSeen, RevSeen, String, String)| {
            if settled { s.2.clone() } else { s.1.clone() }
        };
        let count = |f: &dyn Fn(&RevSeen) -> bool| seen.iter().filter(|s| f(&of(s))).count();
        println!(
            "rev change, {name}: {} worlds, live {}, cores serve {} (and the mail {}), disagreeing \
             {}, joint {}; rule live and cores do not serve {}, rule not live and cores serve {}; \
             the old rule: {} and {}",
            seen.len(),
            count(&|s| s.live),
            count(&|s| s.able),
            count(&|s| s.all_mail),
            count(&|s| s.disagree),
            count(&|s| s.joint),
            count(&|s| s.live && !s.able),
            count(&|s| !s.live && s.able),
            count(&|s| s.old_live && !s.able),
            count(&|s| !s.old_live && s.able),
        );
        let mut shown = 0;
        for s in &seen {
            let judged = of(s);
            if judged.live != judged.able && shown < 6 {
                shown += 1;
                println!(
                    "rev change, {name}, world {}: the rule says {}, the cores {}: {}",
                    s.0,
                    judged.live,
                    judged.able,
                    if settled { &s.4 } else { &s.3 }
                );
            }
        }
    }
    let wrong = seen.iter().filter(|s| s.2.live != s.2.able).count();
    assert_eq!(wrong, 0, "settled worlds the rule and the cores disagree on");
}

/// Every world whose rule and cores disagree at once, and how both go on from there.
fn rev_differ(name: &str, make: impl Fn(u64) -> RevWorld + Sync + Send) {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let seen = crate::parallel::sweep(worlds, |seed| {
        let seed = first + seed;
        let mut world = make(seed);
        world.all_up();
        let judged = rev_judge(seed, "at once", &world);
        if judged.live == judged.able {
            return None;
        }
        let state = rev_state(&world);
        let mut on = Vec::new();
        for round in 1..=12 * RaftConfig::default().election_ticks.1 {
            world.round();
            if round <= 4 || round % 60 == 0 {
                let now = rev_judge(seed, "on", &world);
                on.push(format!("{round}:{}/{}", u8::from(now.live), u8::from(now.able)));
            }
        }
        Some((
            judged.live,
            format!(
                "rev differ {name}, world {seed}: rule live {}, cores serve {}, all with the mail \
                 {}; on, round:rule/cores {}; {state}",
                judged.live,
                judged.able,
                judged.all_mail,
                on.join(" ")
            ),
        ))
    });
    let all: Vec<&(bool, String)> = seen.iter().flatten().collect();
    println!(
        "rev differ {name}: {worlds} worlds, {} live by the rule alone, {} served by the cores alone",
        all.iter().filter(|w| w.0).count(),
        all.iter().filter(|w| !w.0).count()
    );
    for (_, line) in all.iter().filter(|w| !w.0).chain(all.iter().filter(|w| w.0)).take(60) {
        println!("{line}");
    }
}

#[test]
fn rev_where_they_disagree() {
    rev_differ("free", |seed| {
        let mut world = RevWorld::new(seed);
        let steps = 200 + world.rng.below(3_000);
        let losses = [0, 10, 40, 100][usize::try_from(world.rng.below(4)).unwrap()];
        world.wander(steps, losses);
        world
    });
    rev_differ("change", rev_mid_change);
}

/// A quiet range, a change in its leader's hands, some of its messages carried, and then one or
/// two servers gone.
fn rev_mid_change(seed: u64) -> RevWorld {
    let timeout = RaftConfig::default().election_ticks.1;
    let mut world = RevWorld::new(seed ^ 0x00AB_CDEF_0000_0000);
    for _ in 0..4 * timeout {
        world.round();
    }
    for _ in 0..world.rng.below(3) {
        world.change();
        world.propose();
        for _ in 0..8 * timeout {
            world.round();
        }
    }
    world.change();
    for _ in 0..world.rng.below(500) {
        let up: Vec<u64> = world.cores.keys().copied().collect();
        if world.net.is_empty() || world.rng.below(100) < 12 {
            let server = world.rng.pick(&up);
            world.now += 2_000_000;
            world.step(server, Input::Tick);
        } else {
            let at = usize::try_from(world.rng.below(world.net.len() as u64)).unwrap();
            world.deliver(at);
        }
    }
    for _ in 0..=world.rng.below(2) {
        let server = 1 + world.rng.below(REV_SERVERS);
        let silent = world.rng.below(2) == 0;
        if world.rng.below(4) == 0 {
            world.crash(server);
        } else {
            world.lose(server, silent);
        }
    }
    world
}

/// The disagreeing worlds of the review's first look, each explained: every core's state, the
/// changes its leader took last, and what one round of ticks and mail makes of it.
#[test]
fn rev_explain() {
    let free = |seed: u64| {
        let mut world = RevWorld::new(seed);
        let steps = 200 + world.rng.below(3_000);
        let losses = [0, 10, 40, 100][usize::try_from(world.rng.below(4)).unwrap()];
        world.wander(steps, losses);
        world
    };
    let mut worlds: Vec<(&str, u64, RevWorld)> = Vec::new();
    for seed in [16630, 10479, 15241, 20052, 20646, 20957, 21970, 25917, 39052] {
        worlds.push(("free", seed, free(seed)));
    }
    for seed in [8630, 15019, 33913, 34544] {
        worlds.push(("change", seed, rev_mid_change(seed)));
    }
    for (name, seed, mut world) in worlds {
        world.all_up();
        for round in 0..=4 {
            if round > 0 {
                world.round();
            }
            let judged = rev_judge(seed, "explain", &world);
            let changing: Vec<u64> = world
                .cores
                .iter()
                .filter(|(_, core)| core.role() == Role::Leader && core.changing())
                .map(|(&server, _)| server)
                .collect();
            let taken: Vec<String> = world
                .events
                .iter()
                .rev()
                .filter(|(_, event)| {
                    matches!(
                        event,
                        TraceEvent::RaftChangeAccepted { .. } | TraceEvent::RaftConfig { .. }
                    )
                })
                .take(3)
                .map(|(server, event)| format!("{server}:{event:?}"))
                .collect();
            println!(
                "rev explain {name} {seed}, round {round}: rule {} cores {}; reseeded {:?}; leaders \
                 with a change in hand {changing:?}; {}; last {}",
                judged.live,
                judged.able,
                world.reseeded,
                rev_state(&world),
                taken.join(" <- ")
            );
        }
    }
}

/// Settled worlds the rule excuses although the servers it counts as able are a majority on
/// each side of every able server's configuration: what stops the range is no fault then. How
/// many, with how many voters lost, whether a server its own configuration leaves out holds the
/// most up-to-date log, how many voters the change replaces, and what main's rule says.
#[test]
fn rev_dead_ends() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    for name in ["free", "change"] {
        let seen = crate::parallel::sweep(worlds, |seed| {
            let seed = first + seed;
            let mut world = if name == "free" {
                let mut world = RevWorld::new(seed);
                let steps = 200 + world.rng.below(3_000);
                let losses = [0, 10, 40, 100][usize::try_from(world.rng.below(4)).unwrap()];
                world.wander(steps, losses);
                world
            } else {
                rev_mid_change(seed)
            };
            world.all_up();
            for _ in 0..12 * timeout {
                world.round();
            }
            let judged = rev_judge(seed, "settled", &world);
            if judged.live || judged.able {
                return None;
            }
            let able: BTreeSet<u64> = (1..=REV_SERVERS)
                .filter(|server| {
                    !world.silent.contains(server)
                        && !world.reseeded.contains(server)
                        && world.cores.get(server).is_some_and(|core| !core.quarantined())
                })
                .collect();
            let majority = |set: &[u64]| set.iter().filter(|v| able.contains(v)).count() * 2 > set.len();
            let sides = |core: &Raft| {
                let membership = core.membership();
                let mut sides = vec![rev_ids(&membership.voters)];
                sides.extend(membership.new_voters.as_ref().map(|new| rev_ids(new)));
                sides
            };
            let standing: Vec<&Raft> = world
                .cores
                .iter()
                .filter(|(server, _)| able.contains(server))
                .map(|(_, core)| core)
                .collect();
            let both = !standing.is_empty()
                && standing.iter().all(|core| sides(core).iter().all(|side| majority(side)));
            if !both {
                return None;
            }
            let named: BTreeSet<u64> = standing
                .iter()
                .flat_map(|core| sides(core).into_iter().flatten())
                .collect();
            let lost = named.difference(&able).count();
            let ahead = standing
                .iter()
                .max_by_key(|core| (core.last_term(), core.last_index()))
                .expect("one stands");
            let left_out = !sides(ahead).iter().flatten().any(|&v| ServerId(v) == ahead.id());
            let replaced = standing.iter().find_map(|core| {
                let sides = sides(core);
                (sides.len() == 2).then(|| {
                    let gone = sides[0].iter().filter(|v| !sides[1].contains(v)).count();
                    let come = sides[1].iter().filter(|v| !sides[0].contains(v)).count();
                    (gone, come)
                })
            });
            Some((seed, lost, left_out, replaced, judged.old_live, rev_state(&world)))
        });
        let all: Vec<_> = seen.into_iter().flatten().collect();
        println!(
            "rev dead ends {name}: {worlds} worlds, {} excused with a majority able on each side; \
             with no voter lost {}, of them main's rule calls live {}; a left-out server's log \
             ahead in {}",
            all.len(),
            all.iter().filter(|d| d.1 == 0).count(),
            all.iter().filter(|d| d.1 == 0 && d.4).count(),
            all.iter().filter(|d| d.2).count(),
        );
        let mut by: BTreeMap<(usize, Option<(usize, usize)>), usize> = BTreeMap::new();
        for dead in &all {
            *by.entry((dead.1, dead.3)).or_default() += 1;
        }
        println!("rev dead ends {name}: by (voters lost, (voters leaving, voters coming)): {by:?}");
        for dead in all.iter().filter(|d| !d.2).take(6) {
            println!("rev dead ends {name}: OTHER CAUSE, world {}: {}", dead.0, dead.5);
        }
        // One voter swapped in a range of three, as a move of one replica does it.
        let swap = |d: &&(u64, usize, bool, Option<(usize, usize)>, bool, String)| {
            d.3 == Some((1, 1)) && {
                let joint = d.5.split("; ").find(|s| s.contains("]+[")).unwrap_or("");
                let sides = joint.split("voters ").nth(1).unwrap_or("");
                sides.split('+').all(|side| side.split(',').count() == 3)
            }
        };
        println!(
            "rev dead ends {name}: one voter swapped in a range of three: {} with no voter lost, \
             {} with one lost, main's rule calls live {} of all",
            all.iter().filter(swap).filter(|d| d.1 == 0).count(),
            all.iter().filter(swap).filter(|d| d.1 == 1).count(),
            all.iter().filter(swap).filter(|d| d.4).count(),
        );
        for dead in all.iter().filter(swap).take(4) {
            println!(
                "rev dead ends {name}: a swap in three, {} lost, world {}, main's rule live {}: {}",
                dead.1, dead.0, dead.4, dead.5
            );
        }
        for dead in all.iter().filter(|d| d.1 == 0).take(4) {
            println!(
                "rev dead ends {name}: no voter lost, world {}, main's rule live {}: {}",
                dead.0, dead.4, dead.5
            );
        }
    }
}

/// What became of one world of issue 349.
struct LeftSeen {
    seed: u64,
    violation: Option<String>,
    stood: usize,
    led: usize,
    serves: bool,
    /// The servers up are a majority on each side of every one's configuration; of the longest
    /// log's alone; and nobody is down.
    strong: bool,
    weak: bool,
    all_up: bool,
    /// The longest log is on a server that its latest configuration leaves out.
    ahead: bool,
    collected: usize,
    readded: usize,
    /// With a leader in office: how many votes the left-out servers asked for in ten more timeouts,
    /// how many such servers there are, and whether the leader or its term changed.
    knocks: Option<(usize, usize, bool)>,
    state: String,
}

/// The worlds of issue 349. No store is lost in any. "free": servers crash and come back, changes
/// come at random, messages are late, lost or cut off. "pressed": a quiet range, then one to four
/// changes with little time between them. "collected": as "free", and replicas are collected and
/// made again behind issue 346's tombstone. "bare": the same with no tombstone, as a control.
fn left_world(kind: &str, seed: u64) -> RevWorld {
    let timeout = RaftConfig::default().election_ticks.1;
    let mut world = RevWorld::new(seed ^ 0x0349_0000_0000_0000);
    world.applying = true;
    world.whole = matches!(kind, "free" | "pressed");
    if kind == "collected" {
        world.tombs = Some(BTreeMap::new());
    }
    if kind == "pressed" {
        for _ in 0..4 * timeout {
            world.round();
        }
        for _ in 0..=world.rng.below(4) {
            world.change();
            for _ in 0..world.rng.below(160) {
                let up: Vec<u64> = world.cores.keys().copied().collect();
                if world.net.is_empty() || world.rng.below(100) < 12 {
                    let server = world.rng.pick(&up);
                    world.now += 2_000_000;
                    world.step(server, Input::Tick);
                } else {
                    let at = usize::try_from(world.rng.below(world.net.len() as u64)).unwrap();
                    world.deliver(at);
                }
            }
        }
    } else {
        let steps = 200 + world.rng.below(3_000);
        world.wander(steps, 0);
    }
    world
}

fn left_seen(kind: &str, seed: u64) -> LeftSeen {
    let timeout = RaftConfig::default().election_ticks.1;
    let mut world = left_world(kind, seed);
    // None, one or two servers go and stay away; everyone else is up and everything is joined.
    let mut down = BTreeSet::new();
    for _ in 0..world.rng.below(3) {
        down.insert(1 + world.rng.below(REV_SERVERS));
    }
    for &server in &down {
        world.crash(server);
    }
    world.cut.clear();
    let back: Vec<u64> = world.off.keys().copied().filter(|s| !down.contains(s)).collect();
    for server in back {
        world.restart(server);
    }
    for _ in 0..12 * timeout {
        world.round();
    }
    let violation = invariants::all(crate::traced(&rev_records(&world.events))).err();
    let majority = |set: &[ServerId]| {
        set.iter().filter(|v| world.cores.contains_key(&v.0)).count() * 2 > set.len()
    };
    let sides = |core: &Raft| {
        let membership = core.membership();
        majority(&membership.voters) && membership.new_voters.as_ref().is_none_or(|new| majority(new))
    };
    let ahead = world
        .cores
        .values()
        .max_by_key(|core| (core.last_term(), core.last_index()));
    let serves = world.serves(false, false);
    let leader = |world: &RevWorld| world.settled_leader().map(|core| (core.id().0, core.term()));
    let knocks = leader(&world).map(|before| {
        let mut more = world.clone();
        more.quiet = true;
        more.left_asks = 0;
        for _ in 0..10 * timeout {
            more.round();
        }
        let out = more
            .cores
            .values()
            .filter(|core| core.membership_index() > 0 && !core.membership().is_voter(core.id()))
            .count();
        (more.left_asks, out, leader(&more) != Some(before))
    });
    LeftSeen {
        seed,
        violation,
        stood: world.left_stood,
        led: world.left_led,
        serves,
        strong: !world.cores.is_empty() && world.cores.values().all(sides),
        weak: ahead.is_some_and(sides),
        all_up: world.off.is_empty(),
        ahead: ahead.is_some_and(|core| !core.membership().is_voter(core.id())),
        collected: world.collected,
        readded: world.readded,
        knocks,
        state: if serves { String::new() } else { rev_state(&world) },
    }
}

/// Issue 349 on real cores: whether anything goes wrong while servers stand that their latest
/// configuration leaves out, and which ranges are left with no leader they could have.
#[test]
fn rev_left_out() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let mut broken = 0;
    std::panic::set_hook(Box::new(|_| {}));
    for kind in ["free", "pressed", "collected", "bare"] {
        let seen = crate::parallel::sweep(worlds, |seed| {
            let seed = first + seed;
            let run = std::panic::AssertUnwindSafe(|| left_seen(kind, seed));
            std::panic::catch_unwind(run).unwrap_or_else(|_| LeftSeen {
                seed,
                violation: Some("a core panicked: its log is not what it must be".to_string()),
                stood: 0,
                led: 0,
                serves: false,
                strong: false,
                weak: false,
                all_up: false,
                ahead: false,
                collected: 0,
                readded: 0,
                knocks: None,
                state: String::new(),
            })
        });
        let count = |f: &dyn Fn(&LeftSeen) -> bool| seen.iter().filter(|s| f(s)).count();
        println!(
            "left out {kind}: {worlds} worlds; a left-out server stood {} times and won {} times, in {} \
             worlds; collected {}, made again {}; {} worlds break a safety check",
            seen.iter().map(|s| s.stood).sum::<usize>(),
            seen.iter().map(|s| s.led).sum::<usize>(),
            count(&|s| s.led > 0),
            seen.iter().map(|s| s.collected).sum::<usize>(),
            seen.iter().map(|s| s.readded).sum::<usize>(),
            count(&|s| s.violation.is_some()),
        );
        println!(
            "left out {kind}: at rest {} serve; do not though a majority is up on each side of the \
             longest log's configuration {}, of every server's {}, of every server's and nobody is \
             down {}; a left-out server's log is the longest in {} of the first",
            count(&|s| s.serves),
            count(&|s| !s.serves && s.weak),
            count(&|s| !s.serves && s.strong),
            count(&|s| !s.serves && s.strong && s.all_up),
            count(&|s| !s.serves && s.weak && s.ahead),
        );
        let quiet: Vec<_> = seen.iter().filter_map(|s| s.knocks).collect();
        println!(
            "left out {kind}: {} worlds have a leader in office and its configuration committed; in ten \
             more timeouts {} left-out servers asked for {} votes there, and the leader changed in {}",
            quiet.len(),
            quiet.iter().map(|k| k.1).sum::<usize>(),
            quiet.iter().map(|k| k.0).sum::<usize>(),
            quiet.iter().filter(|k| k.2).count(),
        );
        let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
        for why in seen.iter().filter_map(|s| s.violation.as_deref()) {
            *kinds.entry(why.split(':').next().unwrap_or(why)).or_default() += 1;
        }
        println!("left out {kind}: the checks that broke, by name: {kinds:?}");
        let mut shown: BTreeMap<&str, usize> = BTreeMap::new();
        for (seed, why) in seen.iter().filter_map(|s| s.violation.as_deref().map(|why| (s.seed, why))) {
            let times = shown.entry(why.split(':').next().unwrap_or(why)).or_default();
            *times += 1;
            if *times <= 3 {
                println!("left out {kind}: BROKEN, world {seed}: {why}");
            }
        }
        for s in seen.iter().filter(|s| !s.serves && s.strong).take(3) {
            println!("left out {kind}: stuck with a majority on every side, world {}: {}", s.seed, s.state);
        }
        for s in seen.iter().filter(|s| !s.serves && s.weak && !s.strong).take(4) {
            println!("left out {kind}: stuck by the longest log alone, world {}: {}", s.seed, s.state);
        }
        if kind != "bare" {
            broken += count(&|s| s.violation.is_some());
        }
    }
    let _ = std::panic::take_hook();
    println!("left out: {broken} worlds in which a safety check broke, the control aside");
    assert_eq!(broken, 0, "worlds in which a safety check broke");
}

/// Issue 353 on real cores. "handed": the leader of a quiet range hands its lead to another voter
/// while messages come late and none is lost. "cut": the leader is cut off until it leaves office
/// by check quorum, and then everything is joined again.
#[test]
fn rev_old_leaders() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let timeout = RaftConfig::default().election_ticks.1;
    let quiet = |seed: u64| {
        let mut world = RevWorld::new(seed ^ 0x0353_0000_0000_0000);
        (world.applying, world.whole) = (true, true);
        for _ in 0..4 * timeout + world.rng.below(50) {
            world.round();
        }
        let leader = world.settled_leader().map(|core| (core.id().0, core.term()));
        leader.map(|(from, term)| (world, from, term))
    };
    // How long, in rounds, until a leader above `term` is settled, and who it is.
    let settle = |world: &mut RevWorld, term: u64| {
        for rounds in 0..20 * timeout {
            if let Some(core) = world.settled_leader()
                && core.term() > term
            {
                return Some((core.id().0, core.term(), rounds));
            }
            world.round();
        }
        None
    };
    let handed = crate::parallel::sweep(worlds, |seed| {
        let (mut world, from, term) = quiet(seed)?;
        let others: Vec<u64> = (1..=3).filter(|&s| s != from).collect();
        let to = world.rng.pick(&others);
        for _ in 0..world.rng.below(4) {
            world.propose();
        }
        world.step(from, Input::Transfer(ServerId(to)));
        let mut won = false;
        for _ in 0..500 {
            if world.net.is_empty() || world.rng.below(100) < 12 {
                let server = 1 + world.rng.below(3);
                world.now += 2_000_000;
                world.step(server, Input::Tick);
            } else {
                let at = usize::try_from(world.rng.below(world.net.len() as u64)).unwrap();
                world.deliver(at);
            }
            won |= world.cores[&to].role() == Role::Leader;
        }
        for _ in 0..3 * timeout {
            world.round();
        }
        let end = settle(&mut world, term)?;
        Some((won, end.0 == to, end.0 == from, end.1 - term))
    });
    let seen: Vec<_> = handed.into_iter().flatten().collect();
    println!(
        "old leaders handed: {} hand-overs; the new leader took office in {}, and of those it has it \
         at the end in {}, the old one has it back in {}; {} terms were used in all",
        seen.len(),
        seen.iter().filter(|s| s.0).count(),
        seen.iter().filter(|s| s.0 && s.1).count(),
        seen.iter().filter(|s| s.0 && s.2).count(),
        seen.iter().map(|s| s.3).sum::<u64>(),
    );
    let cut = crate::parallel::sweep(worlds, |seed| {
        let (mut world, from, term) = quiet(seed)?;
        for other in (1..=REV_SERVERS).filter(|&other| other != from) {
            world.cut.extend([(from, other), (other, from)]);
        }
        let mut waited = 0;
        while world.cores[&from].role() == Role::Leader && waited < 20 * timeout {
            world.round();
            waited += 1;
        }
        let role = world.cores[&from].role();
        // Its next ticks, still alone: whether it asks for votes at once.
        world.round();
        let at_once = role == Role::Follower && world.cores[&from].role() == Role::PreCandidate;
        world.cut.clear();
        let end = settle(&mut world, term)?;
        Some((at_once, end.0 == from, end.1 - term, end.2))
    });
    let seen: Vec<_> = cut.into_iter().flatten().collect();
    println!(
        "old leaders cut: {} leaders left office by check quorum; {} asked for votes at the next tick; \
         the old one leads at the end in {}; {} terms and {} rounds were used in all",
        seen.len(),
        seen.iter().filter(|s| s.0).count(),
        seen.iter().filter(|s| s.1).count(),
        seen.iter().map(|s| s.2).sum::<u64>(),
        seen.iter().map(|s| s.3).sum::<u64>(),
    );
}

/// Runs the model of issue 349 beside the cores, each search in a process of its own, for the
/// bounds that are too large for a laptop.
fn rev_model(searches: &[&[&str]]) {
    let model = concat!(env!("CARGO_MANIFEST_DIR"), "/left_out_model.py");
    let run = |args: &[&str]| {
        std::process::Command::new("python3")
            .arg("-I")
            .arg(model)
            .args(args)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("python3 starts")
    };
    let children: Vec<_> = searches.iter().map(|args| (args, run(args))).collect();
    let mut failed = 0;
    for (args, child) in children {
        let end = child.wait_with_output().expect("python3 ends");
        println!("== model {}", args.join(" "));
        println!("{}{}", String::from_utf8_lossy(&end.stdout), String::from_utf8_lossy(&end.stderr));
        failed += usize::from(!end.status.success());
    }
    assert_eq!(failed, 0, "searches that did not end well");
}

#[test]
fn rev_model_four_servers() {
    rev_model(&[
        &["stuck", "6", "w=3", "s=2700"],
        &["stuck", "6", "w=4", "s=2700"],
        &["stuck", "9", "w=3", "s=2700"],
        &["stuck", "9", "w=4", "s=2700"],
    ]);
}

#[test]
fn rev_model_five_servers() {
    rev_model(&[
        &["stuck", "4", "w=1,2,3", "s=900"],
        &["stuck", "4", "w=4", "s=2700"],
        &["stuck", "7", "w=3", "s=2700"],
        &["stuck", "7", "w=4", "s=2700"],
    ]);
}

#[test]
fn rev_model_three_changes() {
    rev_model(&[
        &["stuck", "8", "w=2,3", "s=1350"],
        &["stuck", "8", "w=4", "s=2700"],
        &["stuck", "10", "w=3", "s=2700"],
        &["stuck", "10", "w=5", "s=2700"],
    ]);
}

#[test]
fn rev_model_safety() {
    rev_model(&[&["safety", "5", "s=1350"], &["safety", "6", "s=1350"]]);
}

/// The state that the model finds under a rule which asks whether the server was a voter of the
/// configuration before its latest one. A range of three moves from servers 1, 2, 3 to 1, 2, 4 and
/// then to 1, 2, 5. Server 3's answers from the first move arrive late, so the leader sends it all
/// that came after them, the last entry of the second move with it. Nobody else gets that entry,
/// and then servers 1 and 4 are gone. Servers 2 and 5 are a majority of the configuration that
/// server 3's log ends in, and server 3's vote is the one they cannot win without.
#[test]
fn rev_left_by_an_earlier_change() {
    /// Carries the mail that `takes` lets through, in the order it was sent, and leaves the rest.
    fn carry(world: &mut RevWorld, takes: impl Fn(u64, u64, &RevMail) -> bool) {
        while let Some(at) = world
            .net
            .iter()
            .position(|(from, to, mail)| takes(*from, *to, mail))
        {
            let next = world.net.remove(at);
            world.net.push(next);
            let last = world.net.len() - 1;
            world.deliver(last);
        }
    }
    /// Whether `mail` carries the plain configuration of `voters`.
    fn ends(mail: &RevMail, voters: [u64; 3]) -> bool {
        let RevMail::Core(Message::AppendEntries { entries, .. }) = mail else {
            return false;
        };
        entries.iter().any(|entry| {
            matches!(&entry.payload, Payload::Config(config)
                if config.new_voters.is_none() && rev_ids(&config.voters) == voters)
        })
    }
    /// Whether server 1 leads under the plain configuration of `voters`, and has committed it.
    fn leads(world: &RevWorld, voters: [u64; 3]) -> Option<bool> {
        let core = &world.cores[&1];
        let membership = core.membership();
        let plain = membership.new_voters.is_none() && rev_ids(&membership.voters) == voters;
        (core.role() == Role::Leader && plain).then(|| core.commit() >= core.membership_index())
    }
    let change = |voters: [u64; 3]| Input::Change(voters.map(ServerId).to_vec());
    let mut world = (1..1_000u64)
        .map(RevWorld::new)
        .find(|world| world.threshold == 1 << 20)
        .expect("a world that takes no checkpoint by itself");
    world.quiet = true;
    world.whole = true;
    for server in [4, 5] {
        world.next_incarnation += 1;
        let incarnation = world.next_incarnation;
        world.incarnations.insert(server, incarnation);
        let core = world.restored(server, 0, None, None, Vec::new(), false);
        world.cores.insert(server, core);
    }
    while world.cores[&1].role() != Role::Leader {
        world.now += 10_000_000;
        world.step(1, Input::Tick);
        carry(&mut world, |_, _, _| true);
    }
    world.step(1, change([1, 2, 4]));
    carry(&mut world, |from, _, _| from != 3);
    assert_eq!(leads(&world, [1, 2, 4]), Some(true), "{}", rev_state(&world));
    world.step(1, change([1, 2, 5]));
    carry(&mut world, |from, _, mail| from != 3 && !ends(mail, [1, 2, 5]));
    assert_eq!(leads(&world, [1, 2, 5]), Some(false), "{}", rev_state(&world));
    carry(&mut world, |from, to, _| from.min(to) == 1 && from.max(to) == 3);
    assert_eq!(leads(&world, [1, 2, 5]), Some(false), "{}", rev_state(&world));
    let ends_at = |server: u64| (world.cores[&server].last_term(), world.cores[&server].last_index());
    assert_eq!(ends_at(3), ends_at(1), "{}", rev_state(&world));
    assert!(ends_at(3) > ends_at(2) && ends_at(3) > ends_at(5), "{}", rev_state(&world));
    world.net.clear();
    world.crash(1);
    world.crash(4);
    println!("left by an earlier change: {}", rev_state(&world));
    let serves = world.serves(true, true);
    println!("left by an earlier change: the servers left commit an entry: {serves}");
    assert!(serves, "nobody can be elected");
}
