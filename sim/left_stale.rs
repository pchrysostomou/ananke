// Trial only, never merged: what a server that may not campaign says about its leader, and what
// a left-out server costs a quiet range under each form of #349's rule.

/// The rules this file compares: those that change what a left-out server does.
fn left_forms() -> impl Iterator<Item = (&'static str, (bool, u8))> {
    RULES
        .into_iter()
        .filter(|(_, (_, form))| matches!(form, 0 | 8 | 9 | 10))
}

/// A server that has heard its leader once and never again: at how many of the ticks past its
/// minimum election timeout it still refuses a pre-vote that its log allows.
#[test]
fn left_stale_leader() {
    let of = |ids: [u64; 3]| Configuration::of(&ids.into_iter().map(ServerId).collect::<Vec<_>>());
    let joint = Configuration {
        new_voters: Some([1, 2, 4].map(ServerId).to_vec()),
        ..of([1, 2, 3])
    };
    let changed: Vec<Entry> = [joint, of([1, 2, 4])]
        .into_iter()
        .zip(1..)
        .map(|(config, index)| Entry {
            term: 1,
            index,
            payload: Payload::Config(config),
        })
        .collect();
    let cases = [
        ("a voter", 3, Vec::new(), 0),
        (
            "a new voter that has not heard of the change",
            4,
            Vec::new(),
            0,
        ),
        (
            "a server the final entry leaves out, not known to be committed",
            3,
            changed.clone(),
            1,
        ),
        ("the same, known to be committed", 3, changed, 2),
    ];
    let first = RaftConfig::default().election_ticks.0;
    for (name, rules) in left_forms() {
        TRIAL_RULES.set(rules);
        for (what, server, log, commit) in &cases {
            let (mut refused, mut asked, mut longest) = (0_u64, 0_u64, 0_u64);
            for seed in 0..crate::seeds() {
                let mut core = Raft::restore_compacted(
                    ServerId(*server),
                    of([1, 2, 3]),
                    RaftConfig::default(),
                    seed,
                    1,
                    None,
                    0,
                    0,
                    None,
                    log.clone(),
                    false,
                );
                core.step(Input::Message {
                    from: ServerId(1),
                    message: Message::AppendEntries {
                        term: 1,
                        prev_index: log.last().map_or(0, |entry| entry.index),
                        prev_term: log.last().map_or(0, |entry| entry.term),
                        entries: Vec::new(),
                        commit: *commit,
                        sent: 0,
                    },
                    now: 0,
                });
                let mut run = 0;
                for tick in 1..=20 * first {
                    core.step(Input::Tick);
                    if tick < first {
                        continue;
                    }
                    let term = core.term() + 1;
                    let granted = core
                        .clone()
                        .step(Input::Message {
                            from: ServerId(2),
                            message: Message::PreVote {
                                term,
                                last_index: 1_000,
                                last_term: 1,
                            },
                            now: 0,
                        })
                        .iter()
                        .any(|output| {
                            matches!(
                                output,
                                Output::Send {
                                    message: Message::PreVoteResponse { granted: true, .. },
                                    ..
                                }
                            )
                        });
                    asked += 1;
                    refused += u64::from(!granted);
                    run = if granted { 0 } else { run + 1 };
                    longest = longest.max(run);
                }
            }
            println!(
                "left stale leader, {name}: {what}: refuses a pre-vote at {refused} of {asked} \
                 ticks ({:.1} in 100), at most {longest} in a row",
                100.0 * refused as f64 / asked as f64
            );
        }
    }
    TRIAL_RULES.set((false, 0));
}

/// A range of servers 1 to 3 that has replaced one follower by server 4, with nothing written
/// since. The follower that left has what the leader sent it, and nothing that says that the
/// final entry is committed. Returns the world, the leader and the server that left.
fn left_moved(seed: u64) -> Option<(RevWorld, u64, u64)> {
    let timeout = RaftConfig::default().election_ticks.1;
    let mut world = RevWorld::new(seed ^ 0x0011_2233_0000_0000);
    if world.threshold < 1 << 20 {
        return None;
    }
    for _ in 0..4 * timeout {
        world.round();
    }
    let leader = world.settled_leader()?.id().0;
    let gone = (1..=3).find(|&server| server != leader)?;
    let voters: Vec<ServerId> = (1..=4)
        .filter(|&server| server != gone)
        .map(ServerId)
        .collect();
    world.step(leader, Input::Change(voters));
    for _ in 0..4 * timeout {
        world.now += 10_000_000;
        for server in world.cores.keys().copied().collect::<Vec<_>>() {
            world.step(server, Input::Tick);
        }
        for _ in 0..4_000 {
            if world.net.is_empty() {
                break;
            }
            let at = usize::try_from(world.rng.below(world.net.len() as u64)).unwrap();
            let (_, to, mail) = &world.net[at];
            let core = &world.cores[&gone];
            let tells = *to == gone
                && !core.membership().is_voter(core.id())
                && matches!(mail, RevMail::Core(Message::AppendEntries { commit, .. })
                    if *commit >= core.membership_index());
            if tells {
                world.net.swap_remove(at);
            } else {
                world.deliver(at);
            }
        }
    }
    let settled = world.settled_leader()?;
    (settled.id().0 == leader && settled.membership().is_voter(ServerId(4)))
        .then_some((world, leader, gone))
}

/// What the server that left costs the range, with nothing wrong, for a hundred maximum election
/// timeouts.
#[test]
fn left_knocks_by_rule() {
    let timeout = RaftConfig::default().election_ticks.1;
    for (name, rules) in left_forms() {
        let seen = crate::parallel::sweep(5 * crate::seeds(), |seed| {
            TRIAL_RULES.set(rules);
            let counts = left_moved(seed).map(|(mut world, leader, gone)| {
                let knows = left_knows(&world.cores[&gone]);
                world.asked.clear();
                world.answered.clear();
                let term = world.cores[&leader].term();
                for _ in 0..100 * timeout {
                    world.round();
                }
                let calm = world.cores[&leader].role() == Role::Leader
                    && world.cores.values().all(|core| core.term() == term);
                (
                    knows,
                    world.asked.get(&gone).copied().unwrap_or(0),
                    world.answered.get(&gone).copied().unwrap_or(0),
                    calm,
                )
            });
            TRIAL_RULES.set((false, 0));
            counts
        });
        let mut by: BTreeMap<LeftKnows, (usize, u64, u64, usize)> = BTreeMap::new();
        for (knows, asked, answered, calm) in seen.into_iter().flatten() {
            let row = by.entry(knows).or_default();
            row.0 += 1;
            row.1 += asked;
            row.2 += answered;
            row.3 += usize::from(calm);
        }
        for (knows, (n, asked, answered, calm)) in by {
            println!(
                "left knocks by rule, {name}: {knows:?}: {n} worlds; {:.2} asked and {:.2} \
                 answered per maximum election timeout; the leader and every term unchanged in \
                 {calm}",
                asked as f64 / n as f64 / 100.0,
                answered as f64 / n as f64 / 100.0
            );
        }
    }
}
