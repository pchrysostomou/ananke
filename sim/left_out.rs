// Trial only, never merged: what the rules of #349 and #353 leave of the random worlds, whether
// Raft's checks hold in them, and what a server does that its range has left and that never
// hears of it. Built on rev_harness.rs, the worlds of the review of the move checks.

/// How a settled world ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum LeftKind {
    /// The servers left commit what is proposed.
    Served,
    /// No server is up on a store that was never lost.
    NobodyAble,
    /// Every able server's own configuration has a majority of able voters on each side.
    EachSideAble,
    /// That of the able server with the most up-to-date log has, and another's has not.
    AheadsSidesAble,
    /// That of the able server with the most up-to-date log has a side without one.
    ASideLost,
}

/// What a server knows of its own place in the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum LeftKnows {
    /// Its configuration is an older plain one, with it.
    OlderWithIt,
    /// Its configuration is the joint one, with it.
    JointWithIt,
    /// Its configuration is without it, and it does not know that the entry is committed.
    WithoutItUncommitted,
    /// The same, and it knows.
    WithoutItCommitted,
}

fn left_knows(core: &Raft) -> LeftKnows {
    let membership = core.membership();
    if membership.is_voter(core.id()) {
        if membership.new_voters.is_some() {
            LeftKnows::JointWithIt
        } else {
            LeftKnows::OlderWithIt
        }
    } else if core.membership_index() > core.commit().max(core.applied()) {
        LeftKnows::WithoutItUncommitted
    } else {
        LeftKnows::WithoutItCommitted
    }
}

fn left_sides(core: &Raft) -> Vec<Vec<u64>> {
    let membership = core.membership();
    let mut sides = vec![rev_ids(&membership.voters)];
    sides.extend(membership.new_voters.as_ref().map(|new| rev_ids(new)));
    sides
}

/// The servers that can still vote and lead: up, on a store that was never lost.
fn left_able(world: &RevWorld) -> BTreeSet<u64> {
    (1..=REV_SERVERS)
        .filter(|server| {
            !world.silent.contains(server)
                && !world.reseeded.contains(server)
                && world
                    .cores
                    .get(server)
                    .is_some_and(|core| !core.quarantined())
        })
        .collect()
}

/// How the world ended, how many of the voters that able servers name are not able, and
/// whether the most up-to-date able server is no voter of its own configuration.
fn left_end(world: &RevWorld) -> (LeftKind, usize, bool) {
    let served = world.serves(false, false);
    let able = left_able(world);
    let standing: Vec<&Raft> = world
        .cores
        .iter()
        .filter(|(server, _)| able.contains(server))
        .map(|(_, core)| core)
        .collect();
    let Some(ahead) = standing
        .iter()
        .copied()
        .max_by_key(|core| (core.last_term(), core.last_index()))
    else {
        return (LeftKind::NobodyAble, 0, false);
    };
    let majority = |set: &Vec<u64>| set.iter().filter(|v| able.contains(v)).count() * 2 > set.len();
    let able_sides = |core: &Raft| left_sides(core).iter().all(majority);
    let named: BTreeSet<u64> = standing
        .iter()
        .flat_map(|core| left_sides(core).into_iter().flatten())
        .collect();
    let kind = if served {
        LeftKind::Served
    } else if standing.iter().all(|core| able_sides(core)) {
        LeftKind::EachSideAble
    } else if able_sides(ahead) {
        LeftKind::AheadsSidesAble
    } else {
        LeftKind::ASideLost
    };
    let left_out = !ahead.membership().is_voter(ahead.id());
    (kind, named.difference(&able).count(), left_out)
}

/// What Raft's own checks say of everything the world traced: checks 1 to 4 and 13.
fn left_checked(world: &RevWorld) -> Result<(), String> {
    let ticks = RaftConfig::default().election_ticks.0;
    let mut checker = invariants::Checker::for_membership(3, ticks);
    checker.extend(
        world
            .events
            .iter()
            .map(|(server, event)| invariants::Traced::new(Some(*server), event)),
    );
    checker.verdict()
}

/// Elections won by a server that its own configuration left out, and leaders inside their own
/// configuration that a term took out of office which only such servers had stood in.
fn left_wins(events: &[(u64, TraceEvent)]) -> (usize, usize) {
    let mut voters: BTreeMap<u64, BTreeSet<u64>> = (1..=3)
        .map(|server| (server, BTreeSet::from([1, 2, 3])))
        .collect();
    let mut stood: BTreeMap<u64, Vec<bool>> = BTreeMap::new();
    let mut leads: BTreeMap<u64, u64> = BTreeMap::new();
    let (mut wins, mut deposed) = (0, 0);
    for (server, event) in events {
        let inside = |voters: &BTreeMap<u64, BTreeSet<u64>>| {
            voters.get(server).is_some_and(|set| set.contains(server))
        };
        match event {
            TraceEvent::RaftConfig { old, new, .. } => {
                voters.insert(*server, old.iter().chain(new).copied().collect());
            }
            TraceEvent::RaftTerm { term, role, .. } => {
                if *role == "candidate" {
                    stood.entry(*term).or_default().push(!inside(&voters));
                }
                if *role != "leader"
                    && let Some(led) = leads.remove(server)
                    && *term > led
                    && inside(&voters)
                    && stood
                        .get(term)
                        .is_some_and(|who| !who.is_empty() && who.iter().all(|&out| out))
                {
                    deposed += 1;
                }
            }
            TraceEvent::RaftLeader { term, .. } => {
                leads.insert(*server, *term);
                if !inside(&voters) {
                    wins += 1;
                }
            }
            TraceEvent::NodeCrashed { .. } => {
                leads.remove(server);
            }
            _ => {}
        }
    }
    (wins, deposed)
}

/// The same of what was traced from `start` on, with the configurations of before it known.
fn left_wins_since(events: &[(u64, TraceEvent)], start: usize) -> (usize, usize) {
    let (all, before) = (left_wins(events), left_wins(&events[..start]));
    (all.0 - before.0, all.1 - before.1)
}

/// What a server outside the range's configuration does in a range that is served and quiet.
#[derive(Clone, Debug)]
struct LeftIdle {
    knows: LeftKnows,
    asked: u64,
    answered: u64,
    /// Whether the leader of before leads in the same term after it.
    undisturbed: bool,
}

/// Runs a settled world on for [`LEFT_IDLE`] maximum election timeouts with nothing proposed.
const LEFT_IDLE: u64 = 20;

fn left_idle(world: &RevWorld) -> Vec<LeftIdle> {
    let Some(leader) = world.settled_leader() else {
        return Vec::new();
    };
    let (id, term, config) = (leader.id(), leader.term(), leader.membership().clone());
    let out: Vec<(u64, LeftKnows)> = world
        .cores
        .iter()
        .filter(|(_, core)| !config.is_voter(core.id()) && !core.quarantined())
        .map(|(&server, core)| (server, left_knows(core)))
        .collect();
    if out.is_empty() {
        return Vec::new();
    }
    let mut on = world.clone();
    on.quiet = true;
    on.events.clear();
    on.asked.clear();
    on.answered.clear();
    for _ in 0..LEFT_IDLE * RaftConfig::default().election_ticks.1 {
        on.round();
    }
    let core = &on.cores[&id.0];
    let undisturbed = core.role() == Role::Leader && core.term() == term;
    out.into_iter()
        .map(|(server, knows)| LeftIdle {
            knows,
            asked: on.asked.get(&server).copied().unwrap_or(0),
            answered: on.answered.get(&server).copied().unwrap_or(0),
            undisturbed,
        })
        .collect()
}

/// A quiet range, a change in its leader's hands, some of its messages carried, and then its
/// leader crashes and stays down.
fn left_leader_crash(mut world: RevWorld) -> RevWorld {
    let timeout = RaftConfig::default().election_ticks.1;
    for _ in 0..4 * timeout {
        world.round();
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
    let leader = world
        .cores
        .values()
        .filter(|core| core.role() == Role::Leader)
        .max_by_key(|core| core.term())
        .map(|core| core.id().0);
    if let Some(leader) = leader {
        world.crash(leader);
    }
    world
}

fn left_free(mut world: RevWorld) -> (RevWorld, u64) {
    let steps = 200 + world.rng.below(3_000);
    let losses = [0, 10, 40, 100][usize::try_from(world.rng.below(4)).unwrap()];
    world.wander(steps, losses);
    (world, losses)
}

/// The world of `kind` that `seed` draws, not yet settled, and whether any store was lost.
fn left_make(kind: &str, seed: u64, keep_applied: bool) -> (RevWorld, bool) {
    let salt = if kind == "free" {
        0
    } else {
        0x00AB_CDEF_0000_0000
    };
    let mut world = RevWorld::new(seed ^ salt);
    world.whole = true;
    world.keep_applied = keep_applied;
    match kind {
        "free" => {
            let (mut world, _) = left_free(world);
            world.all_up();
            let lost = !world.reseeded.is_empty();
            (world, lost)
        }
        _ => {
            let mut world = rev_mid_change_of(world);
            world.all_up();
            let lost = !world.reseeded.is_empty();
            (world, lost)
        }
    }
}

struct LeftSeen {
    seed: u64,
    kind: LeftKind,
    lost: usize,
    ahead_left_out: bool,
    state: String,
    broken: Option<String>,
    stores_lost: bool,
    wins: usize,
    deposed: usize,
    idle: Vec<LeftIdle>,
}

/// The settled worlds by how they end, the first of each kind that is not served, and what
/// Raft's checks say of every world.
#[test]
fn left_worlds() {
    for (name, rules) in RULES {
        left_worlds_of(name, rules, true);
    }
}

fn left_worlds_of(kept: &str, rules: (bool, u8), keep_applied: bool) {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    for name in ["free", "change"] {
        let seen = crate::parallel::sweep(worlds, |seed| {
            let seed = first + seed;
            TRIAL_RULES.set(rules);
            let (mut world, stores_lost) = left_make(name, seed, keep_applied);
            for _ in 0..12 * timeout {
                world.round();
            }
            let (kind, lost, ahead_left_out) = left_end(&world);
            let state = if kind == LeftKind::Served {
                String::new()
            } else {
                rev_state(&world)
            };
            let idle = left_idle(&world);
            // The checks also see what the settled range does with a write a round.
            for _ in 0..4 * timeout {
                world.round();
                world.propose();
            }
            let (wins, deposed) = left_wins(&world.events);
            LeftSeen {
                seed,
                kind,
                lost,
                ahead_left_out,
                state,
                broken: left_checked(&world).err(),
                stores_lost,
                wins,
                deposed,
                idle,
            }
        });
        let name = format!("{kept}, {name}");
        let count = |f: &dyn Fn(&LeftSeen) -> bool| seen.iter().filter(|s| f(s)).count();
        println!(
            "left {name}: {worlds} worlds, {} served, {} not; with an able majority on each side \
             of every able server's configuration {}, of them with no voter lost {}, with a \
             left-out server's log ahead {}",
            count(&|s| s.kind == LeftKind::Served),
            count(&|s| s.kind != LeftKind::Served),
            count(&|s| s.kind == LeftKind::EachSideAble),
            count(&|s| s.kind == LeftKind::EachSideAble && s.lost == 0),
            count(&|s| s.kind == LeftKind::EachSideAble && s.ahead_left_out),
        );
        let mut by: BTreeMap<(LeftKind, bool, bool), Vec<&LeftSeen>> = BTreeMap::new();
        for s in seen.iter().filter(|s| s.kind != LeftKind::Served) {
            by.entry((s.kind, s.lost == 0, s.ahead_left_out))
                .or_default()
                .push(s);
        }
        for ((kind, none_lost, left_out), all) in &by {
            println!(
                "left {name}: {kind:?}, no voter lost {none_lost}, a left-out server ahead \
                 {left_out}: {}; the first is world {}: {}",
                all.len(),
                all[0].seed,
                all[0].state
            );
        }
        let broken: Vec<&LeftSeen> = seen.iter().filter(|s| s.broken.is_some()).collect();
        println!(
            "left {name}: Raft's checks fail in {} worlds, {} of them with no store lost",
            broken.len(),
            broken.iter().filter(|s| !s.stores_lost).count()
        );
        let mut whys: BTreeMap<(String, bool), Vec<&LeftSeen>> = BTreeMap::new();
        for &s in &broken {
            let why = s.broken.as_deref().unwrap_or_default();
            let check = why.split(':').next().unwrap_or_default().to_owned();
            whys.entry((check, s.stores_lost)).or_default().push(s);
        }
        for ((check, lost), all) in &whys {
            println!(
                "left {name}: {check}, a store lost {lost}: {}; the first is world {}: {}",
                all.len(),
                all[0].seed,
                all[0].broken.as_deref().unwrap_or_default()
            );
        }
        println!(
            "left {name}: elections won by a left-out server {} in {} worlds; leaders inside \
             their configuration deposed by the term of a left-out server alone {} in {} worlds",
            seen.iter().map(|s| s.wins).sum::<usize>(),
            count(&|s| s.wins > 0),
            seen.iter().map(|s| s.deposed).sum::<usize>(),
            count(&|s| s.deposed > 0),
        );
        let mut idle: BTreeMap<LeftKnows, (usize, u64, u64, usize)> = BTreeMap::new();
        for one in seen.iter().flat_map(|s| &s.idle) {
            let entry = idle.entry(one.knows).or_default();
            entry.0 += 1;
            entry.1 += one.asked;
            entry.2 += one.answered;
            entry.3 += usize::from(!one.undisturbed);
        }
        for (knows, (servers, asked, answered, disturbed)) in &idle {
            let per = |n: u64| n as f64 / (*servers as f64 * LEFT_IDLE as f64);
            println!(
                "left {name}: servers outside the settled range, {knows:?}: {servers}; per \
                 maximum election timeout each asks {:.2} times and is answered {:.2} times; \
                 the range's leader or its term changed beside {disturbed} of them",
                per(*asked),
                per(*answered)
            );
        }
    }
}
