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
    left_worlds_of("", false);
}

/// The same, with each restarted core given the index its store had applied, as both servers
/// give it.
#[test]
fn left_worlds_keeping_what_was_applied() {
    left_worlds_of("kept ", true);
}

fn left_worlds_of(kept: &str, keep_applied: bool) {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    for name in ["free", "change"] {
        let seen = crate::parallel::sweep(worlds, |seed| {
            let seed = first + seed;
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
        let name = format!("{kept}{name}");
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

/// How long a range stands still whose leader crashes in the middle of a change and stays
/// down: the ticks until a voter of its own configuration leads and has committed an entry of
/// its term, or never within forty maximum election timeouts.
#[test]
fn left_leader_crashes() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    let seen = crate::parallel::sweep(worlds, |seed| {
        let seed = first + seed;
        let mut world = RevWorld::new(seed ^ 0x00FE_DCBA_0000_0000);
        world.whole = true;
        let mut world = left_leader_crash(world);
        let state = rev_state(&world);
        let moving = world.off.values().flatten().any(|core| core.changing());
        let start = world.events.len();
        let mut after = None;
        for round in 1..=40 * timeout {
            world.round();
            if world.cores.values().any(|core| {
                core.role() == Role::Leader
                    && core.membership().is_voter(core.id())
                    && core.membership().new_voters.is_none()
                    && core.commit() >= core.membership_index()
                    && core.term_at(core.commit()) == Some(core.term())
            }) {
                after = Some(round);
                break;
            }
        }
        let (wins, _) = left_wins_since(&world.events, start);
        let broken = left_checked(&world).err();
        let end = after.is_none().then(|| left_end(&world));
        (seed, moving, after, wins, state, broken, end)
    });
    for moving in [false, true] {
        let of: Vec<_> = seen.iter().filter(|s| s.1 == moving).collect();
        let mut waits: Vec<u64> = of.iter().filter_map(|s| s.2).collect();
        waits.sort_unstable();
        let at = |part: usize| waits.get(waits.len() * part / 1_000).copied().unwrap_or(0);
        println!(
            "left leader crash, a change under way {moving}: {} worlds, never served again {}; \
             the others after {:.2} ticks on average, half within {}, 9 of 10 within {}, 99 of \
             100 within {}, all within {}; a left-out server won first in {}; checks failed {}",
            of.len(),
            of.iter().filter(|s| s.2.is_none()).count(),
            waits.iter().sum::<u64>() as f64 / waits.len().max(1) as f64,
            at(500),
            at(900),
            at(990),
            waits.last().copied().unwrap_or(0),
            of.iter().filter(|s| s.3 > 0).count(),
            of.iter().filter(|s| s.5.is_some()).count(),
        );
        let mut never: BTreeMap<(LeftKind, bool), Vec<_>> = BTreeMap::new();
        for s in &of {
            if let Some((kind, _, left_out)) = s.6 {
                never.entry((kind, left_out)).or_default().push(*s);
            }
        }
        for ((kind, left_out), all) in &never {
            println!(
                "left leader crash, a change under way {moving}: never, {kind:?}, a left-out \
                 server ahead {left_out}: {}; the first is world {}, at the crash: {}",
                all.len(),
                all[0].0,
                all[0].4
            );
        }
        for s in of.iter().filter(|s| s.5.is_some()).take(3) {
            println!("left leader crash: checks, world {}: {:?}", s.0, s.5);
        }
    }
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

/// A server that has left and does not know it, beside a range whose leader's messages are all
/// lost for some ticks: how often the lead moves, with that server asking and with it gone,
/// and with a write since it left.
#[test]
fn left_knocks() {
    let worlds = rev_env("REV_WORLDS", 20 * crate::seeds());
    let timeout = RaftConfig::default().election_ticks.1;
    let seen: Vec<_> = crate::parallel::sweep(worlds, |seed| {
        let (world, leader, gone) = left_moved(seed)?;
        let knows = left_knows(&world.cores[&gone]);
        // With nothing wrong at all, for a hundred maximum election timeouts.
        let mut calm = world.clone();
        calm.asked.clear();
        calm.answered.clear();
        let term = calm.cores[&leader].term();
        for _ in 0..100 * timeout {
            calm.round();
        }
        let quiet = (
            calm.asked.get(&gone).copied().unwrap_or(0),
            calm.answered.get(&gone).copied().unwrap_or(0),
            calm.cores[&leader].role() == Role::Leader
                && calm.cores.values().all(|core| core.term() == term),
        );
        let mut hiccups = Vec::new();
        for written in [false, true] {
            for ticks in [5_u64, 9, 10, 11, 12, 14, 16, 18, 20, 30] {
                for there in [true, false] {
                    let mut world = world.clone();
                    if written {
                        world.propose();
                        for _ in 0..5 {
                            world.round();
                        }
                    }
                    if !there {
                        world.cores.remove(&gone);
                    }
                    let start = world.events.len();
                    for _ in 0..world.rng.below(timeout) {
                        world.round();
                    }
                    for to in 1..=4 {
                        world.cut.insert((leader, to));
                    }
                    for _ in 0..ticks {
                        world.round();
                    }
                    world.cut.clear();
                    for _ in 0..10 * timeout {
                        world.round();
                    }
                    let core = &world.cores[&leader];
                    let kept = core.role() == Role::Leader && core.term() == term;
                    let (wins, _) = left_wins_since(&world.events, start);
                    hiccups.push(((written, ticks, there), kept, wins));
                }
            }
        }
        Some((knows, quiet, hiccups))
    })
    .into_iter()
    .flatten()
    .collect();
    let mut by: BTreeMap<LeftKnows, Vec<_>> = BTreeMap::new();
    for one in &seen {
        by.entry(one.0).or_default().push(one);
    }
    for (knows, all) in &by {
        let n = all.len() as f64;
        println!(
            "left knocks: the server that left, {knows:?}: {} worlds; in a range with nothing \
             wrong it asks {:.2} times and is answered {:.2} times per maximum election \
             timeout; the leader and every term unchanged after a hundred of them in {}",
            all.len(),
            all.iter().map(|s| s.1.0).sum::<u64>() as f64 / n / 100.0,
            all.iter().map(|s| s.1.1).sum::<u64>() as f64 / n / 100.0,
            all.iter().filter(|s| s.1.2).count(),
        );
        let mut table: BTreeMap<(bool, u64), [(usize, usize); 2]> = BTreeMap::new();
        for ((written, ticks, there), kept, wins) in all.iter().flat_map(|s| &s.2) {
            let cell = &mut table.entry((*written, *ticks)).or_default()[usize::from(!there)];
            cell.0 += usize::from(!kept);
            cell.1 += usize::from(*wins > 0);
        }
        for ((written, ticks), [with, without]) in &table {
            println!(
                "left knocks: {knows:?}, written since {written}, the leader unheard for {ticks} \
                 ticks: the lead moved in {} worlds with that server there and in {} without it; \
                 it won an election in {}",
                with.0, without.0, with.1
            );
        }
    }
}
