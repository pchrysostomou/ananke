// Trial only, never merged: worlds of one state, each continued under every set of rules. This
// tree's core has the fence of #348, its worlds keep #346's rule, and the rules of #349 and
// #353 stand behind a switch.

use ananke_raft::core::TRIAL_RULES;

/// The rules by name: whether #349's holds, and the form of #353's.
const RULES: [(&str, (bool, u8)); 13] = [
    ("none", (false, 0)),
    ("349", (true, 0)),
    ("353", (false, 1)),
    ("353 leader", (false, 2)),
    ("353 keep", (false, 3)),
    ("both", (true, 1)),
    ("both keep", (true, 3)),
    ("353 answer", (false, 4)),
    ("both answer", (true, 4)),
    ("349 late", (true, 8)),
    ("forgets", (false, 9)),
    ("349 forgets", (true, 9)),
    ("349 late forgets", (true, 10)),
];

/// Whether a voter of its own plain and committed configuration leads and has committed an
/// entry of its term.
fn left_serving(world: &RevWorld) -> bool {
    world.cores.values().any(|core| {
        core.role() == Role::Leader
            && core.membership().is_voter(core.id())
            && core.membership().new_voters.is_none()
            && core.commit() >= core.membership_index()
            && core.term_at(core.commit()) == Some(core.term())
    })
}

struct LeftEnd {
    kind: LeftKind,
    lost: usize,
    state: String,
    broken: Option<String>,
    /// The ticks until the range was first served again.
    after: Option<u64>,
    wins: usize,
}

fn left_settle(mut world: RevWorld, rounds: u64) -> LeftEnd {
    let timeout = RaftConfig::default().election_ticks.1;
    let start = world.events.len();
    let mut after = None;
    for round in 1..=rounds {
        world.round();
        if after.is_none() && left_serving(&world) {
            after = Some(round);
        }
    }
    let (kind, lost, _) = left_end(&world);
    let state = rev_state(&world);
    for _ in 0..4 * timeout {
        world.round();
        world.propose();
    }
    LeftEnd {
        kind,
        lost,
        state,
        broken: left_checked(&world).err(),
        after,
        wins: left_wins_since(&world.events, start).0,
    }
}

/// Prints how the same states end under each set of rules against how they end under none.
fn left_compare(name: &str, seen: &[(u64, bool, Vec<LeftEnd>)]) {
    for (rule, (what, _)) in RULES.iter().enumerate() {
        let mut moved: BTreeMap<(LeftKind, LeftKind), Vec<usize>> = BTreeMap::new();
        for (at, (_, _, ends)) in seen.iter().enumerate() {
            if ends[0].kind != ends[rule].kind {
                moved
                    .entry((ends[0].kind, ends[rule].kind))
                    .or_default()
                    .push(at);
            }
        }
        let count = |f: &dyn Fn(&LeftEnd) -> bool| seen.iter().filter(|s| f(&s.2[rule])).count();
        println!(
            "paired {name}, {what}: {} worlds, {} not served, {} of them with an able majority on \
             each side ({} with no voter lost); a left-out server won in {}; checks failed in {}, \
             {} of them with no store lost",
            seen.len(),
            count(&|end| end.kind != LeftKind::Served),
            count(&|end| end.kind == LeftKind::EachSideAble),
            count(&|end| end.kind == LeftKind::EachSideAble && end.lost == 0),
            count(&|end| end.wins > 0),
            count(&|end| end.broken.is_some()),
            seen.iter()
                .filter(|s| !s.1 && s.2[rule].broken.is_some())
                .count(),
        );
        for ((from, to), all) in &moved {
            let first = &seen[all[0]];
            println!(
                "paired {name}, {what}: {from:?} under none ends {to:?}: {}; the first is world \
                 {}: {} | under none: {}",
                all.len(),
                first.0,
                first.2[rule].state,
                first.2[0].state
            );
        }
        let new: Vec<&(u64, bool, Vec<LeftEnd>)> = seen
            .iter()
            .filter(|s| s.2[rule].broken.is_some() && s.2[0].broken.is_none())
            .collect();
        let gone = seen
            .iter()
            .filter(|s| s.2[rule].broken.is_none() && s.2[0].broken.is_some())
            .count();
        println!(
            "paired {name}, {what}: a check fails that holds under none in {}, and the other way \
             round in {gone}",
            new.len()
        );
        for s in new.iter().take(4) {
            println!(
                "paired {name}, {what}: world {}, a store lost {}: {:?}",
                s.0, s.1, s.2[rule].broken
            );
        }
        let mut waits: Vec<u64> = seen.iter().filter_map(|s| s.2[rule].after).collect();
        waits.sort_unstable();
        let at = |part: usize| waits.get(waits.len() * part / 1_000).copied().unwrap_or(0);
        let (mut longer, mut shorter) = (0, 0);
        for s in seen {
            if let (Some(before), Some(now)) = (s.2[0].after, s.2[rule].after) {
                longer += usize::from(now > before);
                shorter += usize::from(now < before);
            }
        }
        println!(
            "paired {name}, {what}: served first after {:.3} ticks on average over {}, half \
             within {}, 9 of 10 within {}, 99 of 100 within {}, 999 of 1000 within {}, all \
             within {}; later than under none in {longer}, sooner in {shorter}",
            waits.iter().sum::<u64>() as f64 / waits.len().max(1) as f64,
            waits.len(),
            at(500),
            at(900),
            at(990),
            at(999),
            waits.last().copied().unwrap_or(0),
        );
    }
}

fn left_under_each(world: &RevWorld, rounds: u64) -> Vec<LeftEnd> {
    let ends = RULES
        .iter()
        .map(|(_, rules)| {
            TRIAL_RULES.set(*rules);
            left_settle(world.clone(), rounds)
        })
        .collect();
    TRIAL_RULES.set((false, 0));
    ends
}

/// The random and the calm worlds, each brought to the end of its faults under no rule and
/// continued from there under each.
#[test]
fn left_paired_worlds() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    for name in ["free", "change"] {
        let seen = crate::parallel::sweep(worlds, |seed| {
            TRIAL_RULES.set((false, 0));
            let (world, lost) = left_make(name, first + seed, true);
            (first + seed, lost, left_under_each(&world, 12 * timeout))
        });
        left_compare(name, &seen);
    }
}

/// The same of a range whose leader crashes with a change in its hands and stays down.
#[test]
fn left_paired_crashes() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let first = rev_env("REV_FIRST", 0);
    let timeout = RaftConfig::default().election_ticks.1;
    let seen = crate::parallel::sweep(worlds, |seed| {
        TRIAL_RULES.set((false, 0));
        let mut world = RevWorld::new((first + seed) ^ 0x00FE_DCBA_0000_0000);
        world.whole = true;
        world.keep_applied = true;
        let world = left_leader_crash(world);
        let moving = world.off.values().flatten().any(|core| core.changing());
        let ends = left_under_each(&world, 20 * timeout);
        (first + seed, moving, ends)
    });
    let (moving, settled): (Vec<_>, Vec<_>) = seen.into_iter().partition(|s| s.1);
    let clear = |all: Vec<(u64, bool, Vec<LeftEnd>)>| -> Vec<(u64, bool, Vec<LeftEnd>)> {
        all.into_iter().map(|s| (s.0, false, s.2)).collect()
    };
    left_compare("leader crash inside a change", &clear(moving));
    left_compare("leader crash after a change", &clear(settled));
}

/// A leader that is unheard for some ticks, and one that hands its lead over: from one state
/// under each set of rules, with no change about. Which server leads next, and after how long.
#[test]
fn left_paired_leads() {
    let worlds = rev_env("REV_WORLDS", 10 * crate::seeds());
    let timeout = RaftConfig::default().election_ticks.1;
    // Whether the lead was handed over, else the ticks the leader is unheard.
    let cases: Vec<Option<u64>> = [None]
        .into_iter()
        .chain([10, 12, 15, 20, 30, 60].map(Some))
        .collect();
    let seen: Vec<_> = crate::parallel::sweep(worlds, |seed| {
        TRIAL_RULES.set((false, 0));
        let mut world = RevWorld::new(seed ^ 0x0077_1234_0000_0000);
        for _ in 0..4 * timeout + seed % 40 {
            world.round();
        }
        let leader = world.settled_leader()?.id().0;
        let to = (1..=3).find(|&server| server != leader)?;
        let mut ends = Vec::new();
        for case in &cases {
            for (_, rules) in RULES {
                TRIAL_RULES.set(rules);
                let mut world = world.clone();
                let start = world.events.len();
                match case {
                    None => world.step(leader, Input::Transfer(ServerId(to))),
                    Some(ticks) => {
                        for other in 1..=3 {
                            world.cut.insert((leader, other));
                        }
                        for _ in 0..*ticks {
                            world.round();
                        }
                        world.cut.clear();
                    }
                }
                // The first tick at which nobody led and the ticks until somebody did, by the
                // cores themselves.
                let mut without = 0_u64;
                for _ in 0..6 * timeout {
                    world.round();
                    let led = world.cores.values().any(|core| {
                        core.role() == Role::Leader
                            && core.term_at(core.commit()) == Some(core.term())
                            && world
                                .cores
                                .values()
                                .all(|other| other.term() <= core.term())
                    });
                    without += u64::from(!led);
                }
                let elected: Vec<u64> = world.events[start..]
                    .iter()
                    .filter_map(|(server, event)| match event {
                        TraceEvent::RaftLeader { .. } => Some(*server),
                        _ => None,
                    })
                    .collect();
                let now = world.settled_leader().map(|core| core.id().0);
                ends.push((elected.len(), without, now == Some(leader), now == Some(to)));
            }
        }
        TRIAL_RULES.set((false, 0));
        Some(ends)
    })
    .into_iter()
    .flatten()
    .collect();
    for (at, case) in cases.iter().enumerate() {
        for (rule, (what, _)) in RULES.iter().enumerate() {
            let of: Vec<_> = seen
                .iter()
                .map(|ends| ends[at * RULES.len() + rule])
                .collect();
            let n = of.len() as f64;
            let mut waits: Vec<u64> = of.iter().map(|end| end.1).collect();
            waits.sort_unstable();
            println!(
                "paired leads, {}, {what}: {} worlds; the old leader leads at the end in {}, the \
                 one asked in {}; {:.3} elections each; ticks with no leader {:.3} on average, 99 \
                 of 100 within {}, at most {}",
                case.map_or("handed over".to_owned(), |ticks| format!(
                    "the leader unheard for {ticks} ticks"
                )),
                of.len(),
                of.iter().filter(|end| end.2).count(),
                of.iter().filter(|end| end.3).count(),
                of.iter().map(|end| end.0).sum::<usize>() as f64 / n,
                waits.iter().sum::<u64>() as f64 / n,
                waits[waits.len() * 99 / 100],
                waits.last().copied().unwrap_or(0),
            );
        }
    }
}
