// Trial only, never merged: what the first worlds left open. Why more calm worlds end with a side
// lost under #349's rule though it never ends a given state worse, how a left-out server's
// term puts out a leader, and which events the checks fail on where a store was lost.

/// Counts of one world under one set of rules.
#[derive(Clone, Copy, Default)]
struct LeftCounts {
    served: bool,
    /// Changes a leader took on, elections won, configuration entries committed that were
    /// nobody's before, and voters of the last configuration that are down or may not vote.
    accepted: usize,
    elections: usize,
    impaired: usize,
}

fn left_counts(name: &str, seed: u64, rules: (bool, u8)) -> LeftCounts {
    TRIAL_RULES.set(rules);
    let (mut world, _) = left_make(name, seed, true);
    for _ in 0..12 * RaftConfig::default().election_ticks.1 {
        world.round();
    }
    TRIAL_RULES.set((false, 0));
    let (kind, lost, _) = left_end(&world);
    let count = |f: fn(&TraceEvent) -> bool| world.events.iter().filter(|(_, e)| f(e)).count();
    LeftCounts {
        served: kind == LeftKind::Served,
        accepted: count(|e| matches!(e, TraceEvent::RaftChangeAccepted { .. })),
        elections: count(|e| matches!(e, TraceEvent::RaftLeader { .. })),
        impaired: lost,
    }
}

/// The same worlds with and without #349's rule, seed by seed: how many end served under one
/// alone. A world's random part draws from what is in flight, so once a left-out server has
/// stood the two worlds are two draws, and the faults that end it fall on other servers.
#[test]
fn left_discord() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    for name in ["change", "free"] {
        for block in 0..3 {
            let first = block * worlds;
            let seen = crate::parallel::sweep(worlds, |seed| {
                let of = |rules| left_counts(name, first + seed, rules);
                (first + seed, of((false, 0)), of((true, 0)))
            });
            let alone = |f: fn(&(u64, LeftCounts, LeftCounts)) -> bool| {
                let all: Vec<u64> = seen.iter().filter(|s| f(s)).map(|s| s.0).collect();
                (all.len(), all.into_iter().take(3).collect::<Vec<_>>())
            };
            let sum = |f: fn(&LeftCounts) -> usize| {
                (
                    seen.iter().map(|s| f(&s.1)).sum::<usize>(),
                    seen.iter().map(|s| f(&s.2)).sum::<usize>(),
                )
            };
            println!(
                "more discord {name}, worlds {first} to {}: served under none alone {:?}, under \
                 349 alone {:?}; not served {:?}; changes taken on {:?}, elections {:?}, voters \
                 named that cannot vote {:?} (none, 349)",
                first + worlds,
                alone(|s| s.1.served && !s.2.served),
                alone(|s| !s.1.served && s.2.served),
                sum(|c| usize::from(!c.served)),
                sum(|c| c.accepted),
                sum(|c| c.elections),
                sum(|c| c.impaired),
            );
        }
    }
}

/// Where the first leader inside its configuration leaves office for a term in which only
/// servers outside theirs had stood.
fn left_deposed_at(events: &[(u64, TraceEvent)]) -> Option<usize> {
    let (mut low, mut high) = (0, events.len());
    if left_wins(events).1 == 0 {
        return None;
    }
    while low < high {
        let middle = (low + high) / 2;
        if left_wins(&events[..=middle]).1 > 0 {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    Some(low)
}

fn left_print(what: &str, events: &[(u64, TraceEvent)], from: usize, to: usize, all: bool) {
    for (at, (server, event)) in events.iter().enumerate().take(to).skip(from) {
        let kept = all
            || matches!(
                event,
                TraceEvent::RaftTerm { .. }
                    | TraceEvent::RaftVote { .. }
                    | TraceEvent::RaftLeader { .. }
                    | TraceEvent::RaftConfig { .. }
                    | TraceEvent::RaftQuorumLost { .. }
                    | TraceEvent::RaftReseeded { .. }
                    | TraceEvent::NodeCrashed { .. }
            );
        if kept {
            let line: String = format!("{event:?}").chars().take(230).collect();
            println!("more {what}: {at} server {server}: {line}");
        }
    }
}

/// Every world in which a left-out server's term alone put out a leader that its own
/// configuration has, with the terms and votes around it.
#[test]
fn left_depositions() {
    let worlds = rev_env("REV_WORLDS", 40 * crate::seeds());
    let timeout = RaftConfig::default().election_ticks.1;
    for name in ["free", "change"] {
        let seen = crate::parallel::sweep(worlds, |seed| {
            TRIAL_RULES.set((true, 0));
            let (mut world, _) = left_make(name, seed, true);
            for _ in 0..12 * timeout {
                world.round();
            }
            TRIAL_RULES.set((false, 0));
            left_deposed_at(&world.events).map(|at| (seed, at, world.events))
        });
        for (seed, at, events) in seen.into_iter().flatten() {
            let what = format!("deposed {name} {seed}");
            println!("more {what}: at {at} of {}", events.len());
            left_print(&what, &events, at.saturating_sub(60), at + 12, false);
        }
    }
}

fn left_verdict(events: &[(u64, TraceEvent)]) -> Result<(), String> {
    let ticks = RaftConfig::default().election_ticks.0;
    let mut checker = invariants::Checker::for_membership(3, ticks);
    checker.extend(
        events
            .iter()
            .map(|(server, event)| invariants::Traced::new(Some(*server), event)),
    );
    checker.verdict()
}

/// The first worlds of each check that fails where a store was lost, with no rule, down to the
/// event it fails on.
#[test]
fn left_broken() {
    let timeout = RaftConfig::default().election_ticks.1;
    for (name, seed) in [("free", 2092), ("free", 2), ("change", 2217)] {
        TRIAL_RULES.set((false, 0));
        let (mut world, _) = left_make(name, seed, true);
        for _ in 0..12 * timeout {
            world.round();
        }
        for _ in 0..4 * timeout {
            world.round();
            world.propose();
        }
        let events = &world.events;
        let what = format!("broken {name} {seed}");
        let Err(why) = left_verdict(events) else {
            println!("more {what}: no check fails");
            continue;
        };
        let (mut low, mut high) = (0, events.len());
        while low < high {
            let middle = (low + high) / 2;
            if left_verdict(&events[..=middle]).is_err() {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        println!("more {what}: {why}");
        println!("more {what}: fails at event {low} of {}", events.len());
        left_print(&what, events, low.saturating_sub(110), low + 3, true);
    }
}
