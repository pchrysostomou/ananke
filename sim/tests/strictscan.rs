//! Trial only.
use ananke_env::TraceEvent;
use ananke_sim::returning::{self, Ended, Rules};
use ananke_sim::sweep;

const CORRECT: Rules = Rules::CORRECT;
const NOOP: Rules = Rules { noop: false, ..CORRECT };
const IGNORES: Rules = Rules { incarnation: false, ..CORRECT };
const ANY: Rules = Rules { generation: false, ..CORRECT };
const TERM: Rules = Rules { term: false, ..CORRECT };
const VOTE: Rules = Rules { vote: false, ..CORRECT };
const LEASE: Rules = Rules { by_lease: true, ..CORRECT };
const ANY_IGNORES: Rules = Rules { generation: false, incarnation: false, ..CORRECT };

fn var(name: &str) -> u64 {
    std::env::var(name).unwrap().parse().unwrap()
}

fn scan(name: &str, rules: Rules, still: bool, from: u64, to: u64) {
    let ended: Vec<(u64, Ended)> = sweep(to - from, |i| {
        let at = from + i;
        let walk = if still {
            returning::walk_with_leaders_that_stand_still(at, rules)
        } else {
            returning::walk(at, rules)
        };
        (at, walk)
    });
    let which = |f: &dyn Fn(&Ended) -> bool| ended.iter().filter(|(_, w)| f(w)).map(|(at, _)| *at).collect::<Vec<_>>();
    let new = which(&|w| w.forms[0].is_some());
    let both = which(&|w| w.forms[1].is_some());
    let alone = which(&|w| w.forms[0].is_none() && w.forms[1].is_some());
    let other = which(&|w| w.forms[2].is_some());
    let first = |v: &[u64]| v.iter().take(60).copied().collect::<Vec<_>>();
    let half = |v: &[u64], rest: u64| v.iter().filter(|at| *at % 2 == rest).count();
    println!(
        "S|{name}|still {still}|{from}..{to}|new {} (even {}, odd {})|both {} (even {}, odd {})|strict alone {} (even {}, odd {})|other checks {}",
        new.len(), half(&new, 0), half(&new, 1),
        both.len(), half(&both, 0), half(&both, 1),
        alone.len(), half(&alone, 0), half(&alone, 1),
        other.len(),
    );
    println!("S|{name}|still {still}|new at {:?}", first(&new));
    println!("S|{name}|still {still}|strict alone at {:?}", first(&alone));
    for (at, walk) in ended.iter().filter(|(_, w)| w.forms[0].is_none() && w.forms[1].is_some()).take(40) {
        println!("S|{name}|still {still}|walk {at}|{}|other {:?}|23 {:?}", walk.forms[1].as_ref().unwrap(), walk.forms[2], walk.returned_wrongly);
    }
}

#[test]
fn scan_noop() {
    scan("noop", NOOP, true, 0, 100_000);
    scan("noop", NOOP, false, 0, 100_000);
}

#[test]
fn scan_ignores() {
    let (from, to) = (var("SCAN_FROM"), var("SCAN_TO"));
    scan("ignores", IGNORES, false, from, to);
}

#[test]
fn scan_ignores_still() {
    scan("ignores", IGNORES, true, 0, 150_000);
}

#[test]
fn scan_rules() {
    for (name, rules) in [("any checkpoint", ANY), ("term", TERM), ("vote", VOTE), ("lease", LEASE), ("any and ignores", ANY_IGNORES)] {
        scan(name, rules, false, 0, 100_000);
    }
}

/// The trace of one walk, from the change that takes the server on to the joint entry.
#[test]
fn tell() {
    for (seed, leader, learner) in [(44_239u64, 5u64, 3u64), (127_074, 5, 4)] {
        let (trace, voters, ended) = returning::trace_of(seed, CORRECT, true);
        println!("T|{seed}|{voters} voters|{} records|{:?}", trace.len(), ended.forms);
        println!("T|{seed}|{:?}", ended.counted);
        let of = |at: usize| u64::from(trace[at].node.unwrap().get());
        // The joint entry: the first of `leader` that names `learner` new, after which the strict question fails.
        let mut strict = ananke_raft::invariants::Checker::for_membership(voters, ananke_raft::core::RaftConfig::default().election_ticks.0);
        let mut joint = None;
        for (at, one) in ananke_sim::traced(&trace).enumerate() {
            strict.push(one);
            if strict.incoming_voters().is_err() {
                joint = Some(at);
                break;
            }
        }
        let joint = joint.unwrap();
        println!("T|{seed}|named at {joint}: {:?}", strict.incoming_voters());
        let begun = (0..joint).rev().find(|at| of(*at) == leader && matches!(trace[*at].event, TraceEvent::RaftChangeAccepted { .. })).unwrap();
        for at in begun.saturating_sub(5)..(joint + 6).min(trace.len()) {
            let node = of(at);
            let said: String = format!("{:?}", trace[at].event).chars().take(260).collect();
            let keep = node == leader || node == learner || said.starts_with("RangeCollectionAnswered") || said.starts_with("RaftTerm") || said.starts_with("RaftChangeAccepted") || said.starts_with("RaftConfig");
            if keep {
                println!("T|{seed}|{at}|{}|{node}|{said}", trace[at].at.as_nanos());
            }
        }
    }
}
