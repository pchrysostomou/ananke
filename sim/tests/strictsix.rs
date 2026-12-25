//! Trial only.
use ananke_env::TraceEvent;
use ananke_sim::returning::{self, Ended, Rules};
use ananke_sim::sweep;

/// Where a leader's joint entry named a learner that the strict question alone fails: how it went.
fn tell(kind: &str, seed: u64, still: bool) {
    let (trace, voters, ended) = returning::trace_of(seed, Rules::CORRECT, still);
    let mut strict = ananke_raft::invariants::Checker::for_membership(voters, ananke_raft::core::RaftConfig::default().election_ticks.0);
    let mut joint = None;
    for (at, one) in ananke_sim::traced(&trace).enumerate() {
        strict.push(one);
        if strict.incoming_voters().is_err() {
            joint = Some(at);
            break;
        }
    }
    let Some(joint) = joint else {
        println!("W|{kind}|{seed}|passes");
        return;
    };
    let of = |at: usize| u64::from(trace[at].node.unwrap().get());
    let leader = of(joint);
    let TraceEvent::RaftConfig { ref new, ref old, .. } = trace[joint].event else { panic!("not a joint entry") };
    let news: Vec<u64> = new.iter().copied().filter(|id| !old.contains(id)).collect();
    // The leader's silence before the records that end in the joint entry: the longest gap between two of its records since the change.
    let begun = (0..joint).rev().find(|at| of(*at) == leader && matches!(trace[*at].event, TraceEvent::RaftChangeAccepted { .. })).unwrap();
    let own: Vec<usize> = (begun..=joint).filter(|at| of(*at) == leader).collect();
    let gap = own.windows(2).max_by_key(|w| w[1] - w[0]).unwrap();
    println!("W|{kind}|{seed}|{}|{:?}", strict.incoming_voters().unwrap_err(), ended.counted);
    println!("W|{kind}|{seed}|change at {begun}, joint at {joint}, new {news:?}, leader {leader} silent from {} to {}; stops by the aim {:?}", gap[0], gap[1], ended.stops);
    for at in begun..=joint {
        let node = of(at);
        let said: String = format!("{:?}", trace[at].event).chars().take(200).collect();
        if (news.contains(&node) && ["RangeRemoved", "RangeCreated", "RaftTruncate", "NodeCrashed", "RaftRefused", "RangesRestated"].iter().any(|k| said.starts_with(k)))
            || (node == leader && ["RaftProgressReset", "RaftLearnerRound", "RaftMatchStarted", "NodeCrashed"].iter().any(|k| said.starts_with(k)))
        {
            println!("W|{kind}|{seed}|{at}|{node}|{said}");
        }
    }
}

#[test]
fn six() {
    for seed in [44_239, 127_074, 209_511, 352_997, 407_752, 415_379] {
        tell("aimed", seed, true);
    }
}

#[test]
fn plain() {
    let var = |name: &str| std::env::var(name).unwrap().parse::<u64>().unwrap();
    let (from, to) = (var("SCAN_FROM"), var("SCAN_TO"));
    let ended: Vec<(u64, Ended)> = sweep(to - from, |i| (from + i, returning::walk(from + i, Rules::CORRECT)));
    let new = ended.iter().filter(|(_, w)| w.forms[0].is_some()).count();
    let alone: Vec<u64> = ended.iter().filter(|(_, w)| w.forms[0].is_none() && w.forms[1].is_some()).map(|(at, _)| *at).collect();
    let judged: usize = ended.iter().map(|(_, w)| w.counted.judged.voters).sum();
    let gone_on: usize = ended.iter().map(|(_, w)| w.counted.judged.gone_on).sum();
    println!("W|plain|{from}..{to}|judged {judged}, gone on {gone_on}|new {new}|strict alone {}: {alone:?}", alone.len());
    for seed in alone.into_iter().take(10) {
        tell("plain", seed, false);
    }
}
