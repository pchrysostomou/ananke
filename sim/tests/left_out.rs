//! Temporary, never committed: the scenarios of whole servers that change voters and lose a store
//! and that the digests leave out: a digest of each run, and what a change met there (D-212).
use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, TraceEvent};
use ananke_shard::variant::NodeVariants;
use ananke_sim::ranges::placeholder::{self, Arm};
use ananke_sim::{install, sweep};

#[derive(Clone, Debug)]
struct Change {
    voters: Vec<u64>,
    accepted: Instant,
    /// The arriving servers' fences: the follower, the index, and whether it is committed.
    fences: Vec<(u64, u64, bool)>,
    joint: Option<Instant>,
    /// Fences of arriving servers that were open when the joint entry went in.
    open: usize,
    /// Arriving servers of the joint entry with a fence.
    fenced: usize,
}

fn measure(records: &[TraceRecord]) -> Vec<Change> {
    let mut all: Vec<Change> = Vec::new();
    // The change under way at a leader: range, server, term.
    let mut under_way: BTreeMap<(u64, u64, u64), usize> = BTreeMap::new();
    // Which server a node is, from the elections it won.
    let mut servers: BTreeMap<_, u64> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftLeader { server, .. } => {
                servers.insert(record.node, *server);
            }
            TraceEvent::RaftChangeAccepted {
                range,
                voters,
                term,
                ..
            } => {
                let server = servers[&record.node];
                under_way.insert((*range, server, *term), all.len());
                all.push(Change {
                    voters: voters.clone(),
                    accepted: record.decided,
                    fences: Vec::new(),
                    joint: None,
                    open: 0,
                    fenced: 0,
                });
            }
            TraceEvent::RaftFenced {
                server,
                range,
                term,
                follower,
                index,
            } => {
                if let Some(&i) = under_way.get(&(*range, *server, *term))
                    && all[i].joint.is_none()
                    && all[i].voters.contains(follower)
                {
                    all[i].fences.push((*follower, *index, false));
                }
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                if let Some(&i) = under_way.get(&(*range, *server, *term)) {
                    for fence in &mut all[i].fences {
                        fence.2 |= *index >= fence.1;
                    }
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                old,
                new,
                joint: true,
                ..
            } => {
                let change = under_way
                    .range((*range, *server, 0)..=(*range, *server, u64::MAX))
                    .next_back()
                    .map(|(_, &i)| i);
                if let Some(i) = change
                    && all[i].joint.is_none()
                    && all[i].voters == *new
                {
                    let mine: Vec<_> = all[i]
                        .fences
                        .iter()
                        .filter(|(follower, _, _)| !old.contains(follower))
                        .copied()
                        .collect();
                    all[i].fenced = mine.len();
                    all[i].open = mine.iter().filter(|(_, _, committed)| !committed).count();
                    all[i].joint = Some(record.decided);
                }
            }
            _ => {}
        }
    }
    all
}

fn line(family: &str, seed: u64, records: &[TraceRecord]) -> String {
    let mut hasher = DefaultHasher::new();
    let mut text = String::new();
    for record in records {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        hasher.write(text.as_bytes());
    }
    format!(
        "DIGEST {family} {seed} {:016x} {}",
        hasher.finish(),
        records.len()
    )
}

/// The arriving servers that a leader fenced before the joint entry of their change, if there was
/// one, and the servers a leader fenced at all.
fn say(family: &str, runs: &[(String, Vec<Change>, usize, usize)]) {
    for (digest, ..) in runs {
        println!("{digest}");
    }
    let all: Vec<&Change> = runs.iter().flat_map(|run| &run.1).collect();
    println!(
        "CHANGES {family}: {} seeds, {} changes accepted, {} with a joint entry, {} of these with a \
         fenced server among the arriving, {} with its fence open at the joint entry; {} without a \
         joint entry, {} of them with a fence; {} stores refused, {} fences",
        runs.len(),
        all.len(),
        all.iter().filter(|c| c.joint.is_some()).count(),
        all.iter().filter(|c| c.fenced > 0).count(),
        all.iter().filter(|c| c.open > 0).count(),
        all.iter().filter(|c| c.joint.is_none()).count(),
        all.iter()
            .filter(|c| c.joint.is_none() && !c.fences.is_empty())
            .count(),
        runs.iter().map(|run| run.2).sum::<usize>(),
        runs.iter().map(|run| run.3).sum::<usize>(),
    );
}

fn run(family: &str, seed: u64, records: &[TraceRecord]) -> (String, Vec<Change>, usize, usize) {
    let count = |of: fn(&TraceEvent) -> bool| records.iter().filter(|r| of(&r.event)).count();
    (
        line(family, seed, records),
        measure(records),
        count(|event| matches!(event, TraceEvent::RaftRefused { .. })),
        count(|event| matches!(event, TraceEvent::RaftFenced { .. })),
    )
}

#[test]
fn the_runs_the_digests_leave_out() {
    let joiners = sweep(200, |seed| {
        let report = install::run_joiner_reseed(seed);
        (report.voter_of.len(), run("joiner", seed, &report.records))
    });
    let mut voter_of: BTreeMap<usize, usize> = BTreeMap::new();
    for (ranges, _) in &joiners {
        *voter_of.entry(*ranges).or_default() += 1;
    }
    println!("JOINER voter of so many user ranges at the loss, on so many seeds: {voter_of:?}");
    say(
        "joiner",
        &joiners.into_iter().map(|(_, run)| run).collect::<Vec<_>>(),
    );
    let node = NodeVariants::correct;
    let lost = sweep(200, |seed| {
        let report = placeholder::lost_voter(seed, node()).expect("the run comes about");
        run("lost-voter", seed, &report.records)
    });
    say("lost-voter", &lost);
    let streams = sweep(200, |seed| {
        let report = placeholder::three_streams(seed, node()).expect("the run comes about");
        run("three-streams", seed, &report.records)
    });
    say("three-streams", &streams);
    let cut = sweep(200, |seed| {
        let report = placeholder::cut(seed, Arm::Correct).expect("the run comes about");
        run("placeholder-cut", seed, &report.records)
    });
    say("placeholder-cut", &cut);
}
