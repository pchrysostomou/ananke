//! Temporary, never committed: how long R's stream takes, how many offices R has, and what ends one.
use ananke_env::TraceEvent;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::split::placeholder::{Stood, run_long, run_lost_and_behind};
use ananke_sim::{seeds, sweep};
use std::collections::BTreeMap;

fn opened(run: &Stood) -> (usize, usize) {
    let of = |who: u64| run.records[run.from..].iter().filter(|record| matches!(record.event,
        TraceEvent::RaftSnapshotStreams { range, to, .. } if (range, to) == (run.right, who))).count();
    (of(run.x), of(run.crashed))
}

fn table(what: &str, of: impl Fn(u64) -> Stood + Sync) {
    let found = sweep(seeds(), |seed| {
        let run = of(seed);
        (seed, run.check().err(), run.is_behind().err(), run.second_copy(), run.offices(), run.served(), opened(&run), run.leaders().len())
    });
    let mut by = BTreeMap::<(usize, usize), usize>::new();
    for one in &found {
        *by.entry((one.4, one.3.map_or(99, |copy| copy.1))).or_default() += 1;
    }
    let mut streams: Vec<_> = found.iter().filter_map(|one| one.3.map(|copy| copy.0)).collect();
    streams.sort_unstable();
    let mut served: Vec<_> = found.iter().filter_map(|one| one.5).collect();
    served.sort_unstable();
    println!("Q {what}: {} seeds; (offices before served, offices inside the stream of the second copy) {by:?}", found.len());
    println!("Q {what}: stream least {:?} median {:?} most {:?} of {}; served median {:?} most {:?} of {}", streams.first(), streams.get(streams.len() / 2), streams.last(), streams.len(), served.get(served.len() / 2), served.last(), served.len());
    println!("Q {what}: checks red {}, not behind {}; streams opened to x, to the lost: most {:?}, {:?}; leaders in the whole run at most {:?}", found.iter().filter(|one| one.1.is_some()).count(), found.iter().filter(|one| one.2.is_some()).count(), found.iter().map(|one| one.6.0).max(), found.iter().map(|one| one.6.1).max(), found.iter().map(|one| one.7).max());
    for one in found.iter().filter(|one| one.1.is_some() || one.2.is_some()).take(2).chain(found.iter().filter(|one| one.4 > 2).take(2)).chain(found.iter().take(2)) {
        let line = format!("{one:?}");
        println!("Q {what}: {}", &line[..line.len().min(260)]);
    }
}

#[test]
fn a_tables() {
    table("short", |seed| run_lost_and_behind(seed, RangeVariants::correct()));
    table("long", |seed| run_long(seed, Variants::default()));
    table("uncounted", |seed| run_long(seed, Variants::from(Variant::RefusedNeverCounts)));
}

/// The seed with the most offices: what R's leader, the streams and the followers say, chunks counted.
#[test]
fn b_story() {
    let most = sweep(seeds().min(100), |seed| (run_long(seed, Variants::default()).offices(), seed));
    let (_, seed) = most.into_iter().max().expect("some");
    let run = run_long(seed, Variants::default());
    let start = run.records[run.from].at;
    println!("T seed {seed}: x {} stays {} lost {} right {} leaders {:?} served {:?}", run.x, run.stays, run.crashed, run.right, run.leaders(), run.served());
    let range = format!("range: {},", run.right);
    let mut lines = 0;
    for record in &run.records[run.from..] {
        let whole = format!("{:?}", record.event);
        let kind = ["RaftLeader", "RaftSnapshot", "RaftQuorumLost", "RangeCreated", "RaftSnapshotStreams", "RangeReplicaCreated", "RaftFenced"].iter().any(|kind| whole.starts_with(kind));
        if !kind || !whole.contains(&range) || lines > 40 {
            continue;
        }
        lines += 1;
        println!("T {:?} n{} {}", record.at.duration_since(start), record.node.map_or(0, |at| u64::from(at.get())), &whole[..whole.len().min(140)]);
    }
}
