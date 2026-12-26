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
#[ignore]
fn a_tables() {
    table("short", |seed| run_lost_and_behind(seed, RangeVariants::correct()));
    table("long", |seed| run_long(seed, Variants::default()));
    table("uncounted", |seed| run_long(seed, Variants::from(Variant::RefusedNeverCounts)));
}

/// Every seed on which R answers no write to the end: what is said of R once the second copy is there.
#[test]
fn c_unserved() {
    let all = sweep(seeds(), |seed| (run_long(seed, Variants::default()).served().is_none(), seed));
    let none: Vec<u64> = all.into_iter().filter(|one| one.0).map(|one| one.1).collect();
    println!("U unserved on {none:?}");
    for &seed in none.iter().take(2) {
        let run = run_long(seed, Variants::default());
        let start = run.records[run.from].at;
        println!("U seed {seed}: x {} stays {} lost {} right {} leaders {:?} copy {:?}", run.x, run.stays, run.crashed, run.right, run.leaders(), run.second_copy());
        let range = format!("range: {},", run.right);
        let mut by = BTreeMap::<String, (usize, std::time::Duration, std::time::Duration)>::new();
        let mut lines = 0;
        for record in &run.records[run.from..] {
            let at = record.at.duration_since(start);
            let whole = format!("{:?}", record.event);
            if at < std::time::Duration::from_millis(4500) || !whole.contains(&range) {
                continue;
            }
            let node = record.node.map_or(0, |at| u64::from(at.get()));
            let name = whole.split([' ', '{', '(']).next().unwrap_or("").to_string();
            let one = by.entry(format!("n{node} {name}")).or_insert((0, at, at));
            one.0 += 1;
            one.2 = at;
            let kind = ["RaftLeader", "RaftQuorumLost", "RangeCreated", "RaftSnapshot", "RaftCommit", "RaftProposed", "RangeUnheldAnswered"].iter().any(|kind| name.starts_with(kind));
            if kind && one.0 <= 2 && lines < 24 {
                lines += 1;
                println!("U {at:?} n{node} {}", &whole[..whole.len().min(130)]);
            }
        }
        for (name, (count, first, last)) in by {
            println!("U    {name}: {count}, {first:?} to {last:?}");
        }
    }
}
