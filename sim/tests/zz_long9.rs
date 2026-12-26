//! Temporary, never committed: the long shape with the writer that leaves a node without a replica.
use ananke_env::TraceEvent;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::split::placeholder::{Stood, run_long, run_lost_and_behind};
use ananke_sim::{seeds, sweep};
use std::collections::BTreeMap;
use std::time::Duration;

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

/// The seeds that answered no write before, and every one that answers none now.
#[test]
fn b_seeds() {
    for seed in [80, 154] {
        let run = run_long(seed, Variants::default());
        println!("W seed {seed}: x {} stays {} lost {} leaders {:?} copy {:?} offices {} served {:?} check {:?}",
            run.x, run.stays, run.crashed, run.leaders(), run.second_copy(), run.offices(), run.served(), run.check().err());
    }
    let all = sweep(seeds(), |seed| {
        let run = run_long(seed, Variants::default());
        (seed, run.served(), run.leaders().last().map(|one| one.2), run.offices(), run.leaders().len())
    });
    let none: Vec<u64> = all.iter().filter(|one| one.1.is_none()).map(|one| one.0).collect();
    println!("W answers none: {none:?} of {}", all.len());
    let mut late: Vec<_> = all.iter().filter_map(|one| Some((one.1?.checked_sub(one.2?)?, one.0))).collect();
    late.sort_unstable();
    println!("W from the last leader to the first answer: median {:?} most {:?} of {}", late.get(late.len() / 2), late.last(), late.len());
    let mut served: Vec<_> = all.iter().filter_map(|one| Some((one.1?, one.0))).collect();
    served.sort_unstable();
    let tail: Vec<_> = served.iter().rev().take(6).collect();
    println!("W the latest answers: {tail:?}; over 7 s {}", served.iter().filter(|one| one.0 > Duration::from_secs(7)).count());
}
