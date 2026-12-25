//! Temporary, never committed: what rule 1 costs the correct system. Each seed once as it is and
//! once with the old leader; per run the elections, what was committed, and what the clients got.
use std::collections::BTreeMap;
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{raft, shard};

#[derive(Default, Clone, Debug)]
struct Run {
    leaders: u64,
    first: u64,
    commits: u64,
    returned: u64,
    pending: u64,
    waits: Vec<u64>,
    worst_gap: u64,
    end: u64,
}

fn look(records: &[TraceRecord]) -> Run {
    let mut run = Run::default();
    let zero = records.first().expect("a record").at;
    let at = |r: &TraceRecord| r.at.duration_since(zero).as_micros() as u64;
    let mut commits: BTreeMap<u64, u64> = BTreeMap::new();
    let mut open: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut last = 0;
    for r in records {
        run.end = at(r);
        match &r.event {
            TraceEvent::RaftLeader { .. } => {
                run.leaders += 1;
                if run.first == 0 {
                    run.first = at(r);
                }
            }
            TraceEvent::RaftCommit { range, index, .. } => {
                let of = commits.entry(*range).or_default();
                *of = (*of).max(*index);
            }
            TraceEvent::ClientInvoke { client, seq, .. } => {
                open.insert((*client, *seq), at(r));
            }
            TraceEvent::ClientReturn { client, seq, .. } => {
                if let Some(since) = open.remove(&(*client, *seq)) {
                    run.returned += 1;
                    run.waits.push(at(r) - since);
                    run.worst_gap = run.worst_gap.max(at(r) - last);
                    last = at(r);
                }
            }
            _ => {}
        }
    }
    run.pending = open.len() as u64;
    run.commits = commits.values().sum();
    run
}

fn compare(name: &str, seeds: u64, make: impl Fn(u64, Variants) -> Run + Sync) {
    let all: Mutex<BTreeMap<u64, (Run, Run)>> = Mutex::default();
    let next = std::sync::atomic::AtomicU64::new(0);
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(4, |n| n.get()) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if seed >= seeds {
                        return;
                    }
                    let now = make(seed, Variants::default());
                    let old = make(seed, Variants::of(&[Variant::ConfirmedReadWaitsForSuccess]));
                    all.lock().unwrap().insert(seed, (now, old));
                }
            });
        }
    });
    let all = all.into_inner().unwrap();
    let say = |what: &str, of: &dyn Fn(&Run) -> u64| {
        let (mut now, mut old, mut more, mut less) = (0, 0, 0, 0);
        let (mut worst, mut at) = (0i64, 0);
        for (seed, (n, o)) in &all {
            let (n, o) = (of(n), of(o));
            now += n;
            old += o;
            more += u64::from(n > o);
            less += u64::from(n < o);
            if n as i64 - o as i64 > worst {
                worst = n as i64 - o as i64;
                at = *seed;
            }
        }
        println!("P {name} {what}: now {now} old {old} | more on {more} less on {less} of {} | most more {worst} at seed {at}", all.len());
    };
    say("elections", &|r| r.leaders);
    say("first leader us", &|r| r.first);
    say("commits", &|r| r.commits);
    say("returned", &|r| r.returned);
    say("pending", &|r| r.pending);
    say("sum of waits us", &|r| r.waits.iter().sum());
    say("longest wait us", &|r| r.waits.iter().copied().max().unwrap_or(0));
    say("worst gap us", &|r| r.worst_gap);
    say("end us", &|r| r.end);
    for (which, pick) in [("now", 0), ("old", 1)] {
        let mut waits: Vec<u64> = all
            .values()
            .flat_map(|(n, o)| if pick == 0 { n.waits.clone() } else { o.waits.clone() })
            .collect();
        waits.sort_unstable();
        let p = |share: usize| waits[(waits.len() - 1) * share / 10_000];
        println!("P {name} waits {which}: n {} p50 {} p90 {} p99 {} p99.9 {} p99.99 {} max {}", waits.len(), p(5000), p(9000), p(9900), p(9990), p(9999), p(10_000));
    }
}

#[test]
fn a_shard() {
    compare("shard", 1000, |seed, variants| {
        look(
            shard::run_with(
                seed,
                shard::Schedule::draw(seed),
                variants,
                NodeVariants::correct(),
                RangeVariants::correct(),
            )
            .records(),
        )
    });
}

#[test]
fn b_group() {
    compare("group", 1000, |seed, variants| look(&raft::run(seed, variants).records));
}
