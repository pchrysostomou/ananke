//! For a private trial only: the slowest writes after the last heal on the sharded sweep, with the
//! seed, and what became of the range's leaders meanwhile.
use std::time::Duration;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{ranges_as_found, shard, sweep};

fn slowest(name: &str, variants: RangeVariants) {
    let found = sweep(1000, |seed| {
        let report = shard::run_of(seed, Variants::default(), NodeVariants::correct(), variants);
        let checked = &report.checked;
        let live = checked.ranges_with_a_majority_up();
        if !checked.uniform() {
            return Vec::new();
        }
        let mut writes = Vec::new();
        for op in &checked.history.ops {
            let Some(ret) = op.ret else { continue };
            let range = checked.final_range_of(op.op.key());
            if !op.op.is_write() || op.call < checked.last_heal || !live.contains(&range) {
                continue;
            }
            let took: Duration = ret.duration_since(op.call);
            if took < Duration::from_millis(180) {
                continue;
            }
            let near = |at: Instant| at >= op.call && at <= ret;
            let meanwhile: Vec<String> = report
                .records()
                .iter()
                .filter(|record| near(record.at))
                .filter_map(|record| match &record.event {
                    TraceEvent::RaftLeader {
                        server,
                        range,
                        term,
                        ..
                    } => Some(format!(
                        "{:.3} leader of {range} is {server} at term {term}",
                        record.at.as_nanos() as f64 / 1e9
                    )),
                    _ => None,
                })
                .collect();
            writes.push((
                took,
                format!(
                    "seed {seed} client {} seq {} key {:?} range {range:?}: called {:.3} ms after the heal, took {took:?}; {meanwhile:?}",
                    op.process,
                    op.seq,
                    op.op.key(),
                    op.call.duration_since(checked.last_heal).as_secs_f64() * 1e3,
                ),
            ));
        }
        writes
    });
    let mut all: Vec<_> = found.into_iter().flatten().collect();
    all.sort_by(|a, b| b.0.cmp(&a.0));
    println!("SLOWEST {name}: {} writes of 180 ms or more", all.len());
    for (_, one) in all.iter().take(8) {
        println!("SLOWEST {name}: {one}");
    }
}

#[test]
fn slowest_now() {
    slowest("now", RangeVariants::correct());
}

#[test]
fn slowest_before() {
    slowest("before", ranges_as_found(RangeVariants::correct()));
}
