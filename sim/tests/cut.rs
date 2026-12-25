//! Never committed: the sharded sweep with no server that stands still. For every install that
//! held its range past the timer check's bound, the check on the same trace cut just before the
//! install's switch, with the crash of that node there: the trace of the run in which the node
//! crashes at that instant.
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{seeds, shard, sweep};

fn cuts(from: u64, count: u64) {
    let runs = sweep(count, |step| {
        let seed = from + step;
        let mut run = shard::run_of(seed, Variants::correct(), NodeVariants::correct(), RangeVariants::correct());
        let whole = run.checked.timers_fire_trial();
        let holds: Vec<TraceRecord> = run
            .records()
            .iter()
            .filter(|r| matches!(r.event, TraceEvent::RaftSnapshot { taken: false, .. }) && r.at.duration_since(r.decided) > Duration::from_millis(400))
            .cloned()
            .collect();
        let mut out = Vec::new();
        for hold in holds.iter().rev() {
            let TraceEvent::RaftSnapshot { server, range, .. } = hold.event else { continue };
            let records = &mut run.checked.records;
            let end = records.iter().position(|r| r.at >= hold.at).unwrap_or(records.len());
            records.truncate(end);
            let (Some(node), Some(mut last)) = (hold.node, records.last().cloned()) else { continue };
            last.event = TraceEvent::NodeCrashed { node };
            last.node = Some(node);
            last.decided = last.at;
            records.push(last);
            let verdict = run.checked.timers_fire_trial();
            run.checked.records.pop();
            let named = format!("server {server}'s replica of range {range} ");
            out.push((server, range, hold.decided, hold.at, verdict.err().filter(|why| why.contains(&named))));
        }
        (seed, whole, holds.len(), out)
    });
    let (mut holds, mut fail) = (0, 0);
    for (seed, whole, n, cuts) in &runs {
        if let Err(why) = whole {
            println!("WHOLE|{seed}|{why:.300}");
        }
        holds += n;
        for (server, range, decided, at, why) in cuts {
            if let Some(why) = why {
                fail += 1;
                println!("CUT|{seed}|s{server} r{range}|held {decided:?} to {at:?}|{why:.260}");
            }
        }
    }
    println!("CUTS|from {from}|{count} runs|{holds} holds past 400 ms|{fail} of them fail the check if their node crashes just before the switch");
}

#[test]
fn cut_0() {
    cuts(0, seeds());
}
#[test]
fn cut_1() {
    cuts(1_000, seeds());
}
