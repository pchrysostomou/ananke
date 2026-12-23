//! Temporary, never committed: the two checks that the membership sweep on the node now asks,
//! on the seeds past the first thousand that the nightly runs.
use std::collections::BTreeMap;

use ananke_env::Instant;
use ananke_env::TraceEvent;
use ananke_raft::core::Variants;
use ananke_sim::raft::{Cluster, Judged};
use ananke_sim::{membership, sweep};

/// One seed: what the checks said, and each hold that no removal ended, with how long it was.
fn asked(seed: u64) -> (Result<Judged, String>, Vec<String>) {
    let run = membership::run_on(Cluster::Node, seed, Variants::default());
    let checked = run.check().and_then(|()| run.judged());
    let mut open: BTreeMap<(u64, u64), Instant> = BTreeMap::new();
    let mut odd = Vec::new();
    let mut end = Instant::ZERO;
    for record in &run.records {
        end = record.at;
        let node = record.node.map_or(0, |node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RangeCollectionHeld { server, range } => {
                open.insert((*server, *range), record.at);
            }
            TraceEvent::RangeCollectionReleased { server, range } => {
                let since = open.remove(&(*server, *range));
                odd.push(format!("seed {seed}: server {server} let range {range} go at {end:?}, held since {since:?}"));
            }
            TraceEvent::RangeRemoved { range, .. } => {
                open.remove(&(node, *range));
            }
            _ => {}
        }
    }
    for ((server, range), since) in open {
        odd.push(format!("seed {seed}: server {server} still holds range {range} at the end, {end:?}, since {since:?}"));
    }
    (checked, odd)
}

fn thousand_from(first: u64) {
    let rows = sweep(1_000, |offset| asked(first + offset));
    let mut all = Judged::default();
    let mut failed = 0;
    for (checked, odd) in rows {
        for line in odd {
            println!("NIGHT {line}");
        }
        match checked {
            Ok(judged) => all.add(judged),
            Err(why) => {
                failed += 1;
                println!("NIGHT FAILS {why}");
            }
        }
    }
    println!("NIGHT seeds {first} to {}: {failed} fail; {all}", first + 999);
    assert_eq!(failed, 0);
}

macro_rules! thousands {
    ($($name:ident $first:literal,)*) => {$(
        #[test]
        fn $name() {
            thousand_from($first);
        }
    )*};
}

thousands! {
    zz_from_1000 1_000,
    zz_from_2000 2_000,
    zz_from_3000 3_000,
    zz_from_4000 4_000,
    zz_from_5000 5_000,
    zz_from_6000 6_000,
    zz_from_7000 7_000,
    zz_from_8000 8_000,
    zz_from_9000 9_000,
}
