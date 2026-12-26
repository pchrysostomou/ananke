//! Temporary, never committed. `K`: the stale-cache shape's two clients (`ask_once`, three tries): how many asked and how many were answered.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_raft::core::EXTRA;
use ananke_sim::{shard, sweep};

const SETS: &[(&str, u64)] = &[
    ("as-found", 1 << 38 | 1 << 40),
    ("r382", 1 << 40),
    ("r299", 1 << 38),
    ("now", 0),
];

#[test]
fn asks() {
    let all: Vec<Mutex<BTreeMap<String, u64>>> = SETS.iter().map(|_| Mutex::default()).collect();
    sweep(1_000, |seed| {
        for (at, (_, bits)) in SETS.iter().enumerate() {
            EXTRA.set(*bits);
            let run = shard::run(seed);
            EXTRA.set(0);
            let mut open = BTreeSet::new();
            let mut sums = all[at].lock().unwrap();
            for record in run.records() {
                match &record.event {
                    TraceEvent::ClientInvoke { client, .. }
                        if shard::stale_client(*client).is_some() =>
                    {
                        *sums
                            .entry(format!("{} asked", shard::stale_client(*client).unwrap()))
                            .or_default() += 1;
                        open.insert(*client);
                    }
                    TraceEvent::ClientReturn { client, .. } if open.remove(client) => {
                        *sums
                            .entry(format!(
                                "{} answered",
                                shard::stale_client(*client).unwrap()
                            ))
                            .or_default() += 1;
                    }
                    _ => {}
                }
            }
            *sums.entry("stale reads served".to_owned()).or_default() +=
                shard::stale_reads_served_of(run.records()) as u64;
        }
    });
    for ((set, _), sums) in SETS.iter().zip(&all) {
        println!("K shard {set} {:?}", sums.lock().unwrap());
    }
}
