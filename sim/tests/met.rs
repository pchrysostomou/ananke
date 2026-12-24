//! Temporary, never committed: the seeds on which a job and an install of one range met, on the
//! correct node and with the hold and the table as they were before D-220.
use std::collections::{BTreeMap, BTreeSet};

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{raft, shard, sweep};

const SHARD: &[u64] = &[1037, 1321, 3453, 3875, 8691, 9207];
const NODE: &[u64] = &[];

fn ms(at: ananke_env::Instant) -> f64 {
    at.as_nanos() as f64 / 1e6
}

/// What the run says of each install that has an entry inside it, or that left something else than
/// its take held, and of each wait.
fn told(name: &str, seed: u64, records: &[TraceRecord], wrong: Option<String>) -> String {
    let mut out = format!("RUN {name} {seed}: {} records; check: {}\n", records.len(), wrong.map_or("passes".to_owned(), |why| why.chars().take(700).collect()));
    let mut takes: BTreeMap<(u64, u64), (u64, u64)> = BTreeMap::new();
    let mut state: BTreeMap<(u64, u64, u64), (u64, u64)> = BTreeMap::new();
    let mut taken = BTreeSet::new();
    let mut applies: BTreeMap<(u64, u64), Vec<(u64, f64, f64)>> = BTreeMap::new();
    let mut last: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut installs = 0;
    for (place, record) in records.iter().enumerate() {
        match record.event {
            TraceEvent::NodeCrashed { node } => {
                last.retain(|(server, _), _| *server != u64::from(node.get()));
            }
            TraceEvent::RaftSnapshotState { server, range, last_index, user_keys, user_digest, .. } => {
                if taken.remove(&(server, range, last_index)) {
                    takes.insert((range, last_index), (user_keys, user_digest));
                } else {
                    state.insert((server, range, last_index), (user_keys, user_digest));
                }
            }
            TraceEvent::RaftSnapshot { server, range, last_index, taken: true, .. } => {
                taken.insert((server, range, last_index));
            }
            TraceEvent::RaftApply { server, range, index, .. } => {
                applies.entry((server, range)).or_default().push((index, ms(record.decided), ms(record.at)));
                if let Some(before) = last.insert((server, range), index) && index <= before {
                    out += &format!("  TWICE server {server} range {range}: {index} after {before} at {:.3}\n", ms(record.at));
                }
            }
            TraceEvent::RaftSnapshot { server, range, last_index, taken: false, .. } => {
                let Some(state) = state.remove(&(server, range, last_index)) else { continue };
                installs += 1;
                let (hold, at) = (ms(record.decided), ms(record.at));
                let inside: Vec<_> = applies.get(&(server, range)).into_iter().flatten()
                    .filter(|(_, _, durable)| *durable > hold && *durable <= at)
                    .collect();
                let take = takes.get(&(range, last_index));
                let differs = take.is_some_and(|take| *take != state);
                if !inside.is_empty() || differs {
                    out += &format!("  INSTALL server {server} range {range} at {last_index}, held {hold:.3}, read back {at:.3}: {state:?}, its take {take:?}{}; entries inside {inside:?}\n", if differs { " DIFFERS" } else { "" });
                }
            }
            TraceEvent::RaftSwitchWaited { server, range, install } => {
                out += &format!("  WAITED server {server} range {range} {} {:.3} to {:.3}\n", if install { "install" } else { "job" }, ms(record.decided), ms(record.at));
                let end = ms(record.at);
                for next in records[place + 1..].iter().take_while(|next| ms(next.at) < end + 40.0) {
                    let of = |s: u64, r: u64| s == server && r == range;
                    let here = match &next.event {
                        TraceEvent::RaftApply { server: s, range: r, .. }
                        | TraceEvent::RaftSnapshot { server: s, range: r, .. }
                        | TraceEvent::RaftSnapshotState { server: s, range: r, .. } => of(*s, *r),
                        TraceEvent::RangeSplit { range: r, .. } | TraceEvent::RangeCreated { range: r, .. } | TraceEvent::RangeDescriptor { range: r, .. } => {
                            next.node.is_some_and(|n| of(u64::from(n.get()), *r))
                        }
                        _ => false,
                    };
                    if here {
                        out += &format!("    then {:.3} {:.3} {:?}\n", ms(next.decided), ms(next.at), next.event).chars().take(420).collect::<String>();
                        out += "\n";
                    }
                }
            }
            _ => {}
        }
    }
    out += &format!("  {installs} installs with a read-back\n");
    out
}

fn nodes() -> [(&'static str, NodeVariants); 3] {
    [
        ("correct", NodeVariants::correct()),
        ("as before D-220", NodeVariants::of(&[NodeVariant::JobsRunInsideTheSwitch])),
        ("no hold at all", NodeVariants::of(&[NodeVariant::SplitAppliesInsideTheSwitch])),
    ]
}

#[test]
fn met_on_the_sharded_sweep() {
    for (name, node) in nodes() {
        let all = sweep(SHARD.len() as u64, |at| {
            let seed = SHARD[at as usize];
            let report = shard::run_with(seed, shard::Schedule::draw(seed), Variants::default(), node, RangeVariants::correct());
            told(name, seed, report.records(), report.check().err().map(|e| format!("{e:?}")))
        });
        all.iter().for_each(|text| print!("{text}"));
    }
}

#[test]
fn met_on_the_node_sweep() {
    for (name, node) in nodes() {
        let all = sweep(NODE.len() as u64, |at| {
            let seed = NODE[at as usize];
            let report = raft::run_on_the_node(seed, Variants::default(), node, RangeVariants::correct());
            told(name, seed, &report.records, report.check().err().map(|e| format!("{e:?}")))
        });
        all.iter().for_each(|text| print!("{text}"));
    }
}
