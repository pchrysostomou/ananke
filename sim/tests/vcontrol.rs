//! Verification only, never committed: digests of a run's trace, so that two trees can be
//! compared seed by seed.
//!
//! `VC family seed records rest whole before removals said beside`
//!   rest    every record but `RangeRemoved`, each with its times
//!   whole   every record
//!   before  the records but `RangeRemoved` up to the first switch that a collection's deletion
//!           makes in the run, found by the switch and not by the removal's record
//!   said    what the removals say, each with its node, sorted, without the times
//!   beside  the removals that are not the record right after their own deletion's switch, at its
//!           instant
use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_raft::store::KeyPrefix;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::ranges::held::{self, Case};
use ananke_sim::ranges::left;
use ananke_sim::{install, membership, r#move, quorum, raft, ranges, reseed, shard, split, sweep};

#[derive(Default)]
struct Read {
    line: String,
    /// From a deletion's plan, and from its switch, to its removal's record.
    planned: Vec<Duration>,
    switched: Vec<Duration>,
}

fn read(family: &str, seed: u64, records: &[TraceRecord]) -> Read {
    let mut out = Read::default();
    // (node, manifest) of each deletion's switch planned, and where it was made.
    let mut plans: BTreeMap<(u64, u64), (usize, Vec<(bytes::Bytes, bytes::Bytes)>)> =
        BTreeMap::new();
    let mut switches: BTreeMap<(u64, u64), usize> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        let Some(node) = record.node.map(|node| u64::from(node.get())) else {
            continue;
        };
        match &record.event {
            TraceEvent::SpanInstalled {
                manifest,
                spans,
                added,
                repair: None,
                ..
            } if added.is_empty() => {
                plans.insert((node, *manifest), (at, spans.clone()));
            }
            TraceEvent::CurrentSwitched { manifest } if plans.contains_key(&(node, *manifest)) => {
                switches.entry((node, *manifest)).or_insert(at);
            }
            _ => {}
        }
    }
    let first = switches.values().min().copied();
    let new = DefaultHasher::new;
    let (mut rest, mut whole, mut before) = (new(), new(), 0);
    let (mut kept, mut beside) = (0_usize, 0_usize);
    let mut said: Vec<String> = Vec::new();
    let mut text = String::new();
    for (at, record) in records.iter().enumerate() {
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        whole.write(text.as_bytes());
        if let TraceEvent::RangeRemoved { range, .. } = &record.event {
            let node = u64::from(record.node.expect("a node's").get());
            said.push(format!("{node} {:?}", record.event));
            let raft = KeyPrefix::group(*range).span();
            let own = plans
                .iter()
                .filter(|((of, _), (planned, spans))| {
                    *of == node
                        && *planned < at
                        && spans.iter().any(|(start, _)| *start == raft.start)
                })
                .max_by_key(|(_, (planned, _))| *planned);
            match own {
                Some((key, (planned, _))) => {
                    out.planned
                        .push(record.at.duration_since(records[*planned].at));
                    match switches.get(key) {
                        Some(&made) if made < at => {
                            out.switched
                                .push(record.at.duration_since(records[made].at));
                            if made + 1 != at || records[made].at != record.at {
                                beside += 1;
                            }
                        }
                        _ => beside += 1_000_000,
                    }
                }
                None => beside += 1_000_000,
            }
        } else {
            rest.write(text.as_bytes());
            kept += 1;
        }
        if Some(at) == first {
            before = rest.finish();
        }
    }
    said.sort();
    let mut says = new();
    says.write(said.join("\n").as_bytes());
    out.line = format!(
        "VC {family} {seed} {kept} {:016x} {:016x} {before:016x} {} {:016x} {beside}",
        rest.finish(),
        whole.finish(),
        said.len(),
        says.finish()
    );
    out
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort_unstable();
    match times.last() {
        Some(last) => format!(
            "{} from {:?} to {last:?}, {:?} in the middle",
            times.len(),
            times[0],
            times[times.len() / 2]
        ),
        None => "none".to_owned(),
    }
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all = sweep(count, |seed| read(family, seed, &run(seed)));
    let lines: Vec<&str> = all.iter().map(|one| &one.line[..]).collect();
    println!("{}", lines.join("\n"));
    println!(
        "VT {family}: plan to record: {}; switch to record: {}",
        spread(all.iter().flat_map(|one| one.planned.clone()).collect()),
        spread(all.iter().flat_map(|one| one.switched.clone()).collect())
    );
}

#[test]
fn vc_membership() {
    print("membership", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn vc_move() {
    let range = RangeVariants::correct();
    print("move", 1000, |seed| {
        r#move::crash_stayer(seed, range).records
    });
    print("left", 300, |seed| {
        left::split_after(seed, range)
            .expect("the split is built")
            .records
    });
    for (name, case) in [
        ("held-voter", Case::Voter),
        ("held-non-voter", Case::NonVoter),
        ("held-part", Case::Part),
    ] {
        print(name, 300, |seed| {
            held::beside(seed, case, range)
                .expect("the split is built")
                .records
        });
    }
}

#[test]
fn vc_collection() {
    for shape in Shape::ALL {
        if shape.name().ends_with("in-the-switch") {
            continue;
        }
        print(shape.name(), 1000, |seed| {
            collection::run(seed, shape, RangeVariants::correct()).records
        });
    }
}

#[test]
fn vc_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn vc_node() {
    print("node", 1000, |seed| {
        let (raft, node, range) = (
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        );
        raft::run_on_the_node(seed, raft, node, range).records
    });
}

#[test]
fn vc_others() {
    let node = NodeVariants::correct;
    print("one-group", 300, |seed| {
        raft::run(seed, Variants::default()).records
    });
    print("ranges", 300, |seed| {
        ranges::run(seed, Variants::default(), node())
            .records()
            .to_vec()
    });
    print("split", 300, |seed| {
        split::run(seed, RangeVariants::correct()).records
    });
    print("reseed", 300, |seed| {
        reseed::run(seed, Variants::default(), node()).records
    });
    print("install", 300, |seed| {
        install::run(seed, Variants::default(), node()).records
    });
    print("quorum", 100, |seed| {
        quorum::node_run(seed, Variants::default(), node()).records
    });
}
