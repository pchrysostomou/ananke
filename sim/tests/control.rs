//! Temporary, never committed: what the trace of a removal at its switch leaves as it was.
//!
//! In the branch's tree a node traces every removal twice: at the switch, as D-167 says, and once
//! more where the base traced it. A driver that acts on the record acts on the second. So a run of
//! the branch is the base's run, record for record, once the first of each two is left out, and
//! `CONTROL family seed whole records removals cut said` has the same numbers in both trees but
//! for `cut`: a hash of the text of every such record, how many there are, how many removals,
//! the removals of which a crash cut the second record, and a hash of what the first ones say.
use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::Hasher as _;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, TraceEvent};
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::collection::{self, Shape};
use ananke_sim::raft::Cluster;
use ananke_sim::{install, membership, r#move, quorum, raft, ranges, reseed, shard, split, sweep};

/// Whether this tree is the branch's.
const TWICE: bool = false;
/// What the driver of the collector's shapes finds in place of a removal at its switch.
const HIDDEN: &str = "at the switch: ";

#[derive(Default)]
struct Of {
    line: String,
    /// From a removal's switch to where the base traced it.
    delays: Vec<Duration>,
    /// From the first commit of the change that a collected replica had applied to its removal.
    after_commit: Vec<Duration>,
    /// Removals whose record is not the one after its switch, of the same instant.
    beside: usize,
}

fn read(family: &str, seed: u64, records: &[TraceRecord]) -> Of {
    let mut of = Of::default();
    let (mut whole, mut said) = (DefaultHasher::new(), DefaultHasher::new());
    let (mut text, mut kept, mut removals, mut seconds) = (String::new(), 0, 0, 0);
    let mut first: BTreeMap<(Option<NodeId>, String), Instant> = BTreeMap::new();
    let mut last: BTreeMap<Option<NodeId>, (bool, Instant)> = BTreeMap::new();
    let mut stated: BTreeMap<(Option<NodeId>, u64), (u64, Vec<u64>)> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        let says = match &record.event {
            TraceEvent::RangeRemoved { .. } => Some(format!("{:?}", record.event)),
            TraceEvent::FsyncLost { path } => {
                let path = path.to_str().expect("a text");
                path.strip_prefix(HIDDEN).map(str::to_owned)
            }
            _ => None,
        };
        let mut hide = false;
        if let Some(says) = says {
            let key = (record.node, says);
            if let Some(began) = first.get(&key) {
                seconds += 1;
                of.delays.push(record.at.duration_since(*began));
            } else {
                hide = TWICE;
                removals += 1;
                said.write(key.1.as_bytes());
                if last.get(&record.node) != Some(&(true, record.at)) {
                    of.beside += 1;
                }
                let range = key.1.split_once("range: ").expect("names a range").1;
                let range: u64 = range.split_once(',').expect("a field ends").0.parse().expect("a number");
                if let Some((index, voters)) = stated.get(&(record.node, range))
                    && !voters.contains(&u64::from(record.node.expect("a node's").get()))
                {
                    let committed = records[..at].iter().find(|r| {
                        matches!(r.event, TraceEvent::RaftCommit { range: g, index: through, .. }
                            if g == range && through >= *index)
                    });
                    if let Some(committed) = committed {
                        of.after_commit.push(record.at.duration_since(committed.at));
                    }
                }
                first.insert(key, record.at);
            }
        }
        if let TraceEvent::RangeDescriptor { range, index, voters, .. } = &record.event {
            stated.insert((record.node, *range), (*index, voters.clone()));
        }
        last.insert(record.node, (matches!(record.event, TraceEvent::CurrentSwitched { .. }), record.at));
        if hide {
            continue;
        }
        kept += 1;
        text.clear();
        write!(text, "{record:?}").expect("a string takes it");
        whole.write(text.as_bytes());
    }
    let cut = if TWICE { removals - seconds } else { 0 };
    of.line = format!(
        "CONTROL {family} {seed} {:016x} {kept} {removals} {cut} {:016x}",
        whole.finish(),
        said.finish()
    );
    of
}

fn spread(mut times: Vec<Duration>) -> String {
    times.sort_unstable();
    match times.last() {
        Some(last) => format!(
            "{} from {:?} to {last:?}, {:?} at the median",
            times.len(),
            times[0],
            times[times.len() / 2]
        ),
        None => "none".to_owned(),
    }
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all = sweep(count, |seed| read(family, seed, &run(seed)));
    let lines: Vec<&str> = all.iter().map(|of| &of.line[..]).collect();
    println!("{}", lines.join("\n"));
    let of = |of: fn(&Of) -> &[Duration], seeds: usize| {
        spread(all.iter().take(seeds).flat_map(|one| of(one).to_vec()).collect())
    };
    println!(
        "TIMES {family}: from the switch to where the base traces the removal: {}",
        of(|of| &of.delays, all.len())
    );
    println!(
        "TIMES {family}: from the first commit of the applied change to the removal: {}; on seeds 0 to 19: {}",
        of(|of| &of.after_commit, all.len()),
        of(|of| &of.after_commit, 20)
    );
    println!(
        "TIMES {family}: removals that do not follow their switch at its instant: {}",
        all.iter().map(|of| of.beside).sum::<usize>()
    );
}

#[test]
fn control_membership() {
    print("membership", 1000, |seed| {
        membership::run_on(Cluster::Node, seed, Variants::default()).records
    });
}

#[test]
fn control_move() {
    print("move", 1000, |seed| {
        r#move::crash_stayer(seed, RangeVariants::correct()).records
    });
}

#[test]
fn control_collection() {
    for shape in Shape::ALL {
        print(shape.name(), 1000, |seed| {
            collection::run(seed, shape, RangeVariants::correct()).records
        });
    }
}

#[test]
fn control_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn control_node() {
    print("node", 1000, |seed| {
        let (raft, node, range) = (Variants::default(), NodeVariants::correct(), RangeVariants::correct());
        raft::run_on_the_node(seed, raft, node, range).records
    });
}

#[test]
fn control_others() {
    let node = NodeVariants::correct;
    print("one-group", 1000, |seed| raft::run(seed, Variants::default()).records);
    print("ranges", 1000, |seed| {
        ranges::run(seed, Variants::default(), node()).records().to_vec()
    });
    print("split", 1000, |seed| split::run(seed, RangeVariants::correct()).records);
    print("reseed", 1000, |seed| reseed::run(seed, Variants::default(), node()).records);
    print("install", 1000, |seed| install::run(seed, Variants::default(), node()).records);
    print("quorum", 300, |seed| quorum::node_run(seed, Variants::default(), node()).records);
}
