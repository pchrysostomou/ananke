//! Temporary, never committed: what a leader that asked a server to take over (`RaftTransfer`) does with that server's vote request, and who
//! leads next. `H family set ...`: one line for each family and set.
use std::collections::BTreeMap;
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{EXTRA, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, shard, sweep};

const SETS: &[(&str, u64)] = &[("as-found", 1 << 38 | 1 << 40), ("now", 0)];
const SEEDS: u64 = 1_000;

#[derive(Default, Clone)]
struct Open {
    from: u64,
    to: u64,
    vote: Option<bool>,
    down: Option<u64>,
    led: Option<(u64, u64)>,
}

#[derive(Default, Debug)]
struct Sums {
    /// By the old leader's vote: how many, the time without a leader in microseconds and of how many, the old one again, the asked one next.
    ended: BTreeMap<&'static str, (u64, u64, u64, u64, u64)>,
    stayed: u64,
    begun: u64,
    not_replaced: u64,
    returns: u64,
    proposed: u64,
}

fn close(open: Open, sums: &mut Sums) {
    if open.down.is_none() && open.led.is_none() {
        sums.stayed += 1;
        return;
    }
    let row = sums
        .ended
        .entry(match open.vote {
            Some(true) => "given",
            Some(false) => "refused",
            None => "not asked",
        })
        .or_default();
    row.0 += 1;
    if let (Some(down), Some((_, at))) = (open.down, open.led) {
        row.1 += at.saturating_sub(down);
        row.2 += 1;
    }
    row.3 += u64::from(open.led.is_some_and(|(who, _)| who == open.from));
    row.4 += u64::from(open.led.is_some_and(|(who, _)| who == open.to));
}

fn count(records: &[TraceRecord], sums: &mut Sums) {
    let mut open: BTreeMap<u64, Open> = BTreeMap::new();
    for record in records {
        let at = record.at.duration_since(ananke_env::Instant::ZERO).as_micros() as u64;
        match &record.event {
            TraceEvent::RaftTransfer { server, range, to } => {
                let same = open.get(range).is_some_and(|o| o.from == *server && o.to == *to && o.down.is_none() && o.led.is_none());
                if !same {
                    let next = Open { from: *server, to: *to, ..Open::default() };
                    if let Some(old) = open.insert(*range, next) {
                        close(old, sums);
                    }
                }
            }
            TraceEvent::RaftHandOver { .. } => sums.begun += 1,
            TraceEvent::RaftHandOverEnded { .. } => sums.not_replaced += 1,
            TraceEvent::RaftVote { server, range, candidate, granted, pre: false, .. } => {
                if let Some(o) = open.get_mut(range)
                    && o.from == *server
                    && o.to == *candidate
                    && o.vote.is_none()
                {
                    o.vote = Some(*granted);
                }
            }
            TraceEvent::RaftTerm { server, range, role, .. } if *role != "leader" => {
                if let Some(o) = open.get_mut(range)
                    && o.from == *server
                    && o.down.is_none()
                {
                    o.down = Some(at);
                }
            }
            TraceEvent::RaftLeader { server, range, .. } => {
                if let Some(o) = open.get_mut(range)
                    && o.led.is_none()
                {
                    o.led = Some((*server, at));
                }
            }
            TraceEvent::RaftProposed { .. } => sums.proposed += 1,
            TraceEvent::ClientReturn { .. } => sums.returns += 1,
            _ => {}
        }
    }
    for (_, left) in open {
        close(left, sums);
    }
}

fn family(name: &str, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all: Vec<Mutex<Sums>> = SETS.iter().map(|_| Mutex::new(Sums::default())).collect();
    sweep(SEEDS, |seed| {
        for (at, (_, bits)) in SETS.iter().enumerate() {
            EXTRA.set(*bits);
            let records = run(seed);
            EXTRA.set(0);
            count(&records, &mut all[at].lock().unwrap());
        }
    });
    for ((set, _), sums) in SETS.iter().zip(&all) {
        println!("H {name} {set} {:?}", sums.lock().unwrap());
    }
}

fn correct() -> Variants {
    Variants::correct()
}

#[test]
fn groups() {
    family("raft", |seed| raft::run(seed, correct()).records);
    family("membership-1", |seed| membership::run(seed, correct()).records);
    family("membership", |seed| membership::run_on(Cluster::Node, seed, correct()).records);
}

#[test]
fn nodes() {
    family("node", |seed| raft::run_on_the_node(seed, correct(), NodeVariants::correct(), RangeVariants::correct()).records);
    family("shard", |seed| shard::run(seed).records().to_vec());
}
