//! Temporary, never committed. `E`: each vote request that the old leader refused to the server it had asked, before the hand-over's time was up, and why.
//! `T`: the range's trace around some of them. `B`: what became of the hand-overs whose server was behind when they were asked for.
use std::collections::BTreeMap;
use std::sync::Mutex;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{ASKS, EXTRA, Variants, WHY};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, raft, shard, sweep};

const SETS: &[(&str, u64)] = &[("as-found", 1 << 38 | 1 << 40), ("now", 0)];
const SEEDS: u64 = 1_000;
type Key = (u64, u64);

#[derive(Default, Clone)]
struct Open {
    from: u64,
    to: u64,
    at: u64,
    voted: bool,
    over: bool,
    down: bool,
    led: bool,
    /// Ticks from the asking to the request, for a server that was behind then.
    waited: Option<u64>,
}

struct Early {
    seed: u64,
    range: u64,
    from: u64,
    to: u64,
    asked: u64,
    at: u64,
    why: String,
    trace: Vec<String>,
}

#[derive(Default)]
struct All {
    counts: BTreeMap<String, u64>,
    early: Vec<Early>,
}

fn micros(record: &TraceRecord) -> u64 {
    record
        .at
        .duration_since(ananke_env::Instant::ZERO)
        .as_micros() as u64
}

fn add(all: &mut All, what: &str) {
    *all.counts.entry(what.to_owned()).or_default() += 1;
}

/// The hand-overs that ended their leader's office, by how long the request waited for the server.
fn close(open: &Open, all: &mut All) {
    if !open.down && !open.led {
        return add(all, "the leader stayed");
    }
    add(
        all,
        match open.waited {
            None => "office ended, asked at once",
            Some(0..=10) => "office ended, asked within the time",
            Some(_) => "office ended, asked later than the time",
        },
    );
}

fn part(records: &[TraceRecord], range: u64, from: u64, to: u64) -> Vec<String> {
    let of = [format!("range: {range},"), format!("range: {range} }}")];
    records
        .iter()
        .filter(|r| (from..=to).contains(&micros(r)))
        .map(|r| (micros(r), format!("{:?}", r.event)))
        .filter(|(_, e)| e.starts_with("Raft") && of.iter().any(|o| e.contains(o.as_str())))
        .map(|(at, e)| format!("{at} {}", &e[..e.len().min(210)]))
        .collect()
}

fn count(seed: u64, records: &[TraceRecord], all: &mut All, now: bool) {
    let mut sent: BTreeMap<Key, Vec<Option<u64>>> = BTreeMap::new();
    ASKS.with_borrow_mut(|asks| {
        for (kind, server, range, _, waited, behind) in asks.drain(..) {
            let when = if !behind {
                "not behind"
            } else if kind == "asked" {
                "behind"
            } else if waited <= 10 {
                "behind, within the time"
            } else {
                "behind, later than the time"
            };
            add(all, &format!("{kind}: {when}"));
            if kind == "sent" {
                sent.entry((server, range))
                    .or_default()
                    .push(behind.then_some(waited));
            }
        }
    });
    let mut whys: BTreeMap<(u64, u64, u64), Vec<String>> = BTreeMap::new();
    WHY.with_borrow_mut(|why| {
        for (server, range, candidate, term, text) in why.drain(..) {
            whys.entry((server, range, candidate))
                .or_default()
                .push(format!("term {term}: {text}"));
        }
    });
    let mut open: BTreeMap<u64, Open> = BTreeMap::new();
    for record in records {
        let at = micros(record);
        match &record.event {
            TraceEvent::RaftTransfer { server, range, to } => {
                let line = sent.entry((*server, *range)).or_default();
                let waited = if line.is_empty() {
                    None
                } else {
                    line.remove(0)
                };
                let same = open
                    .get(range)
                    .is_some_and(|o| o.from == *server && o.to == *to && !o.down && !o.led);
                if !same {
                    let next = Open {
                        from: *server,
                        to: *to,
                        at,
                        waited,
                        ..Open::default()
                    };
                    if let Some(old) = open.insert(*range, next) {
                        close(&old, all);
                    }
                }
            }
            TraceEvent::RaftHandOverEnded { server, range, .. } => {
                if let Some(o) = open.get_mut(range)
                    && o.from == *server
                {
                    o.over = true;
                }
            }
            TraceEvent::RaftVote {
                server,
                range,
                candidate,
                granted,
                pre: false,
                ..
            } => {
                let why = if *granted {
                    None
                } else {
                    whys.get_mut(&(*server, *range, *candidate))
                        .filter(|w| !w.is_empty())
                        .map(|w| w.remove(0))
                };
                if let Some(o) = open.get_mut(range)
                    && o.from == *server
                    && o.to == *candidate
                    && !o.voted
                {
                    o.voted = true;
                    if now && !granted && !o.over {
                        let o = o.clone();
                        all.early.push(Early {
                            seed,
                            range: *range,
                            from: o.from,
                            to: o.to,
                            asked: o.at,
                            at,
                            why: why.unwrap_or_else(|| "not said".to_owned()),
                            trace: part(records, *range, o.at.saturating_sub(30_000), at + 300_000),
                        });
                    }
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } if *role != "leader" => {
                if let Some(o) = open.get_mut(range)
                    && o.from == *server
                {
                    o.down = true;
                }
            }
            TraceEvent::RaftLeader { range, .. } => {
                if let Some(o) = open.get_mut(range) {
                    o.led = true;
                }
            }
            _ => {}
        }
    }
    for left in open.values() {
        close(left, all);
    }
}

fn family(name: &str, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let all: Vec<Mutex<All>> = SETS.iter().map(|_| Mutex::new(All::default())).collect();
    sweep(SEEDS, |seed| {
        for (at, (set, bits)) in SETS.iter().enumerate() {
            ASKS.with_borrow_mut(Vec::clear);
            WHY.with_borrow_mut(Vec::clear);
            EXTRA.set(*bits);
            let records = run(seed);
            EXTRA.set(0);
            count(seed, &records, &mut all[at].lock().unwrap(), *set == "now");
        }
    });
    for ((set, _), all) in SETS.iter().zip(&all) {
        let mut all = all.lock().unwrap();
        for (what, n) in &all.counts {
            println!("B {name} {set} | {what} | {n}");
        }
        all.early.sort_by_key(|e| (e.seed, e.at));
        for e in &all.early {
            println!(
                "E {name} seed {} range {} {} -> {} asked {} refused after {} us: {}",
                e.seed,
                e.range,
                e.from,
                e.to,
                e.asked,
                e.at - e.asked,
                e.why
            );
        }
        let mut shown: BTreeMap<String, u64> = BTreeMap::new();
        for e in &all.early {
            let kind = e
                .why
                .split_once(": ")
                .map_or(e.why.as_str(), |(_, w)| w)
                .chars()
                .take(14)
                .collect::<String>();
            let n = shown.entry(kind).or_default();
            *n += 1;
            if *n > 2 {
                continue;
            }
            for line in &e.trace {
                println!("T {name} {} {} {line}", e.seed, e.range);
            }
        }
    }
}

fn correct() -> Variants {
    Variants::correct()
}

#[test]
fn groups() {
    family("raft", |seed| raft::run(seed, correct()).records);
    family("membership-1", |seed| {
        membership::run(seed, correct()).records
    });
    family("membership", |seed| {
        membership::run_on(Cluster::Node, seed, correct()).records
    });
}

#[test]
fn node() {
    family("node", |seed| {
        raft::run_on_the_node(
            seed,
            correct(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records
    });
}

#[test]
fn sharded() {
    family("shard", |seed| shard::run(seed).records().to_vec());
}

#[test]
fn two() {
    for (seed, range, from, to) in [(761, 4, 2_600_000, 5_330_000), (876, 43, 5_030_000, 5_110_000)] {
        let run = shard::run(seed);
        for line in part(run.records(), range, from, to) {
            println!("T shard {seed} {range} {line}");
        }
    }
}
