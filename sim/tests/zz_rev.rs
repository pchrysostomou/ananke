//! Probe of the review, never committed: what node 4's right half does after the crash, who serves
//! the clients, and what a window holds.
use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::split::PARENT;
use ananke_sim::split::crash::{FRESH, Recovered, STALE, crash_splitting};
use ananke_sim::{seeds, sweep};

fn kind(event: &TraceEvent) -> String {
    let said = format!("{event:?}");
    said.chars().take_while(char::is_ascii_alphanumeric).collect()
}

fn on4(record: &TraceRecord) -> bool {
    record.node.map(|node| node.get()) == Some(4)
}

#[test]
fn rev_probe() {
    let n = seeds();
    for (name, variants) in [
        ("correct", RangeVariants::correct()),
        (
            "variant",
            RangeVariants::of(&[RangeVariant::SplitNotAtomicWithDescriptor]),
        ),
    ] {
        let lines = sweep(n, |seed| {
            let run = crash_splitting(seed, variants);
            let records = &run.records;
            let window = run.window().expect("the shape");
            let (split, right) = (window.split, window.right);
            let back = run.back_at(&window).expect("back");
            let whole = run.recovered().expect("one of two") == Recovered::BothHalves;
            let mut keys = Vec::new();
            keys.push(format!("came back whole {whole}, again {}", window.again));
            let crash = records
                .iter()
                .position(|r| matches!(r.event, TraceEvent::NodeCrashed { .. }))
                .expect("a crash");
            let commit = records
                .iter()
                .position(|r| {
                    matches!(r.event, TraceEvent::RaftCommit { server: 4, range: PARENT, index, .. } if index >= split)
                })
                .expect("a commit");
            for r in records[commit + 1..crash].iter().filter(|r| on4(r)) {
                let k = kind(&r.event);
                if !k.starts_with("Message") && k != "TaskPolled" {
                    keys.push(format!("window: {k}"));
                }
            }
            let crashes = records
                .iter()
                .filter(|r| matches!(r.event, TraceEvent::NodeCrashed { .. }))
                .count();
            keys.push(format!("crashes in the run {crashes}"));
            // Who led P when it proposed the split.
            for r in &records[..crash] {
                if let TraceEvent::RaftProposed { server, range: PARENT, index, .. } = r.event
                    && index == split
                {
                    keys.push(format!("the split was proposed by {server}"));
                }
            }
            // What node 4 does in each half after its start.
            let applied = |server: u64, range: u64, from: usize| {
                records[from..].iter().filter_map(|r| match r.event {
                    TraceEvent::RaftApply { server: s, range: g, index, .. } if s == server && g == range => Some(index),
                    _ => None,
                }).max()
            };
            for (half, range) in [("P", PARENT), ("R", right)] {
                let own = applied(4, range, back).unwrap_or(split);
                let all = (1..=4).filter_map(|s| applied(s, range, 0)).max().unwrap_or(split);
                keys.push(format!("{half}: node 4 applied past the split after its start {}", own > split));
                keys.push(format!("{half}: node 4 is {} entries behind at the end", all - own.min(all)));
                let led = records[back..].iter().rev().find_map(|r| match r.event {
                    TraceEvent::RaftLeader { server, range: g, .. } if g == range => Some(server),
                    _ => None,
                });
                keys.push(format!("{half}: last leader made after the start {led:?}"));
            }
            // Which server served each read, and took each write, of the client with the new routes.
            let first = records
                .iter()
                .position(|r| matches!(r.event, TraceEvent::ClientInvoke { client: FRESH, .. }))
                .expect("asked");
            for r in &records[first..] {
                match &r.event {
                    TraceEvent::RaftRead { server, range, .. } if *range == right => {
                        keys.push(format!("R: a read was served by node 4 {}", *server == 4));
                    }
                    TraceEvent::RaftRead { server, range, .. } if *range == PARENT => {
                        keys.push(format!("P: a read was served by node 4 {}", *server == 4));
                    }
                    TraceEvent::RaftProposed { server, range, client: FRESH, .. } => {
                        let half = if *range == right { "R" } else { "P" };
                        keys.push(format!("{half}: a write was proposed by node 4 {}", *server == 4));
                    }
                    _ => {}
                }
            }
            // The first answer to the old route.
            let told = records.iter().find_map(|r| match &r.event {
                TraceEvent::ClientMismatch { client: STALE, descriptors, .. } => Some(
                    descriptors.iter().map(|d| if d.0 == PARENT { "P" } else if d.0 == right { "R" } else { "?" }).collect::<Vec<_>>(),
                ),
                _ => None,
            });
            keys.push(format!("the old route was told of {told:?}"));
            let sent = records.iter().find_map(|r| match &r.event {
                TraceEvent::RangeMismatchSent { client: STALE, at, .. } => Some((r.node.map(|n| n.get()), format!("{at:?}"))),
                _ => None,
            });
            keys.push(format!("its first refusal is by {sent:?}"));
            let sends = records.iter().filter(|r| matches!(r.event, TraceEvent::ClientSend { client: STALE, .. })).count();
            keys.push(format!("the old route sent {}", sends.min(9)));
            let last = records.last().expect("records").at;
            keys.push(format!("seconds from the start to the end {}", last.duration_since(records[back].at).as_millis() / 500));
            keys.push(format!("applies of the split by node 4 {}", records.iter().filter(|r| matches!(r.event, TraceEvent::RaftApply { server: 4, range: PARENT, index, .. } if index == split)).count()));
            keys.sort();
            (keys, seed)
        });
        let mut counts: BTreeMap<String, (usize, Vec<u64>)> = BTreeMap::new();
        for (mut keys, seed) in lines {
            keys.dedup();
            for key in keys {
                let entry = counts.entry(key).or_default();
                entry.0 += 1;
                if entry.1.len() < 12 {
                    entry.1.push(seed);
                }
            }
        }
        for (key, (count, at)) in counts {
            println!("REV {name} {count:5} {key} {at:?}");
        }
    }
}
