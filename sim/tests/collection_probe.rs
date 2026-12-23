//! A probe of `sim/collection.rs`, never committed: what each shape builds, on how many seeds,
//! with what verdict and at what cost.

use std::collections::BTreeMap;

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::collection::{self, Mark, Shape};
use ananke_sim::{seeds, sweep};

const SHAPES: [Shape; 16] = Shape::ALL;

/// What `dumps` prints.
const DUMPS: &str = "";
/// The same, of who leads and of the changes alone.
const OFFICES: &str = "collection-new-leader:15:Retried:4000:400";

fn wanted(shape: Shape) -> bool {
    std::env::var("PROBE_SHAPES").map_or(true, |names| {
        names.is_empty() || names.split(',').any(|name| shape.name() == name)
    })
}

#[test]
fn probe() {
    let each = seeds();
    let show: u64 = std::env::var("PROBE_SHOW").ok().and_then(|n| n.parse().ok()).unwrap_or(3);
    for shape in SHAPES.into_iter().filter(|shape| wanted(*shape)) {
        for (label, variants) in [
            ("correct", RangeVariants::correct()),
            ("variant", RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker])),
        ] {
            let started = std::time::Instant::now();
            let lines = sweep(each, |seed| {
                let report = collection::run(seed, shape, variants);
                let from = report.marks.get(&Mark::Added).copied().unwrap_or(0);
                let rulings: Vec<String> = report
                    .rulings(0)
                    .iter()
                    .map(|r| format!("{}@{}{}", match &r.ruled {
                        Ok(held) => format!("g{}{:?}", held.generation, held.voters),
                        Err(cause) => format!("{cause:?}"),
                    }, r.server, if r.at < from { "<" } else { "" }))
                    .collect();
                let collections: Vec<String> = report
                    .collections(0)
                    .iter()
                    .map(|c| format!("g{}i{}by{:?}{}", c.generation, c.incarnation, report.proof_of(c), if c.at < from { "<" } else { "" }))
                    .collect();
                let start = report.records.first().map(|r| r.at);
                let took = report.records.last().and_then(|r| start.map(|s| r.at.duration_since(s)));
                (
                    seed,
                    report.unbuilt.clone(),
                    report.check().err(),
                    report.removal_proof().err(),
                    rulings,
                    collections,
                    report.moves.clone(),
                    report.read_back.clone(),
                    (report.leader, report.asker, report.records.len(), took),
                    (report.client.clone(), report.probes.len()),
                )
            });
            let elapsed = started.elapsed();
            let mut why: BTreeMap<String, (u64, u64)> = BTreeMap::new();
            for line in &lines {
                let key = format!(
                    "built={} check={} proof={} rulings={} collections={}",
                    line.1.as_ref().map_or("yes".to_owned(), |w| squash(w)),
                    line.2.as_ref().map_or("ok".to_owned(), |w| squash(w)),
                    line.3.as_ref().map_or("ok".to_owned(), |w| squash(w)),
                    line.4.join(" ").chars().filter(|c| !c.is_ascii_digit()).collect::<String>(),
                    line.5.len(),
                );
                let at = why.entry(key).or_insert((0, line.0));
                at.0 += 1;
            }
            println!("== {} {label}: {} seeds in {:?}", shape.name(), lines.len(), elapsed);
            let mut why: Vec<_> = why.into_iter().collect();
            why.sort_by_key(|(_, (n, _))| std::cmp::Reverse(*n));
            for (key, (n, first)) in why.iter().take(12) {
                println!("  {n} (first seed {first}): {key}");
            }
            for line in lines.iter().take(usize::try_from(show).unwrap()) {
                println!("  seed {}: {line:?}", line.0);
            }
        }
    }
}

fn squash(what: &str) -> String {
    let mut out = String::new();
    for c in what.chars() {
        if c.is_ascii_digit() {
            if !out.ends_with('#') {
                out.push('#');
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The events of one run, filtered to X and to what the driver did, as text.
fn dump(report: &collection::Report, from: usize, span_ms: u128, limit: usize) {
    use ananke_env::TraceEvent;
    use ananke_sim::raft;
    let start = report.records[from].at;
    let mut printed = 0;
    let mut kinds: BTreeMap<u64, String> = BTreeMap::new();
    for (at, record) in report.records.iter().enumerate() {
        let node = record.node.map(|n| n.get()).unwrap_or(0);
        if let TraceEvent::MessageSent { id, from: by, to, payload } = &record.event {
            let mut what: Vec<String> = Vec::new();
            for (range, message) in raft::messages_of(payload) {
                if range == report.range {
                    let mut text = format!("{message:?}");
                    text.truncate(260);
                    what.push(text);
                }
            }
            if what.is_empty() && ananke_shard::is_ranged(payload) {
                let mut text = match ananke_shard::client::RangedResponse::decode(payload.clone()) {
                    Ok(answer) => format!("{answer:?}"),
                    Err(_) => match ananke_shard::client::CollectionRead::decode(payload.clone()) {
                        Ok(read) => format!("{read:?}"),
                        Err(_) => format!("{:?}", ananke_shard::client::RangedRequest::decode(payload.clone())),
                    },
                };
                text.truncate(200);
                what.push(text);
            }
            if !what.is_empty() {
                kinds.insert(id.get(), format!("{by}->{to} {}", what.join(" | ")));
            }
        }
        if at < from || printed >= limit {
            continue;
        }
        if record.at.duration_since(start).as_millis() > span_ms {
            break;
        }
        let since = record.at.duration_since(start).as_micros();
        let number = |id: &ananke_env::MessageId| id.get();
        let line = match &record.event {
            TraceEvent::MessageSent { id, .. } => kinds.get(&number(id)).map(|k| format!("SENT {} {k}", number(id))),
            TraceEvent::MessageDelivered { id, .. } => kinds.get(&number(id)).map(|k| { let mut k = k.clone(); k.truncate(90); format!("DELIVERED {} {k}", number(id)) }),
            TraceEvent::MessageDropped { id, reason, .. } => kinds.get(&number(id)).map(|k| { let mut k = k.clone(); k.truncate(90); format!("DROPPED {} {reason:?} {k}", number(id)) }),
            other => {
                let text = format!("{other:?}");
                (text.contains(&format!("range: {},", report.range)) || text.starts_with("Link") || text.starts_with("Partition") || text.starts_with("Node") || text.starts_with("Heal") || text.starts_with("Range"))
                    .then(|| text.chars().take(330).collect())
            }
        };
        if let Some(line) = line {
            println!("  #{at} +{since}us n{node} {line}");
            printed += 1;
        }
    }
}

#[test]
fn offices() {
    use ananke_env::TraceEvent;
    for one in OFFICES.split_whitespace() {
        let parts: Vec<&str> = one.split(':').collect();
        let shape = SHAPES.into_iter().find(|s| s.name() == parts[0]).unwrap();
        let seed = parts[1].parse().unwrap();
        let report = collection::run(seed, shape, RangeVariants::correct());
        println!("== offices {} seed {seed}: leader {} asker {} marks {:?} unbuilt {:?} moves {:?}", shape.name(), report.leader, report.asker, report.marks, report.unbuilt, report.moves);
        let from = report.marks.iter().find(|(m, _)| format!("{m:?}") == parts[2]).map(|(_, at)| *at).unwrap_or(0);
        for (at, record) in report.records.iter().enumerate().skip(from) {
            let node = record.node.map(|n| n.get()).unwrap_or(0);
            let ms = record.at.as_nanos() as f64 / 1e6;
            let text = format!("{:?}", record.event);
            let of_x = text.contains(&format!("range: {},", report.range));
            let kind = matches!(record.event, TraceEvent::RaftTerm { .. } | TraceEvent::RaftLeader { .. } | TraceEvent::RaftConfig { .. } | TraceEvent::RaftChangeAccepted { .. } | TraceEvent::RangeDescriptor { .. } | TraceEvent::RaftQuorumLost { .. } | TraceEvent::RaftTransfer { .. });
            if of_x && kind {
                println!("  #{at} {ms:.3} n{node} {text}");
            }
            if let TraceEvent::MessageSent { from, to, payload, .. } = &record.event
                && ananke_shard::is_ranged(payload)
                && let Ok(request) = ananke_shard::client::RangedRequest::decode(payload.clone())
                && matches!(request.request.command, ananke_raft::apply::Command::Transfer { .. })
            {
                println!("  #{at} {ms:.3} n{node} {from}->{to} {request:?}");
            }
        }
    }
}

#[test]
fn dumps() {
    // "shape:seed:mark or number:span ms:limit", separated by spaces.
    for one in DUMPS.split_whitespace() {
        let parts: Vec<&str> = one.split(':').collect();
        let shape = SHAPES.into_iter().find(|s| s.name() == parts[0]).unwrap();
        let seed = parts[1].parse().unwrap();
        let variants = if parts.get(5) == Some(&"v") { RangeVariants::of(&[RangeVariant::CollectionAnswersNamedAsker]) } else { RangeVariants::correct() };
        let report = collection::run(seed, shape, variants);
        println!("== dump {} seed {seed}: leader {} asker {} marks {:?} unbuilt {:?} moves {:?}", shape.name(), report.leader, report.asker, report.marks, report.unbuilt, report.moves);
        let from = parts[2].parse::<usize>().ok().or_else(|| {
            report.marks.iter().find(|(m, _)| format!("{m:?}") == parts[2]).map(|(_, at)| *at)
        }).unwrap_or(0).min(report.records.len() - 1);
        dump(&report, from, parts[3].parse().unwrap(), parts[4].parse().unwrap());
    }
}
