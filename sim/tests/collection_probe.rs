//! A probe of `sim/collection.rs`, never committed: what each shape builds, on how many seeds,
//! with what verdict and at what cost.

use std::collections::BTreeMap;

use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::collection::{self, Mark, Shape};
use ananke_sim::{seeds, sweep};

const SHAPES: [Shape; 17] = Shape::ALL;

/// What `dumps` prints.
const DUMPS: &str = "";

#[test]
fn probe() {
    probe_of(&[]);
}

#[test]
fn probe_a() {
    probe_of(&["collection-dropped-leader", "collection-dropped-restarted", "collection-dropped-unapplied", "collection-dropped-fed-past", "collection-blocked"]);
}

#[test]
fn probe_b() {
    probe_of(&["collection-replayed"]);
}

#[test]
fn probe_c() {
    probe_of(&["collection-restarted"]);
}

#[test]
fn probe_d() {
    probe_of(&["collection-installed", "collection-new-leader", "collection-joint-survives", "collection-old-leader-again", "collection-same-leader"]);
}

#[test]
fn probe_e() {
    probe_of(&["collection-voided", "collection-led-out", "collection-created-late", "collection-unheld", "collection-held-success"]);
}

fn probe_of(names: &[&str]) {
    let wanted = |shape: Shape| names.is_empty() || names.contains(&shape.name());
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
                    (
                        !report.collections(from).is_empty(),
                        report.collections(0).last().and_then(|c| report.latency_of(c)).map(|d| d.as_millis()),
                        report.collections(0).last().map(|c| report.proof_of(c) != Some(c.generation)),
                    ),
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
            // The seeds whose asker collected once it was being added back, the fewest of them in
            // any twenty and in any hundred seeds in a row, and how long the collections took.
            let raced: Vec<bool> = lines.iter().map(|line| line.10.0).collect();
            let hits: Vec<u64> = lines.iter().filter(|line| line.10.0).map(|line| line.0).collect();
            let fewest = |window: usize| {
                raced.windows(window).map(|w| w.iter().filter(|hit| **hit).count()).min()
            };
            if !hits.is_empty() && hits.len() < lines.len() {
                println!("  collected on {} of {} ({:.2} %), at least {:?} in 20 and {:?} in 100 in a row", hits.len(), lines.len(), 100.0 * hits.len() as f64 / lines.len() as f64, fewest(20), fewest(100));
                println!("  seeds {hits:?}");
            }
            let mut took: Vec<u128> = lines.iter().filter_map(|line| line.10.1).collect();
            took.sort_unstable();
            if let (Some(least), Some(most)) = (took.first(), took.last()) {
                println!("  latency of {} collections: {least} / {} / {most} ms", took.len(), took[took.len() / 2]);
            }
            let strict = lines.iter().filter(|line| line.10.2 == Some(true)).count();
            let equal = lines.iter().filter(|line| line.10.2 == Some(false)).count();
            println!("  last collection strict {strict}, equal {equal}");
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

/// The end of the runs of `TAILS`, "shape:seed:milliseconds": what the operator asked and was
/// answered, who led X, the root and the meta range, and their changes.
const TAILS: &str = "";

#[test]
fn tails() {
    use ananke_env::TraceEvent;
    use ananke_shard::client::{RangedRequest, RangedResponse};
    use ananke_sim::raft::admin_addr;
    for one in TAILS.split_whitespace() {
        let parts: Vec<&str> = one.split(':').collect();
        let shape = SHAPES.into_iter().find(|s| s.name() == parts[0]).unwrap();
        let seed: u64 = parts[1].parse().unwrap();
        let span: u64 = parts[2].parse().unwrap();
        let report = collection::run(seed, shape, RangeVariants::correct());
        println!("-- {} seed {seed}: leader {} asker {} marks {:?}: {:?}", shape.name(), report.leader, report.asker, report.marks, report.unbuilt);
        let end = report.records.last().unwrap().at;
        let operators: Vec<_> = (1..=200).map(admin_addr).collect();
        let mut ids: BTreeMap<u64, String> = BTreeMap::new();
        let mut lines = Vec::new();
        for (at, record) in report.records.iter().enumerate() {
            let late = end.duration_since(record.at) <= std::time::Duration::from_millis(span);
            let node = record.node.map(|n| n.get()).unwrap_or(0);
            let ms = record.at.as_nanos() as f64 / 1e6;
            let line = match &record.event {
                TraceEvent::MessageSent { id, from, to, payload } if operators.contains(from) || operators.contains(to) => {
                    let text = if let Ok(request) = RangedRequest::decode(payload.clone()) {
                        format!("{from}->{to} {:?} {:?}", request.range, request.request)
                    } else if let Ok(answer) = RangedResponse::decode(payload.clone()) {
                        format!("{from}->{to} {:?} {:?}", answer.range, answer.response)
                    } else {
                        continue;
                    };
                    ids.insert(id.get(), text.clone());
                    format!("SENT {} {text}", id.get())
                }
                TraceEvent::MessageDelivered { id, .. } if ids.contains_key(&id.get()) => format!("DELIVERED {}", id.get()),
                TraceEvent::MessageDropped { id, reason, .. } if ids.contains_key(&id.get()) => format!("DROPPED {} {reason:?}", id.get()),
                TraceEvent::RaftTerm { .. } | TraceEvent::RaftLeader { .. } | TraceEvent::RaftConfig { .. } | TraceEvent::RaftChangeAccepted { .. } | TraceEvent::RaftQuorumLost { .. } | TraceEvent::RaftTransfer { .. } | TraceEvent::NodeCrashed { .. } | TraceEvent::NodeRestarted { .. } | TraceEvent::RangeRemoved { .. } | TraceEvent::RangeCreated { .. } | TraceEvent::RangeSplit { .. } => {
                    let text = format!("{:?}", record.event);
                    if text.contains("range: ") && ![0_u64, report.range].iter().any(|r| text.contains(&format!("range: {r},"))) {
                        continue;
                    }
                    text
                }
                _ => continue,
            };
            if late {
                let mut line = line;
                line.truncate(260);
                lines.push(format!("  #{at} {ms:.3} n{node} {line}"));
            }
        }
        for line in lines.iter().take(60) {
            println!("{line}");
        }
        if lines.len() > 60 {
            println!("  ... {} lines", lines.len() - 60);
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

/// What the prober and the sweeps' client of the unheld shape were answered, over the seeds.
#[test]
fn unheld_counts() {
    use ananke_env::TraceEvent;
    use ananke_raft::client::Reply;
    let all = ananke_sim::sweep(ananke_sim::seeds(), |seed| {
        let report = collection::run(seed, collection::Shape::Unheld, RangeVariants::correct());
        let refused = report.probes.values().filter(|r| matches!(r, Reply::RangeMismatch { descriptors } if descriptors.is_empty())).count();
        let redirected = report.probes.values().filter(|r| matches!(r, Reply::NotLeader { .. })).count();
        let sends: Vec<u64> = report.records.iter().filter_map(|record| match record.event {
            TraceEvent::ClientSend { client: collection::CLIENT_PROCESS, seq: 0, to, .. } => Some(to),
            _ => None,
        }).collect();
        let returned = report.records.iter().any(|record| matches!(record.event, TraceEvent::ClientReturn { client: collection::CLIENT_PROCESS, seq: 0, .. }));
        (redirected, refused, report.probes.len() == report.probes_sent, sends.len(), sends[1..].contains(&report.asker), returned, report.client.completed, report.client.unheld_refused, report.unbuilt.is_some())
    });
    let span = |of: &dyn Fn(&(usize, usize, bool, usize, bool, bool, u64, u64, bool)) -> u64| (all.iter().map(of).min().unwrap(), all.iter().map(of).max().unwrap());
    println!("== unheld: {} seeds, unbuilt {}", all.len(), all.iter().filter(|one| one.8).count());
    println!("  probes at the replica {:?}, refused after it {:?}, seeds with all answered {}", span(&|one| one.0 as u64), span(&|one| one.1 as u64), all.iter().filter(|one| one.2).count());
    println!("  the write's sends {:?}, back to n on {}, returned on {}", span(&|one| one.3 as u64), all.iter().filter(|one| one.4).count(), all.iter().filter(|one| one.5).count());
    println!("  completed {:?}, unheld refusals {:?}", span(&|one| one.6), span(&|one| one.7));
    let least = |n: usize| all.windows(n).map(|w| w.iter().filter(|one| one.5).count()).min();
    println!("  returned at least {:?} in 20 and {:?} in 100 in a row", least(20), least(100));
    println!("  not returned on {:?}", all.iter().enumerate().filter(|(_, one)| !one.5).map(|(seed, _)| seed).take(40).collect::<Vec<_>>());
}

#[test]
fn probe_same_leader() {
    probe_of(&["collection-same-leader"]);
}
