//! Temporary, never committed: what the clients asked of a range after the last heal, from their
//! own invocations. The history leaves out a write that no leader proposed.
use std::collections::BTreeSet;

use ananke_env::{Instant, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{raft, sweep};

/// Milliseconds from `from` to `at`, negative before it.
fn since(at: Instant, from: Instant) -> f64 {
    match at.checked_duration_since(from) {
        Some(after) => after.as_secs_f64() * 1e3,
        None => -from.duration_since(at).as_secs_f64() * 1e3,
    }
}

/// The run of the node's sweep with the rule, or on the server from before it.
fn run(seed: u64, now: bool) -> raft::Report {
    let (v, n) = if now {
        (Variants::correct(), NodeVariants::correct())
    } else {
        (
            Variants::from(Variant::AnswersEveryCopy),
            NodeVariants::of(&[NodeVariant::AnswersEveryCopy]),
        )
    };
    raft::run_on_the_node(seed, v, n, RangeVariants::correct())
}

/// Every operation that a client invoked on `RANGE` of `SEED` from 300 ms before the last heal on:
/// its sends, its return, and what a leader proposed.
#[test]
fn story() {
    let ask = |name: &str| -> u64 {
        std::env::var(name).expect("SEED and RANGE").parse().expect("a number")
    };
    let (seed, range) = (ask("SEED"), ask("RANGE"));
    for now in [true, false] {
        let name = if now { "now" } else { "was" };
        let report = run(seed, now);
        let heal = report.last_heal;
        let mut ours: BTreeSet<(u64, u64)> = BTreeSet::new();
        for record in &report.records {
            let ms = since(record.at, heal);
            if !(-300.0..=2300.0).contains(&ms) {
                continue;
            }
            let print = match &record.event {
                TraceEvent::ClientInvoke { client, seq, op } => {
                    let of_the_range = (report.key_range)(op.key()) == range;
                    if of_the_range {
                        ours.insert((*client, *seq));
                    }
                    of_the_range
                }
                TraceEvent::ClientSend {
                    client, invoked, ..
                } => ours.contains(&(*client, *invoked)),
                TraceEvent::ClientReturn { client, seq, .. }
                | TraceEvent::ClientMismatch { client, seq, .. } => ours.contains(&(*client, *seq)),
                TraceEvent::RaftProposed { range: of, .. } => *of == range,
                _ => false,
            };
            if print {
                println!("ASKED {name} {ms:.2} {:.230}", format!("{:?}", record.event));
            }
        }
    }
}

/// `SLOW seed server range first-completed-ms first-invoked-ms writes-invoked-before-it reads-returned-before-it`
/// of the range that needed longest after the last heal, for each uniform run where that is over 900 ms.
#[test]
fn slow() {
    let asked = std::env::var("MOVES").expect("MOVES says FROM..TO");
    let (from, to) = asked.split_once("..").expect("FROM..TO");
    let from: u64 = from.parse().expect("a number");
    let to: u64 = to.parse().expect("a number");
    let lines = sweep(to - from, |i| {
        let seed = from + i;
        [true, false]
            .map(|now| {
                let report = run(seed, now);
                let live = report.ranges_with_a_majority_up();
                let slowest = report
                    .writes_after_heal_by_starting_range()
                    .into_iter()
                    .filter(|(range, _)| live.contains(range))
                    .filter_map(|(range, took)| took.map(|took| (took.as_secs_f64() * 1e3, range)))
                    .max_by(|a, b| a.0.total_cmp(&b.0));
                let Some((done, range)) = slowest else {
                    return String::new();
                };
                if !report.uniform() || done < 900.0 {
                    return String::new();
                }
                let (mut first, mut writes, mut reads) = (None, 0, 0);
                for record in &report.records {
                    let ms = since(record.at, report.last_heal);
                    if !(0.0..=done).contains(&ms) {
                        continue;
                    }
                    if let TraceEvent::ClientInvoke { op, .. } = &record.event
                        && (report.key_range)(op.key()) == range
                    {
                        if op.is_write() {
                            writes += 1;
                            first = first.or(Some(ms));
                        } else {
                            reads += 1;
                        }
                    }
                }
                format!(
                    "SLOW {seed} {} {range} {done:.0} {:.0} {writes} {reads}",
                    if now { "now" } else { "was" },
                    first.unwrap_or(-1.0)
                )
            })
            .join("\n")
    });
    println!("\nSLOW-RUNS {from} {to}\n{}", lines.join("\n"));
}
