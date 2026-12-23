//! The reviewer's, for a private trial only: where a node's `meta` task passes over a server that
//! an answer had just named and that no request had gone to.
use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::ServerId;
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::meta_client;
use ananke_shard::variant::NodeVariants;
use ananke_sim::raft::server_addr;
use ananke_sim::{raft, shard, sweep};

#[derive(Clone, Debug)]
enum Seen {
    Asked(f64, u64),
    Named(f64, u64),
    Nobody(f64),
    Outcome(f64),
}

/// For each node and each of the two system ranges, what it asked and what it heard, in order.
fn seen(records: &[TraceRecord]) -> BTreeMap<(u64, u64), Vec<Seen>> {
    let mut seen: BTreeMap<(u64, u64), Vec<Seen>> = BTreeMap::new();
    let mut on_the_way = BTreeMap::new();
    let node_of = |client: u64| (1..=5).find(|node| meta_client(ServerId(*node)) == client);
    for record in records {
        let at = record.at.as_nanos() as f64 / 1e6;
        match &record.event {
            TraceEvent::MessageSent {
                id, to, payload, ..
            } => {
                if let Ok(sent) = RangedRequest::decode(payload.clone()) {
                    if let Some(node) = node_of(sent.request.client)
                        && let Some(server) = (1..=5).find(|server| server_addr(*server) == *to)
                    {
                        seen.entry((node, sent.range.get()))
                            .or_default()
                            .push(Seen::Asked(at, server));
                    }
                } else if let Ok(sent) = RangedResponse::decode(payload.clone())
                    && let Some(node) = node_of(sent.response.client)
                {
                    on_the_way.insert(*id, (node, sent.range.get(), sent.response.reply));
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some((node, range, reply)) = on_the_way.get(id) {
                    let what = match reply {
                        Reply::NotLeader {
                            leader: Some(leader),
                        } => Seen::Named(at, leader.0),
                        Reply::NotLeader { leader: None } | Reply::RangeMismatch { .. } => {
                            Seen::Nobody(at)
                        }
                        Reply::Outcome(_) => Seen::Outcome(at),
                    };
                    seen.entry((*node, *range)).or_default().push(what);
                }
            }
            _ => {}
        }
    }
    seen
}

/// The moments at which a server was named, an answer that names nobody came after it, and the
/// next request went past that server although it was the next in turn.
fn passed_over(records: &[TraceRecord]) -> Vec<String> {
    let mut found = Vec::new();
    for ((node, range), events) in seen(records) {
        let mut last: Option<(usize, u64)> = None;
        for (place, event) in events.iter().enumerate() {
            let Seen::Asked(at, server) = event else {
                continue;
            };
            if let Some((from, asked)) = last {
                let between = &events[from + 1..place];
                let named = between.iter().rev().find_map(|seen| match seen {
                    Seen::Named(_, leader) => Some(*leader),
                    _ => None,
                });
                if let Some(named) = named
                    && matches!(between.last(), Some(Seen::Nobody(_)))
                    && named != asked
                    && named == asked % 3 + 1
                    && *server == named % 3 + 1
                {
                    let next = events[place..].iter().take(6).collect::<Vec<_>>();
                    found.push(format!(
                        "node {node} range {range}: asked {asked}, then {between:?}, and asks {server} at {at:.3} ms and not {named}; next {next:?}"
                    ));
                }
            }
            last = Some((place, *server));
        }
    }
    found
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let found = sweep(count, |seed| passed_over(&run(seed)));
    let seeds: Vec<usize> = (0..found.len())
        .filter(|seed| !found[*seed].is_empty())
        .collect();
    println!(
        "SKIPS {family}: {} times on {} of {count} seeds: {seeds:?}",
        found.iter().map(Vec::len).sum::<usize>(),
        seeds.len()
    );
    for seed in seeds {
        for one in &found[seed] {
            println!("SKIP {family} seed {seed}: {one}");
        }
    }
}

#[test]
fn skips_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn skips_node() {
    print("node", 1000, |seed| {
        raft::run_on_the_node(
            seed,
            Variants::default(),
            NodeVariants::correct(),
            RangeVariants::correct(),
        )
        .records
    });
}

#[test]
fn skips_548() {
    let report = raft::run_on_the_node(
        548,
        Variants::default(),
        NodeVariants::correct(),
        RangeVariants::correct(),
    );
    for event in &seen(&report.records)[&(2, 1)] {
        let at = match event {
            Seen::Asked(at, _) | Seen::Named(at, _) | Seen::Nobody(at) | Seen::Outcome(at) => *at,
        };
        if (6_500.0..7_400.0).contains(&at) {
            println!("SEEN {event:?}");
        }
    }
}
