//! The reviewer's, for a private trial only: the entries that one request of a node's `meta` task
//! makes, what each of their applies did, and how long the request waited for its answer.
use std::collections::BTreeMap;

use ananke_env::sim::TraceRecord;
use ananke_env::{ApplyEffect, TraceEvent};
use ananke_raft::ServerId;
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_shard::client::{RangedRequest, RangedResponse};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::server::meta_client;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{raft, shard, sweep};

#[derive(Default)]
struct Counts {
    /// For range 0 and range 1: requests with an applied entry, those with more than one, the
    /// most entries of one request, and the later applies that had an effect.
    requests: [u64; 2],
    repeated: [u64; 2],
    most: [usize; 2],
    later_took: [Vec<String>; 2],
    /// Milliseconds from a request's first send to its first outcome.
    waited: [Vec<f64>; 2],
    unanswered: [u64; 2],
}

fn counts(seed: u64, records: &[TraceRecord]) -> Counts {
    let mut out = Counts::default();
    let node_of = |client: u64| (1..=5).find(|node| meta_client(ServerId(*node)) == client);
    let mut entries: BTreeMap<(u64, u64, u64), Vec<(u64, u64)>> = BTreeMap::new();
    let mut effects: BTreeMap<(u64, u64, u64), Vec<ApplyEffect>> = BTreeMap::new();
    let mut first: BTreeMap<(u64, u64, u64), f64> = BTreeMap::new();
    let mut done: BTreeMap<(u64, u64, u64), f64> = BTreeMap::new();
    let mut on_the_way = BTreeMap::new();
    for record in records {
        let at = record.at.as_nanos() as f64 / 1e6;
        match &record.event {
            TraceEvent::RaftProposed {
                range,
                client,
                seq,
                index,
                term,
                ..
            } if *range < 2 && node_of(*client).is_some() => {
                entries
                    .entry((*range, *client, *seq))
                    .or_default()
                    .push((*index, *term));
            }
            TraceEvent::RaftApply {
                range,
                index,
                entry_term,
                effect,
                ..
            } if *range < 2 => {
                effects
                    .entry((*range, *index, *entry_term))
                    .or_default()
                    .push(*effect);
            }
            TraceEvent::MessageSent { id, payload, .. } => {
                if let Ok(sent) = RangedRequest::decode(payload.clone()) {
                    if node_of(sent.request.client).is_some() {
                        first
                            .entry((sent.range.get(), sent.request.client, sent.request.seq))
                            .or_insert(at);
                    }
                } else if let Ok(sent) = RangedResponse::decode(payload.clone())
                    && node_of(sent.response.client).is_some()
                    && matches!(sent.response.reply, Reply::Outcome(_))
                {
                    on_the_way.insert(
                        *id,
                        (sent.range.get(), sent.response.client, sent.response.seq),
                    );
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(key) = on_the_way.get(id) {
                    done.entry(*key).or_insert(at);
                }
            }
            _ => {}
        }
    }
    for ((range, client, seq), mut made) in entries {
        made.sort_unstable();
        let applied: Vec<_> = made
            .iter()
            .filter_map(|(index, term)| {
                effects
                    .get(&(range, *index, *term))
                    .map(|did| (*index, did))
            })
            .collect();
        let place = usize::try_from(range).expect("0 or 1");
        if applied.is_empty() {
            continue;
        }
        out.requests[place] += 1;
        out.repeated[place] += u64::from(applied.len() > 1);
        out.most[place] = out.most[place].max(applied.len());
        for (index, did) in &applied[1..] {
            if did.iter().any(|effect| *effect == ApplyEffect::Took) {
                out.later_took[place].push(format!(
                    "seed {seed} client {client} seq {seq} index {index} {did:?}"
                ));
            }
        }
    }
    for (key, sent) in first {
        let place = usize::try_from(key.0).expect("0 or 1");
        match done.get(&key) {
            Some(at) => out.waited[place].push(at - sent),
            None => out.unanswered[place] += 1,
        }
    }
    out
}

fn print(family: &str, count: u64, run: impl Fn(u64) -> Vec<TraceRecord> + Sync + Send) {
    let found = sweep(count, |seed| counts(seed, &run(seed)));
    for (place, what) in ["refills", "updates"].into_iter().enumerate() {
        let sum =
            |of: fn(&Counts) -> &[u64; 2]| found.iter().map(|one| of(one)[place]).sum::<u64>();
        let mut waited: Vec<f64> = found
            .iter()
            .flat_map(|one| one.waited[place].clone())
            .collect();
        waited.sort_by(f64::total_cmp);
        let at = |part: f64| waited[((waited.len() - 1) as f64 * part) as usize];
        let took: Vec<&String> = found
            .iter()
            .flat_map(|one| &one.later_took[place])
            .collect();
        println!(
            "SECOND {family} {what}: {} requests with an applied entry, {} with more than one, at most {} of one request; later applies with an effect: {}; answered {}, waited median {:.1} ms, p99 {:.1}, most {:.1}; never answered {}",
            sum(|one| &one.requests),
            sum(|one| &one.repeated),
            found.iter().map(|one| one.most[place]).max().unwrap_or(0),
            took.len(),
            waited.len(),
            at(0.5),
            at(0.99),
            at(1.0),
            sum(|one| &one.unanswered),
        );
        for one in took.iter().take(if place == 1 { 20 } else { 2 }) {
            println!("SECOND {family} {what} took: {one}");
        }
    }
}

#[test]
fn second_shard() {
    print("shard", 1000, |seed| shard::run(seed).records().to_vec());
}

#[test]
fn second_node() {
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
