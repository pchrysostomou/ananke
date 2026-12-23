//! A second reader: in which term a server is when a leader's checkpoint lands on it, and when
//! a leader asks it to take over.

use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::Variants;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{install, membership, raft, seeds, sweep};

#[derive(Default, Debug, Clone, Copy)]
struct Seen {
    installs: usize,
    in_an_older_term: usize,
    wishes: usize,
    to_an_older_term: usize,
}

fn seen(records: &[TraceRecord]) -> Seen {
    let mut sum = Seen::default();
    let mut terms: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let mut led: BTreeMap<u64, u64> = BTreeMap::new();
    let mut floors: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    for record in records {
        match &record.event {
            TraceEvent::RaftTerm { server, range, term, .. } => {
                terms.insert((*range, *server), *term);
            }
            TraceEvent::RaftLeader { range, term, .. } => {
                let last = led.entry(*range).or_default();
                *last = (*last).max(*term);
            }
            TraceEvent::RaftSnapshot { server, range, last_index, taken: false, .. } => {
                let floor = floors.entry((*range, *server)).or_default();
                if *last_index > *floor {
                    *floor = *last_index;
                    if let Some(own) = terms.get(&(*range, *server)) {
                        sum.installs += 1;
                        let newest = led.get(range).copied().unwrap_or(0);
                        sum.in_an_older_term += usize::from(*own < newest);
                    }
                }
            }
            TraceEvent::RaftTransfer { server, range, to } => {
                sum.wishes += 1;
                let of = |who: u64| terms.get(&(*range, who)).copied().unwrap_or(0);
                if of(*to) < of(*server) {
                    sum.to_an_older_term += 1;
                    println!("SECOND range {range}: {server} in term {} asks {to} in term {}, at {:?}", of(*server), of(*to), record.at);
                }
            }
            _ => {}
        }
    }
    sum
}

fn report(what: &str, per_seed: &[Seen]) {
    let mut all = Seen::default();
    for one in per_seed {
        all.installs += one.installs;
        all.in_an_older_term += one.in_an_older_term;
        all.wishes += one.wishes;
        all.to_an_older_term += one.to_an_older_term;
    }
    println!("SECOND {what}: {} seeds, {all:?}", per_seed.len());
}

#[test]
fn second_terms_on_one_group() {
    report("the raft sweep", &sweep(seeds(), |seed| seen(&raft::run(seed, Variants::default()).records)));
    report("membership on one group", &sweep(seeds(), |seed| seen(&membership::run(seed, Variants::default()).records)));
}

#[test]
fn second_terms_on_the_node() {
    let (cores, node, range) = (Variants::default(), NodeVariants::correct(), RangeVariants::correct());
    report("the node sweep", &sweep(seeds(), |seed| seen(&raft::run_on_the_node(seed, cores, node, range).records)));
    report("installs", &sweep(seeds(), |seed| seen(&install::run(seed, cores, node).records)));
}
