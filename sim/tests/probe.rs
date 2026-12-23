//! Temporary, never committed: what each install of a run put down beside what its take held.
use std::collections::BTreeMap;

use ananke_env::TraceEvent;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::{node_as_found, raft, ranges_as_found, sweep};

type State = (u64, u64);

struct Install {
    server: u64,
    range: u64,
    last: u64,
    hold: f64,
    at: f64,
    state: State,
    take: Option<State>,
    late: Vec<(u64, f64, f64)>,
}

fn installs(records: &[ananke_env::sim::TraceRecord]) -> Vec<Install> {
    let ms = |at: ananke_env::Instant| at.as_nanos() as f64 / 1e6;
    let mut takes: BTreeMap<(u64, u64, u64), State> = BTreeMap::new();
    let mut state: BTreeMap<(u64, u64, u64), State> = BTreeMap::new();
    let mut applies: BTreeMap<(u64, u64), Vec<(u64, f64, f64)>> = BTreeMap::new();
    let mut taken = std::collections::BTreeSet::new();
    let mut found = Vec::new();
    for record in records {
        match record.event {
            TraceEvent::RaftSnapshotState { server, range, last_index, user_keys, user_digest, .. } => {
                // A take says what it held after its record, and an install before.
                if taken.remove(&(server, range, last_index)) {
                    takes.insert((range, last_index, 0), (user_keys, user_digest));
                } else {
                    state.insert((server, range, last_index), (user_keys, user_digest));
                }
            }
            TraceEvent::RaftSnapshot { server, range, last_index, taken: true, .. } => {
                taken.insert((server, range, last_index));
            }
            TraceEvent::RaftApply { server, range, index, .. } => {
                applies.entry((server, range)).or_default().push((index, ms(record.decided), ms(record.at)));
            }
            TraceEvent::RaftSnapshot { server, range, last_index, taken: false, .. } => {
                let Some(state) = state.remove(&(server, range, last_index)) else { continue };
                let (hold, at) = (ms(record.decided), ms(record.at));
                let late = applies.get(&(server, range)).into_iter().flatten()
                    .filter(|(index, _, durable)| *index <= last_index && *durable > hold && *durable <= at)
                    .copied().collect();
                found.push(Install { server, range, last: last_index, hold, at, state, take: takes.get(&(range, last_index, 0)).copied(), late });
            }
            _ => {}
        }
    }
    found
}

fn told(name: &str, seed: u64, records: &[ananke_env::sim::TraceRecord]) -> (usize, usize, usize, String) {
    let all = installs(records);
    let mut text = String::new();
    let (mut late, mut wrong) = (0, 0);
    for one in &all {
        let differs = one.take.is_some_and(|take| take != one.state);
        late += usize::from(!one.late.is_empty());
        wrong += usize::from(differs);
        if differs || !one.late.is_empty() {
            text += &format!(
                "  {name}, seed {seed}: node {} installs range {} at {}, held {:.3}, read back {:.3}: {:?}, the take {:?}; late {:?}\n",
                one.server, one.range, one.last, one.hold, one.at, one.state, one.take, one.late
            );
        }
    }
    (all.len(), late, wrong, text)
}

fn nodes() -> [(&'static str, NodeVariants, RangeVariants); 5] {
    let correct = NodeVariants::correct();
    let dropped = correct.with(NodeVariant::UnheldLocalDropped);
    let (found, now) = (ranges_as_found(RangeVariants::correct()), RangeVariants::correct());
    [
        ("all as found", node_as_found(dropped), found),
        ("the hold as found, D-195 now", node_as_found(correct), found),
        ("all as found but the hold", dropped, found),
        ("the base of this branch", node_as_found(correct), now),
        ("the tree", correct, now),
    ]
}

#[test]
fn seed_2047() {
    for (name, node, range) in nodes() {
        let report = raft::run_on_the_node(2047, Variant::SharedSnapshotDir, node, range);
        let (all, late, wrong, text) = told(name, 2047, &report.records);
        println!("{name}: {all} installs, {late} with an entry of the old core in their hold, {wrong} put down something else than their take held\n{text}");
        println!("  check: {:?}", report.check().err().map(|why| why.chars().take(300).collect::<String>()));
        for record in &report.records {
            let ms = record.at.as_nanos() as f64 / 1e6;
            if (18_400.0..18_650.0).contains(&ms) {
                match record.event {
                    TraceEvent::RaftApply { server: 3, range: 5, .. }
                    | TraceEvent::RaftSnapshot { server: 3, range: 5, .. }
                    | TraceEvent::RaftSnapshotState { server: 3, range: 5, .. }
                    | TraceEvent::RaftSwitchWaited { server: 3, .. } => println!("  {ms:.3} {:.3} {:?}", record.decided.as_nanos() as f64 / 1e6, record.event),
                    TraceEvent::SpanInstalled { .. } if record.node.is_some_and(|n| n.get() == 3) => println!("  {ms:.3} {:?}", record.event),
                    _ => {}
                }
            }
        }
    }
}

#[test]
fn wide() {
    for (name, node) in [("as found", node_as_found(NodeVariants::correct())), ("the tree", NodeVariants::correct())] {
        let found = sweep(2000, |seed| {
            let report = raft::run_on_the_node(seed, Variants::default(), node, RangeVariants::correct());
            told(name, seed, &report.records)
        });
        let sum = |of: fn(&(usize, usize, usize, String)) -> usize| found.iter().map(of).sum::<usize>();
        println!("WIDE {name}: {} installs on {} seeds of the node sweep, {} with an entry of the old core at or below the snapshot in their hold, {} put down something else than their take held", sum(|f| f.0), found.len(), sum(|f| f.1), sum(|f| f.2));
        found.iter().for_each(|f| print!("{}", f.3));
    }
}
