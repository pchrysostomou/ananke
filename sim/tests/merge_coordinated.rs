//! A merge that its coordinator carries out on a whole cluster until it gives it up
//! (`sim/merge/coordinated.rs`; SHARD.md §6), with clients on both ranges.
// D-NNN

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::{Instant, RangeState, TraceEvent};
use ananke_sim::merge::coordinated::At::{Begun, Frozen, GivenUp};
use ananke_sim::merge::coordinated::{Shape, attempt};
use ananke_sim::merge::{LEFT, RIGHT, Report};
use ananke_sim::{seeds, sweep};

/// What one run showed.
struct Shown {
    /// For each attempt that began, how long it took until its abort had applied on a node.
    open: Vec<Duration>,
    /// How long each freeze lasted.
    froze: Vec<Duration>,
    /// How long after the last thaw each range served again.
    serves: [Option<Duration>; 2],
    /// How many ends of an attempt were proposed.
    proposed: usize,
}

/// Every check of the run; that each attempt was given up and each freeze ended; and that both ranges
/// are live on every node at the end.
fn read(run: &Report, attempts: usize) -> Result<Shown, String> {
    run.check()?;
    let failed = |what: String| Err(format!("seed {}: {what}", run.seed));
    let mut began: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut aborted: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut last = BTreeMap::new();
    for record in &run.records {
        match &record.event {
            TraceEvent::RangeDescriptor { range, state, .. } => {
                if let (LEFT, RangeState::Merging { begun, .. }) = (*range, state) {
                    began.entry(*begun).or_insert(record.at);
                }
                last.insert((record.node, *range), state.clone());
            }
            TraceEvent::RangeMergeAborted { begun, .. } => {
                aborted.entry(*begun).or_insert(record.at);
            }
            _ => {}
        }
    }
    if began.len() != attempts || !began.keys().eq(aborted.keys()) {
        return failed(format!("attempts {began:?}, given up {aborted:?}"));
    }
    if let Some(other) = last.iter().find(|(_, state)| **state != RangeState::Live) {
        return failed(format!("not live at the end: {other:?}"));
    }
    let merges = run.merges();
    if let Some(open) = merges.freezes().find(|freeze| freeze.ended.is_none()) {
        return failed(format!("a freeze that did not end: {open:?}"));
    }
    let whole = run.whole();
    let thawed = merges.freezes().filter_map(|freeze| freeze.ended).max();
    let since = thawed.into_iter().chain(aborted.values().copied()).max();
    let since = since.expect("an attempt was given up");
    Ok(Shown {
        open: began
            .iter()
            .map(|(begun, at)| aborted[begun].duration_since(*at))
            .collect(),
        froze: merges
            .freezes()
            .map(|freeze| freeze.lasted(whole))
            .collect(),
        serves: [LEFT, RIGHT].map(|range| run.serves_after(range, since)),
        proposed: run.proposals().seen(),
    })
}

/// The longest and the median.
fn span(mut times: Vec<Duration>) -> (Option<Duration>, Option<Duration>) {
    times.sort_unstable();
    (times.last().copied(), times.get(times.len() / 2).copied())
}

/// Runs `shape` on every seed. Each run has `attempts` that began, all given up by a coordinator.
fn holds(shape: Shape, attempts: usize) {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| read(&attempt(seed, shape), attempts));
    let (held, failed): (Vec<_>, Vec<_>) = shown.into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    let held: Vec<Shown> = held.into_iter().filter_map(Result::ok).collect();
    let all = |times: fn(&Shown) -> Vec<Duration>| span(held.iter().flat_map(times).collect());
    println!(
        "{shape:?}: {seeds} seeds, {} failed; longest and median: open {:?}, frozen {:?}, served \
         again {:?} and {:?}; proposals {:?} to {:?}, freezes {:?} to {:?}",
        failed.len(),
        all(|shown| shown.open.clone()),
        all(|shown| shown.froze.clone()),
        all(|shown| shown.serves[0].into_iter().collect()),
        all(|shown| shown.serves[1].into_iter().collect()),
        held.iter().map(|shown| shown.proposed).min(),
        held.iter().map(|shown| shown.proposed).max(),
        held.iter().map(|shown| shown.froze.len()).min(),
        held.iter().map(|shown| shown.froze.len()).max(),
    );
    assert!(failed.is_empty(), "{shape:?}:\n{}", failed.join("\n"));
    assert!(
        held.iter().all(|shown| shown.proposed >= attempts),
        "{shape:?}: an attempt ended without a record of who proposed that"
    );
    let never = held.iter().filter(|shown| shown.serves.contains(&None));
    assert_eq!(never.count(), 0, "{shape:?}: a range never served again");
}

/// **A coordinator that nothing disturbs** freezes the right range, waits, gives the attempt up and
/// frees the range.
#[test]
fn a_coordinator_gives_its_attempt_up_and_frees_the_right_range() {
    holds(Shape::Alone, 1);
}

/// **The leader of the left range is cut off** at each step of the attempt. The next leader carries it
/// to its end, or the leader of the right range asks what became of it.
#[test]
fn the_next_leader_of_the_left_range_carries_the_attempt_to_its_end() {
    for at in [Begun, Frozen, GivenUp] {
        holds(Shape::Lost(LEFT, at), 1);
    }
}

/// **The leader of the right range is cut off** at each step.
#[test]
fn an_attempt_ends_also_where_the_right_range_loses_its_leader() {
    for at in [Begun, Frozen, GivenUp] {
        holds(Shape::Lost(RIGHT, at), 1);
    }
}

/// **A late copy of `MergeBegin`** begins an attempt that nobody asked for. The coordinator ends it.
#[test]
fn a_late_copy_of_the_begin_begins_an_attempt_that_ends() {
    holds(Shape::LateBegin, 2);
}

/// **A late copy of `Subsume`** freezes the right range for an attempt that is over. No coordinator
/// has it in hand, so the range's own leader asks what became of it.
#[test]
fn a_late_copy_of_the_subsume_freezes_the_right_range_until_its_leader_asks() {
    holds(Shape::LateSubsume, 1);
}
