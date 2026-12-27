//! A merge that its coordinator carries out on a whole cluster until it gives it up
//! (`sim/merge/coordinated.rs`; SHARD.md §6), with clients on both ranges.
// D-261

use std::collections::BTreeMap;
use std::time::Duration;

use ananke_env::{Instant, RangeState, TraceEvent};
use ananke_sim::merge::coordinated::At::{Begun, Frozen, GivenUp};
use ananke_sim::merge::coordinated::{Attempt, NEXT, Shape, attempt, neighbours};
use ananke_sim::merge::{Freer, LEFT, RIGHT, Report};
use ananke_sim::{seeds, sweep};

/// The longest that it may take from the begin of an attempt, or of a freeze that came after it, until
/// both ranges serve again, where every leader stays. The most of 1,000 runs was 2.45 s with a late begin,
/// 2.41 s with a late freeze, and 1.44 s where nothing goes wrong.
const SERVES: Duration = Duration::from_secs(3);
/// The same where a leader is lost. The most was 2.77 s, with the leader lost at the abort. The leader
/// of a frozen range asks once in every wait, which is a second here. So the bound has room for one more
/// question that the network loses, and for two more entries that are sent again after 100 ms.
const SERVES_WITH_A_LEADER_LOST: Duration = Duration::from_secs(4);

/// What one run showed.
struct Shown {
    /// For each attempt, how long it took from its begin until the last replica of the right range was
    /// frozen for it, where every one was: a coordinator that waits for less can complete no merge.
    ready: Vec<Duration>,
    /// How long it took until its abort had applied on a node.
    open: Vec<Duration>,
    /// How long each freeze lasted.
    froze: Vec<Duration>,
    /// For each attempt, how long it took from its begin until both ranges served again, if they did. A
    /// freeze that began after its attempt had ended counts by itself, from its own begin.
    closed: Vec<Option<Duration>>,
    /// Who ended each freeze, in the order in which they began.
    freed: Vec<By>,
    /// Where the attempt froze nothing: for how long the right range had had a leader that the others
    /// reach when the abort applied. Zero stands for no such leader.
    idle: Option<Duration>,
    /// How many ends of an attempt were proposed.
    proposed: usize,
    /// Whether the range whose leader was cut off elected another one before that one came back.
    followed: bool,
}

/// Who proposed the end of a freeze.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum By {
    /// The coordinator on the leader that the run cut off, before the cut or once it was back.
    Lost,
    /// A coordinator on another node: in a run that lost the left range's leader, the next one.
    Coordinator,
    /// The leader of the right range by itself.
    OwnLeader,
}

/// Every check of the run; that each attempt was given up and each freeze ended; and that both ranges
/// are live on every node at the end.
fn read(Attempt { run, lost, next }: &Attempt, attempts: usize) -> Result<Shown, String> {
    run.check()?;
    let failed = |what: String| Err(format!("seed {}: {what}", run.seed));
    let mut began: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut aborted: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut frozen: BTreeMap<u64, BTreeMap<_, Instant>> = BTreeMap::new();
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
            TraceEvent::RangeSubsumed { begun, .. } => {
                let nodes = frozen.entry(*begun).or_default();
                nodes.entry(record.node).or_insert(record.at);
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
    let idle = match (merges.freezes().next(), lost) {
        (Some(_), _) => None,
        (None, None) => return failed("it froze nothing, and no leader was lost".into()),
        (None, Some(lost)) => {
            let given_up = aborted.values().max().expect("an attempt");
            Some(run.led_for(*given_up, *lost).unwrap_or_default())
        }
    };
    let by = |freer| match freer {
        Freer::Coordinator(node) if Some(node) == *lost => By::Lost,
        Freer::Coordinator(_) => By::Coordinator,
        Freer::OwnLeader => By::OwnLeader,
        Freer::Driver => unreachable!("nobody drives these runs"),
    };
    let whole = run.whole();
    let until_both_serve = |since: Instant, end: Instant| {
        let [left, right] = [LEFT, RIGHT].map(|range| run.serves_after(range, end));
        Some(end.duration_since(since) + left?.max(right?))
    };
    let (late, in_time): (Vec<_>, Vec<_>) = merges
        .freezes()
        .copied()
        .partition(|freeze| freeze.since > aborted[&freeze.begun]);
    let attempts = began.iter().map(|(begun, at)| {
        let own = in_time.iter().filter(|freeze| freeze.begun == *begun);
        let thawed = own.filter_map(|freeze| freeze.ended).max();
        until_both_serve(*at, aborted[begun].max(thawed.unwrap_or(*at)))
    });
    let late = late
        .iter()
        .map(|freeze| until_both_serve(freeze.since, freeze.ended.expect("each one ended")));
    let ready = |(begun, at): (&u64, &Instant)| {
        let nodes = frozen.get(begun).filter(|nodes| nodes.len() == 3)?;
        Some(nodes.values().max()?.duration_since(*at))
    };
    Ok(Shown {
        ready: began.iter().filter_map(ready).collect(),
        closed: attempts.chain(late).collect(),
        freed: run.freed_by().into_values().map(by).collect(),
        idle,
        open: began
            .iter()
            .map(|(begun, at)| aborted[begun].duration_since(*at))
            .collect(),
        froze: merges
            .freezes()
            .map(|freeze| freeze.lasted(whole))
            .collect(),
        proposed: run.proposals().seen(),
        followed: next.is_some() && next != lost,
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
    let freed = |who: By| {
        let ended = held.iter().flat_map(|shown| &shown.freed);
        ended.filter(|by| **by == who).count()
    };
    println!(
        "{shape:?}: {seeds} seeds, {} failed; longest and median: every replica frozen {:?}, open {:?}, \
         frozen {:?}, until both served {:?}; freed by the lost leader {}, by a coordinator {}, by its \
         own leader {}; {} froze nothing, their right range led for {:?}; proposals {:?} to {:?}, freezes {:?} to {:?}",
        failed.len(),
        all(|shown| shown.ready.clone()),
        all(|shown| shown.open.clone()),
        all(|shown| shown.froze.clone()),
        all(|shown| shown.closed.iter().copied().flatten().collect()),
        freed(By::Lost),
        freed(By::Coordinator),
        freed(By::OwnLeader),
        held.iter().filter(|shown| shown.idle.is_some()).count(),
        all(|shown| shown.idle.into_iter().collect()),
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
    // Where a leader is lost at the begin, the search for the next one can take the whole wait. That
    // was so in none of 2,000 runs, a thousand on either side. At a later step the range is frozen
    // already.
    let idle = held.iter().filter(|shown| shown.idle.is_some()).count();
    assert!(
        idle * 100 <= held.len(),
        "{shape:?}: {idle} of {seeds} runs froze nothing"
    );
    // Else the run is the undisturbed one under another name.
    if let Shape::Lost(..) = shape {
        let followed = held.iter().filter(|shown| shown.followed).count();
        println!("{shape:?}: another leader in {followed} of {seeds} runs");
        assert!(
            followed * 10 >= held.len() * 9,
            "{shape:?}: only {followed} of {seeds} runs had another leader while the first was cut off"
        );
    }
    let never = held.iter().filter(|shown| shown.closed.contains(&None));
    assert_eq!(never.count(), 0, "{shape:?}: a range never served again");
    let within = match shape {
        Shape::Lost(..) => SERVES_WITH_A_LEADER_LOST,
        _ => SERVES,
    };
    let longest = held.iter().flat_map(|shown| &shown.closed).flatten().max();
    assert!(
        longest <= Some(&within),
        "{shape:?}: both ranges served again only after {longest:?}, and not within {within:?}"
    );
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

/// **The same where no node remembers the abort**, since each has started again. The leader of the frozen
/// range finds the left range's leader through meta and asks it.
#[test]
fn the_leader_of_a_frozen_range_asks_the_left_range_where_its_node_has_no_record() {
    holds(Shape::LateSubsumeAfterStart, 1);
}

/// What a run of two neighbours showed.
struct Both {
    /// How many attempts the left range began, and how many the right one.
    began: [usize; 2],
    /// Whether an attempt of the one was open while one of the other was.
    together: bool,
    /// For each attempt of the left range, how long it took from its begin until both served again.
    closed: Vec<Option<Duration>>,
}

/// Every check of the run; that each attempt of either range was given up and each freeze ended; that
/// no node had the right range frozen while it took its own neighbour in, nor the other way round; and that
/// every range is live on every node at the end.
fn read_both(run: &Report) -> Result<Both, String> {
    run.check()?;
    let failed = |what: String| Err(format!("seed {}: {what}", run.seed));
    let mut open: BTreeMap<(u64, u64), (Instant, Option<Instant>)> = BTreeMap::new();
    let mut last = BTreeMap::new();
    for record in &run.records {
        match &record.event {
            TraceEvent::RangeDescriptor { range, state, .. } => {
                let before = last.insert((record.node, *range), state.clone());
                match (before, state) {
                    (Some(RangeState::Merging { .. }), RangeState::Subsumed { .. })
                    | (Some(RangeState::Subsumed { .. }), RangeState::Merging { .. }) => {
                        return failed(format!("range {range} merges on both sides: {record:?}"));
                    }
                    (_, RangeState::Merging { begun, .. }) => {
                        open.entry((*range, *begun)).or_insert((record.at, None));
                    }
                    _ => {}
                }
            }
            TraceEvent::RangeMergeAborted { range, begun, .. } => {
                if let Some((_, end)) = open.get_mut(&(*range, *begun)) {
                    end.get_or_insert(record.at);
                }
            }
            _ => {}
        }
    }
    if let Some(other) = last.iter().find(|(_, state)| **state != RangeState::Live) {
        return failed(format!("not live at the end: {other:?}"));
    }
    let merges = run.merges();
    if let Some(freeze) = merges.freezes().find(|freeze| freeze.ended.is_none()) {
        return failed(format!("a freeze that did not end: {freeze:?}"));
    }
    let mut spans = [Vec::new(), Vec::new()];
    for ((range, begun), (since, end)) in open {
        let Some(end) = end else {
            return failed(format!("range {range} did not give up its attempt {begun}"));
        };
        spans[usize::from(range == RIGHT)].push((begun, since, end));
    }
    let [left, right] = &spans;
    let together = left
        .iter()
        .any(|(_, since, end)| right.iter().any(|(_, from, to)| since < to && from < end));
    let closed = left.iter().map(|(begun, since, end)| {
        let own = merges.freezes().filter(|freeze| {
            (freeze.range, freeze.begun) == (RIGHT, *begun) && freeze.since < *end
        });
        let end = own
            .filter_map(|freeze| freeze.ended)
            .fold(*end, |last, thawed| last.max(thawed));
        let [left, right] = [LEFT, RIGHT].map(|range| run.serves_after(range, end));
        Some(end.duration_since(*since) + left?.max(right?))
    });
    Ok(Both {
        began: [left.len(), right.len()],
        together,
        closed: closed.collect(),
    })
}

/// **Two neighbours at once**: the left range is asked to take the right one in, and the right one to take
/// in its own neighbour. A range does one of the two at a time, so one attempt is refused, or it waits in vain
/// and is given up. No wait hangs on another one's: each ends by itself, and every range serves again.
#[test]
fn a_range_that_merges_to_its_right_is_not_taken_in_from_its_left() {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| read_both(&neighbours(seed)));
    let (held, failed): (Vec<_>, Vec<_>) = shown.into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    let held: Vec<Both> = held.into_iter().filter_map(Result::ok).collect();
    let count = |which: fn(&Both) -> bool| held.iter().filter(|both| which(both)).count();
    let of_both = count(|both| both.began.iter().all(|began| *began > 0));
    let together = count(|both| both.together);
    let closed: Vec<_> = held.iter().flat_map(|both| both.closed.clone()).collect();
    println!(
        "{LEFT}, {RIGHT} and {NEXT}: {seeds} seeds, {} failed; only the left one began in {}, only the right one in \
         {}, both in {of_both}, at the same time in {together}; at most {:?} attempts; until both served {:?}",
        failed.len(),
        count(|both| both.began[1] == 0),
        count(|both| both.began[0] == 0),
        held.iter().map(|both| both.began).max(),
        span(closed.iter().copied().flatten().collect()),
    );
    assert!(failed.is_empty(), "two neighbours:\n{}", failed.join("\n"));
    assert!(together > 0, "no two attempts were open at the same time");
    assert!(!closed.contains(&None), "a range never served again");
    let longest = closed.iter().flatten().max();
    assert!(
        longest <= Some(&SERVES),
        "both ranges served again only after {longest:?}, and not within {SERVES:?}"
    );
}
