//! A merge that its coordinator carries out on a whole cluster, to its end or until it gives it up
//! (`sim/merge/coordinated.rs`; SHARD.md §6), with clients on both ranges.
// D-261
// D-267: an attempt can be completed.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::{ClientOp, Instant, MergeEnd, RangeRemovedCause, RangeState, TraceEvent};
use ananke_shard::invariants::merge::applies::Precondition;
use ananke_shard::invariants::merge::fence::{FenceClause, fence};
use ananke_shard::invariants::{Checker, Fold};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::merge::across::{self, Across, across};
use ananke_sim::merge::after::{After, all_start_again, crash_at_the_merge};
use ananke_sim::merge::apart::{Apart, apart, moved_after_the_merge};
use ananke_sim::merge::behind::{Again, Behind, VALUE, behind};
use ananke_sim::merge::coordinated::At::{Begun, Frozen, GivenUp};
use ananke_sim::merge::coordinated::{Attempt, NEXT, Shape, attempt, first_merge, neighbours};
use ananke_sim::merge::crash::Moment;
use ananke_sim::merge::late::{Late, late_copy, late_copy_of_an_entry};
use ananke_sim::merge::moved::{Ending, Moved, moved};
use ananke_sim::merge::outside::outside;
use ananke_sim::merge::resplit::{Hears, Resplit, resplit};
use ananke_sim::merge::stalled::stalled;
use ananke_sim::merge::unfed::{Run, Unfed, unfed};
use ananke_sim::merge::whole::{leaderless, left_out, taken_in};
use ananke_sim::merge::{Freer, LEFT, RIGHT, Report};
use ananke_sim::raft::node_range_of_key;
use ananke_sim::shard::{meta_convergence_bound, meta_lags_of};
use ananke_sim::{seeds, sweep};
use bytes::Bytes;

/// The longest that it may take from the begin of an attempt, or of a freeze that came after it, until
/// both ranges serve again, where every leader stays. The most of 1,000 runs was 2.42 s with a late freeze,
/// 1.47 s with a late begin, and 1.36 s with a replica down.
const SERVES: Duration = Duration::from_secs(3);
/// The same where a leader is lost. The most was 2.77 s, with the leader lost at the abort. The leader
/// of a frozen range asks once in every wait, which is a second here. So the bound has room for one more
/// question that the network loses, and for two more entries that are sent again after 100 ms.
const SERVES_WITH_A_LEADER_LOST: Duration = Duration::from_secs(4);
/// The same where the leader that was lost is back as soon as its range has another one. The most of 1,000
/// runs was 1.16 s (run 52145787801).
// D-267
const SERVES_WITH_A_LEADER_BACK: Duration = Duration::from_secs(2);
/// The same with two neighbours that both ask. The most of 1,000 runs was 0.50 s (run 52145787801).
// D-267
const SERVES_WITH_TWO_THAT_ASK: Duration = Duration::from_secs(2);

/// From the begin of each attempt, as its coordinator's node applied it, to the proposal of the `Merge` there.
// D-267
fn proposed_after(run: &Report) -> Vec<Duration> {
    let (mut begun, mut after) = (BTreeMap::new(), Vec::new());
    for record in &run.records {
        match &record.event {
            TraceEvent::RangeDescriptor {
                range,
                state: RangeState::Merging { begun: at, .. },
                ..
            } => {
                begun.entry((record.node, *range, *at)).or_insert(record.at);
            }
            TraceEvent::RangeMergeProposed {
                range,
                begun: at,
                end: MergeEnd::Merge,
                ..
            } => {
                if let Some(since) = begun.remove(&(record.node, *range, *at)) {
                    after.push(record.at.duration_since(since));
                }
            }
            _ => {}
        }
    }
    after
}

/// Says how long the coordinators of `runs` took until they proposed the `Merge`, and how often a request met an
/// open split.
// D-267
fn waits<'a>(what: &str, runs: impl Iterator<Item = &'a Shown>) {
    let (mut times, mut open) = (Vec::<Duration>::new(), 0);
    for run in runs {
        times.extend(run.waited.iter().copied());
        open += run.split_open;
    }
    times.sort_unstable();
    let of = |share: usize| times.get(times.len() * share / 100).copied();
    println!(
        "{what}: from the begin to the proposal of the merge {:?} in the median, {:?} at 99 of 100, {:?} at most, \
         {} proposals; refused with an open split {open}",
        of(50),
        of(99),
        times.last(),
        times.len()
    );
}

/// How an attempt ended.
// D-267
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum End {
    /// The left range took the right one in.
    Merged,
    /// The coordinator gave it up.
    GivenUp,
}

/// The same where nothing goes wrong and the attempt is completed. The most of 1,000 runs was 0.47 s.
// D-267
const SERVES_COMPLETED: Duration = Duration::from_millis(1500);
/// The longest that it may take from the first server that has taken the right range in until the meta range
/// names the left one for the keys of both. The most of 1,000 runs was 0.42 s.
// D-267
const NAMED: Duration = Duration::from_millis(1500);

/// What one run showed.
struct Shown {
    /// From the begin of each completed attempt until its coordinator proposed the `Merge`. An attempt is given
    /// up where this would be longer than the coordinator's wait.
    // D-267
    waited: Vec<Duration>,
    /// How many of the operator's requests a leader refused since the range had an open split.
    // D-267
    split_open: usize,
    /// How each attempt ended, in the order in which they began.
    // D-267
    ends: Vec<End>,
    /// For each attempt, how long it took from its begin until the last replica of the right range was
    /// frozen for it, where every one was: a coordinator that waits for less can complete no merge.
    ready: Vec<Duration>,
    /// How long it took until its end, the merge or the abort, had applied on a node.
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

/// Every check of the run; that each attempt and each freeze ended; and that at the end every node has both
/// ranges and they are live, or that every node has the left one alone, which is live.
fn read(Attempt { run, lost, next }: &Attempt, attempts: usize) -> Result<Shown, String> {
    run.check()?;
    let failed = |what: String| Err(format!("seed {}: {what}", run.seed));
    let mut began: BTreeMap<u64, Instant> = BTreeMap::new();
    let mut ended: BTreeMap<u64, (Instant, End)> = BTreeMap::new();
    let mut frozen: BTreeMap<u64, BTreeMap<_, Instant>> = BTreeMap::new();
    let mut gone = BTreeSet::new();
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
                ended.entry(*begun).or_insert((record.at, End::GivenUp));
            }
            TraceEvent::RangeMerged { begun, .. } => {
                ended.entry(*begun).or_insert((record.at, End::Merged));
            }
            TraceEvent::RangeRemoved { range: RIGHT, .. } => {
                last.remove(&(record.node, RIGHT));
                gone.insert(record.node);
            }
            TraceEvent::RangeSubsumed { begun, .. } => {
                let nodes = frozen.entry(*begun).or_default();
                nodes.entry(record.node).or_insert(record.at);
            }
            _ => {}
        }
    }
    if began.len() != attempts || !began.keys().eq(ended.keys()) {
        return failed(format!("attempts {began:?}, ended {ended:?}"));
    }
    let merged = ended.values().any(|(_, end)| *end == End::Merged);
    if gone.len() != 3 * usize::from(merged) {
        return failed(format!(
            "{ended:?}, and the right range is gone from {gone:?}"
        ));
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
            let (given_up, _) = ended.values().max().expect("an attempt");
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
        .partition(|freeze| freeze.since > ended[&freeze.begun].0);
    let attempts = began.iter().map(|(begun, at)| {
        let own = in_time.iter().filter(|freeze| freeze.begun == *begun);
        let thawed = own.filter_map(|freeze| freeze.ended).max();
        until_both_serve(*at, ended[begun].0.max(thawed.unwrap_or(*at)))
    });
    let late = late
        .iter()
        .map(|freeze| until_both_serve(freeze.since, freeze.ended.expect("each one ended")));
    let ready = |(begun, at): (&u64, &Instant)| {
        let nodes = frozen.get(begun).filter(|nodes| nodes.len() == 3)?;
        Some(nodes.values().max()?.duration_since(*at))
    };
    Ok(Shown {
        waited: proposed_after(run),
        split_open: run.split_open,
        ends: ended.values().map(|(_, end)| *end).collect(),
        ready: began.iter().filter_map(ready).collect(),
        closed: attempts.chain(late).collect(),
        freed: run.freed_by().into_values().map(by).collect(),
        idle,
        open: began
            .iter()
            .map(|(begun, at)| ended[begun].0.duration_since(*at))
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

/// Runs `shape` on every seed. Each run has as many attempts as `ends` has places, and each ends in one
/// of the ways that stand there. Gives back how many runs ended in each way.
fn holds(shape: Shape, ends: &[&[End]]) -> BTreeMap<Vec<End>, usize> {
    let (seeds, attempts) = (seeds(), ends.len());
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
    let mut came: BTreeMap<Vec<End>, usize> = BTreeMap::new();
    for shown in &held {
        *came.entry(shown.ends.clone()).or_default() += 1;
    }
    println!("{shape:?}: the attempts ended {came:?}");
    waits(&format!("{shape:?}"), held.iter());
    assert!(failed.is_empty(), "{shape:?}:\n{}", failed.join("\n"));
    let as_they_can = |came: &Vec<End>| came.iter().zip(ends).all(|(end, may)| may.contains(end));
    assert!(
        came.keys().all(as_they_can),
        "{shape:?}: {came:?}, and not {ends:?}"
    );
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
    if let Shape::Lost(..) | Shape::Back(..) = shape {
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
        Shape::Alone => SERVES_COMPLETED,
        Shape::Lost(..) => SERVES_WITH_A_LEADER_LOST,
        Shape::Back(..) => SERVES_WITH_A_LEADER_BACK,
        _ => SERVES,
    };
    let longest = held.iter().flat_map(|shown| &shown.closed).flatten().max();
    assert!(
        longest <= Some(&within),
        "{shape:?}: both ranges served again only after {longest:?}, and not within {within:?}"
    );
    came
}

/// The attempt was given up.
const GIVEN_UP: &[End] = &[End::GivenUp];
/// It was completed.
const MERGED: &[End] = &[End::Merged];
/// It can end in either way.
const EITHER: &[End] = &[End::Merged, End::GivenUp];

/// **A coordinator that nothing disturbs** freezes the right range and completes the attempt once every
/// replica has applied that.
// D-267
#[test]
fn a_coordinator_that_nothing_disturbs_completes_its_attempt() {
    holds(Shape::Alone, &[MERGED]);
}

/// **A coordinator that hears nothing of one replica** freezes the right range, waits, gives the attempt up
/// and frees the range.
#[test]
fn a_coordinator_gives_its_attempt_up_and_frees_the_right_range() {
    holds(Shape::Down, &[GIVEN_UP]);
}

/// **A leader that comes back in time.** The leader of either range is cut off, until the range has elected
/// another one. No attempt can be completed while a replica cannot be reached, and most are afterwards.
// D-267
#[test]
fn an_attempt_is_completed_also_after_a_leader_was_lost_and_is_back() {
    for range in [LEFT, RIGHT] {
        for at in [Begun, Frozen] {
            let came = holds(Shape::Back(range, at), &[EITHER]);
            assert!(
                came.contains_key(MERGED),
                "{range} {at:?}: none was completed"
            );
        }
    }
}

/// Cuts the leader of `range` off at each step, for good as far as the attempt goes. So it is given up, but
/// where the leader's own replica of the right range had said before the cut that it is frozen.
fn loses_a_leader(range: u64) {
    for at in [Begun, Frozen] {
        let came = holds(Shape::Lost(range, at), &[EITHER]);
        assert!(
            came.contains_key(GIVEN_UP),
            "{range} {at:?}: none was given up"
        );
    }
    holds(Shape::Lost(range, GivenUp), &[GIVEN_UP]);
}

/// **The leader of the left range is cut off** at each step of the attempt. The next leader carries it
/// to its end, or the leader of the right range asks what became of it.
#[test]
fn the_next_leader_of_the_left_range_carries_the_attempt_to_its_end() {
    loses_a_leader(LEFT);
}

/// **The leader of the right range is cut off** at each step.
#[test]
fn an_attempt_ends_also_where_the_right_range_loses_its_leader() {
    loses_a_leader(RIGHT);
}

/// **A late copy of `MergeBegin`** begins an attempt that nobody asked for. The coordinator ends it: every
/// server is back by then, so the left range takes the right one in.
#[test]
fn a_late_copy_of_the_begin_begins_an_attempt_that_ends() {
    holds(Shape::LateBegin, &[GIVEN_UP, EITHER]);
}

/// **A late copy of `Subsume`** freezes the right range for an attempt that is over. No coordinator
/// has it in hand, so the range's own leader asks what became of it.
#[test]
fn a_late_copy_of_the_subsume_freezes_the_right_range_until_its_leader_asks() {
    holds(Shape::LateSubsume, &[GIVEN_UP]);
}

/// **The same where no node remembers the abort**, since each has started again. The leader of the frozen
/// range finds the left range's leader through meta and asks it.
#[test]
fn the_leader_of_a_frozen_range_asks_the_left_range_where_its_node_has_no_record() {
    holds(Shape::LateSubsumeAfterStart, &[GIVEN_UP]);
}

/// What a run of two neighbours showed.
struct Both {
    /// How many of the operator's requests a leader refused since the range had an open split.
    // D-267
    split_open: usize,
    /// How many attempts the left range began, and how many the right one.
    began: [usize; 2],
    /// Whether an attempt of the one was open while one of the other was.
    together: bool,
    /// For each attempt of the left range, how long it took from its begin until both served again.
    closed: Vec<Option<Duration>>,
}

/// Every check of the run; that each attempt of either range and each freeze ended; that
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
            TraceEvent::RangeRemoved { range, .. } => {
                last.remove(&(record.node, *range));
            }
            TraceEvent::RangeMergeAborted { range, begun, .. }
            | TraceEvent::RangeMerged { range, begun, .. } => {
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
            return failed(format!("range {range} did not end its attempt {begun}"));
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
        split_open: run.split_open,
        began: [left.len(), right.len()],
        together,
        closed: closed.collect(),
    })
}

/// **Two neighbours at once**: the left range is asked to take the right one in, and the right one to take
/// in its own neighbour. A range does one of the two at a time, so one attempt is refused, or it waits in vain
/// and is given up, or it takes the other's place once that one has ended. No wait hangs on another one's:
/// each ends by itself, and every range serves again.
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
    let open: usize = held.iter().map(|both| both.split_open).sum();
    println!("{LEFT}, {RIGHT} and {NEXT}: refused with an open split {open}");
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
        longest <= Some(&SERVES_WITH_TWO_THAT_ASK),
        "both ranges served again only after {longest:?}, and not within {SERVES_WITH_TWO_THAT_ASK:?}"
    );
}

/// What the first merge of a run showed.
struct First {
    /// What every attempt shows.
    shown: Shown,
    /// From the begin to the first server that had taken the right range in, and to the last.
    merged: (Duration, Duration),
    /// From the first until the meta range named the left one for the keys of both.
    named: Duration,
    /// How many of the right range's keys had an acknowledged write before the merge.
    written: usize,
}

/// Every check of the run, with what [`read`] asks. Then: every key of the right range that had an
/// acknowledged write before the first server took that range in is read once the last one has, and an answer
/// comes back. By then no server has the right range, so the left one gives it, and the check of all the
/// clients' operations holds the value against every write. The meta range names the left one, at its new
/// generation, for the keys of both.
fn first(run: &Attempt) -> Result<First, String> {
    let shown = read(run, 1)?;
    let run = &run.run;
    let failed = |what: &str| format!("seed {}: {what}", run.seed);
    let merged: Vec<Instant> = run
        .records
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RangeMerged { .. }))
        .map(|record| record.at)
        .collect();
    let (Some(since), Some(until)) = (merged.first(), merged.last()) else {
        let steps = run.records.iter().filter(|record| {
            matches!(
                record.event,
                TraceEvent::RaftLeader {
                    range: LEFT | RIGHT,
                    ..
                } | TraceEvent::RangeSubsumed { .. }
                    | TraceEvent::RangeMergeProposed { .. }
                    | TraceEvent::RangeMergeAborted { .. }
            )
        });
        let steps: Vec<String> = steps
            .map(|record| format!("{:?} {:?} {:?}", record.at, record.node, record.event))
            .collect();
        return Err(failed(&format!("no merge:\n{}", steps.join("\n"))));
    };
    let mut begun = None;
    let mut whole = None;
    let mut named = None;
    let mut asked = BTreeMap::new();
    let (mut written, mut read) = (BTreeSet::new(), BTreeSet::new());
    for record in &run.records {
        match &record.event {
            TraceEvent::RangeDescriptor {
                range: LEFT,
                start,
                end,
                generation,
                state,
                ..
            } => match state {
                RangeState::Merging { .. } => begun = begun.or(Some(record.at)),
                _ if record.at >= *since => {
                    whole.get_or_insert((start.clone(), end.clone(), *generation));
                }
                _ => {}
            },
            TraceEvent::MetaApplied { descriptors, .. } => {
                let ours = descriptors.iter().find(|named| named.range == LEFT);
                let ours =
                    ours.map(|named| (named.start.clone(), named.end.clone(), named.generation));
                if named.is_none() && whole.is_some() && ours == whole {
                    named = Some(record.at);
                }
            }
            TraceEvent::ClientInvoke { client, seq, op }
                if node_range_of_key(op.key()) == RIGHT =>
            {
                asked.insert((*client, *seq), (record.at, op.clone()));
            }
            TraceEvent::ClientReturn { client, seq, .. } => match asked.remove(&(*client, *seq)) {
                Some((_, ClientOp::Put { key, .. })) if record.at < *since => {
                    written.insert(key);
                }
                Some((at, ClientOp::Get { key })) if at >= *until => {
                    read.insert(key);
                }
                _ => {}
            },
            _ => {}
        }
    }
    if !written.is_subset(&read) {
        return Err(failed(&format!(
            "written {written:?}, and read back {read:?}"
        )));
    }
    let begun = begun.ok_or_else(|| failed("no begin"))?;
    let named = named.ok_or_else(|| failed("meta never named the merged range"))?;
    Ok(First {
        shown,
        merged: (since.duration_since(begun), until.duration_since(begun)),
        named: named.checked_duration_since(*since).unwrap_or_default(),
        written: written.len(),
    })
}

/// **The first merge.** Three nodes as they ship, an operator who asks for the merge of two live neighbours,
/// and clients that write and read the keys of both before, during and after it. It is completed on every
/// seed, no acknowledged write is lost, and the meta range learns of it.
// D-267
#[test]
fn two_live_neighbours_become_one_range() {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| first(&first_merge(seed)));
    let (held, failed): (Vec<_>, Vec<_>) = shown.into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    let held: Vec<First> = held.into_iter().filter_map(Result::ok).collect();
    let all = |time: fn(&First) -> Duration| span(held.iter().map(time).collect());
    println!(
        "the first merge: {seeds} seeds, {} failed; longest and median from the begin: taken in by the first {:?}, by \
         the last {:?}; named by meta after the first {:?}; keys written before {:?} to {:?}",
        failed.len(),
        all(|shown| shown.merged.0),
        all(|shown| shown.merged.1),
        all(|shown| shown.named),
        held.iter().map(|shown| shown.written).min(),
        held.iter().map(|shown| shown.written).max(),
    );
    waits("the first merge", held.iter().map(|first| &first.shown));
    assert!(failed.is_empty(), "the first merge:\n{}", failed.join("\n"));
    assert!(
        held.iter().all(|shown| shown.written == 2),
        "every key of the right range had an acknowledged write"
    );
    let named = held.iter().map(|shown| shown.named).max();
    assert!(
        named <= Some(NAMED),
        "meta named the merged range only after {named:?}, and not within {NAMED:?}"
    );
}

/// Judges every seed's `run` of a late copy by `judge` and says when the copies came: the soonest and the latest
/// after the last node had taken the right half in. Every copy names the range from before the split, and the
/// merge's generation is above. No run is kept: the traces of a night's seeds do not fit in a machine's memory.
fn late_copies(what: &str, run: impl Fn(u64) -> Late + Sync, judge: impl Fn(u64, &Late) + Sync) {
    let shown = sweep(seeds(), |seed| {
        let late = run(seed);
        judge(seed, &late);
        let (after, (named, gave)) = (late.after, late.generations);
        assert!(after > Duration::ZERO, "seed {seed}: {after:?}");
        assert!(named < gave, "seed {seed}: names {named}, the merge {gave}");
        (after, late.run.split_open)
    });
    let after = || shown.iter().map(|one| one.0);
    println!(
        "{what}: {} seeds; the copy came {:?} to {:?} after the last node had merged; refused with an open \
         split {}",
        shown.len(),
        after().min(),
        after().max(),
        shown.iter().map(|one| one.1).sum::<usize>()
    );
}

/// **What the fence of a merge is for.** A range is split, and refuses a write of a key that has moved. The
/// client writes it in the right half under a new number, and a merge brings that half back. A late copy of
/// the first request is refused again: the write has taken effect once, and what another client wrote
/// since stands.
// D-267
#[test]
fn a_late_copy_from_before_a_merge_takes_no_effect() {
    let run = |seed| late_copy(seed, RangeVariants::correct());
    late_copies("the late copy", run, |seed, late| {
        late.run.check().expect("the run is right");
        assert_eq!(late.effects, 1, "seed {seed}");
        assert_eq!(late.refused, (1, 1), "seed {seed}: at the split and late");
    });
}

/// The same orders on nodes without the fence. The late copy writes a second time, and two checks say so on
/// every seed, each by itself: the fence's own, and the clients' history, in which a value comes back.
// D-267
#[test]
fn without_the_fence_a_late_copy_writes_a_second_time() {
    let without = RangeVariants::of(&[RangeVariant::MergeWithoutTheFence]);
    let run = |seed| late_copy(seed, without);
    late_copies("the late copy, without the fence", run, |seed, late| {
        assert_eq!((late.effects, late.refused), (2, (1, 0)), "seed {seed}");
        let fence = fence(&late.run.records).verdict_of(FenceClause::TakesNoEffect);
        let fault = fence.expect_err("the fence's own check");
        assert!(fault.contains("gave an effect to"), "seed {seed}: {fault}");
        late.run
            .linearizable()
            .expect_err("the value that was overwritten comes back");
        late.run.check().expect_err("the run's checks");
    });
}

/// **A write that had an entry when the split applied takes effect once too** (SHARD.md §3). It was refused there,
/// at the apply, and the client wrote again in the right half. The copy comes when that half is back. The leader
/// remembers what it proposed for as long as the entry stands in its log, and says nothing. One that has failed since
/// remembers nothing and has the fence, which refuses the copy. The record alone holds it as well, on nodes without the
/// fence.
// D-249, D-271
#[test]
fn a_late_copy_of_an_entry_that_a_split_refused_takes_no_effect() {
    let correct = RangeVariants::correct();
    let without = RangeVariants::of(&[RangeVariant::MergeWithoutTheFence]);
    let shapes = [
        ("the record and the fence", correct, false, 0),
        ("the record alone", without, false, 0),
        ("the fence alone", correct, true, 1),
    ];
    for (held_by, variants, forgotten, late_refusals) in shapes {
        let run = |seed| late_copy_of_an_entry(seed, variants, forgotten);
        let what = format!("the late copy of an entry, held by {held_by}");
        late_copies(&what, run, |seed, late| {
            let checked = late.run.check();
            checked.unwrap_or_else(|named| panic!("held by {held_by}: {named}"));
            assert_eq!(
                late.proposed, 1,
                "seed {seed}: entries of the first request"
            );
            assert_eq!(late.effects, 1, "seed {seed}, held by {held_by}");
            let refused = (1, late_refusals);
            assert_eq!(late.refused, refused, "seed {seed}, held by {held_by}");
        });
    }
}

/// With neither of the two, that copy writes a second time on every seed, and the clients' history says so.
// D-249, D-271
#[test]
fn without_the_record_and_the_fence_a_late_copy_of_an_entry_writes_a_second_time() {
    let without = RangeVariants::of(&[RangeVariant::MergeWithoutTheFence]);
    let run = |seed| late_copy_of_an_entry(seed, without, true);
    late_copies(
        "the late copy of an entry, held by nothing",
        run,
        |seed, late| {
            let seen = (late.proposed, late.effects, late.refused);
            assert_eq!(seen, (1, 2, (1, 0)), "seed {seed}");
            late.run
                .linearizable()
                .expect_err("the value that was overwritten comes back");
        },
    );
}

/// How long the meta range took to name the left range as the merge left it, from the first server that had
/// taken the right one in. `None` if it never did, or if nothing merged.
// D-267
fn meta_names_it_after(run: &Report) -> Option<Duration> {
    let merged = |event: &TraceEvent| matches!(event, TraceEvent::RangeMerged { .. });
    let first = run.records.iter().find(|record| merged(&record.event))?;
    let lags = meta_lags_of(&run.records, first.at);
    lags.iter().find(|lag| lag.range == LEFT)?.lag()
}

/// The folds as they stand right behind the first server that takes the right range in.
// D-267
fn at_the_first_merge(run: &Report) -> Checker {
    let mut checker = Checker::new(true);
    for record in &run.records {
        checker.push(record);
        if matches!(record.event, TraceEvent::RangeMerged { .. }) {
            return checker;
        }
    }
    panic!("seed {}: nothing merged", run.seed)
}

/// **Shape (a) of SHARD.md §10.** With the right range's replica moved away, the leader refuses the merge and
/// says how both ranges stand. With it back, two generations higher, the merge is completed. The meta range
/// names the left one for all its keys within the bound that every other change of it has.
// D-267
#[test]
fn ranges_whose_voters_are_apart_merge_once_they_are_brought_together() {
    // A run's trace is let go of once it has been read: a thousand of them fill a machine.
    let shown = sweep(seeds(), |seed| {
        let Apart {
            run,
            refused,
            generations,
        } = apart(seed, RangeVariants::correct());
        run.check().expect("the run is right");
        let (left, right) = refused.expect("the first request is refused");
        let voters = |one: &ananke_shard::descriptor::RangeDescriptor| {
            one.voters
                .iter()
                .map(|voter| voter.0)
                .collect::<BTreeSet<_>>()
        };
        assert_eq!(voters(&left), BTreeSet::from([1, 2, 3]), "seed {seed}");
        assert_eq!(voters(&right), BTreeSet::from([1, 2, 4]), "seed {seed}");
        let (left, right) = generations;
        assert_eq!(right, left + 2, "seed {seed}: one for each move");
        let folds = run.folds();
        let applies = folds.applies();
        assert_eq!((applies.judged(), applies.open()), (3, 0), "seed {seed}");
        let named = meta_names_it_after(&run);
        assert!(
            named.is_some_and(|after| after <= meta_convergence_bound()),
            "seed {seed}: meta names the merged range after {named:?}"
        );
        (named, run.split_open)
    });
    println!(
        "shape (a): {} seeds; meta names the merged range after at most {:?}; refused with an open split {}",
        shown.len(),
        shown.iter().map(|(named, _)| named).max(),
        shown.iter().map(|(_, open)| open).sum::<usize>()
    );
}

/// A range that has taken its neighbour in is moved as any other. The operator's driver knows the generation at
/// which it gained the keys, so its first look is the last one that it needs. In the end the range has its
/// replica on node 4 and none on node 3, and holds the keys of both.
// D-280
#[test]
fn a_range_that_has_merged_is_moved_like_any_other() {
    let ends = sweep(seeds(), |seed| {
        let run = moved_after_the_merge(seed);
        run.check().expect("the run is right");
        let stated = run
            .records
            .iter()
            .rev()
            .find_map(|record| match &record.event {
                TraceEvent::RangeDescriptor {
                    range: LEFT,
                    voters,
                    state: RangeState::Live,
                    ..
                } => Some(voters.iter().copied().collect::<BTreeSet<_>>()),
                _ => None,
            });
        assert_eq!(stated, Some(BTreeSet::from([1, 2, 4])), "seed {seed}");
        let of = |wanted: fn(&TraceEvent) -> bool| {
            run.records
                .iter()
                .find(|record| wanted(&record.event))
                .map(|record| record.at)
        };
        let merged = of(|event| matches!(event, TraceEvent::RangeMerged { .. })).expect("merged");
        let left = of(|event| matches!(event, TraceEvent::RangeRemoved { range: LEFT, .. }));
        assert!(
            left.is_some_and(|at| at > merged),
            "seed {seed}: node 3 let it go before the merge or never"
        );
        left.expect("it did").duration_since(merged)
    });
    println!(
        "a merged range moved: {} seeds, its old replica gone at most {:?} after the merge",
        ends.len(),
        ends.iter().max()
    );
}

/// Without any check of the voters the first request goes through, and check 11 names the merge at the first
/// server that carries it out, on every seed.
// D-267
#[test]
fn a_merge_of_ranges_whose_voters_are_apart_is_seen() {
    let divergent = RangeVariants::of(&[RangeVariant::MergeDivergentReplicas]);
    let runs = sweep(seeds(), |seed| {
        let Apart { run, refused, .. } = apart(seed, divergent);
        assert!(refused.is_none(), "seed {seed}: the first request begins");
        let folds = at_the_first_merge(&run);
        let voters = folds.applies().verdict_of(Precondition::SameVoters);
        let fault = voters.expect_err("check 11 at the first merge");
        assert!(fault.contains("had the voters"), "seed {seed}: {fault}");
        folds.verdict_of(Fold::MergeApplies).expect_err("check 11");
    });
    println!("shape (a), divergent replicas: {} seeds", runs.len());
}

/// A merged range that takes only its own generation up stands below the right one, which two moves have
/// raised. Check 18 names that at the merge on every seed. Two more see what comes of it, each asked
/// by itself: check 10, where a client writes a key that the right range wrote, and the bound on the meta range,
/// which keeps the right range's record.
// D-267
#[test]
fn a_merged_range_below_the_one_that_it_took_in_is_seen() {
    let low = RangeVariants::of(&[RangeVariant::MergeTakesLeftGeneration]);
    let shown = sweep(seeds(), |seed| {
        let Apart { run, refused, .. } = apart(seed, low);
        assert!(refused.is_some(), "seed {seed}: the voters are looked at");
        let folds = run.folds();
        let speaks = |fold| folds.verdict_of(fold).is_err();
        let unnamed = meta_names_it_after(&run).is_none();
        (
            speaks(Fold::SplitLineage),
            speaks(Fold::GenerationsRise),
            unnamed,
        )
    });
    let of = |which: fn(&(bool, bool, bool)) -> bool| shown.iter().filter(|one| which(one)).count();
    let (lineage, writes, unnamed) = (of(|one| one.0), of(|one| one.1), of(|one| one.2));
    println!(
        "shape (a), the left generation: {} seeds; check 18 speaks on {lineage}, check 10 on {writes}, and meta \
         never names the merged range on {unnamed}",
        shown.len()
    );
    assert_eq!(lineage, shown.len(), "check 18");
    // As measured over 1,000 seeds: meta on every one, and check 10 on 288, where a client writes in time.
    assert_eq!(unnamed, shown.len(), "the bound on the meta range");
    assert!(writes > 0, "check 10 on some seed");
}

/// **Cut off across the merge.** A server held the right range frozen while the others merged and cut the
/// log. The snapshot that it gets ends that replica, and as the leader the server then answers both halves
/// with what was written while it was away.
// D-272
#[test]
fn a_server_that_was_away_across_the_merge_is_fed_and_serves_both_halves() {
    let took = sweep(seeds(), |seed| {
        let Across {
            run,
            held_frozen,
            causes,
            took,
            read,
            answered,
            ..
        } = across(seed, RangeVariants::correct());
        run.check().expect("the run is right");
        assert!(held_frozen, "seed {seed}: the right range is there, frozen");
        assert_eq!(causes, [RangeRemovedCause::Replaced], "seed {seed}");
        let value = || Some(Some(Bytes::from_static(across::VALUE.as_bytes())));
        assert_eq!(read, [value(), value()], "seed {seed}");
        (took, answered)
    });
    let itself = took
        .iter()
        .filter(|(_, answered)| *answered == [true, true]);
    println!(
        "cut off across the merge: {} seeds; the right range left the server at most {:?} after the cut; it \
         answered both reads itself in {}",
        took.len(),
        took.iter().map(|(took, _)| took).max(),
        itself.count()
    );
}

/// **Split again behind the merge.** The merged range was split at the old boundary or below it while a server
/// was away that holds the right range frozen. So a new range has that one's keys. Where the server hears the
/// new range first, its snapshot waits for as long as the server's own left range may still take the frozen
/// one in. Then the frozen one goes, and as the leader of both ranges the server answers for both.
// D-272, D-208
#[test]
fn a_new_range_over_a_frozen_one_waits_until_the_left_range_is_behind_the_merge() {
    let shown = sweep(seeds(), |seed| {
        let hears = [Hears::Left, Hears::New][usize::from(seed % 2 == 1)];
        let Resplit {
            run,
            held_frozen,
            causes,
            waited,
            by_the_new,
            took,
            read,
            answered,
        } = resplit(seed, hears, RangeVariants::correct());
        run.check().expect("the run is right");
        assert!(held_frozen, "seed {seed}: the right range is there, frozen");
        assert_eq!(causes, [RangeRemovedCause::Replaced], "seed {seed}");
        assert!(
            waited > 0 || hears == Hears::Left,
            "seed {seed}: the new range's snapshot did not wait"
        );
        let value = || Some(Some(Bytes::from_static(across::VALUE.as_bytes())));
        assert_eq!(read, [value(), value()], "seed {seed}");
        (hears, waited, by_the_new, took, answered)
    });
    for hears in [Hears::Left, Hears::New] {
        let of: Vec<_> = shown.iter().filter(|run| run.0 == hears).collect();
        let new = of.iter().filter(|run| run.2).count();
        println!(
            "split again behind the merge, {hears:?} first: {} seeds; the new range's snapshot waited in {}, \
             {:?} times at most; the right range went for the new one in {new}, {:?} after the cut at most; the \
             server answered both reads itself in {}",
            of.len(),
            of.iter().filter(|run| run.1 > 0).count(),
            of.iter().map(|run| run.1).max(),
            of.iter().map(|run| run.3).max(),
            of.iter().filter(|run| run.4 == [true, true]).count()
        );
        assert!(
            new > 0,
            "{hears:?}: the new range's snapshot never ended it"
        );
    }
}

/// A run in which a server was moved out of both ranges before they merged, and what its two endings have in
/// common: it was back with a live right range that never froze there, and clients read behind the merge.
// D-272
fn moved_out(seed: u64, ending: Ending) -> Moved {
    let after = moved(seed, ending, RangeVariants::correct());
    after.run.check().expect("the run is right");
    assert!(
        after.held_live,
        "seed {seed}: the right range is there, live, and never froze there"
    );
    let value = || Some(Some(Bytes::from_static(across::VALUE.as_bytes())));
    assert_eq!(after.read, [value(), value()], "seed {seed}");
    after
}

/// How long the right range may stay on a server that nobody wants back, from the end of its cut.
///
/// The server's node asks about it every two seconds, which is ten of the longest election timeouts. A
/// question goes to `meta` and then to the leader of the range that has the keys now. That is four messages,
/// and one message in twenty is lost, so about one question in five comes to nothing. Over 1,000 seeds the
/// range was there still after 2 s in 443, after 4 s in 104, after 6 s in 14 and after 8 s in 3, and 8.22 s
/// was the longest. As each two seconds leave a fifth of them, about one in a hundred million crosses this.
const ENDS: Duration = Duration::from_secs(24);
/// How long it stays in all but one run in 200. About one in 1,500 takes longer.
const MOSTLY_ENDS: Duration = Duration::from_secs(10);

/// **Moved out before the merge.** Two ranges merged without a server that has old replicas of both. It
/// hears from the merged range's leader that the left one goes on without it and that the right one has
/// ended. Both leave it, its next start has the mark of each, and it answers no client.
// D-272, D-208
#[test]
fn a_server_that_was_moved_out_before_the_merge_hears_that_the_right_range_has_ended() {
    let mut took = sweep(seeds(), |seed| {
        let after = moved_out(seed, Ending::Outside);
        let [left, right] = &after.gone;
        let ended = (RangeRemovedCause::Ended, Some(u64::MAX));
        assert_eq!(*right, [ended], "seed {seed}");
        let [(RangeRemovedCause::Collected, Some(out))] = left[..] else {
            panic!("seed {seed}: the left range left the server by {left:?}")
        };
        let (holds, marks) = after.restated.expect("the server starts again");
        assert_eq!(marks, [(LEFT, out), (RIGHT, u64::MAX)], "seed {seed}");
        assert!(
            !holds.contains(&LEFT) && !holds.contains(&RIGHT),
            "seed {seed}: the server starts with {holds:?}"
        );
        assert_eq!(
            (after.served, after.answered),
            (0, [false, false]),
            "seed {seed}: it answers nobody"
        );
        after.took
    });
    took.sort_unstable();
    let longer = |than: Duration| took.iter().filter(|one| **one > than).count();
    println!(
        "moved out before the merge: {} seeds; the right range left the server {:?} after the cut in the \
         median, {:?} at most; not within 2, 4, 6, 8 and 10 s in {:?}",
        took.len(),
        took.get(took.len() / 2),
        took.last(),
        [2, 4, 6, 8, 10].map(|s| longer(Duration::from_secs(s)))
    );
    assert_eq!(longer(ENDS), 0, "the right range is gone within {ENDS:?}");
    let late = longer(MOSTLY_ENDS);
    assert!(
        late <= 1 + took.len() / 200,
        "in {late} of {} runs it is not gone within {MOSTLY_ENDS:?}",
        took.len()
    );
}

/// The same server gets its place in the merged range again as its cut ends. The snapshot ends its old
/// replica of the right range. The leader counts the server as caught up only behind the merge and with
/// that replica gone, and then the server answers both halves.
// D-272, D-208
#[test]
fn a_server_that_was_moved_out_before_the_merge_is_fed_when_it_is_taken_in_again() {
    let took = sweep(seeds(), |seed| {
        let after = moved_out(seed, Ending::Back);
        let replaced = vec![(RangeRemovedCause::Replaced, None)];
        assert_eq!(after.gone, [vec![], replaced], "seed {seed}");
        let (merge, counted) = (after.merge, &after.caught_up);
        assert!(!counted.is_empty(), "seed {seed}: no leader counted it");
        for (index, fed) in counted {
            assert!(
                *index > merge && *fed,
                "seed {seed}: it counts at {index} with the merge at {merge}, the right range gone: {fed}"
            );
        }
        (after.took, after.answered)
    });
    let itself = took.iter().filter(|(_, by)| *by == [true, true]).count();
    println!(
        "moved out before the merge and taken in again: {} seeds; the right range left the server at most \
         {:?} after the cut; it answered both reads itself in {itself}",
        took.len(),
        took.iter().map(|(took, _)| took).max(),
    );
}

/// How long a server that nobody wants back may keep a left range that is behind the merge and a frozen
/// right one, from the end of its cut.
///
/// Its node asks about both in the same tick, and the merged range's leader answers for both. That one takes
/// no second question of a node while the first waits for its round, so it answers one of the two, whichever
/// comes first. While the left range is there, an answer about the right one lets nothing go. So more
/// questions come to nothing than above: over 1,000 seeds the server had still one of the ranges after 4 s in
/// 429, after 8 s in 80, after 12 s in 18 and after 18 s in 1. Each two seconds leave some 45 in 100, so about
/// one in a hundred million crosses this.
const BOTH_END: Duration = Duration::from_secs(48);
/// How long it may have one of them in all but one run in 200. One in 1,000 took longer.
const BOTH_MOSTLY_END: Duration = Duration::from_secs(18);

/// **Moved out behind the merge.** The server was cut off with the right range frozen, and has lost its place
/// before it is back. It hears from the merged range's leader that both ranges have to go. Its own left range
/// has not come to the merge, and as far as the node knows it may take the right one in still. So the right
/// one waits until the left one has gone, and its next start has the mark of each.
// D-272, D-208
#[test]
fn a_server_outside_keeps_its_frozen_right_range_until_the_left_one_has_gone() {
    let mut took = sweep(seeds(), |seed| {
        let after = outside(seed, RangeVariants::correct());
        after.run.check().expect("the run is right");
        assert!(after.held_frozen, "seed {seed}: the right range is frozen");
        let [(left, _), (right, _)] = after.gone;
        assert_eq!(left, RangeRemovedCause::Collected, "seed {seed}");
        let fed = right == RangeRemovedCause::Replaced;
        assert!(
            fed || (right == RangeRemovedCause::Ended && after.in_order),
            "seed {seed}: the right range left the server first, by {right:?}"
        );
        let (holds, marks) = after.restated;
        let [(LEFT, out), (RIGHT, u64::MAX)] = marks[..] else {
            panic!("seed {seed}: the server starts with the marks {marks:?}")
        };
        assert!(out < u64::MAX, "seed {seed}: the left range goes on");
        assert!(
            !holds.contains(&LEFT) && !holds.contains(&RIGHT),
            "seed {seed}: the server starts with {holds:?}"
        );
        (after.gone[0].1.max(after.gone[1].1), fed)
    });
    took.sort_unstable();
    let longer = |than: Duration| took.iter().filter(|one| one.0 > than).count();
    println!(
        "moved out behind the merge: {} seeds; both ranges had left the server {:?} after the cut in the \
         median, {:?} at most; not within 2, 4, 6, 8, 10, 12, 14, 16 and 18 s in {:?}; a snapshot of the left \
         range ended the right one in {}",
        took.len(),
        took.get(took.len() / 2).map(|one| one.0),
        took.last().map(|one| one.0),
        [2, 4, 6, 8, 10, 12, 14, 16, 18].map(|s| longer(Duration::from_secs(s))),
        took.iter().filter(|one| one.1).count()
    );
    assert_eq!(
        longer(BOTH_END),
        0,
        "both ranges are gone within {BOTH_END:?}"
    );
    let late = longer(BOTH_MOSTLY_END);
    assert!(
        late <= 1 + took.len() / 200,
        "in {late} of {} runs they are not gone within {BOTH_MOSTLY_END:?}",
        took.len()
    );
}

/// The runs `of` a server that was away across the merge or before it, on nodes that take no proof that a
/// range has ended. On every seed its right range stays. It refuses the range that has those keys now, and
/// installs no snapshot of it. A server outside is not fed at all, and only the left range leaves it. So it was
/// on each of 1,000 seeds, and no check of a trace named anything on any of them.
// D-272
fn stands_in_the_way(what: &str, seeds: u64, of: impl Fn(u64) -> Run + Send + Sync) {
    let shown = sweep(seeds, |seed| {
        let Unfed {
            run,
            heir,
            held,
            gone,
            installed,
            refused,
            looked,
        } = unfed(seed, of(seed));
        let as_it_was = match of(seed) {
            Run::Moved(_) => held == Some(RangeState::Live),
            _ => matches!(held, Some(RangeState::Subsumed { .. })),
        };
        assert!(as_it_was, "seed {seed}: the right range is there: {held:?}");
        let [left, right] = gone;
        assert_eq!(right, [], "seed {seed}: the right range stays");
        assert!(!installed.contains(&heir), "seed {seed}: {installed:?}");
        if matches!(of(seed), Run::Moved(Ending::Outside) | Run::Outside) {
            assert_eq!(left, [RangeRemovedCause::Collected], "seed {seed}");
        } else {
            assert!(refused.contains(&heir), "seed {seed}: {refused:?}");
        }
        (looked, !installed.is_empty(), run.check().err())
    });
    let named = shown.iter().filter_map(|run| run.2.as_ref());
    println!(
        "an ended range in the way, {what}: the right range stays in all of {} runs, each looked at for {:?} or \
         longer; the server is fed the left range alone in {}; the checks name a fault in {}: {:?}",
        shown.len(),
        shown.iter().map(|run| run.0).min(),
        shown.iter().filter(|run| run.1).count(),
        named.clone().count(),
        named.clone().next()
    );
}

/// The server that was cut off across the merge is not fed: its frozen right range refuses the snapshot.
// D-272
#[test]
fn a_server_that_an_ended_range_keeps_from_the_merged_one_is_seen() {
    stands_in_the_way("cut off across the merge", seeds(), |_| Run::Across);
}

/// Neither is it where the merged range was split again, whichever leader it hears first.
// D-272
#[test]
fn a_server_that_an_ended_range_keeps_from_a_new_one_is_seen() {
    stands_in_the_way("split again behind the merge", seeds(), |seed| {
        Run::Resplit([Hears::Left, Hears::New][usize::from(seed % 2 == 1)])
    });
}

/// Nor where it was moved out before the merge and is taken in again.
// D-272
#[test]
fn a_server_that_an_ended_range_keeps_from_coming_back_is_seen() {
    stands_in_the_way("moved out and taken in again", seeds(), |_| {
        Run::Moved(Ending::Back)
    });
}

/// Where nobody takes it in again, the right range stays there for good, live or frozen. Each run looks on
/// for longer than [`ENDS`], so a share of the seeds has to do.
// D-272
#[test]
fn an_ended_range_that_stays_on_a_server_outside_is_seen() {
    let share = (seeds() / 10).max(seeds().min(20));
    stands_in_the_way("moved out", share, |seed| {
        [Run::Moved(Ending::Outside), Run::Outside][usize::from(seed % 2 == 1)]
    });
}

/// **A replica that comes to a merge without the right range.** A node lost its store after it had applied the
/// freeze, and got a snapshot of the left range from below the merge. It stands still before the entry, also
/// where it starts again in between, and a snapshot from the entry or later ends that. Then it has the merged
/// range and goes on with what comes behind the snapshot, and every key is served.
// D-276, D-208
#[test]
fn a_node_without_the_right_range_stands_still_at_the_merge_until_a_snapshot_comes() {
    let runs = sweep(seeds(), |seed| {
        let one = stalled(seed, false);
        one.run.check().expect("the run is right");
        let (below, at, past) = (one.below, one.at, one.past);
        assert!(
            below < at && at <= past,
            "seed {seed}: {below}, {at}, {past}"
        );
        // A start says it again, unless a snapshot was there first.
        assert!(one.said >= 1, "seed {seed}: it said so {} times", one.said);
        let [any, own] = one.applied;
        assert!(
            own >= any,
            "seed {seed}: the snapshot at {past} ended the stall, and the server has {own} of the {any} entries"
        );
        (one.said, one.stood, own > past)
    });
    let again = runs.iter().filter(|(said, ..)| *said > 1).count();
    let on = runs.iter().filter(|(.., on)| *on).count();
    println!(
        "without the right range: {} seeds; the server stood still for {:?}, and said so again after a start on \
         {again}; it applied more after the snapshot on {on}",
        runs.len(),
        span(runs.iter().map(|(_, stood, _)| *stood).collect()),
    );
}

/// **The merged range splits while the server is down.** It comes back with the merge in its log, gets the split
/// behind it, and applies neither. The snapshot that ends the stall would take the split's entry away, and the
/// server's log can be the second copy that the new range has. So the snapshot waits until that range has
/// committed an entry of its own (check 26), and no longer: the stall keeps its bound.
// D-276, D-262
#[test]
fn a_split_behind_the_merge_keeps_no_snapshot_from_a_server_that_stands_still() {
    let share = (seeds() / 10).max(seeds().min(20));
    let runs = sweep(share, |seed| {
        let one = stalled(seed, true);
        one.run.check().expect("the run is right");
        let (at, past) = (one.at, one.past);
        assert!(at <= past, "seed {seed}: {at}, {past}");
        let [any, own] = one.applied;
        assert!(
            own >= any,
            "seed {seed}: the snapshot at {past} ended the stall, and the server has {own} of the {any} entries"
        );
        (one.waited, one.stood)
    });
    let waited: Vec<usize> = runs.iter().map(|(waited, _)| *waited).collect();
    let waits = waited.iter().filter(|waited| **waited > 0).count();
    println!(
        "a split behind the merge: {} seeds; on {waits} the snapshot waited, {} times at most; the server stood \
         still for {:?}",
        runs.len(),
        waited.iter().max().expect("some seeds"),
        span(runs.iter().map(|(_, stood)| *stood).collect()),
    );
    assert!(
        waits * 20 >= runs.len(),
        "the snapshot waited on {waits} of {} seeds",
        runs.len()
    );
}

/// **Taken in again by the log.** The same, but no leader ever cut its log, so the entries lead the server to
/// the merge. It stands still there, for its right range is live. The leader does not count it before the
/// merge: every configuration that names it as a voter comes after the snapshot that brought it past the entry.
// D-276, D-208
#[test]
fn a_server_that_the_log_leads_to_the_merge_becomes_a_voter_only_behind_it() {
    let stood = sweep(seeds(), |seed| {
        let run = taken_in(seed);
        run.run.check().expect("the run is right");
        assert!(!run.joined.is_empty(), "seed {seed}: nobody took it in");
        assert!(
            run.joined.iter().all(|past| *past),
            "seed {seed}: it is a voter before the merge at {}: {:?}",
            run.merge,
            run.joined
        );
        let value = || Some(Some(Bytes::from_static(across::VALUE.as_bytes())));
        assert_eq!(run.read, [value(), value()], "seed {seed}");
        run.stood.1 - run.stood.0
    });
    println!(
        "taken in again by the log: {} seeds; the server stood still for {:?} at most and in the median",
        stood.len(),
        span(stood)
    );
}

/// **Left out while it stands still.** The leader that is taking the server in crashes just as the server has come
/// to the merge. No joint entry was in the log, so the change is gone with that leader, and nobody asks for it
/// again. The server gets no snapshot. Its node asks the range about the replica and deletes it, although the
/// replica knows of entries that are committed and that it has not applied.
// D-276, D-166
#[test]
fn a_server_that_is_left_out_while_it_stands_still_is_removed() {
    let took = sweep(seeds(), |seed| {
        let run = left_out(seed);
        run.run.check().expect("the run is right");
        (run.took).unwrap_or_else(|| panic!("seed {seed}: the replica is still there"))
    });
    println!(
        "left out while it stands still: {} seeds; the replica was there for {:?} after the crash, at most and \
         in the median",
        took.len(),
        span(took)
    );
}

/// **What a replica that stands still is asked for.** Without the rule on who may join, the server is a voter
/// that stands still at the merge. The leader is cut off just then, so nobody has a majority without the
/// server. It is asked for its vote, gives it to nobody, and does not stand itself. Once the leader is back, a
/// snapshot ends all this.
///
/// On about two seeds of 10,000 the snapshot comes before the server has a vote. It never stands still as a voter
/// then, so such a run is judged as a right one, and there may be few of them.
// D-276, D-208
#[test]
fn a_voter_that_stands_still_at_a_merge_neither_votes_nor_stands() {
    let runs = sweep(seeds(), |seed| {
        let run = leaderless(seed);
        if run.joined.first() == Some(&true) {
            run.run.check().expect("it had the merge when it joined");
            return None;
        }
        assert!(
            run.joined.first() == Some(&false),
            "seed {seed}: it is no voter before the merge: {:?}",
            run.joined
        );
        assert!(!run.votes.is_empty(), "seed {seed}: nobody asked it");
        for (candidate, granted) in &run.votes {
            assert!(
                !granted,
                "seed {seed}: it votes for {candidate} while it stands still"
            );
        }
        assert_eq!(
            run.stood_as, None,
            "seed {seed}: it stands for election while it stands still"
        );
        let value = || Some(Some(Bytes::from_static(across::VALUE.as_bytes())));
        assert_eq!(run.read, [value(), value()], "seed {seed}");
        // Check 13 names the server that joined too early, and the clients see nothing of it.
        let fault = run.run.check().expect_err("it became a voter");
        assert!(
            fault.contains("a new voter of a range that has merged:"),
            "seed {seed}: {fault}"
        );
        run.run.linearizable().expect("no answer was wrong");
        Some((run.votes.len(), run.stood.1 - run.stood.0))
    });
    let before = runs.iter().filter(|run| run.is_none()).count();
    assert!(
        before <= 1 + runs.len() / 1_000,
        "{before} of {} servers had the merge before they had a vote",
        runs.len()
    );
    let runs: Vec<(usize, Duration)> = runs.into_iter().flatten().collect();
    let asked = || runs.iter().map(|(asked, _)| asked);
    println!(
        "a voter that stands still: {} seeds, and {before} on which it had the merge first; asked for its vote \
         {:?} to {:?} times; it stood still for {:?}",
        runs.len(),
        asked().min(),
        asked().max(),
        span(runs.iter().map(|(_, stood)| *stood).collect())
    );
}

/// **Shape (b) of SHARD.md §10.** One replica of the right range is behind, so the attempt is given up and
/// the right range is freed. It still serves the key that was written while the server was cut off, although
/// that server leads the left range now.
///
/// **That server took the lead right after the abort,** so it has the abort in its log and most often has not
/// applied it yet. It takes the attempt up only once it has applied an entry of its own term, and by then it knows
/// that the attempt is over. Nobody else leads beside the one that gave it up, since until then only two servers are
/// connected. So nobody asks for the right range's freeze any more once the abort has taken effect anywhere.
// D-267, D-281
#[test]
fn a_right_replica_that_is_behind_ends_the_attempt() {
    let shown = sweep(seeds(), |seed| {
        let shape = behind(seed, RangeVariants::correct());
        let Again { asked, frozen } = shape.again();
        assert_eq!(asked, 0, "seed {seed}: the freeze is asked for again");
        let Behind { run, read, .. } = shape;
        run.check().expect("the run is right");
        let at = |which: fn(&TraceEvent) -> bool| {
            run.records.iter().position(|record| which(&record.event))
        };
        let aborted = at(|event| matches!(event, TraceEvent::RangeMergeAborted { .. }));
        let freed = at(|event| matches!(event, TraceEvent::RangeUnfrozen { .. }));
        assert!(
            aborted.is_some() && aborted < freed,
            "seed {seed}: {aborted:?} {freed:?}"
        );
        assert_eq!(
            read.flatten().as_deref(),
            Some(VALUE.as_bytes()),
            "seed {seed}"
        );
        (run.split_open, frozen)
    });
    println!(
        "shape (b): {} seeds; refused with an open split {}; frozen again by a copy that was late on {}",
        shown.len(),
        shown.iter().map(|(open, _)| open).sum::<usize>(),
        shown.iter().filter(|(_, frozen)| frozen.is_some()).count()
    );
}

/// A leader that takes the attempt up in its first tick asks for the freeze of a range that has just been let go. It is
/// frozen until its own leader has waited and asked what became of the attempt, and serves nobody meanwhile.
// D-281
#[test]
fn a_leader_that_takes_an_attempt_up_at_once_freezes_the_right_range_again() {
    let early = RangeVariants::of(&[RangeVariant::AttemptTakenUpAtOnce]);
    let share = (seeds() / 10).max(seeds().min(20));
    let shown = sweep(share, |seed| {
        let shape = behind(seed, early);
        shape.run.check().expect("no write is lost by it");
        shape.again()
    });
    let asked = shown.iter().filter(|one| one.asked > 0).count();
    let frozen: Vec<Duration> = (shown.iter())
        .filter_map(|one| one.frozen.filter(|_| one.asked > 0))
        .collect();
    println!(
        "shape (b), the attempt taken up at once: {} seeds; asked for again on {asked}, frozen again on {} for {:?}",
        shown.len(),
        frozen.len(),
        span(frozen.clone())
    );
    assert!(!frozen.is_empty(), "the variant is caught");
}

/// A coordinator that takes a majority for all completes the attempt, and the server that was behind takes in
/// a right range that lacks a write. Check 11 names it on every seed, and so does the clients' history: that server
/// answers the read.
// D-267
#[test]
fn a_merge_before_every_right_replica_has_come_to_the_freeze_is_seen() {
    let early = RangeVariants::of(&[RangeVariant::MergeBeforeRightApplied]);
    let shown = sweep(seeds(), |seed| {
        let Behind {
            run,
            server,
            answered,
            ..
        } = behind(seed, early);
        let folds = run.folds();
        let applied = folds.applies().verdict_of(Precondition::RightApplied);
        let fault = applied.expect_err("check 11 on every seed");
        let named = format!("node {server} took");
        assert!(fault.contains(&named), "seed {seed}: {fault}");
        (answered, run.linearizable().is_err())
    });
    let answered = shown.iter().filter(|(answered, _)| *answered).count();
    let lost = shown.iter().filter(|(_, lost)| *lost).count();
    println!(
        "shape (b), before the right one has applied: {} seeds; the server that was behind answers the read on \
         {answered}; the clients' history shows a lost write on {lost}",
        shown.len()
    );
    // As measured over 1,000 seeds.
    assert_eq!(lost, shown.len(), "the lost write is read on every seed");
}

/// What a node that failed says of the two ranges once it runs again, and how the run went on.
struct StartedAgain {
    /// When the node crashed, where one did.
    moment: Option<Moment>,
    /// From the first server that took the right range in until the meta range named the left one for the keys of
    /// both.
    named: Duration,
    split_open: usize,
}

/// Every check of the run. Then: no node that starts after the merge has the right range again, and the first
/// thing that it says of the left one is its span over both. A node that crashed before the entry's batch was
/// on its disk starts with both ranges, the left one merging and the right one frozen, and comes to the entry again. The
/// run itself read every key after that, with the node that had crashed as the leader.
// D-267
fn started_again(after: &After) -> Result<StartedAgain, String> {
    let After { run, crash, again } = after;
    let failed = |what: &str| format!("seed {}: {crash:?}: {what}", run.seed);
    run.check()?;
    let end = run.records.iter().find_map(|record| match &record.event {
        TraceEvent::RangeDescriptor {
            range: RIGHT, end, ..
        } => Some(end),
        _ => None,
    });
    let moment = crash.map(|(_, moment)| moment);
    let has_both = moment == Some(Moment::Committed);
    let mut first = BTreeMap::new();
    let (mut right, mut merged) = (0, [0, 0]);
    for (at, record) in run.records.iter().enumerate() {
        let node = record.node;
        if crash.is_some_and(|(crashed, _)| node != Some(crashed)) {
            continue;
        }
        let later = at >= *again;
        match &record.event {
            TraceEvent::RangeDescriptor {
                range: LEFT,
                end: to,
                state,
                ..
            } if later => {
                let live = matches!(state, RangeState::Live);
                first.entry(node).or_insert((Some(to) == end, live));
            }
            TraceEvent::RangeDescriptor { range: RIGHT, .. } if later => right += 1,
            TraceEvent::RangeMerged { .. } => merged[usize::from(later)] += 1,
            _ => {}
        }
    }
    let nodes = if crash.is_some() { 1 } else { 3 };
    if first.len() != nodes || first.values().any(|one| *one != (!has_both, !has_both)) {
        return Err(failed(&format!("the left range at the start: {first:?}")));
    }
    if (right > 0) != has_both {
        return Err(failed(&format!("{right} records of the right range")));
    }
    let traced = match moment {
        Some(Moment::Committed) => [0, 1],
        Some(Moment::Synced) => [0, 0],
        Some(Moment::Traced) => [1, 0],
        None => [3, 0],
    };
    if merged != traced {
        return Err(failed(&format!("merged {merged:?} before and after")));
    }
    let named = meta_names_it_after(run).ok_or_else(|| failed("meta does not name it"))?;
    Ok(StartedAgain {
        moment,
        named,
        split_open: run.split_open,
    })
}

/// Reads one run of every seed, says what they showed, and asks that meta named the merged range in time.
/// Gives back how many runs had a crash before the entry's batch, between the batch and its record, and after
/// the record.
// D-267
fn all_started_again(what: &str, run: impl Fn(u64) -> After + Sync) -> [usize; 3] {
    let shown = sweep(seeds(), |seed| started_again(&run(seed)));
    let failed: Vec<&String> = shown.iter().filter_map(|one| one.as_ref().err()).collect();
    let held: Vec<&StartedAgain> = shown.iter().filter_map(|one| one.as_ref().ok()).collect();
    let (named, median) = span(held.iter().map(|one| one.named).collect());
    let at = |moment| held.iter().filter(|one| one.moment == Some(moment)).count();
    let moments = [Moment::Committed, Moment::Synced, Moment::Traced].map(at);
    println!(
        "{what}: {} seeds, {} failed; crashes before the batch, before its record and after it {moments:?}; meta \
         named the merged range after {named:?} at most, {median:?} in the median; refused with an open split {}",
        shown.len(),
        failed.len(),
        held.iter().map(|one| one.split_open).sum::<usize>()
    );
    assert!(failed.is_empty(), "{what}: {failed:#?}");
    assert!(
        named <= Some(meta_convergence_bound()),
        "{what}: meta named the merged range only after {named:?}"
    );
    moments
}

/// A node crashes at the entry `Merge`. If the entry's batch is on its disk it starts with the merged range
/// alone, and serves the keys of both, also where its trace has nothing of the merge.
// D-267
#[test]
fn a_node_that_crashes_at_a_merge_starts_with_both_ranges_or_with_the_merged_one() {
    let moments = all_started_again("a crash at the merge", crash_at_the_merge);
    assert!(!moments.contains(&0), "a moment had no run: {moments:?}");
}

/// The configuration names the range that was merged away, and every node starts again. No node makes that range
/// again, and the merged one serves its keys.
// D-267
#[test]
fn a_range_that_was_merged_away_is_not_made_again_at_a_start() {
    all_started_again("every node starts again", all_start_again);
}
