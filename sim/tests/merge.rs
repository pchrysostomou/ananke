//! Two neighbouring ranges, the right one frozen for a merge and freed again (`sim/merge.rs`;
//! SHARD.md §6), on a whole cluster with clients on both.
// D-259

use std::time::Duration;

use ananke_sim::merge::crash::{Entry, Moment, crash_at};
use ananke_sim::merge::fed::fed;
use ananke_sim::merge::told::asked_as_it_aborts;
use ananke_sim::merge::window::{
    Asked, asked_in_the_window, left_in_the_window, split_in_the_window,
};
use ananke_sim::merge::{LEFT, RIGHT, Report, doubled_write, frozen_and_freed_twice};
use ananke_sim::{seeds, sweep};

/// How long the driver keeps the range frozen, by the seed: not at all, for as long as a client
/// waits after a refusal, for longer than a write is worth to its client, and for as long as
/// every operation is.
const HELD: [Duration; 4] = [
    Duration::ZERO,
    Duration::from_millis(20),
    Duration::from_millis(80),
    Duration::from_millis(300),
];

/// The longest that a freeze may last over the time that the driver holds it. The most of 1,000 runs
/// was 333 ms. The bound is three times that, since each of the three entries behind the hold waits
/// 100 ms more for every proposal of it that the network loses.
const FROZE: Duration = Duration::from_secs(1);
/// The longest that a range may take to serve again after the last thaw. The most of 1,000 runs was
/// 295 ms. The bound leaves room for two more gets that find no answer and are given up after 250 ms
/// each.
const SERVES: Duration = Duration::from_millis(800);

/// The longest that a freeze may last once a node that crashed at one of the four entries is back.
/// The most of 4,000 runs was 446 ms. The bound leaves room for five more proposals that the network
/// loses, 100 ms each.
const FROZE_ONCE_BACK: Duration = Duration::from_secs(1);
/// The longest that a range may take to serve again after the thaw of such a run. The node can be
/// down still, and its ranges without a leader. The most of 4,000 runs was 586 ms. The bound leaves
/// room for two more gets that find no answer and are given up after 250 ms each.
const SERVES_ONCE_BACK: Duration = Duration::from_millis(1_100);

/// What one run showed.
struct Shown {
    /// The longest time that a freeze lasted over the time that the driver held it.
    froze: Duration,
    /// How long after the last freeze an operation returned, on each range.
    serves: [Option<Duration>; 2],
    /// The refusals that clients got from a frozen range, and the commands that applied as nothing
    /// because of one.
    refused: (u64, usize),
    /// The entries of a merge that came late, or a second time, and applied as nothing.
    nothing: usize,
}

fn read(run: &Report, held: Duration) -> Result<Shown, String> {
    run.check()?;
    let merges = run.merges();
    merges
        .bound_verdict(held + FROZE, run.whole(), |_| true)
        .map_err(|violation| format!("seed {}: {violation}", run.seed))?;
    let freezes: Vec<_> = merges.freezes().copied().collect();
    let ended: Vec<_> = freezes.iter().filter_map(|freeze| freeze.ended).collect();
    if (freezes.len(), ended.len()) != (2, 2) {
        return Err(format!(
            "seed {}: not two freezes that ended: {freezes:?}",
            run.seed
        ));
    }
    let whole = run.whole();
    let froze = freezes.iter().map(|freeze| freeze.lasted(whole)).max();
    let last = ended[1];
    Ok(Shown {
        froze: froze.unwrap_or_default().saturating_sub(held),
        serves: [LEFT, RIGHT].map(|range| run.serves_after(range, last)),
        refused: (run.stats.refused_frozen, run.applied_frozen()),
        nothing: run.applied_as_nothing(),
    })
}

/// **A range is frozen and freed twice, and both serve again.** On every seed: each check of the
/// split's directed runs, checks 12 and 22 on the merge, and one linearizability check over the
/// clients of both ranges. No freeze lasts longer than [`FROZE`] over the time that it is held,
/// each range serves again within [`SERVES`] of the last thaw, and entries that come late or a
/// second time apply as nothing. A frozen range refuses clients in one run of ten at least.
#[test]
fn a_range_is_frozen_and_freed_twice_while_clients_write_to_both() {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| {
        let held = HELD[usize::try_from(seed).expect("small") % HELD.len()];
        read(&frozen_and_freed_twice(seed, held), held)
    });
    let (held, failed): (Vec<_>, Vec<_>) = shown.into_iter().partition(Result::is_ok);
    let failed: Vec<String> = failed.into_iter().filter_map(Result::err).collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed.join("\n")
    );
    let held: Vec<Shown> = held.into_iter().filter_map(Result::ok).collect();
    let froze = held.iter().map(|shown| shown.froze).max();
    let serves = [0, 1].map(|range| held.iter().filter_map(|shown| shown.serves[range]).max());
    let never = held
        .iter()
        .filter(|shown| shown.serves.contains(&None))
        .count();
    let refused = held.iter().fold((0, 0), |sum, shown| {
        (sum.0 + shown.refused.0, sum.1 + shown.refused.1)
    });
    let refusing = held.iter().filter(|shown| shown.refused.0 > 0).count();
    let nothing = held.iter().map(|shown| shown.nothing).min();
    println!(
        "{seeds} seeds: a freeze lasted {froze:?} longer than held, the ranges served \
         {serves:?} after it, {never} runs without, refused {refused:?} in {refusing} runs, and at \
         least {nothing:?} entries applied as nothing"
    );
    assert!(
        refusing * 10 >= held.len(),
        "a frozen range refused a client in {refusing} of {seeds} runs"
    );
    assert_eq!(never, 0, "runs in which a range never served again");
    assert!(
        serves.iter().flatten().all(|long| *long <= SERVES),
        "a range served {serves:?} after the last thaw, and not within {SERVES:?}"
    );
    assert!(nothing > Some(0), "no entry came late in some run");
}

/// **A write that the network doubles around a freeze takes effect once** (SHARD.md §3; #327): its
/// first copy is refused by the frozen range, and its second arrives after the thaw, when another
/// client has read the write and overwritten it.
#[test]
fn a_write_that_the_network_doubles_around_a_freeze_takes_effect_once() {
    let seeds = seeds();
    let failed: Vec<String> = sweep(seeds, |seed| {
        let doubled = doubled_write(seed);
        let refused = doubled.run.stats.refused_frozen;
        if (doubled.effects, doubled.copied, refused) != (1, true, 1) {
            return Err(format!(
                "seed {seed}: {} effects, the copy came: {}, refused as frozen {refused}, and the \
                 checks say {:?}",
                doubled.effects,
                doubled.copied,
                doubled.run.check()
            ));
        }
        doubled.run.check()
    })
    .into_iter()
    .filter_map(Result::err)
    .collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// What a run with a crash showed.
struct Recovered {
    moment: Moment,
    /// How long the freeze lasted after the node was back, over the time that the driver held it.
    froze: Duration,
    /// How long after the thaw an operation returned, on each range.
    serves: [Option<Duration>; 2],
}

fn recovered(seed: u64, entry: Entry) -> Result<Recovered, String> {
    let crashed = crash_at(seed, entry);
    let run = &crashed.run;
    run.check()?;
    let merges = run.merges();
    let freezes: Vec<_> = merges.freezes().copied().collect();
    let [freeze] = freezes[..] else {
        return Err(format!("seed {seed}: not one freeze: {freezes:?}"));
    };
    let Some(ended) = freeze.ended else {
        return Err(format!("seed {seed}: the freeze did not end: {freeze:?}"));
    };
    let mut after = run.whole();
    after.healed = crashed.again;
    Ok(Recovered {
        moment: crashed.crash.moment,
        froze: freeze.lasted(after).saturating_sub(crashed.held),
        serves: [LEFT, RIGHT].map(|range| run.serves_after(range, ended)),
    })
}

/// A node crashes at `entry` on every seed, and both ranges serve again.
fn a_crash_at(entry: Entry) {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| recovered(seed, entry));
    let failed: Vec<&String> = shown.iter().filter_map(|one| one.as_ref().err()).collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed
            .iter()
            .map(|why| format!("{why}\n"))
            .collect::<String>()
    );
    let shown: Vec<&Recovered> = shown.iter().filter_map(|one| one.as_ref().ok()).collect();
    let froze = shown.iter().map(|one| one.froze).max();
    let serves = [0, 1].map(|range| shown.iter().filter_map(|one| one.serves[range]).max());
    let never = shown
        .iter()
        .filter(|one| one.serves.contains(&None))
        .count();
    let at = |moment| shown.iter().filter(|one| one.moment == moment).count();
    let moments = [Moment::Committed, Moment::Synced, Moment::Traced].map(at);
    println!(
        "{seeds} seeds, a crash at {entry:?} {moments:?} times before the batch, before the record \
         and after it: the freeze lasted {froze:?} after the node was back, the ranges served \
         {serves:?} after the thaw, {never} runs without"
    );
    assert_eq!(never, 0, "runs in which a range never served again");
    assert!(!moments.contains(&0), "a moment had no run: {moments:?}");
    assert!(
        froze <= Some(FROZE_ONCE_BACK),
        "a freeze lasted {froze:?} after the node was back, and not at most {FROZE_ONCE_BACK:?}"
    );
    assert!(
        serves
            .iter()
            .flatten()
            .all(|long| *long <= SERVES_ONCE_BACK),
        "a range served {serves:?} after the thaw, and not within {SERVES_ONCE_BACK:?}"
    );
}

/// **A node crashes at `MergeBegin`**, on every seed: before the entry's batch is on its disk,
/// between the batch and its record, or after that. It is the leader of either range, or the node
/// that leads neither. It comes back with the state that its disk holds, and as L's leader it refuses
/// a change of voters. The attempt goes on and is given up. The freeze ends within
/// [`FROZE_ONCE_BACK`] of the node's start, over the time that the driver holds it, and each range
/// serves again within [`SERVES_ONCE_BACK`] of the thaw. Every check of the case without a crash is
/// asked.
#[test]
fn a_node_that_crashes_as_a_merge_begins_comes_back_with_what_it_wrote() {
    a_crash_at(Entry::Begin);
}

/// **A node crashes at `Subsume`**, as at `MergeBegin`. It refuses the change as R's leader.
#[test]
fn a_node_that_crashes_as_a_range_is_frozen_comes_back_with_what_it_wrote() {
    a_crash_at(Entry::Freeze);
}

/// **A node crashes at `MergeAbort`**, as at `MergeBegin`.
#[test]
fn a_node_that_crashes_as_a_merge_is_given_up_comes_back_with_what_it_wrote() {
    a_crash_at(Entry::Abort);
}

/// **A node crashes at `Unfreeze`**, as at `MergeBegin`.
#[test]
fn a_node_that_crashes_as_a_range_is_freed_comes_back_with_what_it_wrote() {
    a_crash_at(Entry::Unfreeze);
}

/// **An abort is told only once it is in the trace** (SHARD.md §6). L's leader is asked how the
/// attempt stands before the abort commits, and may answer only after that. It crashes between the
/// abort's batch and its record. If it had answered in between, whoever asked would free the right
/// range by an abort that no record shows. The question comes again once the node is back, and is
/// answered. In one run of four at least the leader's core comes to the question in between.
#[test]
fn an_abort_is_told_only_once_the_trace_has_it() {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| {
        let told = asked_as_it_aborts(seed);
        let checked = told.run.check();
        if told.early {
            return Err(format!(
                "seed {seed}: told before the record, and the checks say {checked:?}"
            ));
        }
        checked.map(|()| told.between)
    });
    let failed: Vec<&String> = shown.iter().filter_map(|one| one.as_ref().err()).collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed
            .iter()
            .map(|why| format!("{why}\n"))
            .collect::<String>()
    );
    let between = shown.iter().filter(|one| **one == Ok(true)).count();
    println!("{seeds} seeds: the leader came to the question in between in {between} runs");
    assert!(
        between * 4 >= shown.len(),
        "the leader came to the question in between in {between} of {seeds} runs"
    );
}

/// A snapshot brings a replica the state that `entry` left, on every seed.
fn a_snapshot_over(entry: Entry) {
    let seeds = seeds();
    let failed: Vec<String> = sweep(seeds, |seed| {
        let run = fed(seed, entry);
        run.check()?;
        let merges = run.merges();
        let Some(ended) = merges.freezes().next().and_then(|freeze| freeze.ended) else {
            return Err(format!("seed {seed}: the freeze did not end"));
        };
        let serves = [LEFT, RIGHT].map(|range| run.serves_after(range, ended));
        if serves.contains(&None) {
            return Err(format!(
                "seed {seed}: the ranges served {serves:?} after the thaw"
            ));
        }
        Ok(())
    })
    .into_iter()
    .filter_map(Result::err)
    .collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// **A snapshot brings a replica of L the merge that it was away for** (SHARD.md §6). It states L as
/// merging at the snapshot's index, refuses a change of voters as L's leader, serves a put, and takes
/// the abort.
#[test]
fn a_replica_that_a_snapshot_brings_into_a_merge_refuses_a_change_and_takes_the_abort() {
    a_snapshot_over(Entry::Begin);
}

/// **A snapshot brings a replica of R the freeze that it was away for** (SHARD.md §6). It states R as
/// frozen at the snapshot's index, refuses a change of voters and a put as R's leader, and takes the
/// unfreeze.
#[test]
fn a_replica_that_a_snapshot_brings_into_a_freeze_refuses_clients_and_takes_the_unfreeze() {
    a_snapshot_over(Entry::Freeze);
}

/// A change of voters is asked for between the proposal of `entry` and its apply, on every seed.
fn a_change_in_the_window(entry: Entry) {
    in_the_window(&format!("a change in the window of {entry:?}"), |seed| {
        asked_in_the_window(seed, entry)
    });
}

/// `asked` runs an attempt that is given up, on every seed: no check fails, the one freeze ends and
/// both ranges serve again.
fn in_the_window(what: &str, asked: impl Fn(u64) -> Asked + Sync) {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| {
        let asked = asked(seed);
        let run = &asked.run;
        run.check()?;
        let freezes: Vec<_> = run.merges().freezes().copied().collect();
        if !matches!(freezes[..], [freeze] if freeze.ended.is_some()) {
            return Err(format!(
                "seed {seed}: not one freeze that ended: {freezes:?}"
            ));
        }
        let serves = [LEFT, RIGHT].map(|range| run.serves_after(range, asked.since));
        let [Some(left), Some(right)] = serves else {
            return Err(format!(
                "seed {seed}: the ranges served {serves:?} in the end"
            ));
        };
        Ok([left, right])
    });
    let failed: Vec<&String> = shown.iter().filter_map(|one| one.as_ref().err()).collect();
    assert!(
        failed.is_empty(),
        "{} of {seeds} seeds:\n{}",
        failed.len(),
        failed
            .iter()
            .map(|why| format!("{why}\n"))
            .collect::<String>()
    );
    let serves = [0, 1].map(|range| shown.iter().flatten().map(|one| one[range]).max());
    println!("{seeds} seeds, {what}: the ranges served {serves:?} in the end");
}

/// **L's leader takes no change of voters from its proposal of `MergeBegin` on** (SHARD.md §6), though
/// L is live until the entry applies. The refusal carries that descriptor. The operator that asks
/// again after the attempt has ended gets the change done.
#[test]
fn a_change_of_ls_voters_is_refused_from_the_proposal_of_the_merge_on() {
    a_change_in_the_window(Entry::Begin);
}

/// **A change of voters that R's leader took before the freeze applied does not end the freeze**
/// (SHARD.md §6). R stays frozen under its new voters, its leader names them to the coordinator, and
/// R serves again once the attempt is given up and R is freed.
#[test]
fn a_change_of_rs_voters_that_was_taken_before_the_freeze_leaves_r_frozen() {
    a_change_in_the_window(Entry::Freeze);
}

/// **A server that left R while R was frozen lets go of its replica once R is free again** (SHARD.md §7).
/// It holds R as frozen and hears of no thaw, and R's leader answers its question with a descriptor
/// that is live. On a third of the seeds or so the server applies its removal while R is frozen; on
/// the others it never hears of it.
#[test]
fn a_server_that_left_a_frozen_range_lets_go_of_its_replica() {
    let seeds = seeds();
    let shown = sweep(seeds, |seed| {
        let left = left_in_the_window(seed);
        left.run.check()?;
        Ok::<_, String>((left.while_frozen, left.after))
    });
    let failed: Vec<&String> = shown.iter().filter_map(|one| one.as_ref().err()).collect();
    assert!(failed.is_empty(), "{failed:#?}");
    let [frozen, other] = [true, false].map(|while_frozen| {
        let of = |one: &&(bool, Duration)| one.0 == while_frozen;
        let after = shown.iter().flatten().filter(of).map(|one| one.1);
        (after.clone().count(), after.max())
    });
    println!(
        "{seeds} seeds: the server left the frozen range on {} and let go {:?} after the thaw at the \
         latest; it never heard that it had left on {}, {:?}",
        frozen.0, frozen.1, other.0, other.1
    );
    assert!(
        frozen.0 as u64 >= seeds / 10,
        "the server applied its removal on a frozen range on {} of {seeds} seeds",
        frozen.0
    );
}

/// **A split of R that its leader took before the freeze applied does not cut the frozen range**
/// (SHARD.md §6, D-240). It is refused at its apply, R keeps its whole span and makes no range, and
/// it serves again once it is freed.
#[test]
fn a_split_of_r_that_was_taken_before_the_freeze_is_refused_at_its_apply() {
    in_the_window("a split in the window of Freeze", split_in_the_window);
}
