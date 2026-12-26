//! Two neighbouring ranges, the right one frozen for a merge and freed again (`sim/merge.rs`;
//! SHARD.md §6), on a whole cluster with clients on both.
// D-NNN

use std::time::Duration;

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

/// What one run showed.
struct Shown {
    /// The longest time that a freeze lasted over the time that the driver held it.
    froze: Duration,
    /// How long after the last freeze an operation returned, on each range.
    serves: [Option<Duration>; 2],
    /// The refusals that clients got from a frozen range, and the commands that applied as nothing
    /// because of one.
    refused: (u64, usize),
}

fn read(run: &Report, held: Duration) -> Result<Shown, String> {
    run.check()?;
    let merges = run.merges();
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
    })
}

/// **A range is frozen and freed twice, and both serve again.** On every seed: each check of the
/// split's directed runs, checks 12 and 22 on the merge, and one linearizability check over the
/// clients of both ranges.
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
    let serves = [0, 1].map(|range| held.iter().map(|shown| shown.serves[range]).max());
    let never = held
        .iter()
        .filter(|shown| shown.serves.contains(&None))
        .count();
    let refused = held.iter().fold((0, 0), |sum, shown| {
        (sum.0 + shown.refused.0, sum.1 + shown.refused.1)
    });
    println!(
        "{seeds} seeds: a freeze lasted {froze:?} longer than held, the ranges served \
         {serves:?} after it, {never} runs without, refused {refused:?}"
    );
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
