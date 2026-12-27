//! The shapes (c), (d) and (f) of a merge (SHARD.md §10; `sim/merge/unaware.rs`, `sim/merge/unheard.rs` and
//! `sim/merge/found.rs`), and a change of voters that is asked for during an attempt (`sim/merge/changed.rs`): what each run is about, on the nodes as they ship, and the known-broken variant that it
//! is there to show, by the check that names it.
// D-NNN

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{MergeEnd, NodeId, RangeState, TraceEvent};
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::Fold;
use ananke_shard::invariants::merge::FreezeClause;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::merge::changed::{Changed, changed};
use ananke_sim::merge::found::{FREEZE_BOUND, Found, found};
use ananke_sim::merge::unaware::{Unaware, unaware};
use ananke_sim::merge::unheard::{Unheard, unheard};
use ananke_sim::merge::{LEFT, RIGHT, Report};
use ananke_sim::{seeds, sweep};

/// The place of the first record that `which` takes.
fn first(run: &Report, which: impl Fn(&TraceRecord) -> bool) -> Option<usize> {
    run.records.iter().position(which)
}

/// The state of [`LEFT`] on `node` as the first `until` records leave it.
fn left_on(run: &Report, node: Option<NodeId>, until: usize) -> Option<RangeState> {
    let before = run.records[..until].iter().rev();
    let mut states = before.filter_map(|record| match &record.event {
        TraceEvent::RangeDescriptor {
            range: LEFT, state, ..
        } if record.node == node => Some(state.clone()),
        _ => None,
    });
    states.next()
}

/// **What shape (f) is about**, on every seed: the left range's next leader takes office while that range merges,
/// and nobody has proposed an end of the attempt. Gives back whether its own node had applied the begin by then.
fn takes_office_in_an_attempt(seed: u64, shape: &Found) -> bool {
    let run = &shape.run;
    let office = first(run, |record| {
        matches!(record.event, TraceEvent::RaftLeader { server, range: LEFT, .. } if server == shape.next)
            && record.at >= run.records[shape.crashed - 1].at
    });
    let office = office.expect("the run waited for it");
    let proposed = first(
        run,
        |record| matches!(record.event, TraceEvent::RangeMergeProposed { begun, .. } if begun == shape.begun),
    );
    assert!(
        proposed.is_none_or(|at| office < at),
        "seed {seed}: the end was proposed at {proposed:?}, and the next leader came at {office}"
    );
    let state = left_on(run, run.records[office].node, office);
    matches!(state, Some(RangeState::Merging { begun, .. }) if begun == shape.begun)
}

/// The longest that the run had the right range frozen.
fn frozen_for(run: &Report) -> Duration {
    let merges = run.merges();
    let lasted = merges.freezes().map(|freeze| freeze.lasted(run.whole()));
    lasted.max().expect("a freeze")
}

/// The next leader of the left range ends an attempt that it finds, and the right range is not frozen for
/// longer than the bound.
#[test]
fn a_leader_ends_the_attempt_that_it_finds() {
    let shown = sweep(seeds(), |seed| {
        let shape = found(seed, RangeVariants::correct());
        let run = &shape.run;
        run.check().expect("the run is right");
        let knew = takes_office_in_an_attempt(seed, &shape);
        let bound = (run.merges()).bound_verdict(FREEZE_BOUND, run.whole(), |_| true);
        bound.expect("a freeze ends");
        let open = run.merges().freezes().any(|freeze| freeze.ended.is_none());
        assert!(!open, "seed {seed}: a freeze is open at the end");
        let merged = first(
            run,
            |record| matches!(record.event, TraceEvent::RangeMerged { begun, .. } if begun == shape.begun),
        );
        (knew, merged.is_some(), frozen_for(run))
    });
    println!(
        "shape (f): {} seeds; the next leader had applied the begin on {}; completed on {}; frozen for {:?} at most",
        shown.len(),
        shown.iter().filter(|(knew, ..)| *knew).count(),
        shown.iter().filter(|(_, merged, _)| *merged).count(),
        shown.iter().map(|(.., frozen)| *frozen).max()
    );
}

/// A leader that leaves the attempt as it is: nobody ends it, so the bound on a freeze names it on every seed,
/// and no other check has anything to say.
#[test]
fn an_attempt_that_the_next_leader_leaves_alone_is_seen() {
    let still = RangeVariants::of(&[RangeVariant::MergeNotResumed]);
    let shown = sweep(seeds(), |seed| {
        let shape = found(seed, still);
        let run = &shape.run;
        let knew = takes_office_in_an_attempt(seed, &shape);
        assert_eq!(run.proposals().seen(), 0, "seed {seed}");
        let bound = (run.merges()).bound_verdict(FREEZE_BOUND, run.whole(), |_| true);
        let fault = bound.expect_err("the bound on a freeze, on every seed");
        assert!(
            fault.contains("a frozen range is merged or unfrozen within"),
            "seed {seed}: {fault}"
        );
        run.check().expect("nothing else is wrong");
        knew
    });
    println!(
        "shape (f), left alone: {} seeds; the next leader had applied the begin on {}",
        shown.len(),
        shown.iter().filter(|knew| **knew).count()
    );
}

/// **What shape (d) is about**, on every seed: node 1 proposes the abort while it leads the left range, and the abort
/// takes effect nowhere before that office has ended.
fn gives_up_unheard(seed: u64, Unheard { run, begun }: &Unheard) {
    let proposed = first(run, |record| {
        matches!(record.event, TraceEvent::RangeMergeProposed { server: 1, begun: of, end: MergeEnd::Abort, .. }
            if of == *begun)
    });
    let ended = first(run, |record| {
        matches!(
            record.event,
            TraceEvent::RaftQuorumLost {
                server: 1,
                range: LEFT,
                ..
            }
        )
    });
    let aborted = first(
        run,
        |record| matches!(record.event, TraceEvent::RangeMergeAborted { begun: of, .. } if of == *begun),
    );
    assert!(
        proposed.is_some() && proposed < ended && ended < aborted,
        "seed {seed}: proposed at {proposed:?}, office ended at {ended:?}, took effect at {aborted:?}"
    );
}

/// The right range is freed once the next leader has committed the abort, and not before.
#[test]
fn a_right_range_stays_frozen_until_an_abort_takes_effect() {
    let shown = sweep(seeds(), |seed| {
        let shape = unheard(seed, RangeVariants::correct());
        shape.run.check().expect("the run is right");
        gives_up_unheard(seed, &shape);
        frozen_for(&shape.run)
    });
    println!(
        "shape (d): {} seeds; frozen for {:?} at most",
        shown.len(),
        shown.iter().max()
    );
}

/// A coordinator that frees the right range with its proposal of the abort: check 12's first clause names it on
/// every seed.
#[test]
fn a_right_range_that_is_freed_before_the_abort_is_seen() {
    let early = RangeVariants::of(&[RangeVariant::UnfreezeBeforeAbortCommitted]);
    let shown = sweep(seeds(), |seed| {
        let shape = unheard(seed, early);
        gives_up_unheard(seed, &shape);
        let merges = shape.run.merges();
        let clause = merges.verdict_of(FreezeClause::AbortBeforeUnfreeze);
        clause.expect_err("check 12's first clause on every seed")
    });
    println!(
        "shape (d), freed early: {} seeds: {}",
        shown.len(),
        shown[0]
    );
}

/// The right range's leader refuses every request that comes to its frozen replica, on every seed at least one,
/// and what the clients read is right.
#[test]
fn a_frozen_replica_serves_nothing_while_the_left_range_has_its_keys() {
    let shown = sweep(seeds(), |seed| {
        let Unaware { run, refused, late } = unaware(seed, RangeVariants::correct());
        run.check().expect("the run is right");
        assert!(
            refused > 0,
            "seed {seed}: no request reached a frozen replica"
        );
        assert_eq!(late, 0, "seed {seed}");
        refused
    });
    println!(
        "shape (c): {} seeds; requests at a frozen replica {:?} to {:?}",
        shown.len(),
        shown.iter().min(),
        shown.iter().max()
    );
}

/// A frozen replica that serves as a live one does: check 9 names it on every seed.
#[test]
fn a_frozen_replica_that_serves_is_seen() {
    let open = RangeVariants::of(&[RangeVariant::ServeAfterSubsume]);
    let shown = sweep(seeds(), |seed| {
        let Unaware { run, late, .. } = unaware(seed, open);
        let serving = run.folds().verdict_of(Fold::ServingWithinSpan);
        let fault = serving.expect_err("check 9 on every seed");
        (late, run.linearizable().is_err(), fault)
    });
    let wrong = shown.iter().filter(|(_, wrong, _)| *wrong).count();
    // On 560 of 1,000 seeds, where such a read fell into what was left of the lease.
    assert!(wrong > 0, "no client was told an overwritten value");
    println!(
        "shape (c), served all the same: {} seeds; reads that node 2 answered after the first write through the left \
         range {:?} to {:?}, none on {}; the clients' history is wrong on {}; {}",
        shown.len(),
        shown.iter().map(|(late, ..)| late).min(),
        shown.iter().map(|(late, ..)| late).max(),
        shown.iter().filter(|(late, ..)| *late == 0).count(),
        wrong,
        shown[0].2
    );
}

/// How many changes of `range`'s voters a leader has taken since the first merge began.
fn changes_taken(run: &Report, range: u64) -> usize {
    let begun = first(run, |record| {
        let TraceEvent::RangeDescriptor { state, .. } = &record.event else {
            return false;
        };
        matches!(state, RangeState::Merging { .. })
    });
    let since = &run.records[begun.expect("an attempt")..];
    let taken = since.iter().filter(|record| {
        matches!(record.event, TraceEvent::RaftChangeAccepted { range: of, .. } if of == range)
    });
    taken.count()
}

/// Neither the leader of a range that merges nor that of a frozen one takes a change of its voters. The
/// operator hears which state the range is in, on every seed.
#[test]
fn no_leader_takes_a_change_of_voters_during_an_attempt() {
    for range in [LEFT, RIGHT] {
        let held = sweep(seeds(), |seed| {
            let Changed { run, answer } = changed(seed, RangeVariants::correct(), range);
            run.check().expect("the run is right");
            let Some(Reply::RangeMismatch { descriptors }) = &answer else {
                panic!("seed {seed}: the leader of {range} said {answer:?}");
            };
            let own = RangeDescriptor::decode(descriptors[0].clone()).expect("a descriptor");
            assert_eq!(own.range.get(), range, "seed {seed}");
            assert_ne!(own.state, RangeState::Live, "seed {seed}");
            assert_eq!(changes_taken(&run, range), 0, "seed {seed}");
        });
        println!(
            "a change of {range} during an attempt: {} seeds, each refused",
            held.len()
        );
    }
}

/// A leader that takes one all the same: check 22 names it on every seed, on a range that merges and on a frozen
/// one.
#[test]
fn a_change_of_voters_that_is_taken_during_an_attempt_is_seen() {
    let lax = RangeVariants::of(&[RangeVariant::ChangeWhileFrozen]);
    for range in [LEFT, RIGHT] {
        let shown = sweep(seeds(), |seed| {
            let Changed { run, .. } = changed(seed, lax, range);
            assert!(
                changes_taken(&run, range) > 0,
                "seed {seed}: none was taken"
            );
            let verdict = run.merges().change_verdict();
            verdict.expect_err("check 22 on every seed")
        });
        println!(
            "a change of {range} that is taken: {} seeds: {}",
            shown.len(),
            shown[0]
        );
    }
}
