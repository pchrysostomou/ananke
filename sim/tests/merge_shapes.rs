//! The shapes (c) to (f) of a merge (SHARD.md §10; `sim/merge/unaware.rs`, `sim/merge/unheard.rs`,
//! `sim/merge/unapplied.rs` and `sim/merge/found.rs`), and a change of voters that is asked for during an attempt
//! (`sim/merge/changed.rs`): what each run is about, on the nodes as they ship, and the known-broken variant that it
//! is there to show, by the check that names it.
//!
//! And an operator who waits for the end of a move while its range is merged away (`sim/merge/gone.rs`).
// D-271
// D-286: the operator.

use std::ops::Range;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, MergeEnd, NodeId, RangeState, RebalancePhase, TraceEvent};
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use ananke_shard::invariants::Fold;
use ananke_shard::invariants::merge::FreezeClause;
use ananke_shard::merge::Rule;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_sim::merge::changed::{Changed, changed};
use ananke_sim::merge::found::{FREEZE_BOUND, Found, found};
use ananke_sim::merge::gone::{Ask, Gone, gone};
use ananke_sim::merge::insists::{
    Insisted, closed_and_taken, questions_at_once, while_cut_off, while_split,
};
use ananke_sim::merge::unapplied::{Unapplied, unapplied};
use ananke_sim::merge::unaware::unaware;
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

/// The left range has the right one's keys and has served a write of one, and the right range's leader has not heard
/// of it. It refuses every read that comes then, on every seed at least one, and what the clients read is right.
#[test]
fn a_frozen_replica_serves_nothing_while_the_left_range_has_its_keys() {
    let shown = sweep(seeds(), |seed| {
        let shape = unaware(seed, RangeVariants::correct());
        shape.run.check().expect("the run is right");
        assert!(
            shape.refused > 0,
            "seed {seed}: no read came to the frozen replica after the left range's first write"
        );
        assert_eq!(shape.answered, 0, "seed {seed}");
        shape.refused
    });
    println!(
        "shape (c): {} seeds; reads at a frozen replica after the first write through the left range {:?} to {:?}",
        shown.len(),
        shown.iter().min(),
        shown.iter().max()
    );
}

/// A frozen replica that serves as a live one does: check 9 names it on every seed. How long it can serve once node 1
/// has merged is a matter of its lease, so the reads that it answers then are counted.
#[test]
fn a_frozen_replica_that_serves_is_seen() {
    let open = RangeVariants::of(&[RangeVariant::ServeAfterSubsume]);
    let shown = sweep(seeds(), |seed| {
        let shape = unaware(seed, open);
        let serving = shape.run.folds().verdict_of(Fold::ServingWithinSpan);
        let fault = serving.expect_err("check 9 on every seed");
        let wrong = shape.run.linearizable().is_err();
        (shape.late, wrong, fault, shape.answered)
    });
    let wrong = shown.iter().filter(|(_, wrong, ..)| *wrong).count();
    // On some 910 of 1,000 seeds, where such a read fell into what was left of the lease.
    assert!(wrong > 0, "no client was told an overwritten value");
    println!(
        "shape (c), served all the same: {} seeds; no read that node 2 answered after node 1 had merged on {}; after \
         the first write through the left range {:?} to {:?}, none on {}; the clients' history is wrong on {}; {}",
        shown.len(),
        shown.iter().filter(|one| one.3 == 0).count(),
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

/// **What shape (e) is about**, on every seed: node 1 leads the left range next, with the attempt's `Merge` in its log
/// and not applied. Gives back when it took office, and the records from there on until it lost the office or
/// applied the `Merge`, whichever comes first.
fn leads_below_the_merge(seed: u64, shape: &Unapplied) -> (Instant, Range<usize>) {
    let run = &shape.run;
    let office = first(
        run,
        |record| matches!(record.event, TraceEvent::RaftLeader { server: 1, range: LEFT, last_index, .. } if last_index >= shape.merge),
    );
    let office = office.filter(|_| shape.next == 1);
    let office = office.unwrap_or_else(|| panic!("seed {seed}: server {} leads next", shape.next));
    let node = run.records[office].node;
    let merges = |record: &TraceRecord| {
        record.node == node
            && matches!(record.event, TraceEvent::RangeMerged { begun, index, .. } if (begun, index) == (shape.begun, shape.merge))
    };
    let below = !run.records[..office].iter().any(merges);
    assert!(below, "seed {seed}: node 1 had applied the `Merge`");
    let ends = |record: &TraceRecord| {
        merges(record)
            || matches!(
                record.event,
                TraceEvent::RaftQuorumLost {
                    server: 1,
                    range: LEFT,
                    ..
                }
            )
            || matches!(record.event, TraceEvent::RaftLeader { server, range: LEFT, .. } if server != 1)
    };
    let until = run.records[office..].iter().position(ends);
    let until =
        until.unwrap_or_else(|| panic!("seed {seed}: node 1 neither merged nor lost its office"));
    (run.records[office].at, office..office + until)
}

/// The ends of the attempt that node 1 has proposed: where, whether each stands above the `Merge`, and whether node 1
/// had applied an entry of its own term by then.
fn proposed_by_one(shape: &Unapplied) -> Vec<(usize, (MergeEnd, bool, bool))> {
    let of_one = |(at, record): (usize, &TraceRecord)| match record.event {
        TraceEvent::RangeMergeProposed {
            server: 1,
            begun,
            end,
            index,
            own_term_applied,
            ..
        } if begun == shape.begun => Some((at, (end, index > shape.merge, own_term_applied))),
        _ => None,
    };
    shape
        .run
        .records
        .iter()
        .enumerate()
        .filter_map(of_one)
        .collect()
}

/// Node 1 appended one abort above the `Merge` in `office`, with nothing of its own term applied. Gives back when.
fn aborts_above(seed: u64, shape: &Unapplied, office: &Range<usize>) -> Instant {
    let proposed = proposed_by_one(shape);
    let [(at, (MergeEnd::Abort, true, false))] = proposed[..] else {
        panic!("seed {seed}: node 1 proposed {proposed:?}");
    };
    assert!(
        office.contains(&at),
        "seed {seed}: proposed at {at}, in office {office:?}"
    );
    shape.run.records[at].at
}

/// The merge won: no replica gave the attempt up, and none freed the right range.
fn the_merge_wins(seed: u64, run: &Report) {
    let lost = first(run, |record| {
        matches!(
            record.event,
            TraceEvent::RangeMergeAborted { .. } | TraceEvent::RangeUnfrozen { .. }
        )
    });
    assert_eq!(lost, None, "seed {seed}: the attempt was given up");
    let merged = run
        .records
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::RangeMerged { .. }));
    assert_eq!(
        merged.count(),
        3,
        "seed {seed}: replicas that took the right range in"
    );
}

/// Node 1 led the left range from `began` on with the `Merge` below it, and its wait was over at `over`. It proposed
/// no end of the attempt all the same and applied the `Merge` in the same office. The merge won.
fn waits_for_the_merge(seed: u64, shape: &Unapplied, (began, over): (Instant, Instant)) {
    let (same, office) = leads_below_the_merge(seed, shape);
    assert_eq!(same, began, "seed {seed}: one schedule");
    let end = &shape.run.records[office.end];
    assert!(
        over < end.at && matches!(end.event, TraceEvent::RangeMerged { .. }),
        "seed {seed}: the wait was over at {over:?}, and the office below the `Merge` ended with {end:?}"
    );
    assert_eq!(proposed_by_one(shape), [], "seed {seed}");
    the_merge_wins(seed, &shape.run);
}

/// A leader that has the `Merge` in its log and has applied nothing of its own term proposes no end of the attempt,
/// though a wait that began with its office is over. Two rules see to that, and each would do. It takes no attempt up
/// before it has applied such an entry, and it proposes nothing before that either.
///
/// The first two runs are of a leader that takes the attempt up at once, as every leader did before D-281: one without
/// the rule on proposals and one with it. The first says when the wait is over, since the two are one until then.
/// There node 1 appends an abort above the `Merge` on every seed, and the check of the proposals names it. The
/// checks at apply hold alone: the merge wins in both, and nothing else has anything to say. The third run is of the
/// nodes as they ship. It has the situation too, and there nothing is proposed either.
#[test]
fn a_new_leader_proposes_nothing_above_a_merge_that_it_has_not_applied() {
    let at_once = RangeVariants::of(&[RangeVariant::AttemptTakenUpAtOnce]);
    let shown = sweep(seeds(), |seed| {
        let without = unapplied(seed, at_once, Some(Rule::Gate));
        let (began, office) = leads_below_the_merge(seed, &without);
        let over = aborts_above(seed, &without, &office);
        the_merge_wins(seed, &without.run);
        let run = &without.run;
        for (fold, verdict) in run.folds().verdicts() {
            // This one is the rule itself.
            if fold != Fold::AttemptEnds {
                verdict.unwrap_or_else(|named| {
                    panic!("seed {seed}: {fold:?} has something to say: {named}")
                });
            }
        }
        run.merges().verdict().expect("no freeze ends wrongly");
        run.linearizable().expect("the clients see nothing");
        let named = run.proposals().verdict();

        let shape = unapplied(seed, at_once, None);
        shape.run.check().expect("the run is right");
        waits_for_the_merge(seed, &shape, (began, over));

        // As it ships node 1 has no attempt in hand and asks nobody. So this is another run from its office on, and it
        // is judged by itself.
        let ships = unapplied(seed, RangeVariants::correct(), None);
        ships.run.check().expect("the run is right");
        leads_below_the_merge(seed, &ships);
        assert_eq!(proposed_by_one(&ships), [], "seed {seed}: as it ships");
        the_merge_wins(seed, &ships.run);
        named.expect_err("the rule on proposals on every seed")
    });
    println!(
        "shape (e): {} seeds; without the rule: {}",
        shown.len(),
        shown[0]
    );
}

/// Without the rule, and with the right range freed at the abort's proposal: it is free on node 2 or 3 while node 1
/// leads the left range and has yet to take it in. Check 12's first clause names it on every seed, and
/// so does its second, since node 1 takes that range in all the same. What else sees it is counted. With the rule in
/// place the same node frees nothing: it proposes nothing, and every check holds. Both runs are of a leader that
/// takes the attempt up at once, as before D-281: one as it ships has none in hand here.
#[test]
fn a_right_range_that_is_freed_above_a_merge_is_seen() {
    let early = RangeVariants::of(&[
        RangeVariant::UnfreezeBeforeAbortCommitted,
        RangeVariant::AttemptTakenUpAtOnce,
    ]);
    let shown = sweep(seeds(), |seed| {
        let shape = unapplied(seed, early, Some(Rule::Gate));
        let (began, office) = leads_below_the_merge(seed, &shape);
        let over = aborts_above(seed, &shape, &office);
        let held = unapplied(seed, early, None);
        held.run.check().expect("the rule holds it");
        waits_for_the_merge(seed, &held, (began, over));

        let run = &shape.run;
        let freed = first(
            run,
            |record| matches!(record.event, TraceEvent::RangeUnfrozen { range: RIGHT, begun, .. } if begun == shape.begun),
        );
        assert!(
            freed.is_some_and(|at| office.contains(&at)),
            "seed {seed}: freed at {freed:?}, in office {office:?}"
        );
        let merges = run.merges();
        let clause = merges.verdict_of(FreezeClause::AbortBeforeUnfreeze);
        let clause = clause.expect_err("check 12's first clause on every seed");
        let both = merges.verdict_of(FreezeClause::MergeOrUnfreeze);
        both.expect_err("its second clause too");
        let folds = run.folds();
        let seen = [
            folds.verdict_of(Fold::GenerationsRise).is_err(),
            run.linearizable().is_err(),
        ];
        (clause, seen)
    });
    let count = |which: usize| shown.iter().filter(|(_, seen)| seen[which]).count();
    println!(
        "shape (e), freed early: {} seeds; check 10 {}, \
         not linearizable {}: {}",
        shown.len(),
        count(0),
        count(1),
        shown[0].0
    );
}

/// What the checks say of the runs of an operator who insists, and whether each request of his was answered.
fn all_is_well(runs: &[(u64, usize, usize, Option<String>)]) {
    for (seed, asked, unanswered, wrong) in runs {
        assert_eq!(wrong, &None, "seed {seed}");
        assert_eq!(*unanswered, 0, "seed {seed}: of {asked} requests");
    }
}

fn of_the_run(seed: u64, shape: &Insisted) -> (u64, usize, usize, Option<String>) {
    (seed, shape.asked, shape.unanswered, shape.run.check().err())
}

/// **All who want one merge share one question** (SHARD.md §6). An operator asks every 5 ms while nobody hears the
/// right range's leader, so what that server is asked waits there until its office ends. One question is out at
/// any moment, to meta or to the right range. Each request is answered, and the merge begins in the end, once
/// another server leads the right range.
// ananke#420
#[test]
fn requests_for_one_merge_share_one_question_also_to_a_leader_that_is_cut_off() {
    let shown = sweep(seeds(), |seed| {
        let shape = while_cut_off(seed);
        assert!(
            matches!(shape.led_next, Some(1 | 3)),
            "seed {seed}: the attempt began without another leader of the right range: {:?}",
            shape.led_next
        );
        let most = questions_at_once(&shape.run.records);
        (most, of_the_run(seed, &shape))
    });
    let most = shown.iter().map(|(most, _)| *most).max().unwrap_or(0);
    let over = shown.iter().filter(|(most, _)| *most > 1).count();
    let runs: Vec<_> = shown.into_iter().map(|one| one.1).collect();
    let asked = runs.iter().map(|run| run.1);
    let few = asked.clone().min();
    println!(
        "asked every 5 ms: {} seeds, {few:?} to {:?} requests, at most {most} questions at once",
        runs.len(),
        asked.max()
    );
    assert_eq!(
        over,
        0,
        "seeds of {} have more than one at once, and up to {most}",
        runs.len()
    );
    all_is_well(&runs);
}

/// **No range freezes while a split of it is open** (SHARD.md §6, D-262). The right range has just been split, and
/// the new one has no leader yet. An operator who asks for the merge is refused until the new range has an entry
/// of its own, and then the merge begins.
#[test]
fn a_merge_that_is_asked_for_while_a_split_is_open_waits_for_its_end() {
    let shown = sweep(seeds(), |seed| {
        let shape = while_split(seed);
        let refused = shape.run.split_open;
        (
            closed_and_taken(&shape.run),
            refused,
            of_the_run(seed, &shape),
        )
    });
    let early = |(closed, taken): (Option<Duration>, Option<Duration>)| {
        taken.is_some() && closed.is_none_or(|closed| taken < Some(closed))
    };
    let too_early = shown.iter().filter(|one| early(one.0)).count();
    let refused = shown.iter().map(|one| one.1);
    println!(
        "asked while a split is open: {} seeds, {:?} to {:?} refusals, too early on {too_early}; {:?}",
        shown.len(),
        refused.clone().min(),
        refused.max(),
        shown[0].0
    );
    assert_eq!(
        too_early,
        0,
        "seeds of {} began while the split was open",
        shown.len()
    );
    let met = shown.iter().filter(|one| one.1 > 0).count();
    assert_eq!(
        met,
        shown.len(),
        "seeds had a request refused for the open split"
    );
    let runs: Vec<_> = shown.into_iter().map(|one| one.2).collect();
    all_is_well(&runs);
}

/// How long an operator takes at most to give a move up once nothing keeps the end of the range from it
/// ([`Gone::took`]). The longest of 1,000 seeds was 261.1 ms, and this is a quarter more. It can have asked the meta
/// range in vain just before that moment. Then its round lasts up to 100 ms more, its pause 40 ms, and in the next
/// round it waits 100 ms for the range before it asks the meta range again and hears from it.
const GIVES_UP_WITHIN: Duration = Duration::from_millis(330);

/// **What the two runs are about**, on every seed. The operator's request got lost and no change of voters was ever
/// open. Or one was, the merge was refused meanwhile, and none began before the leader had given the change up.
fn no_change_is_open_at_the_merge(seed: u64, Gone { run, refused, .. }: &Gone, ask: Ask) {
    let merges = first(run, |record| {
        let TraceEvent::RangeDescriptor { state, .. } = &record.event else {
            return false;
        };
        matches!(state, RangeState::Merging { .. })
    });
    let merges = merges.expect("the run waited for it");
    let of_the_right = |record: &TraceRecord| {
        matches!(
            record.event,
            TraceEvent::RaftChangeAccepted { range: RIGHT, .. }
        )
    };
    if ask == Ask::Lost {
        assert_eq!(first(run, of_the_right), None, "seed {seed}");
        return;
    }
    let over = first(run, |record| {
        matches!(
            record.event,
            TraceEvent::RaftChangeGivenUp { range: RIGHT, .. }
        )
    });
    let open =
        first(run, of_the_right).expect("a leader took it")..over.expect("the move was given up");
    assert!(open.start < open.end && open.end < merges, "seed {seed}");
    assert!(*refused > 0, "seed {seed}: the merge was not refused");
}

/// **ananke#411.** An operator that waits for the end of a move hears from the meta range that its range was merged away,
/// and says that the move came to nothing, on every seed of both runs.
#[test]
fn an_operator_whose_range_was_merged_away_gives_its_move_up() {
    for ask in [Ask::Lost, Ask::GivenUp] {
        let took = sweep(seeds(), |seed| {
            let shape = gone(seed, RangeVariants::correct(), ask);
            shape.run.check().expect("the run is right");
            no_change_is_open_at_the_merge(seed, &shape, ask);
            assert_eq!(shape.said, Some(RebalancePhase::Abandoned), "seed {seed}");
            let took = shape.took();
            took.unwrap_or_else(|| panic!("seed {seed}: it spoke before it could know"))
        });
        let (least, most) = (took.iter().min(), took.iter().max());
        println!(
            "{ask:?}: {} seeds, the move is given up after {least:?} to {most:?}",
            took.len()
        );
        assert!(most <= Some(&GIVES_UP_WITHIN), "{ask:?}: {most:?}");
    }
}

/// One that waits on for a leader's word, `MoveNeverRetried`, never hears one. No check of the trace names it, since
/// the bound on a move stands still while the range has no majority of voters.
#[test]
fn an_operator_who_waits_on_for_a_range_that_was_merged_away_is_seen() {
    let waits = RangeVariants::of(&[RangeVariant::MoveNeverRetried]);
    for ask in [Ask::Lost, Ask::GivenUp] {
        let said = sweep(seeds(), |seed| {
            let shape = gone(seed, waits, ask);
            shape.run.check().expect("no check names it");
            no_change_is_open_at_the_merge(seed, &shape, ask);
            shape.said
        });
        assert!(said.iter().all(Option::is_none), "{ask:?}: {said:?}");
        println!("{ask:?}: {} seeds, it waits on in each", said.len());
    }
}
