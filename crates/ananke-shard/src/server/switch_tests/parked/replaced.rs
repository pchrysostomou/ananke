//! A snapshot of L from past the merge comes to a node that still holds R (SHARD.md §6, Q27).
// D-NNN

use ananke_env::RangeRemovedCause;

use super::*;

/// L with both spans, as its leader has it after the merge.
pub(super) fn whole() -> RangeDescriptor {
    let of_r = taken::frozen_at(BEFORE);
    RangeDescriptor {
        end: of_r.end,
        generation: of_r.generation + 1,
        since: of_r.generation + 1,
        ..first_descriptor(&left())
    }
}

/// Why R left the node, for each point at which the rest of L's log comes.
fn causes(frozen: bool) -> Vec<(RangeRemovedCause, bool)> {
    let runs = taken::met(Other::InstallOfWhole, frozen);
    let cause = |record: &TraceRecord| match &record.event {
        TraceEvent::RangeRemoved {
            range: 3, cause, ..
        } => Some(*cause),
        _ => None,
    };
    let stalled = |record: &TraceRecord| matches!(record.event, TraceEvent::RangeMergeStalled { range, .. } if range == L.get());
    let runs = runs.into_iter().map(|(order, _, trace)| {
        let left: Vec<_> = trace.iter().filter_map(cause).collect();
        assert_eq!(left.len(), 1, "R leaves the node once: {left:?}, {order:?}");
        (left[0], trace.iter().any(stalled))
    });
    runs.collect()
}

/// R leaves with the snapshot or with the entry, whichever comes first, and once. The entry can wait
/// for R's core when the snapshot asks for it. The watch of `both_come` asks at every moment that each
/// key is in one range of the table.
#[test]
fn a_snapshot_from_past_the_merge_ends_the_frozen_range_or_finds_it_taken_in() {
    let runs = causes(true);
    let of = |why| runs.iter().filter(|(cause, _)| *cause == why).count();
    let (merged, replaced) = (
        of(RangeRemovedCause::Merged),
        of(RangeRemovedCause::Replaced),
    );
    assert!(
        merged > 0 && replaced > 0,
        "{merged} merged, {replaced} replaced"
    );
    assert_eq!(merged + replaced, runs.len());
}

/// An R that is behind its freeze does not let the entry apply. L stands still there, or has not come
/// to the entry yet, and the snapshot ends R in both.
#[test]
fn a_snapshot_from_past_the_merge_ends_a_range_that_is_behind_its_freeze() {
    let runs = causes(false);
    let replaced = |(cause, _): &(RangeRemovedCause, bool)| *cause == RangeRemovedCause::Replaced;
    assert!(runs.iter().all(replaced), "{runs:?}");
    assert!(runs.iter().any(|(_, stalled)| *stalled), "{runs:?}");
    assert!(runs.iter().any(|(_, stalled)| !*stalled), "{runs:?}");
}
