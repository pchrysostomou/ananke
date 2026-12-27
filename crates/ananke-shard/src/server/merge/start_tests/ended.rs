//! A node that crashes while an install ends its replica of R, and starts again from its disk
//! (SHARD.md §6, Q27). The other two have applied the merge and have cut L's log behind it. The first
//! was away from before the entry, holds both ranges, and gets L's snapshot when it is back.
// D-NNN

use ananke_env::RangeRemovedCause;

use super::*;

/// Cores that cut their logs behind every second entry.
fn cuts_soon() -> RaftConfig {
    RaftConfig {
        snapshot_threshold: 2,
        ..RaftConfig::default()
    }
}

/// The first node is down with both ranges on its disk, and the other two have merged them. Beside them how
/// long the trace was when all were down: what comes after it is of servers alone, and of no test's hand.
fn before_the_stream() -> (Sim, [NodeId; 3], NodeId, usize) {
    let raft = cuts_soon();
    let (mut sim, nodes, beside) = before_the_entry_with(Made::ByConfiguration, &raft, false);
    let by_hand = sim.trace().len();
    for (node, id) in [(nodes[1], 2), (nodes[2], 3)] {
        starts_with(&mut sim, node, id, Made::ByConfiguration, raft.clone());
    }
    sim.run_for(Duration::from_secs(5));
    for node in [nodes[1], nodes[2]] {
        let merges = trace_of(&sim, node)
            .iter()
            .filter(|one| merged(one))
            .count();
        assert_eq!(merges, 1, "the others merge");
    }
    (sim, nodes, beside, by_hand)
}

fn first_starts(sim: &mut Sim, node: NodeId) {
    starts_with(sim, node, 1, Made::ByConfiguration, cuts_soon());
}

fn ended(record: &TraceRecord) -> bool {
    let cause = RangeRemovedCause::Replaced;
    matches!(record.event, TraceEvent::RangeRemoved { range: 3, cause: why, .. } if why == cause)
}

/// L's descriptor with both spans, as a node states it.
fn whole(record: &TraceRecord) -> bool {
    match &record.event {
        TraceEvent::RangeDescriptor {
            range: 2,
            start,
            end,
            state,
            ..
        } => *start == user_key(b"k0") && *end == user_key(b"k9") && *state == RangeState::Live,
        _ => false,
    }
}

/// What a crash of the first node left on its disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    /// Both ranges, and R's mark lets it come back.
    Before,
    /// Both ranges, with R's mark at *never*.
    Marked,
    /// L with both spans, and nothing in the trace of what became of R.
    Switched,
    /// The same, and R's end is told. L's new descriptor may be told or not.
    Told,
}

/// Crashes the first node at `moment` after its start, starts it again and says what the disk had.
/// Whatever that is, the node ends as the others are, R ends once at most behind the start, and no
/// check that reads the trace of the three finds a fault. `draws` is as for [`crash_at`].
fn cut_at(moment: Duration, draws: u32) -> Cut {
    let (mut sim, nodes, beside, by_hand) = before_the_stream();
    let node = nodes[0];
    let began = trace_of(&sim, node).len();
    first_starts(&mut sim, node);
    sim.run_for(moment);
    let told = trace_of(&sim, node)[began..].iter().any(ended);
    for _ in 0..draws {
        crashes(&mut sim, beside);
    }
    crashes(&mut sim, node);
    let from = trace_of(&sim, node).len();
    first_starts(&mut sim, node);
    sim.run_for(Duration::from_secs(5));
    let trace = trace_of(&sim, node);
    let (has_r, never) = stated(&trace[from..]);
    let cut = match (has_r, never, told) {
        (true, false, false) => Cut::Before,
        (true, true, false) => Cut::Marked,
        (false, true, false) => Cut::Switched,
        (false, true, true) => Cut::Told,
        other => panic!("{moment:?}, {draws}: {other:?}"),
    };
    let what = format!("{moment:?}, {draws}: {cut:?}");
    let ends = trace[from..].iter().filter(|record| ended(record)).count();
    assert_eq!(ends, usize::from(has_r), "R ends once: {what}");
    let last = |record: &&TraceRecord| {
        matches!(record.event, TraceEvent::RangeDescriptor { range: 2, .. })
    };
    let last = trace.iter().rev().find(last).expect("L is stated");
    assert!(whole(last), "{what}: {last:?}");
    let failed = trace
        .iter()
        .find(|record| matches!(record.event, TraceEvent::RaftServerFailed { .. }));
    assert_eq!(failed, None, "{what}");
    // The attempt was put on the three disks by hand. So R's freeze is stated here for each, as the entry
    // in R's log would have shown it.
    let trace = sim.trace();
    let servers = &trace[by_hand..];
    let mut checker = crate::invariants::Checker::new(true);
    for node in nodes {
        checker.push(&TraceRecord {
            node: Some(node),
            event: TraceEvent::RangeSubsumed {
                range: 3,
                into: 2,
                begun: 1,
                index: 1,
                generation: 1,
                voters: vec![1, 2, 3],
            },
            ..servers[0].clone()
        });
    }
    checker.extend(servers);
    let mut verdicts = checker.verdicts().into_iter();
    let fault = verdicts.find(|(_, verdict)| verdict.is_err());
    assert_eq!(fault, None, "{what}");
    cut
}

/// The first node crashes at every point from the question for R's core until L's new descriptor is
/// told.
///
/// - Up to the switch the start has both ranges, also where R's mark stands at *never* already. L's
///   leader streams again, and that install ends R.
/// - After the switch it has L alone, over both spans. Where the crash cut R's end off, or L's new
///   descriptor behind it, what the start states is all that the trace has of it, and is enough.
///
/// The trace follows the switch at once. So a crash falls between the two only while the manifest is
/// synced, and only where the draw keeps what was written, as in the test of the merge itself.
#[test]
fn a_crash_inside_an_install_that_ends_r_leaves_both_ranges_or_the_merged_one() {
    let (mut sim, nodes, _, _) = before_the_stream();
    let began = (sim.now(), trace_of(&sim, nodes[0]).len());
    first_starts(&mut sim, nodes[0]);
    sim.run_for(Duration::from_secs(5));
    let trace = trace_of(&sim, nodes[0]);
    let when = |what: &dyn Fn(&TraceRecord) -> bool| {
        let found = trace[began.1..].iter().find(|record| what(record));
        found.expect("the trace has it").at - began.0
    };
    let held = when(&|record| {
        matches!(
            record.event,
            TraceEvent::RangeCollectionHeld { range: 3, .. }
        )
    });
    let (switched, stated) = (when(&ended), when(&whole));
    assert!(held < switched && switched <= stated);
    let end = stated + Duration::from_millis(1);
    let step = (end - held) / 60;
    let mut cuts: Vec<Cut> = (0..=60)
        .map(|point| cut_at(held + step * point, 0))
        .collect();
    let syncs = (1..=10).map(|back| switched - Duration::from_micros(95) * back);
    let draws = syncs.flat_map(|moment| (0..4).map(move |draws| (moment, draws)));
    cuts.extend(draws.map(|(moment, draws)| cut_at(moment, draws)));
    let of = |cut| cuts.iter().filter(|one| **one == cut).count();
    let all = [Cut::Before, Cut::Marked, Cut::Switched, Cut::Told].map(of);
    println!("held at {held:?}, switched at {switched:?}, stated at {stated:?}: {all:?}");
    assert!(
        all.into_iter().all(|count| count >= 3),
        "each happens: {all:?}"
    );
}
