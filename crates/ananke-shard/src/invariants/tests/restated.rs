//! What checks 9, 10, 18 and 19 say of a replica that goes by a descriptor which only its own
//! statement holds (D-224), on traces written by hand.
//!
//! Range 2 is `[a, z)` on nodes 1, 2 and 3. Its split at index 5 leaves it `[a, m)` and makes
//! range 6 `[m, z)`. Node 3 has applied the split durably when it crashes, and has not traced
//! it. At its start it states both halves, and then it leads range 2 in term 3. Node 1 is the
//! first to trace the split.

use super::*;

fn leader(server: u64, range: u64, term: u64, last_index: u64) -> TraceRecord {
    record(
        server,
        TraceEvent::RaftLeader {
            server,
            range,
            term,
            last_index,
        },
    )
}

/// The run up to node 3's office: its start states range 2 as `[a, key)` and range 6 as
/// `[key, z)`, both at `generation` and at index 5.
fn started(key: &[u8], generation: u64) -> Vec<TraceRecord> {
    let mut records: Vec<_> = (1..=3)
        .map(|node| created(node, 2, b"a", b"z", 1, &[1, 2, 3]))
        .collect();
    records.extend([
        restated(1, &[2]),
        restated(3, &[2]),
        leased(1, 1, run_of(1), 6, 9, 1),
        leader(1, 2, 2, 3),
        crashed(3),
        recovered(3, 2, 5),
        stated(3, 2, 5, b"a", key, generation),
        recovered(3, 6, 5),
        stated(3, 6, 5, key, b"z", generation),
        restated(3, &[2, 6]),
        leased(1, 3, run_of(3), 10, 19, 2),
        leader(3, 2, 3, 5),
    ]);
    records
}

/// Node 1's apply of the split.
fn split_traced() -> Vec<TraceRecord> {
    split_records(1, 2, 5, 2, b"m", b"a", b"z", 1, 6)
}

/// The other two voters have appended the entry of a split that node `on` traces, as a majority had
/// before anybody could apply it. In one server's log alone the right half would be on that server
/// only, which is check 26's to name.
// D-262
pub(super) fn others_have(on: u64, parent: u64, index: u64, entry_term: u64) -> Vec<TraceRecord> {
    let append = |server| TraceEvent::RaftAppend {
        server,
        range: parent,
        index,
        entry_term,
        hash: 0,
    };
    let others = (1..=3).filter(|server| *server != on);
    others
        .map(|server| record(server, append(server)))
        .collect()
}

/// No prefix of `records` stops the run.
fn passes_at_every_prefix(records: &[TraceRecord]) {
    let mut checker = Checker::new(true);
    for (at, record) in records.iter().enumerate() {
        checker.push(record);
        assert_eq!(checker.verdict(), Ok(()), "at record {at}, {record:?}");
    }
}

fn ends_with(records: &[TraceRecord], words: &str) {
    let ended = all(records).expect_err(words);
    assert!(ended.starts_with(words), "{ended}");
}

/// The shape of seeds 4126 and 14975.
#[test]
fn a_refusal_by_a_restated_split_is_right() {
    let mut records = started(b"m", 2);
    records.push(applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan));
    records.push(applied(3, 2, 7, b"b", ApplyEffect::Applied));
    passes_at_every_prefix(&records);
    ends_with(&records, "serving within span: server 3 refused index 6");
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// The first shape of the issue: the restated leader splits again.
#[test]
fn a_second_split_on_a_restated_one_is_right() {
    let mut records = started(b"m", 2);
    records.extend(others_have(3, 2, 8, 3));
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10));
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "descriptor lineage: range 2's value at its split's index 8",
    );
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// Two nodes crashed so, and the right half serves before any replica has traced it.
#[test]
fn a_right_half_that_is_only_restated_serves() {
    let mut records = started(b"m", 2);
    records.push(applied(3, 6, 6, b"x", ApplyEffect::Applied));
    records.push(read(3, 6, b"x", 6));
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "serving within span: server 3 applied index 6 of range 6",
    );
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// The run ends before any replica has traced what node 3 stated. By the map its two writes of one
/// key are of one generation, and neither breaks the rule. So neither is a violation there.
#[test]
fn two_writes_by_one_statement_are_right_where_the_run_ends() {
    let mut records = started(b"m", 2);
    for index in [6, 7] {
        records.push(applied(3, 2, index, b"b", ApplyEffect::Applied));
        passes_at_every_prefix(&records);
        assert_eq!(all(&records), Ok(()), "after the write at index {index}");
    }
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
    // Node 3 has applied a second split too, at index 8. Only the first one is traced, between the
    // two writes, and the map has the later write at the later generation.
    let mut records = started(b"m", 2);
    records.extend([
        crashed(3),
        recovered(3, 2, 8),
        stated(3, 2, 8, b"a", b"f", 3),
        recovered(3, 6, 5),
        stated(3, 6, 5, b"m", b"z", 2),
        recovered(3, 10, 8),
        stated(3, 10, 8, b"f", b"m", 3),
        restated(3, &[2, 6, 10]),
        applied(3, 2, 9, b"b", ApplyEffect::Applied),
    ]);
    records.extend(split_traced());
    records.push(applied(3, 2, 10, b"b", ApplyEffect::Applied));
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// The write at index 4 was durable on node 3 and not traced when it crashed. Node 1 traces it
/// after node 3's write at index 6, of a later generation.
#[test]
fn a_write_first_traced_late_is_not_a_later_write() {
    let mut records = started(b"z", 1);
    records.retain(|record| !matches!(record.event, TraceEvent::RangeDescriptor { range: 6, .. }));
    records.extend(others_have(3, 2, 6, 3));
    records.extend(split_records(3, 2, 6, 3, b"m", b"a", b"z", 1, 10));
    records.push(applied(3, 2, 7, b"b", ApplyEffect::Applied));
    records.push(applied(1, 2, 4, b"b", ApplyEffect::Applied));
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// Node 2 writes at index 7 and has not said that it applied the split at index 5. The write at index
/// 6 is traced late, at the generation of the split. The next range's write has to be above both.
#[test]
fn a_write_first_traced_late_still_counts_for_the_next_range() {
    let mut records = started(b"m", 2)[..7].to_vec();
    records.push(applied(2, 2, 7, b"b", ApplyEffect::Applied));
    records.extend(split_traced());
    records.push(applied(1, 2, 6, b"b", ApplyEffect::Applied));
    let rises = |records: &[TraceRecord]| folded(records).verdict_of(Fold::GenerationsRise);
    assert_eq!(rises(&records), Ok(()));
    records.push(applied(1, 6, 6, b"b", ApplyEffect::Applied));
    let words = "owners' generations: range 6";
    let lower = rises(&records).expect_err("2 is not above 2");
    assert!(lower.starts_with(words), "{lower}");
    // The same where node 3 had stated the split before its write at index 7, and then a generation
    // of range 6 that nobody commits. Range 6 takes another one below the write.
    let mut records = started(b"m", 2);
    records.push(applied(3, 2, 7, b"b", ApplyEffect::Applied));
    records.extend(split_traced());
    records.extend([
        applied(1, 2, 6, b"b", ApplyEffect::Applied),
        crashed(3),
        recovered(3, 6, 8),
        stated(3, 6, 8, b"m", b"z", 9),
        restated(3, &[6]),
        applied(3, 6, 9, b"b", ApplyEffect::Applied),
    ]);
    records.extend(split_records(1, 6, 7, 2, b"t", b"m", b"z", 2, 11));
    assert_eq!(rises(&records), Ok(()));
    let lower = folded(&records).ended_of(Fold::GenerationsRise);
    let lower = lower.expect_err("2 was not above 2");
    assert!(lower.starts_with(words), "{lower}");
}

/// A statement that nobody committed hides nothing: the value that lands judges it and what
/// was served by it, and where none lands the run's end does.
#[test]
fn a_wrong_statement_is_still_caught() {
    // The wrong span at the right generation.
    let mut records = started(b"k", 2);
    records.push(applied(3, 2, 6, b"l", ApplyEffect::OutOfSpan));
    passes_at_every_prefix(&records);
    ends_with(&records, "serving within span: server 3 refused index 6");
    records.extend(split_traced());
    let folded = folded(&records);
    let agreement = folded.verdict().expect_err("a wrong span");
    assert!(
        agreement.starts_with("descriptor agreement:"),
        "{agreement}"
    );
    assert!(folded.verdict_of(Fold::ServingWithinSpan).is_err());
    // A generation that the range never takes: a refusal inside the true span, and a write
    // outside it.
    for (key, span, effect) in [
        (b"l", b"k", ApplyEffect::OutOfSpan),
        (b"x", b"y", ApplyEffect::Applied),
    ] {
        let mut records = started(span, 9);
        records.push(applied(3, 2, 6, key, effect));
        records.extend(split_traced());
        passes_at_every_prefix(&records);
        ends_with(&records, "serving within span: server 3");
    }
    // A write outside what the replica itself had stated.
    let mut records = started(b"m", 2);
    records.push(applied(3, 2, 6, b"x", ApplyEffect::Applied));
    let caught = super::folded(&records)
        .verdict()
        .expect_err("outside its own statement");
    assert!(
        caught.starts_with("serving within span: server 3 applied index 6"),
        "{caught}"
    );
}

/// Node 3's restart after its office, which states both halves as `started` did.
fn restarts(key: &[u8], generation: u64, applied: u64) -> Vec<TraceRecord> {
    vec![
        crashed(3),
        recovered(3, 2, applied),
        stated(3, 2, applied, b"a", key, generation),
        recovered(3, 6, 5),
        stated(3, 6, 5, key, b"z", generation),
        restated(3, &[2, 6]),
    ]
}

/// The installs that give `node` range 2 past the split and range 6, by node 3's snapshots.
fn installs(node: u64) -> Vec<TraceRecord> {
    vec![
        recovered(node, 2, 7),
        stated(node, 2, 7, b"a", b"m", 2),
        installed_as_created(node, 6, 6, b"m", b"z", 2),
    ]
}

/// A verdict that waits outlives a crash of the node it is about.
#[test]
fn a_crash_ends_no_wait() {
    // The refusal is wrong: nobody split the range at `k`.
    let mut records = started(b"k", 2);
    records.push(applied(3, 2, 6, b"l", ApplyEffect::OutOfSpan));
    records.extend(restarts(b"k", 2, 6));
    passes_at_every_prefix(&records);
    ends_with(&records, "serving within span: server 3 refused index 6");
    records.extend(split_traced());
    let folded = folded(&records);
    assert!(folded.verdict_of(Fold::ServingWithinSpan).is_err());
    // The refusal is right.
    let mut records = started(b"m", 2);
    records.push(applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan));
    records.extend(restarts(b"m", 2, 6));
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// The third shape of the issue. Both followers get node 3's snapshots, so every install is a
/// statement, and no apply ever traces the split. The trace does not tell a true statement from
/// an untrue one then, and both fail where the run ends (D-192's fourth clause).
#[test]
fn a_split_that_no_apply_ever_traces_fails_where_the_run_ends() {
    for (key, refused) in [(b"m", b"x"), (b"k", b"l")] {
        let mut records = started(key, 2);
        records.push(applied(3, 2, 6, refused, ApplyEffect::OutOfSpan));
        records.extend(installs(1));
        records.extend(installs(2));
        passes_at_every_prefix(&records);
        ends_with(&records, "serving within span: server 3 refused index 6");
        let ended = all(&records).expect_err("nothing traced the split");
        assert!(ended.ends_with(UNTRACED), "{ended}");
    }
}

/// The install of a right half names no range either, before the split that made it is traced.
/// A second split with the same right half is still caught.
#[test]
fn an_installed_right_half_leaves_its_split_to_be_traced() {
    let mut records = started(b"m", 2);
    records.extend(installs(1));
    records.extend(split_records(2, 2, 5, 2, b"m", b"a", b"z", 1, 6));
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 6));
    let twice = folded(&records)
        .verdict_of(Fold::SplitLineage)
        .expect_err("range 6 is made twice");
    assert!(twice.contains("names right half 6, which"), "{twice}");
}

/// Two nodes crashed so, and the restated right half splits before its parent's split is
/// traced. Its halves overlap the parent's old span until then.
#[test]
fn a_restated_right_half_splits_before_its_parents_split_is_traced() {
    let mut records = started(b"m", 2);
    records.push(leader(3, 6, 2, 5));
    records.extend(others_have(3, 6, 8, 2));
    records.extend(split_records(3, 6, 8, 2, b"t", b"m", b"z", 2, 11));
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "descriptor lineage: range 6 split at index 8 with no descriptor",
    );
    let overlap = folded(&records).tiling.ended().expect_err("they overlap");
    assert!(overlap.contains("overlaps range 2's"), "{overlap}");
    let mut right = records.clone();
    right.extend(split_traced());
    passes_at_every_prefix(&right);
    assert_eq!(all(&right), Ok(()));
    for size in 1..=3 {
        let (mut checker, mut read) = (Checker::new(true), 0);
        for piece in right.chunks(size) {
            checker.extend(piece);
            read += piece.len();
            assert_eq!(checker.ended(), all(&right[..read]), "{read} by {size}");
        }
    }
    // The split leaves the parent its whole span: the overlap is real.
    let mut whole = split_traced();
    let TraceEvent::RangeDescriptor { end, .. } = &mut whole[1].event else {
        panic!("the parent's value comes second");
    };
    *end = user_key(b"z");
    records.extend(whole);
    let folded = folded(&records);
    assert!(folded.verdict_of(Fold::DescriptorAgreement).is_err());
    assert!(folded.verdict_of(Fold::Tiling).is_err());
}

/// A second split that is wrong is caught although the first is only stated.
#[test]
fn a_wrong_second_split_on_a_restated_one_is_still_caught() {
    // Its right half ends short. The gap at `l` is in no stated descriptor, so check 19 sees it
    // at once, and check 18 when the first split is traced.
    let mut records = started(b"m", 2);
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"l", 2, 10));
    let gap = folded(&records).verdict().expect_err("nobody holds `l`");
    assert!(gap.starts_with("ranges tile the keyspace:"), "{gap}");
    records.extend(split_traced());
    let short = folded(&records)
        .verdict_of(Fold::SplitLineage)
        .expect_err("the right half ends at `l`");
    assert!(short.contains("right half 10's creation"), "{short}");
    // It keeps the generation of the first. Check 7 sees at once that the range took the stated
    // generation above the statement, and check 18 the split when the first one is traced.
    let mut records = started(b"m", 2);
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 1, 10));
    let taken = folded(&records)
        .verdict()
        .expect_err("a generation taken twice");
    assert!(
        taken.contains("a generation the range took only at index 8"),
        "{taken}"
    );
    records.extend(split_traced());
    assert!(
        folded(&records)
            .verdict_of(Fold::SplitLineage)
            .expect_err("one generation for two splits")
            .contains("range 2's value at its split's index 8")
    );
    // It starts from a generation that the range never takes.
    let mut records = started(b"m", 5);
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 5, 10));
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "descriptor lineage: range 2's value at its split's index 8",
    );
}

/// A write by a generation that nobody committed. Range 6 had the key by then. The map can come to
/// range 6's write before that one or after it.
#[test]
fn a_write_by_a_generation_that_nobody_committed_fails_check_10_where_the_run_ends() {
    let mut writes = restarts(b"m", 2, 5);
    writes[2] = stated(3, 2, 5, b"a", b"z", 9);
    writes.push(applied(3, 2, 7, b"x", ApplyEffect::Applied));
    let by_node = |node| vec![applied(node, 6, 6, b"x", ApplyEffect::Applied)];
    for order in [
        [split_traced(), by_node(1), writes.clone()],
        [by_node(3), split_traced(), writes.clone()],
        [by_node(3), writes, split_traced()],
    ] {
        let folded = folded(&[started(b"m", 2), order.concat()].concat());
        // The node has the key in two of its own spans.
        assert!(folded.verdict_of(Fold::Overlap).is_err());
        assert_eq!(folded.verdict_of(Fold::GenerationsRise), Ok(()));
        let ended = |fold| folded.ended_of(fold);
        let lower = ended(Fold::GenerationsRise).expect_err("2 is not above 2");
        assert!(lower.starts_with("owners' generations: range 2"), "{lower}");
        assert!(ended(Fold::ServingWithinSpan).is_err());
    }
}

fn voters_of(mut records: Vec<TraceRecord>, of: &[u64]) -> Vec<TraceRecord> {
    for record in &mut records {
        if let TraceEvent::RangeDescriptor { voters, .. }
        | TraceEvent::RangeCreated { voters, .. } = &mut record.event
        {
            *voters = of.to_vec();
        }
    }
    records
}

/// Range 2's value at `index`, by the final configuration that names `[1, 2, 4]`, on `node`.
fn moved(node: u64, index: u64) -> Vec<TraceRecord> {
    let last = record(
        node,
        TraceEvent::RaftApply {
            server: node,
            range: 2,
            index,
            entry_term: 2,
            hash: 88,
            key: None,
            effect: ApplyEffect::None,
        },
    );
    let value = stated(node, 2, index, b"a", b"z", 2);
    let mut both = voters_of(vec![value], &[1, 2, 4]);
    both.push(last);
    both
}

/// Node 1 has applied an entry of a membership change when it crashes, and has not traced it.
/// It goes on: to the final configuration above a joint one, and to a split above a final one.
#[test]
fn a_change_above_an_untraced_configuration_waits_for_it() {
    let [joint, last] = [
        a_committed_configuration(5, 77, &[1, 2, 3], &[1, 2, 4], true),
        a_committed_configuration(7, 88, &[1, 2, 4], &[], false),
    ];
    let begin = || {
        let mut records = before_a_split();
        records.push(created(2, 2, b"a", b"z", 1, &[1, 2, 3]));
        records
    };
    let starts = |applied: u64, value: Vec<TraceRecord>| {
        let mut records = vec![crashed(1), recovered(1, 2, applied)];
        records.extend(value);
        records.extend([restated(1, &[2]), leader(1, 2, 3, applied)]);
        records
    };
    let late = |apply: &TraceRecord| {
        let mut apply = apply.clone();
        apply.node = Some(NodeId::new(2));
        if let TraceEvent::RaftApply { server, .. } = &mut apply.event {
            *server = 2;
        }
        apply
    };

    // The joint entry is untraced.
    let mut records = begin();
    records.extend(joint[..2].to_vec());
    records.extend(starts(5, vec![stated(1, 2, 5, b"a", b"z", 1)]));
    records.extend(last[..2].to_vec());
    records.extend(moved(1, 7));
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "descriptor lineage: range 2's configuration at index 7",
    );
    records.push(late(&joint[2]));
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));

    // The same, and another leader's entry took the place of a configuration at index 6. What the
    // change at index 7 starts from is still the joint entry.
    let lost = a_committed_configuration(6, 99, &[1, 2, 3], &[], false);
    let mut records = begin();
    records.extend(joint[..2].to_vec());
    records.extend(lost[..2].to_vec());
    records.extend(starts(5, vec![stated(1, 2, 5, b"a", b"z", 1)]));
    records.push(applied(1, 2, 6, b"b", ApplyEffect::Applied));
    records.extend(last[..2].to_vec());
    records.extend(moved(1, 7));
    passes_at_every_prefix(&records);
    records.push(late(&joint[2]));
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));

    // The final one is.
    for voters in [[1, 2, 4], [1, 2, 3]] {
        let mut records = begin();
        records.extend(joint.clone());
        records.extend(last[..2].to_vec());
        records.extend(starts(7, moved(1, 7)[..1].to_vec()));
        let mut split = split_records(1, 2, 9, 3, b"m", b"a", b"z", 2, 6);
        let right = split.split_off(2);
        records.extend(voters_of(split, &[1, 2, 4]));
        records.extend(voters_of(right, &voters));
        passes_at_every_prefix(&records);
        ends_with(
            &records,
            "descriptor lineage: range 2's value at its split's index 9",
        );
        records.extend(moved(2, 7));
        // The right half has the voters of the final configuration, or is caught without them.
        let judged = folded(&records).verdict_of(Fold::SplitLineage);
        assert_eq!(judged.is_ok(), voters == [1, 2, 4], "{judged:?}");
    }
}

/// Range 3 `[z, zz)` on nodes 4, 5 and 7.
fn range_3() -> Vec<TraceRecord> {
    [4, 5, 7]
        .map(|node| created(node, 3, b"z", b"zz", 1, &[4, 5, 7]))
        .to_vec()
}

/// [`started`] with range 3, and then `more`.
fn beside_range_3(more: &[Vec<TraceRecord>]) -> Vec<TraceRecord> {
    let mut records = range_3();
    records.extend(started(b"m", 2));
    records.extend(more.concat());
    records
}

/// Range 3's split at index 50, whose right half takes range 6's id.
fn split_with_the_same_id() -> Vec<TraceRecord> {
    split_records(4, 3, 50, 2, b"zm", b"z", b"zz", 1, 6)
}

/// What a node had of a range before any split that makes it was traced does not free the
/// range's id. The replica is from a split at or below it, and no other split takes the id.
#[test]
fn an_id_that_a_node_had_before_its_split_is_taken_once() {
    let on_node_9 =
        |floor, generation| vec![installed_as_created(9, 6, floor, b"m", b"z", generation)];
    let mut split_itself = vec![leader(3, 6, 2, 5)];
    split_itself.extend(split_records(3, 6, 8, 2, b"t", b"m", b"z", 2, 11));
    // Each fails at the split that takes the id, at once.
    for (what, splits, records) in [
        (
            "an install below the split",
            2,
            vec![on_node_9(3, 2), split_traced()],
        ),
        (
            "two splits",
            3,
            vec![on_node_9(6, 2), split_with_the_same_id()],
        ),
        (
            "two splits, and the first is traced after",
            3,
            vec![on_node_9(6, 2), split_with_the_same_id(), split_traced()],
        ),
        (
            "a range that split before its own split was traced",
            3,
            vec![split_itself, split_with_the_same_id()],
        ),
    ] {
        let records = beside_range_3(&records);
        let at = records.iter().position(|record| {
            matches!(record.event, TraceEvent::RangeSplit { range, right: 6, .. } if range == splits)
        });
        let at = at.expect("the split that takes the id");
        assert_eq!(folded(&records[..at]).verdict(), Ok(()), "{what}");
        let twice = folded(&records[..=at]).verdict().expect_err(what);
        assert!(twice.contains("names right half 6, which"), "{twice}");
        assert!(all(&records).is_err(), "{what}");
    }
    // The split made range 6 at a generation that the installed replica is not of.
    let records = beside_range_3(&[on_node_9(100, 5), split_traced()]);
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "descriptor lineage: range 2's split at index 5 names right half 6, which",
    );
    // The right one.
    let records = beside_range_3(&[on_node_9(6, 2), split_traced()]);
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
}

/// Every check that waits is asked its end through the checker, with the re-add window and
/// beside it.
#[test]
fn each_end_is_asked_of_a_whole_run() {
    // A generation that nobody commits: by the map alone the write at index 4 is of the generation
    // before the split, and range 6 has written the key.
    let mut lower = started(b"m", 2)[..7].to_vec();
    lower.extend(split_traced());
    lower.extend([
        applied(1, 6, 6, b"x", ApplyEffect::Applied),
        crashed(3),
        recovered(3, 2, 3),
        stated(3, 2, 3, b"a", b"z", 9),
        restated(3, &[2]),
        applied(3, 2, 4, b"x", ApplyEffect::Applied),
    ]);
    // The parent gives up `[m, z)`, and only node 3's statement holds it. Check 18 names the entry
    // at once, for it is no split (D-256). Check 19 names the gap where the run ends.
    let mut gap = started(b"m", 2);
    gap.extend(split_traced().into_iter().filter(|record| {
        !matches!(
            record.event,
            TraceEvent::RangeSplit { .. } | TraceEvent::RangeCreated { .. }
        )
    }));
    let checker = folded(&gap);
    let named = checker.verdict();
    let said = named
        .clone()
        .expect_err("an entry that is no split took the span");
    assert!(
        said.starts_with("descriptor lineage: range 2's value at index 5"),
        "{said}"
    );
    assert_eq!(checker.ended(), named);
    assert_eq!(checker.ended_beside_the_readd_window(), named);
    assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
    let said = checker.ended_of(Fold::Tiling).expect_err("the gap");
    let words = "after node Some(1)'s apply of range 2's";
    let begins = format!("{} {words}", Fold::Tiling.words());
    assert!(said.starts_with(&begins), "{said}");
    let mut refused = started(b"k", 2);
    refused.push(applied(3, 2, 6, b"l", ApplyEffect::OutOfSpan));
    let mut second = started(b"m", 2);
    second.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10));
    let installed = vec![installed_as_created(9, 6, 100, b"m", b"z", 5)];
    let grown = vec![stated(4, 3, 5, b"m", b"zz", 2)];
    for (fold, words, records) in [
        (Fold::ServingWithinSpan, "server 3 refused index 6", refused),
        (Fold::GenerationsRise, "range 2 wrote", lower),
        (Fold::SplitLineage, "range 2's value at its split's", second),
        (
            Fold::SplitLineage,
            "range 2's split at index 5 names",
            beside_range_3(&[installed, split_traced()]),
        ),
        (
            Fold::Tiling,
            "range 3's latest span",
            beside_range_3(&[grown]),
        ),
    ] {
        let checker = folded(&records);
        assert_eq!(checker.verdict(), Ok(()), "{fold}");
        for ended in [
            checker.ended(),
            checker.ended_beside_the_readd_window(),
            checker.ended_of(fold),
        ] {
            let ended = ended.expect_err(words);
            let begins = format!("{} {words}", fold.words());
            assert!(ended.starts_with(&begins), "{ended}");
            assert!(ended.ends_with(UNTRACED), "{ended}");
        }
    }
}

/// The verdict of `fold` alone on `records`, which has to begin with `words`.
fn names(fold: Fold, records: &[TraceRecord], words: &str) {
    let named = folded(records).verdict_of(fold).expect_err(words);
    assert!(named.starts_with(words), "{named}");
}

/// Node 1 applies the split at index 5 without its effect, and writes `x` in range 2 behind it.
/// Range 6 writes `x` by node 3's statement, which is right. Once node 2 has traced the split, the
/// map has both writes at its generation.
#[test]
fn a_write_is_judged_by_the_map_when_its_statement_lands() {
    let run = |right: bool| {
        let mut records = started(b"m", 2);
        if right {
            records.extend(split_traced());
            records.push(applied(1, 2, 6, b"x", ApplyEffect::OutOfSpan));
        } else {
            let mut without = split_traced().split_off(3);
            if let TraceEvent::RaftApply { effect, .. } = &mut without[0].event {
                *effect = ApplyEffect::None;
            }
            records.extend(without);
            records.push(applied(1, 2, 6, b"x", ApplyEffect::Applied));
        }
        records.push(applied(3, 6, 6, b"x", ApplyEffect::Applied));
        records.push(applied(3, 6, 7, b"t", ApplyEffect::Applied));
        records.extend(split_records(2, 2, 5, 2, b"m", b"a", b"z", 1, 6));
        records
    };
    passes_at_every_prefix(&run(true));
    assert_eq!(all(&run(true)), Ok(()));
    let wrong = run(false);
    let lands = wrong.len() - 2;
    passes_at_every_prefix(&wrong[..lands]);
    let words = "owners' generations: range 6 wrote b\"x\" at index 6 at generation 2, after range 2 \
                 wrote it at generation 2";
    let caught = folded(&wrong[..=lands]).verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
    assert!(all(&wrong).is_err());
}

/// Range 2 is at generation 3 where node 1 writes `x` in it, and node 1 has traced neither change.
/// The statement by which range 6 writes `x` lands first. The value of range 2 comes behind it.
#[test]
fn a_change_of_the_range_before_is_asked_of_a_write_that_landed() {
    let mut records = started(b"m", 2);
    records.push(applied(1, 2, 9, b"x", ApplyEffect::Applied));
    records.extend([
        crashed(3),
        recovered(3, 6, 8),
        stated(3, 6, 8, b"m", b"z", 3),
        restated(3, &[6]),
        applied(3, 6, 9, b"x", ApplyEffect::Applied),
        stated(2, 6, 8, b"m", b"z", 3),
    ]);
    let rises = |records: &[TraceRecord]| folded(records).ended_of(Fold::GenerationsRise);
    assert_eq!(rises(&records), Ok(()));
    records.push(stated(2, 2, 8, b"a", b"f", 3));
    let words =
        "owners' generations: range 6 wrote b\"x\" at index 9 at generation 3, after range 2";
    names(Fold::GenerationsRise, &records, words);
}

/// Node 3 is held to the generation that it stated, although the map is behind.
#[test]
fn a_write_as_low_as_the_last_one_by_its_own_statement_is_a_violation_at_once() {
    let words =
        "owners' generations: range 2 wrote b\"x\" at index 6 at generation 2, after range 6";
    let mut records = started(b"m", 2);
    records.push(applied(3, 6, 6, b"x", ApplyEffect::Applied));
    assert_eq!(folded(&records).verdict(), Ok(()));
    records.push(applied(3, 2, 6, b"x", ApplyEffect::Applied));
    names(Fold::GenerationsRise, &records, words);
    // Node 3 states that range 2 kept its whole span, and node 1 has range 6 by an install. Each does
    // what its own statement asks for, and only check 10 has both.
    let mut records = started(b"z", 2);
    records.retain(|record| !matches!(record.event, TraceEvent::RangeDescriptor { range: 6, .. }));
    records.extend(installs(1));
    records.push(applied(1, 6, 7, b"x", ApplyEffect::Applied));
    passes_at_every_prefix(&records);
    records.push(applied(3, 2, 6, b"x", ApplyEffect::Applied));
    let caught = folded(&records).verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
}

/// A write traced late, at a lower generation, takes nothing from the one that is the last.
#[test]
fn a_late_write_of_a_lower_generation_leaves_the_last_one_as_it_was() {
    let mut records = started(b"m", 2);
    records.push(applied(3, 2, 6, b"b", ApplyEffect::Applied));
    records.push(applied(1, 2, 4, b"b", ApplyEffect::Applied));
    records.extend(split_traced());
    assert_eq!(folded(&records).verdict(), Ok(()));
    records.push(applied(1, 6, 6, b"b", ApplyEffect::Applied));
    let words =
        "owners' generations: range 6 wrote b\"b\" at index 6 at generation 2, after range 2";
    names(Fold::GenerationsRise, &records, words);
    // The same by the map alone. Range 6 writes by a generation that nobody commits, and takes
    // generation 3 below that write only later.
    let mut records = [started(b"m", 2), split_traced()].concat();
    records.extend([
        applied(1, 2, 7, b"b", ApplyEffect::Applied),
        applied(1, 2, 4, b"b", ApplyEffect::Applied),
        crashed(3),
        recovered(3, 6, 8),
        stated(3, 6, 8, b"m", b"z", 9),
        restated(3, &[6]),
        applied(3, 6, 9, b"b", ApplyEffect::Applied),
    ]);
    records.extend(split_records(1, 6, 7, 2, b"t", b"m", b"z", 2, 11));
    let words =
        "owners' generations: range 6 wrote b\"b\" at index 9 at generation 2, after range 2";
    let ended = folded(&records).ended_of(Fold::GenerationsRise);
    let ended = ended.expect_err(words);
    assert!(ended.starts_with(words), "{ended}");
}

/// A removed replica's statement goes with it. What its node still does for the range is judged by
/// the map at once.
#[test]
fn a_removal_ends_the_statement_of_the_replica() {
    let after = |gone: TraceRecord| {
        let mut records = started(b"m", 2);
        records.push(gone);
        records.push(applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan));
        records
    };
    let words = "serving within span: server 3 refused index 6 of range 2";
    names(Fold::ServingWithinSpan, &after(removed_at(3, 2, 5)), words);
    // Another range's removal and another node's leave it.
    for gone in [removed_at(3, 6, 5), removed_at(1, 2, 5)] {
        let checker = folded(&after(gone));
        assert_eq!(checker.verdict_of(Fold::ServingWithinSpan), Ok(()));
    }
}

/// A node that refuses its store has none of the replicas that it had stated.
#[test]
fn a_refused_store_ends_the_statements_of_its_node() {
    let after = |server: u64| {
        let mut records = started(b"m", 2);
        let reason = "a trial".to_string();
        records.push(record(server, TraceEvent::RaftRefused { server, reason }));
        records.push(applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan));
        records
    };
    let words = "serving within span: server 3 refused index 6 of range 2";
    let caught = folded(&after(3)).verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
    passes_at_every_prefix(&after(1));
}

/// A split gives node 3 range 6 anew. What it had stated of a range 6 before that counts no more.
#[test]
fn a_creation_ends_the_statement_of_the_replica_before_it() {
    let mut records = started(b"t", 9);
    records.extend(split_records(3, 2, 5, 2, b"m", b"a", b"z", 1, 6));
    records.push(applied(3, 6, 6, b"p", ApplyEffect::OutOfSpan));
    let words = "serving within span: server 3 refused index 6 of range 6";
    names(Fold::ServingWithinSpan, &records, words);
}

/// Node 3 stated range 2 at index 5. That says nothing of what it does at index 4.
#[test]
fn a_statement_says_nothing_of_the_indexes_below_it() {
    let then = |record: TraceRecord| [started(b"m", 2), vec![record]].concat();
    let words = "serving within span: server 3 refused index 4 of range 2";
    let refused = then(applied(3, 2, 4, b"x", ApplyEffect::OutOfSpan));
    let caught = folded(&refused).verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
    let served = then(read(3, 2, b"x", 4));
    passes_at_every_prefix(&served);
    assert_eq!(all(&served), Ok(()));
}

/// The map has range 2 at generation 3 from index 7 on, and not yet the split at index 5. That is
/// later than what node 3 stated, so what it does at index 9 waits for nothing.
#[test]
fn a_value_above_the_statement_judges_at_once() {
    let mut records = started(b"m", 2);
    records.push(stated(1, 2, 7, b"a", b"f", 3));
    records.push(applied(3, 2, 9, b"g", ApplyEffect::Applied));
    let words = "serving within span: server 3 applied index 9 of range 2";
    let caught = folded(&records).verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
}

/// A refusal waits for a value of its own range. One of range 3, as late, says nothing of it. And
/// where one deed is wrong when the split lands, a right one behind it does not hide it.
#[test]
fn each_deed_waits_for_its_own_range_and_is_judged_for_itself() {
    let refused = applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan);
    let of_3 = voters_of(vec![stated(4, 3, 5, b"z", b"zz", 2)], &[4, 5, 7]);
    let records = beside_range_3(&[vec![refused], of_3, split_traced()]);
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
    let mut records = started(b"k", 2);
    records.push(applied(3, 2, 6, b"l", ApplyEffect::OutOfSpan));
    records.push(applied(3, 2, 7, b"b", ApplyEffect::Applied));
    records.extend(split_traced());
    let words = "serving within span: server 3 refused index 6 of range 2";
    names(Fold::ServingWithinSpan, &records, words);
}

/// The first of two changes lands, and the second waits on. It is asked where the run ends.
#[test]
fn a_change_that_waits_is_kept_where_another_one_lands() {
    let mut records = started(b"m", 2);
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10));
    records.extend([
        crashed(3),
        recovered(3, 2, 11),
        stated(3, 2, 11, b"a", b"d", 4),
        restated(3, &[2]),
        leader(3, 2, 4, 11),
    ]);
    records.extend(split_records(3, 2, 13, 4, b"b", b"a", b"d", 4, 12));
    records.extend(split_traced());
    let checker = folded(&records);
    assert_eq!(checker.verdict_of(Fold::SplitLineage), Ok(()));
    let words = "descriptor lineage: range 2's value at its split's index 13";
    let ended = checker.ended_of(Fold::SplitLineage).expect_err(words);
    assert!(ended.starts_with(words), "{ended}");
}

/// The restated leader splits again, and gives the right half an id of node 1's block. The values
/// wait, and the id does not.
#[test]
fn the_id_of_a_split_that_waits_is_judged_at_once() {
    let mut records = started(b"m", 2);
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 7));
    let words = "descriptor lineage: right half 7 of range 2's split at index 8 lies in a block";
    let caught = folded(&records).verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
}

/// Only a statement past a range's latest value can hold a gap. Range 6 ends at `t` here, and range
/// 2 was `[a, z)` by a statement of the generation before the split, or of the split's own.
#[test]
fn a_gap_waits_for_no_statement_that_the_map_has_passed() {
    for generation in [1, 2] {
        let mut records = started(b"z", generation);
        let of_6 =
            |event: &TraceEvent| matches!(event, TraceEvent::RangeDescriptor { range: 6, .. });
        records.retain(|record| !of_6(&record.event));
        records.extend(split_records(1, 2, 5, 2, b"m", b"a", b"t", 1, 6));
        let words = "ranges tile the keyspace: after node Some(1)'s apply of range 2's index 5";
        names(Fold::Tiling, &records, words);
    }
}

/// An overlap waits only for a statement that has the other range clear of it. Range 3 takes
/// `[m, z)`, and node 3 had stated that range 2 gave up all of that, or only `[t, z)`.
#[test]
fn an_overlap_waits_for_no_statement_that_overlaps_too() {
    let words = "ranges tile the keyspace: range 3's latest span";
    let grown = |end: &[u8]| vec![stated(4, 3, 5, b"m", end, 2)];
    let begun = |key: &[u8]| [range_3(), started(key, 2)].concat();
    passes_at_every_prefix(&[begun(b"m"), grown(b"zz")].concat());
    let caught = folded(&[begun(b"t"), grown(b"zz")].concat());
    let caught = caught.verdict().expect_err(words);
    assert!(caught.starts_with(words), "{caught}");
    // Nor does one overlap that waits hide another, with range 5 `[zz, zzz)`, which nobody stated.
    let of_5 = vec![created(8, 5, b"zz", b"zzz", 1, &[8, 9, 10])];
    let over_both = [of_5, begun(b"m"), grown(b"zzz")].concat();
    let caught = folded(&over_both).verdict().expect_err(words);
    assert!(caught.contains("overlaps range 5's"), "{caught}");
}

/// Node 3's second split leaves the gap `[m, z)`, which its statement of range 6 holds. The gap at
/// the end of range 3 is in no statement, so it does not wait beside the first.
#[test]
fn a_gap_that_waits_hides_no_other() {
    let second = split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10);
    let short = split_records(4, 3, 50, 2, b"zm", b"z", b"zt", 1, 12);
    let mut records = beside_range_3(&[second]);
    passes_at_every_prefix(&records);
    records.extend(short);
    let words = "ranges tile the keyspace: after node Some(4)'s apply of range 3's index 50";
    names(Fold::Tiling, &records, words);
}

/// What was stated has landed, and the latest spans are still not right: they are of a later index.
/// So the gap and the overlap wait on, and are violations where the run ends.
#[test]
fn a_statement_that_lands_excuses_no_span_that_is_still_wrong() {
    let ends = |records: &[TraceRecord], words: &str| {
        let checker = folded(records);
        assert_eq!(checker.verdict_of(Fold::Tiling), Ok(()));
        let ended = checker.ended_of(Fold::Tiling).expect_err(words);
        assert!(ended.starts_with(words), "{ended}");
    };
    // Range 6 is `[m, t)` from index 8 on.
    let mut gap = started(b"m", 2);
    gap.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10));
    gap.push(stated(1, 6, 8, b"m", b"t", 3));
    gap.extend(split_traced()[..3].to_vec());
    ends(
        &gap,
        "ranges tile the keyspace: after node Some(3)'s apply of range 2's index 8",
    );
    // Range 2 is `[a, z)` at index 8, at the generation before the split.
    let whole = vec![stated(1, 2, 8, b"a", b"z", 1)];
    let grown = vec![stated(4, 3, 5, b"m", b"zz", 2)];
    let mut overlap = beside_range_3(&[whole, grown, split_traced()[..2].to_vec()]);
    ends(&overlap, "ranges tile the keyspace: range 3's latest span");
    // A merge takes range 3 away, and the overlap with it.
    overlap.push(record(
        4,
        TraceEvent::RangeMerged {
            range: 1,
            right: 3,
            begun: 6,
            index: 7,
            right_index: 6,
            right_generation: 2,
            right_applied: 6,
        },
    ));
    assert_eq!(folded(&overlap).ended_of(Fold::Tiling), Ok(()));
}

/// A right run in which what was stated last lands by a change that makes no range, and one in which
/// it never lands, and an earlier statement is enough.
#[test]
fn spans_are_let_go_by_the_statement_that_makes_them_right() {
    let mut records = started(b"m", 2);
    for record in &mut records {
        if let TraceEvent::RaftRecovered {
            range: 6, applied, ..
        } = &mut record.event
        {
            *applied = 9;
        }
        if let TraceEvent::RangeDescriptor {
            range: 6,
            index,
            applied,
            generation,
            ..
        } = &mut record.event
        {
            (*index, *applied, *generation) = (9, 9, 3);
        }
    }
    records.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10));
    records.extend(split_traced());
    let ended = |records: &[TraceRecord]| folded(records).ended_of(Fold::Tiling);
    assert!(ended(&records).is_err(), "nobody has traced range 6 at 9");
    records.push(stated(1, 6, 9, b"m", b"z", 3));
    assert_eq!(ended(&records), Ok(()));
    let mut records = started(b"m", 2);
    records.extend([
        crashed(3),
        recovered(3, 2, 8),
        stated(3, 2, 8, b"a", b"f", 3),
        recovered(3, 6, 5),
        stated(3, 6, 5, b"m", b"z", 2),
        restated(3, &[2, 6]),
        leader(3, 6, 2, 5),
    ]);
    records.extend(split_records(3, 6, 8, 2, b"t", b"m", b"z", 2, 11));
    assert!(ended(&records).is_err(), "nobody has traced the split at 5");
    records.extend(split_traced());
    assert_eq!(ended(&records), Ok(()));
}

/// What a node has of a range that a split made already says nothing of its id. And a snapshot
/// taken at the split itself is of the range that the split makes.
#[test]
fn an_install_of_a_range_beside_its_split_takes_no_id() {
    let on_node_9 =
        |floor, generation| vec![installed_as_created(9, 6, floor, b"m", b"z", generation)];
    for more in [
        [split_traced(), on_node_9(100, 5)],
        [on_node_9(5, 2), split_traced()],
    ] {
        let records = beside_range_3(&more);
        passes_at_every_prefix(&records);
        assert_eq!(all(&records), Ok(()));
    }
}

/// Node 9 installs range 6 below the split at index 5, which the trace has. That split did not make
/// what it installed. The same id is taken twice where the map has a value of range 6 and nobody has
/// traced its split: an install takes the id, and then the split of range 3 takes it again.
#[test]
fn an_install_that_is_of_no_traced_split_is_a_second_use_of_the_id() {
    let install = |floor| vec![installed_as_created(9, 6, floor, b"m", b"z", 2)];
    let below = beside_range_3(&[split_traced(), install(3)]);
    passes_at_every_prefix(&below);
    let words = "descriptor lineage: range 2's split at index 5 names right half 6, which";
    ends_with(&below, words);
    let value = vec![stated(1, 6, 5, b"m", b"z", 2)];
    let records = beside_range_3(&[value, install(100), split_with_the_same_id()]);
    let words = "descriptor lineage: range 3's split at index 50 names right half 6, which";
    names(Fold::SplitLineage, &records, words);
}

/// Check 10 takes the order of one range's writes from the log. A server that applies its log
/// out of order is Raft's check 4 to name.
#[test]
fn a_server_that_applies_out_of_order_is_check_4s() {
    let mut records = started(b"m", 2)[..7].to_vec();
    records.extend([1, 2, 3, 5].map(|index| applied(1, 2, index, b"c", ApplyEffect::Applied)));
    records.extend(others_have(1, 2, 6, 2));
    records.extend(split_records(1, 2, 6, 2, b"m", b"a", b"z", 1, 6));
    records.extend([7, 4].map(|index| applied(1, 2, index, b"b", ApplyEffect::Applied)));
    assert_eq!(all(&records), Ok(()));
    let mut raft = ananke_raft::invariants::Checker::new(3);
    raft.extend(
        records
            .iter()
            .map(|record| &record.event)
            .filter(|event| matches!(event, TraceEvent::RaftApply { .. })),
    );
    let order = raft.verdict().expect_err("index 5 comes after 3");
    assert!(
        order.starts_with("state machine safety: server 1 applied index"),
        "{order}"
    );
}

/// Generation 9 is nobody's, and node 3 goes by the true split. Each thing that it did is what the
/// true split asks for, and is still the violation that it was before that split was traced.
#[test]
fn a_statement_that_never_lands_excuses_nothing() {
    let begun = || started(b"m", 9);
    let refused = vec![applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan)];
    let second = split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10);
    for (did, words) in [
        (
            refused,
            "serving within span: server 3 refused index 6 of range 2",
        ),
        (
            second,
            "descriptor lineage: range 2's value at its split's index 8",
        ),
    ] {
        let records = [begun(), did, split_traced()].concat();
        passes_at_every_prefix(&records);
        ends_with(&records, words);
    }
    let without_6 = |mut records: Vec<TraceRecord>| {
        let states_6 =
            |event: &TraceEvent| matches!(event, TraceEvent::RangeDescriptor { range: 6, .. });
        records.retain(|record| !states_6(&record.event));
        records
    };
    // These two were right by the map before the true split, and are not by the map after it.
    let served = vec![applied(3, 2, 6, b"x", ApplyEffect::Applied)];
    let second = split_records(3, 2, 8, 3, b"f", b"a", b"z", 1, 10);
    for (fold, did, words) in [
        (
            Fold::ServingWithinSpan,
            served,
            "serving within span: server 3 applied index 6 of range 2",
        ),
        (
            Fold::SplitLineage,
            second,
            "descriptor lineage: range 2's value at its split's index 8",
        ),
    ] {
        let whole = without_6(started(b"z", 9));
        let checker = folded(&[whole, did, split_traced()].concat());
        assert_eq!(checker.verdict_of(fold), Ok(()));
        let ended = checker.ended_of(fold).expect_err(words);
        assert!(ended.starts_with(words), "{ended}");
    }
    // Range 2 takes generation 3 below the write, and not the 9 that node 3 had stated. By the map
    // the write was as low as range 6's when it was traced.
    let mut records = [started(b"m", 2), split_traced()].concat();
    records.extend([
        applied(1, 6, 6, b"x", ApplyEffect::Applied),
        crashed(3),
        recovered(3, 2, 8),
        stated(3, 2, 8, b"a", b"z", 9),
        restated(3, &[2]),
        applied(3, 2, 9, b"x", ApplyEffect::Applied),
    ]);
    records.extend(split_records(1, 2, 7, 2, b"f", b"a", b"m", 2, 7));
    let checker = folded(&records);
    assert_eq!(checker.verdict_of(Fold::GenerationsRise), Ok(()));
    let words = "owners' generations: range 2 wrote";
    let ended = checker.ended_of(Fold::GenerationsRise).expect_err(words);
    assert!(ended.starts_with(words), "{ended}");
    // Node 3 splits range 6, which it had stated at generation 9 or not at all, and a crash cuts
    // the apply from the trace. Then range 6's own split is traced.
    let mut splits_it = split_records(3, 6, 8, 2, b"t", b"m", b"z", 9, 11);
    splits_it.retain(|record| !matches!(record.event, TraceEvent::RaftApply { .. }));
    for begun in [begun(), without_6(begun())] {
        let records = [begun, splits_it.clone(), split_traced()].concat();
        passes_at_every_prefix(&records);
        ends_with(
            &records,
            "descriptor lineage: range 2's split at index 5 names right half 6, which",
        );
    }
}

/// Spans that come right by another change than the one that node 3 had stated. The gap and the
/// overlap are still the violations that they were. Where the statement lands, both are over.
#[test]
fn spans_that_come_right_excuse_no_statement() {
    let mut second = others_have(3, 2, 8, 3);
    second.extend(split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10));
    let mut splits_6 = vec![leader(3, 6, 2, 5)];
    splits_6.extend(others_have(3, 6, 8, 2));
    splits_6.extend(split_records(3, 6, 8, 2, b"t", b"m", b"z", 2, 11));
    // Node 3 says that range 6 took `[m, z)`, and the true split gives it to range 7.
    let gives_it_to_7 = split_records(1, 2, 5, 2, b"m", b"a", b"z", 1, 7);
    let gap = [started(b"m", 2), second.clone(), gives_it_to_7].concat();
    // Node 3 says that range 2 gave up `[m, z)` at generation 9, which is nobody's.
    let mut at_9 = started(b"m", 2);
    for record in &mut at_9 {
        if let TraceEvent::RangeDescriptor {
            range: 2,
            generation,
            ..
        } = &mut record.event
        {
            *generation = 9;
        }
    }
    let overlap = [at_9, splits_6.clone(), split_traced()].concat();
    for (records, words) in [
        (
            gap,
            "ranges tile the keyspace: after node Some(3)'s apply of range 2's index 8",
        ),
        (overlap, "ranges tile the keyspace: range 6's latest span"),
    ] {
        passes_at_every_prefix(&records);
        ends_with(&records, words);
    }
    // Range 6's own split holds the gap before the value that node 3 had stated lands below it.
    let right = [started(b"m", 2), second, splits_6, split_traced()].concat();
    passes_at_every_prefix(&right);
    assert_eq!(all(&right), Ok(()));
}

/// Node 3's start states what the split at index 5 made, at index 4. That is not what the split's
/// apply puts, so nothing that node 3 did by it is let go. Check 7 has no value of range 6 at
/// index 4 or below, and says nothing of it.
#[test]
fn a_statement_from_below_its_change_excuses_nothing() {
    let at_4 = |of: &[u64]| {
        let mut begun = started(b"m", 2);
        for record in &mut begun {
            if let TraceEvent::RangeDescriptor {
                range,
                index,
                applied,
                ..
            } = &mut record.event
                && of.contains(range)
            {
                (*index, *applied) = (4, 4);
            }
        }
        begun
    };
    let served = vec![applied(3, 6, 6, b"x", ApplyEffect::Applied)];
    let second = split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10);
    for (did, folds) in [
        (
            served.clone(),
            vec![Fold::ServingWithinSpan, Fold::GenerationsRise],
        ),
        (second, vec![Fold::SplitLineage]),
    ] {
        let checker = folded(&[at_4(&[2, 6]), did, split_traced()].concat());
        for fold in folds {
            assert_eq!(checker.verdict_of(fold), Ok(()), "{fold}");
            assert!(checker.ended_of(fold).is_err(), "{fold}");
        }
    }
    let records = [at_4(&[6]), served, split_traced()].concat();
    passes_at_every_prefix(&records);
    ends_with(
        &records,
        "serving within span: server 3 applied index 6 of range 6",
    );
}

/// Node 3 states range 6 as the true split made it. Then it takes range 6's own split at index 8,
/// keeps the whole span, and serves a read of a key that this split gave away. Its statement lands
/// before anyone traces the split at 8, and the read is asked again when that comes.
#[test]
fn a_change_traced_after_the_statement_is_asked_of_what_waited() {
    let mut records = started(b"m", 2);
    records.push(leader(3, 6, 2, 5));
    records.push(record(
        3,
        TraceEvent::RaftApply {
            server: 3,
            range: 6,
            index: 8,
            entry_term: 2,
            hash: 9,
            key: None,
            effect: ApplyEffect::Took,
        },
    ));
    records.push(read(3, 6, b"x", 8));
    let words = "serving within span: server 3 served a read";
    passes_at_every_prefix(&records);
    ends_with(&records, words);
    // So far the trace is one of a correct run, whose index 8 left the span as it was.
    records.extend(split_traced());
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
    records.extend(split_records(1, 6, 8, 2, b"t", b"m", b"z", 2, 11));
    let caught = folded(&records).verdict().expect_err("range 11 has `x`");
    assert!(caught.starts_with(words), "{caught}");
}

/// A start of `node` that states range 6 at `index` and `generation`, with `voters`.
fn starts_with_6(
    node: u64,
    index: u64,
    generation: u64,
    voters: &[u64],
    departed: &[(u64, u64)],
) -> Vec<TraceRecord> {
    vec![
        crashed(node),
        configured(node, 6, voters, None),
        recovered(node, 6, index),
        stated_with(node, 6, index, (b"a", b"z"), generation, voters),
        restated_leaving(node, &[6], departed),
    ]
}

/// Node 1 applied the change that drops node 4 from range 6 and crashed before it traced it. It
/// states the change, leads, and answers node 4, which deletes its replica.
fn collected_on_a_statement() -> Vec<TraceRecord> {
    let mut records: Vec<_> = [1, 2, 4]
        .map(|node| created(node, 6, b"a", b"z", 4, &[1, 2, 4]))
        .to_vec();
    records.extend([1, 2, 4].map(|node| restated(node, &[6])));
    records.push(configured(1, 6, &[1, 2, 4], Some(&[1, 2, 3])));
    records.extend(starts_with_6(1, 9, 5, &[1, 2, 3], &[]));
    records.push(leader(1, 6, 3, 9));
    let seq = run_of(4) + 1;
    records.push(record(
        1,
        TraceEvent::RangeCollectionAnswered {
            server: 1,
            range: 6,
            asker: 4,
            seq,
            index: 9,
            lease: false,
            applied: 9,
            generation: Some(5),
            voters: vec![1, 2, 3],
        },
    ));
    let mut gone = removed_at(4, 6, 5);
    if let TraceEvent::RangeRemoved {
        kept: Some(kept), ..
    } = &mut gone.event
    {
        kept.seq = seq;
    }
    records.push(gone);
    records
}

/// Check 14 reads what a start states: its configuration and its descriptor. It takes no value of
/// check 7's map, so it needs no wait. Without either statement it fails as it should.
#[test]
fn check_14_takes_a_restated_change_for_evidence() {
    let change_traced = stated_with(2, 6, 9, (b"a", b"z"), 5, &[1, 2, 3]);
    let mut records = collected_on_a_statement();
    records.push(change_traced);
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));

    let lacks = |what: fn(&TraceEvent) -> bool, words: &str| {
        let mut records = collected_on_a_statement();
        records.retain(|record| !what(&record.event));
        let proof = folded(&records).verdict_of(Fold::RemovalProof);
        assert!(proof.expect_err(words).ends_with(words));
    };
    lacks(
        |event| matches!(event, TraceEvent::RaftConfig { joint: false, .. }),
        "while its configuration in force names node 4",
    );
    lacks(
        |event| matches!(event, TraceEvent::RangeDescriptor { .. }),
        "without its preceding evidence",
    );
}

/// Check 21 reads the incarnation that a start states. Range 6 comes back to node 4 by a change
/// that only node 1 has stated, and a crash cuts the new replica's creation from the trace.
#[test]
fn check_21_takes_a_new_replica_at_a_generation_that_nobody_has_traced() {
    let returned = |incarnation: u64| {
        let mut records = collected_on_a_statement();
        records.extend(starts_with_6(1, 20, 6, &[1, 2, 4], &[]));
        records.extend(starts_with_6(4, 20, 6, &[1, 2, 4], &[(6, 5)]));
        for record in &mut records {
            if let TraceEvent::RaftRecovered {
                server: 4,
                incarnation: states,
                ..
            } = &mut record.event
            {
                *states = incarnation;
            }
        }
        records.push(stated_with(2, 6, 9, (b"a", b"z"), 5, &[1, 2, 3]));
        records.push(stated_with(2, 6, 20, (b"a", b"z"), 6, &[1, 2, 4]));
        records
    };
    let records = returned(10);
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
    // The one that it removed.
    ends_with(
        &returned(9),
        "removal durability: node 4 recovered range 6 at incarnation 9, which it had removed",
    );
}

/// Node 3 writes `b` twice by its statement of range 2, and the second write waits. It keeps no
/// write behind it from being judged where that one's statement lands.
#[test]
fn a_write_of_another_range_hides_none_behind_it() {
    let mut records = started(b"m", 2);
    let mut without = split_traced().split_off(3);
    if let TraceEvent::RaftApply { effect, .. } = &mut without[0].event {
        *effect = ApplyEffect::None;
    }
    records.extend(without);
    records.extend([
        applied(1, 2, 6, b"x", ApplyEffect::Applied),
        applied(3, 2, 7, b"b", ApplyEffect::Applied),
        applied(3, 2, 8, b"b", ApplyEffect::Applied),
        applied(3, 6, 6, b"x", ApplyEffect::Applied),
    ]);
    records.extend(split_records(2, 2, 5, 2, b"m", b"a", b"z", 1, 6));
    let words =
        "owners' generations: range 6 wrote b\"x\" at index 6 at generation 2, after range 2";
    names(Fold::GenerationsRise, &records, words);
}

/// The same in check 9: a right refusal of range 2 waits before a wrong write of range 6.
#[test]
fn a_deed_of_another_range_hides_none_behind_it() {
    let mut records = started(b"k", 2);
    records.push(applied(3, 2, 6, b"x", ApplyEffect::OutOfSpan));
    records.push(applied(3, 6, 6, b"l", ApplyEffect::Applied));
    records.extend(split_traced());
    let words = "serving within span: server 3 applied index 6 of range 6";
    names(Fold::ServingWithinSpan, &records, words);
}

/// Node 3 states that range 2 gave up `x`, and serves a read of it. The map, which is behind, has
/// nothing against that.
#[test]
fn a_read_is_held_to_the_statement_too() {
    let records = [started(b"m", 2), vec![read(3, 2, b"x", 5)]].concat();
    let words = "serving within span: server 3 served a read of b\"x\" from range 2";
    names(Fold::ServingWithinSpan, &records, words);
}

/// Node 3 states a generation that never comes, and splits range 2 twice. The first split is right
/// by the map, and the second is not. Where the run ends, both are asked.
#[test]
fn every_change_that_waits_is_asked_where_the_run_ends() {
    let mut records = started(b"z", 9);
    records.extend(split_records(3, 2, 8, 3, b"m", b"a", b"z", 1, 10));
    records.extend(split_records(3, 2, 13, 3, b"f", b"a", b"k", 2, 11));
    let checker = folded(&records);
    assert_eq!(checker.verdict_of(Fold::SplitLineage), Ok(()));
    let words = "descriptor lineage: right half 11's creation at index 13 is";
    let ended = checker.ended_of(Fold::SplitLineage).expect_err(words);
    assert!(ended.starts_with(words), "{ended}");
}

/// Two nodes install range 6 before its split at index 5 is traced, one of them below that index.
/// The other one does not hide it, whichever came first.
#[test]
fn an_install_from_below_the_split_is_hidden_by_no_other() {
    let on = |node, floor| installed_as_created(node, 6, floor, b"m", b"z", 2);
    for two in [vec![on(9, 3), on(8, 5)], vec![on(9, 5), on(8, 3)]] {
        let records = beside_range_3(&[two, split_traced()]);
        let words = "descriptor lineage: range 2's split at index 5 names right half 6, which";
        names(Fold::SplitLineage, &records, words);
    }
}
