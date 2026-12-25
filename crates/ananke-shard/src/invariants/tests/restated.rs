//! What checks 9, 10, 18 and 19 say of a replica that goes by a descriptor which only its own
//! statement holds (D-NNN), on traces written by hand.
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

/// The write at index 4 was durable on node 3 and not traced when it crashed. Node 1 traces it
/// after node 3's write at index 6, of a later generation.
#[test]
fn a_write_first_traced_late_is_not_a_later_write() {
    let mut records = started(b"z", 1);
    records.retain(|record| !matches!(record.event, TraceEvent::RangeDescriptor { range: 6, .. }));
    records.extend(split_records(3, 2, 6, 3, b"m", b"a", b"z", 1, 10));
    records.push(applied(3, 2, 7, b"b", ApplyEffect::Applied));
    records.push(applied(1, 2, 4, b"b", ApplyEffect::Applied));
    passes_at_every_prefix(&records);
    assert_eq!(all(&records), Ok(()));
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
