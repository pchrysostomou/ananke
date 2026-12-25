//! The traces of the three new tests on the checks as main has them: each is named at once.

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

fn split_traced() -> Vec<TraceRecord> {
    split_records(1, 2, 5, 2, b"m", b"a", b"z", 1, 6)
}

#[test]
fn main_names_each_at_once() {
    let second = split_records(3, 2, 8, 3, b"f", b"a", b"m", 2, 10);
    let mut splits_6 = vec![leader(3, 6, 2, 5)];
    splits_6.extend(split_records(3, 6, 8, 2, b"t", b"m", b"z", 2, 11));
    let mut at_9 = started(b"m", 2);
    for record in &mut at_9 {
        if let TraceEvent::RangeDescriptor { range: 2, generation, .. } = &mut record.event {
            *generation = 9;
        }
    }
    let at_4 = |of: &[u64]| {
        let mut begun = started(b"m", 2);
        for record in &mut begun {
            if let TraceEvent::RangeDescriptor { range, index, applied, .. } = &mut record.event
                && of.contains(range)
            {
                (*index, *applied) = (4, 4);
            }
        }
        begun
    };
    let served = vec![applied(3, 6, 6, b"x", ApplyEffect::Applied)];
    let took = record(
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
    );
    let after_a_split = vec![leader(3, 6, 2, 5), took, read(3, 6, b"x", 8)];
    let to_7 = split_records(1, 2, 5, 2, b"m", b"a", b"z", 1, 7);
    let later = [split_traced(), split_records(1, 6, 8, 2, b"t", b"m", b"z", 2, 11)].concat();
    // What a node did, what is traced after it, and the checks that have to name it before that.
    for (name, did, after, folds) in [
        ("a gap that comes right by another change", [started(b"m", 2), second.clone()].concat(), to_7, vec![Fold::Tiling]),
        ("an overlap that comes right by another change", [at_9, splits_6].concat(), split_traced(), vec![Fold::Tiling]),
        ("a right half stated below its floor writes", [at_4(&[2, 6]), served.clone()].concat(), split_traced(), vec![Fold::ServingWithinSpan, Fold::GenerationsRise]),
        ("a second split on halves stated below their floor", [at_4(&[2, 6]), second].concat(), split_traced(), vec![Fold::SplitLineage]),
        ("only the right half is stated below its floor", [at_4(&[6]), served].concat(), split_traced(), vec![Fold::ServingWithinSpan, Fold::GenerationsRise]),
        ("a read after a split taken without its descriptor", [started(b"m", 2), after_a_split].concat(), later, vec![Fold::ServingWithinSpan]),
    ] {
        for fold in folds {
            let words = folded(&did).verdict_of(fold).expect_err(name);
            let at_once = (0..=did.len()).find(|&n| folded(&did[..n]).verdict_of(fold).is_err());
            println!("MAIN319 {name}: {fold}, at record {at_once:?} of {} before and {} after: {words}", did.len(), after.len());
        }
        assert!(all(&[did, after].concat()).is_err(), "{name}");
    }
}
