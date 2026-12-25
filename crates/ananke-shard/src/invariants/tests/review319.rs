//! A reviewer's faults on traces written by hand, never committed: which check names each, when.
use super::*;

fn leader(server: u64, range: u64, term: u64, last_index: u64) -> TraceRecord {
    record(server, TraceEvent::RaftLeader { server, range, term, last_index })
}

/// Node 3 crashes, and states range 2 as `[a, key)` and range 6 as `[key, z)` at `generation`.
fn started(key: &[u8], generation: u64) -> Vec<TraceRecord> {
    let mut records: Vec<_> =
        (1..=3).map(|node| created(node, 2, b"a", b"z", 1, &[1, 2, 3])).collect();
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

fn cut(words: &str) -> String {
    let words: Vec<char> = words.chars().collect();
    let tail: String = if words.len() > 150 {
        words[words.len().saturating_sub(45)..].iter().collect()
    } else {
        String::new()
    };
    words.iter().take(150).collect::<String>() + " ... " + &tail
}

fn show(name: &str, records: &[TraceRecord]) {
    let mut checker = Checker::new(true);
    let mut first: BTreeMap<Fold, (usize, String)> = BTreeMap::new();
    for (at, record) in records.iter().enumerate() {
        checker.push(record);
        for fold in Fold::VERDICT {
            if let Err(why) = checker.verdict_of(fold) {
                first.entry(fold).or_insert((at, why));
            }
        }
    }
    for (fold, (at, why)) in &first {
        println!("R319\t{name}\tcheck {} at {at} of {}: {}", fold.check(), records.len(), cut(why));
    }
    let end = checker.ended().map_or_else(|why| cut(&why), |()| "PASSES".to_owned());
    println!("R319\t{name}\trun's end: {end}");
}

fn chain(parts: Vec<Vec<TraceRecord>>) -> Vec<TraceRecord> {
    parts.concat()
}

/// Two ranges beside each other, and node 3's start past an untraced split of range 2.
fn two_ranges(sixth: Vec<TraceRecord>) -> Vec<TraceRecord> {
    let mut records = Vec::new();
    for node in 1..=3 {
        records.push(created(node, 2, b"a", b"z", 1, &[1, 2, 3]));
        records.push(created(node, 3, b"z", b"zz", 1, &[1, 2, 3]));
    }
    records.extend([restated(1, &[2, 3]), restated(3, &[2, 3])]);
    records.push(leased(1, 1, run_of(1), 6, 9, 1));
    records.extend([leader(1, 2, 2, 3), leader(1, 3, 2, 3), crashed(3)]);
    records.extend([recovered(3, 2, 5), stated(3, 2, 5, b"a", b"m", 2)]);
    records.extend([recovered(3, 6, 5), stated(3, 6, 5, b"m", b"z", 2)]);
    records.extend([recovered(3, 3, 3), stated(3, 3, 3, b"z", b"zz", 1)]);
    records.push(restated(3, &[2, 3, 6]));
    records.extend(sixth);
    records
}

#[test]
fn review319_second_round() {
    use ApplyEffect::{Applied, OutOfSpan};
    let twice = || split_records(1, 3, 50, 2, b"zm", b"z", b"zz", 1, 6);
    let there = || vec![installed_as_created(9, 6, 6, b"m", b"z", 2)];
    show("19 id 6 is taken twice, node 9 has the first by an install, run ends",
        &chain(vec![two_ranges(there()), twice()]));
    show("20 the same, and the first split is traced after",
        &chain(vec![two_ranges(there()), twice(), split_traced()]));
    show("21 the first alone, traced after (right)", &chain(vec![two_ranges(there()), split_traced()]));
    show("22 a range that nobody made, served, run ends", &chain(vec![
        started(b"m", 2)[..8].to_vec(),
        vec![recovered(3, 2, 0), stated(3, 2, 0, b"a", b"z", 1)],
        vec![recovered(3, 99, 3), stated(3, 99, 3, b"z", b"zz", 4), restated(3, &[2, 99])],
        vec![applied(3, 99, 4, b"zb", Applied), read(3, 99, b"zb", 4)],
    ]));
    show("23 wrong at one start, right at the next, run ends", &chain(vec![
        started(b"k", 2)[..10].to_vec(),
        vec![restated(3, &[2]), leader(3, 2, 3, 5), applied(3, 2, 6, b"l", OutOfSpan)],
        vec![crashed(3), recovered(3, 2, 6), stated(3, 2, 6, b"a", b"z", 1), restated(3, &[2])],
        vec![applied(3, 2, 7, b"l", Applied)],
    ]));
    let folded = |records: &[TraceRecord]| super::folded(records);
    let late = chain(vec![
        started(b"m", 2)[..8].to_vec(),
        vec![recovered(3, 2, 5), stated(3, 2, 5, b"a", b"m", 2)],
        vec![recovered(3, 6, 6), stated(3, 6, 6, b"m", b"z", 5), restated(3, &[2, 6])],
        vec![applied(3, 6, 7, b"x", Applied)],
        split_traced(),
    ]);
    show("24 a write at a stated generation 5, of a range whose creation lands after", &late);
    let map = folded(&late);
    println!("R319\t24 a write at a stated generation 5, of a range whose creation lands after\tthe map before that write at the end: generation {:?}",
        map.descriptors().before(6, 7).map(|held| held.generation));
}

#[test]
fn review319_faults_by_hand() {
    use ApplyEffect::{Applied, OutOfSpan};
    let refuse = |index| vec![applied(3, 2, index, b"l", OutOfSpan)];
    show("01 wrong span, refuses, run ends", &chain(vec![started(b"k", 2), refuse(6)]));
    show(
        "02 generation 9, refuses, the true split lands after",
        &chain(vec![started(b"k", 9), refuse(6), split_traced()]),
    );
    show(
        "03 grown span at generation 3, serves a read and a write that range 6 owns",
        &chain(vec![
            started(b"m", 2)[..8].to_vec(),
            split_traced(),
            vec![recovered(3, 2, 5), stated(3, 2, 5, b"a", b"z", 3), restated(3, &[2])],
            vec![leader(3, 2, 3, 5), read(3, 2, b"x", 5), applied(3, 2, 6, b"x", Applied)],
        ]),
    );
    show(
        "04 generation too low",
        &chain(vec![
            split_traced_first(),
            vec![recovered(3, 2, 5), stated(3, 2, 5, b"a", b"z", 1), restated(3, &[2])],
            vec![applied(3, 2, 6, b"x", Applied)],
        ]),
    );
    show(
        "05 a range that nobody made, served",
        &chain(vec![
            started(b"m", 2)[..8].to_vec(),
            vec![recovered(3, 99, 3), stated(3, 99, 3, b"z", b"zz", 4), restated(3, &[99])],
            vec![applied(3, 99, 4, b"zb", Applied), read(3, 99, b"zb", 4)],
        ]),
    );
    show(
        "06 wrong at one start, right at the next",
        &chain(vec![
            started(b"k", 2),
            refuse(6),
            vec![crashed(3), recovered(3, 2, 6), stated(3, 2, 6, b"a", b"z", 1), restated(3, &[2])],
            vec![applied(3, 2, 7, b"l", Applied)],
        ]),
    );
    show(
        "07 wrong, refuses, and the replica is removed",
        &chain(vec![started(b"k", 2), refuse(6), vec![removed(3, 2)]]),
    );
    show(
        "08 wrong, refuses, and the store is refused",
        &chain(vec![started(b"k", 2), refuse(6), vec![refused(3)]]),
    );
    show(
        "09 an install of generation 7, refuses",
        &chain(vec![
            started(b"m", 2)[..7].to_vec(),
            vec![recovered(2, 2, 9), stated(2, 2, 9, b"a", b"c", 7)],
            vec![applied(2, 2, 10, b"l", OutOfSpan)],
        ]),
    );
    // Check 10: one server applies index 4 after index 7, across a split.
    show(
        "10 one server applies index 4 after index 7",
        &chain(vec![
            started(b"m", 2)[..7].to_vec(),
            split_records(1, 2, 6, 2, b"m", b"a", b"z", 1, 6),
            vec![applied(1, 2, 7, b"b", Applied), applied(1, 2, 4, b"b", Applied)],
        ]),
    );
    // Check 18: node 9 has a range 6 that no split made; then a split takes the id.
    for (name, floor, generation) in [
        ("11 id 6 installed at generation 5 and floor 100, then split off", 100, 5),
        ("12 id 6 installed at generation 2 and floor 3, then split off", 3, 2),
        ("13 id 6 installed at generation 2 and floor 100, then split off", 100, 2),
    ] {
        show(
            name,
            &chain(vec![
                started(b"m", 2)[..7].to_vec(),
                vec![installed_as_created(9, 6, floor, b"q", b"r", generation)],
                split_traced(),
            ]),
        );
    }
    // The node that has range 6 of nowhere splits it, before a split makes a range 6.
    show(
        "14 range 6 of nowhere is stated and split, then a split makes a range 6",
        &chain(vec![
            started(b"m", 2)[..8].to_vec(),
            vec![recovered(3, 6, 50), stated(3, 6, 50, b"q", b"r", 7), restated(3, &[6])],
            vec![leased(1, 3, run_of(3), 10, 19, 2), leader(3, 6, 3, 50)],
            split_records(3, 6, 60, 3, b"qq", b"q", b"r", 7, 10),
            split_traced(),
        ]),
    );
    show(
        "15 a split on a wrong statement, run ends",
        &chain(vec![started(b"k", 2), split_records(3, 2, 8, 3, b"f", b"a", b"k", 2, 10)]),
    );
    show(
        "16 a split on a wrong statement, the true split lands",
        &chain(vec![
            started(b"k", 2),
            split_records(3, 2, 8, 3, b"f", b"a", b"k", 2, 10),
            split_traced(),
        ]),
    );
    // Check 19: a real gap, held by a wrong statement of generation 9.
    let mut short = split_traced();
    for record in &mut short {
        if let TraceEvent::RangeCreated { start, .. } = &mut record.event {
            *start = user_key(b"n");
        }
    }
    show("17 a gap that a wrong statement holds", &chain(vec![started(b"m", 9), short]));
    // Check 10's end: the map as it stands there has generation 2 for the write, which breaks
    // nothing; the words are those of the write's time.
    show(
        "18 a write at a stated generation 5, of a range whose creation lands after",
        &chain(vec![
            started(b"m", 2)[..8].to_vec(),
            vec![recovered(3, 6, 6), stated(3, 6, 6, b"m", b"z", 5), restated(3, &[6])],
            vec![applied(3, 6, 7, b"x", Applied)],
            split_traced(),
        ]),
    );
}

fn split_traced_first() -> Vec<TraceRecord> {
    let mut records = started(b"m", 2)[..8].to_vec();
    records.extend(split_traced());
    records
}
