// Review only, never merged.

/// T1: a right half collected, put back by a later move, then lost across a restart. The
/// trace holds what checks 14 and 18 ask for too, so what fires is this shape's alone.
#[test]
fn rev_t1_a_right_half_put_back_and_then_lost() {
    let moved_off = |at: u64| {
        let mut out = stated(1, 6, 20, b"m", b"z", 5);
        if let TraceEvent::RangeDescriptor { voters, .. } = &mut out.event {
            *voters = vec![1, 2, 4];
        }
        [at_ms(at, out), at_ms(at + 10, removed(3, 6))]
    };
    let put_back = |at: u64| at_ms(at, installed_as_created(3, 6, 24, b"m", b"z", 6));
    let mut applied = a_split_node_3_lags();
    applied.extend(a_split_on(3, true));
    let mut installed = a_split_node_3_lags();
    installed.extend(node_3_installed_past_the_split());
    installed.push(at_ms(200, installed_as_created(3, 6, 12, b"m", b"z", 2)));
    for (name, first) in [("applied", applied), ("installed", installed)] {
        for (what, moves, with_right) in [
            ("never collected, lost", 0, false),
            ("collected, and rightly gone", 1, false),
            ("collected, put back, kept", 2, true),
            ("collected, put back, LOST", 2, false),
        ] {
            let mut records = first.clone();
            if moves > 0 {
                records.extend(moved_off(290));
            }
            if moves > 1 {
                records.push(put_back(400));
            }
            records.extend(node_3_restarts(500, with_right));
            let fired: Vec<String> = Fold::ALL
                .into_iter()
                .filter(|fold| folded(&records).verdict_of(*fold).is_err())
                .map(|fold| fold.to_string())
                .collect();
            println!("rev T1 {name}, {what}: {fired:?}");
        }
    }
}

/// T2: the right half's voters left node 3 before it ever held the half.
#[test]
fn rev_t2_a_wait_for_a_half_the_node_never_held() {
    let mut records = a_split_node_3_lags();
    // Range 6 moves from {1, 2, 3} to {1, 2, 4} on the nodes that hold it.
    for node in [1, 2] {
        let mut moved = stated(node, 6, 20, b"m", b"z", 3);
        if let TraceEvent::RangeDescriptor { voters, .. } = &mut moved.event {
            *voters = vec![1, 2, 4];
        }
        records.push(at_ms(50, moved));
    }
    records.extend(node_3_installed_past_the_split());
    let owners = folded_owners(&records);
    println!("rev T2: waits {:?}", owners.installed_voters());
}

/// T3: what D-174's and D-187's fourth rules call a correct run. A removed replica is put
/// back by an install whose `RangeCreated` a crash cut, and the start after it states it.
#[test]
fn rev_t3_a_creation_cut_by_a_crash_after_a_removal() {
    for (name, range, start, end) in [
        ("no split", 7, &b"p"[..], &b"q"[..]),
        ("a right half", 6, &b"m"[..], &b"z"[..]),
    ] {
        let mut records = Vec::new();
        if range == 6 {
            records.extend(three_voters());
            records.extend(a_split_on(1, true));
            records.extend(a_split_on(3, true));
        } else {
            records.push(created(3, 7, b"p", b"q", 1, &[1, 2, 3]));
            records.push(restated(3, &[7]));
        }
        // What check 14 asks for first: a descriptor that leaves node 3 out.
        let mut out = stated(1, range, 20, start, end, 5);
        if let TraceEvent::RangeDescriptor { voters, .. } = &mut out.event {
            *voters = vec![1, 2, 4];
        }
        records.push(at_ms(280, out));
        records.push(at_ms(300, removed(3, range)));
        // The install's switch is durable; the crash comes before its `RangeCreated`.
        records.push(at_ms(
            400,
            switched(3, vec![raft_span(range), keys(start, end)]),
        ));
        records.push(at_ms(401, crashed(3)));
        let mut others = Vec::new();
        if range == 6 {
            others.extend([
                at_ms(500, recovered(3, 2, 12)),
                at_ms(500, stated(3, 2, 12, b"a", b"m", 2)),
            ]);
        }
        records.extend(others);
        records.extend([
            at_ms(500, recovered(3, range, 24)),
            at_ms(500, stated(3, range, 24, start, end, 6)),
            at_ms(
                500,
                restated(3, if range == 6 { &[2, 6][..] } else { &[7][..] }),
            ),
        ]);
        let checker = folded(&records);
        println!(
            "rev T3 {name}: Checker::verdict says {:?}",
            checker.verdict()
        );
        for fold in Fold::ALL {
            if let Err(why) = checker.verdict_of(fold) {
                println!("rev T3 {name}: {fold}: {why}");
            }
        }
    }
}

/// T4: node 1's first apply of the split was cut from the trace. Both halves move off it, and
/// the parent comes back from below the split, before any replica traces the split. The new
/// replica applies it, a crash cuts that too, and the restart states no right half.
#[test]
fn rev_t4_a_parent_restated_before_its_split_was_known() {
    let mut records = three_voters();
    records.extend([
        crashed(1),
        recovered(1, 2, 12),
        stated(1, 2, 12, b"a", b"m", 2),
        recovered(1, 6, 12),
        stated(1, 6, 12, b"m", b"z", 2),
        restated(1, &[2, 6]),
        removed(1, 6),
        removed(1, 2),
        installed_as_created(1, 2, 5, b"a", b"z", 1),
        snapshot_installed(1, 2, 5),
    ]);
    records.extend(a_split_on(2, true));
    assert_eq!(right_half_verdict_of(&records), Ok(()));
    records.extend([
        crashed(1),
        recovered(1, 2, 12),
        stated(1, 2, 12, b"a", b"m", 2),
        restated(1, &[2]),
    ]);
    let why = right_half_verdict_of(&records).expect_err("the new replica owes the right half");
    assert!(why.contains("node 1 is a voter") && why.contains("right half 6"), "{why}");
}

/// T5: a replica that is no right half, lost across a restart: the range's first one on the
/// node, and one a later move put back. Which folds see it.
#[test]
fn rev_t5_a_lost_replica_that_is_no_right_half() {
    for (name, moves) in [("never moved", false), ("collected and put back", true)] {
        for (what, with_it) in [("kept", true), ("LOST", false)] {
            let mut records = vec![
                created(3, 7, b"p", b"q", 1, &[1, 2, 3]),
                restated(3, &[7]),
            ];
            if moves {
                let mut out = stated(1, 7, 20, b"p", b"q", 5);
                if let TraceEvent::RangeDescriptor { voters, .. } = &mut out.event {
                    *voters = vec![1, 2, 4];
                }
                records.extend([
                    at_ms(290, out),
                    at_ms(300, removed(3, 7)),
                    at_ms(400, installed_as_created(3, 7, 24, b"p", b"q", 6)),
                ]);
            }
            records.push(at_ms(500, crashed(3)));
            if with_it {
                records.extend([
                    at_ms(510, recovered(3, 7, 24)),
                    at_ms(510, stated(3, 7, 24, b"p", b"q", 6)),
                ]);
            }
            records.push(at_ms(510, restated(3, if with_it { &[7] } else { &[] })));
            let fired: Vec<String> = Fold::ALL
                .into_iter()
                .filter(|fold| folded(&records).verdict_of(*fold).is_err())
                .map(|fold| fold.to_string())
                .collect();
            println!("rev T5 {name}, {what}: {fired:?}");
        }
    }
}
