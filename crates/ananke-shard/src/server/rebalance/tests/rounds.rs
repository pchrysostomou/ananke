//! Whole rounds of the task without a network: from the register, meta's records and the nodes' answers
//! to the view that the policy gets, and to the nodes that are called empty.

use super::*;

type Register = BTreeMap<ServerId, NodeRecord>;
type Answers = BTreeMap<ServerId, NodeSummary>;

/// Nodes 1 to `nodes`, of which those of `to_go` are to go.
fn register(nodes: u64, to_go: &[u64]) -> Register {
    let record = |id: u64| {
        let draining = to_go.contains(&id);
        let record = NodeRecord {
            address: answers_at(id),
            draining,
            changes: 1 + u64::from(draining),
            store: None,
        };
        (ServerId(id), record)
    };
    (1..=nodes).map(record).collect()
}

/// Meta's record of range `id`.
fn range(id: u64, generation: u64, voters: [u64; 3]) -> RangeDescriptor {
    RangeDescriptor {
        range: RangeId(id),
        start: Bytes::new(),
        end: Bytes::new(),
        generation,
        voters: voters.map(ServerId).to_vec(),
        state: RangeState::Live,
        since: 0,
    }
}

/// What a node says of its replica of range `id`: whether it leads, and the two ends of the change
/// that is in flight there.
fn says(id: u64, generation: u64, leads: bool, swaps: Option<(u64, u64)>) -> ReplicaSummary {
    ReplicaSummary {
        range: RangeId(id),
        term: 3,
        generation,
        leads,
        quarantined: false,
        changing: swaps.is_some(),
        swaps: swaps.map(|(from, to)| (ServerId(from), ServerId(to))),
        handing_over: false,
        live: true,
    }
}

/// The answers of the nodes that are named. `lost` is one that lost its store.
fn said<const N: usize>(answers: [(u64, Vec<ReplicaSummary>); N], lost: Option<u64>) -> Answers {
    let answer = |(node, replicas)| {
        let reseeded = lost == Some(node);
        (ServerId(node), NodeSummary { reseeded, replicas })
    };
    answers.into_iter().map(answer).collect()
}

/// A round as the task makes it once its questions are answered: the view that the policy gets, and the
/// nodes that are called empty. A leader that is asked for its descriptor gives the one in `ranges`.
fn whole_round(
    memory: &mut Memory,
    (nodes, ranges): (&Register, &[RangeDescriptor]),
    answers: &Answers,
    now: u64,
) -> (View, Vec<ServerId>) {
    let now = at(now);
    let mut ranges = ranges.to_vec();
    memory.moves.recall(&mut ranges);
    let asked = memory.moves.quiet(answers, &ranges);
    let asked: BTreeSet<_> = asked.into_iter().map(|(range, ..)| range).collect();
    let given = ranges.iter().filter(|held| asked.contains(&held.range));
    let described = given.map(|held| (held.range, held.clone())).collect();
    memory.moves.correct(&mut ranges, &described);
    let behind = behind(answers, &ranges);
    let mut view = View::of(nodes, &ranges, answers, false);
    memory.sees(&view, answers, now);
    memory.settle(&mut view, answers, now, LIMIT);
    let known = (&described, &behind);
    let _ = memory.moves.settle(&mut view, answers, known, now, false);
    let emptied = memory.emptied(nodes, &view, answers, now);
    (view, emptied)
}

/// The leader of range 2 has answered long before an operator takes node 4 out. Then its node is
/// silent, and it may have taken a change that brings node 4 a replica. So the word that node 4 is
/// empty waits until the leader has answered again and has no such change, or until a move that
/// began before the command cannot go on any more. A node that is taken back and is to go again is
/// waited for anew, also where both commands fall between two rounds, so that only the count of its
/// record has changed.
// D-277
#[test]
fn the_word_waits_until_a_leader_of_every_range_has_answered_since_the_command() {
    let ranges = [range(2, 5, [1, 2, 3])];
    let round_with = |leader: Option<Option<(u64, u64)>>| {
        let follows = || vec![says(2, 5, false, None)];
        let mut heard = said(
            [(2, follows()), (3, follows()), (4, vec![]), (5, vec![])],
            None,
        );
        if let Some(swaps) = leader {
            heard.extend(said([(1, vec![says(2, 5, true, swaps)])], None));
        }
        heard
    };
    let (silent, quiet) = (round_with(None), round_with(Some(None)));
    let coming = round_with(Some(Some((3, 4))));
    let (stays, goes) = (register(5, &[]), register(5, &[4]));
    let mut again = goes.clone();
    again.get_mut(&ServerId(4)).expect("node 4").changes += 2;
    let mut memory = Memory::new(3, at(0));
    for (now, nodes, answers, word, why) in [
        (0, &stays, &quiet, false, "nobody is to go"),
        (
            60_000,
            &goes,
            &silent,
            false,
            "its last word is from before the command",
        ),
        (60_100, &goes, &coming, false, "the change is in flight"),
        (60_200, &goes, &silent, false, "the change may go on"),
        (60_300, &goes, &quiet, true, "none is in flight"),
        (60_400, &goes, &silent, false, "it was said"),
        (60_500, &stays, &quiet, false, "the node was taken back"),
        (
            60_600,
            &goes,
            &silent,
            false,
            "a new command is waited for anew",
        ),
        (
            60_700,
            &goes,
            &quiet,
            true,
            "the leader has answered since the new one",
        ),
        (
            60_800,
            &again,
            &silent,
            false,
            "it was taken back and is to go again since the last round",
        ),
        (
            60_900,
            &again,
            &quiet,
            true,
            "the leader has answered since",
        ),
    ] {
        let (_, said) = whole_round(&mut memory, (nodes, &ranges), answers, now);
        assert_eq!(!said.is_empty(), word, "at {now} ms: {why}");
    }
    let bound = u64::try_from(MOVE_BOUND.as_millis()).expect("small");
    let mut memory = Memory::new(3, at(0));
    whole_round(&mut memory, (&stays, &ranges), &quiet, 0);
    for (since, word) in [(0, vec![]), (bound - 1, vec![]), (bound, vec![ServerId(4)])] {
        let (_, said) = whole_round(&mut memory, (&goes, &ranges), &silent, 60_000 + since);
        assert_eq!(said, word, "a leader is gone, {since} ms after the command");
    }
}

/// The leader of range 2 has taken an operator's move from node 3 to node 4, and then this task
/// asks it for one from 3 to 5. Node 4 is to go by now. The view has the task's own move, so the
/// word that node 4 is empty goes by what the leader named when it last answered: a change to node
/// 4, or one of which it names no end. It waits while the leader is silent after that, but not for
/// a range that was merged into another one meanwhile.
// D-277
#[test]
fn the_word_goes_by_the_change_that_a_leader_names_beside_a_move_that_the_task_asked_for() {
    let ranges = [range(2, 5, [1, 2, 3])];
    let nodes = register(5, &[4]);
    let own = Pending::Move {
        from: ServerId(3),
        to: ServerId(5),
    };
    let names_no_end = ReplicaSummary {
        changing: true,
        ..says(2, 5, true, None)
    };
    for other in [says(2, 5, true, Some((3, 4))), names_no_end] {
        let mut memory = Memory::new(3, at(0));
        let (from, to) = (ServerId(3), ServerId(5));
        memory.moves.ask(&ranges[0], from, to, at(0));
        for (now, leader, word, why) in [
            (100, Some(&other), false, "its leader is in another change"),
            (200, None, false, "that change may go on"),
            (
                300,
                Some(&says(2, 5, true, Some((3, 5)))),
                true,
                "its leader is in the task's own",
            ),
        ] {
            let follows = || vec![says(2, 5, false, None)];
            let others = [(2, follows()), (3, follows()), (4, vec![]), (5, vec![])];
            let mut heard = said(others, None);
            heard.extend(leader.map(|leader| {
                let (reseeded, replicas) = (false, vec![*leader]);
                (ServerId(1), NodeSummary { reseeded, replicas })
            }));
            let (view, said) = whole_round(&mut memory, (&nodes, &ranges), &heard, now);
            assert_eq!(view.ranges[&RangeId(2)].pending, Some(own), "at {now} ms");
            assert_eq!(!said.is_empty(), word, "at {now} ms: {why}");
        }
    }
    let merged = [range(3, 9, [1, 2, 3])];
    let mut memory = Memory::new(3, at(0));
    for (now, ranges, leader, word) in [
        (100, &ranges, says(2, 5, true, Some((3, 4))), false),
        (200, &merged, says(3, 9, true, None), true),
    ] {
        let heard = said([(1, vec![leader]), (4, vec![])], None);
        let (_, said) = whole_round(&mut memory, (&nodes, ranges), &heard, now);
        assert_eq!(
            !said.is_empty(),
            word,
            "at {now} ms, range 2 merged: {word}"
        );
    }
}

/// Range 2 split into 2 and 9 on nodes 1, 2 and 4, and then range 2 went from node 4 to node 3. Meta has
/// that and has no record of range 9 yet. Node 4 was behind and has nothing of range 9, which it votes
/// on. The nodes that have range 9 say so, and node 4, which is to go, is not called empty.
// D-277
#[test]
fn the_word_waits_while_a_node_has_a_range_that_meta_does_not_have() {
    let nodes = register(4, &[4]);
    let mut memory = Memory::new(3, at(0));
    // The voters that meta has for range 9, and whether a node still has a replica of it.
    for (round, record, holds, word, why) in [
        (0, None, true, false, "meta lacks range 9"),
        (1, Some([1, 2, 4]), true, false, "it votes on node 4"),
        (
            2,
            None,
            true,
            false,
            "meta lacks it again: it was merged, and is not deleted yet",
        ),
        (3, None, false, true, "nobody has it"),
    ] {
        let mut ranges = vec![range(2, 8, [1, 2, 3])];
        ranges.extend(record.map(|voters| range(9, 6, voters)));
        let has = |leads_2, leads_9| {
            let nine = holds.then(|| says(9, 6, leads_9, None));
            [says(2, 8, leads_2, None)]
                .into_iter()
                .chain(nine)
                .collect()
        };
        let answers = [(1, has(true, false)), (2, has(false, true)), (4, vec![])];
        let heard = said(answers, None);
        let (_, said) = whole_round(&mut memory, (&nodes, &ranges), &heard, round * 100);
        assert_eq!(!said.is_empty(), word, "{why}");
    }
}

/// Two replicas are on their way to node 7, the emptiest, in ranges 2 and 3. Nodes 4 and 5, which lead
/// those, are gone from the next round on, or call the changes under way for good. Node 3 is to go, or
/// lost its store. Its replicas wait for node 7 as long as such a move may take, and go to node 6 then.
/// Nodes 4 and 5 hold more than node 6, so nothing goes to them where they are up. It makes no
/// difference whether this office asked for the two moves or found them.
// D-277
#[test]
fn two_found_moves_that_hang_hold_up_no_replica_that_has_to_go() {
    let patience = u64::try_from(PATIENCE.as_millis()).expect("small");
    let mut ranges = vec![range(2, 5, [1, 4, 5]), range(3, 5, [2, 4, 5])];
    ranges.extend((4..14).map(|id| match id {
        5..8 => range(id, 5, [1, 2, 6]),
        12.. => range(id, 5, [1, 4, 5]),
        _ => range(id, 5, [1, 2, 3]),
    }));
    let all = |ids: &[u64], leads| -> Vec<_> {
        let said = ids.iter().map(|id| says(*id, 5, leads, None));
        said.collect()
    };
    for (lost, gone) in [(true, true), (true, false), (false, true), (false, false)] {
        let heard = |up: bool| {
            let leads = [4, 5, 6, 7, 8, 9, 10, 11, 12, 13];
            let one = [all(&[2], false), all(&leads, true)].concat();
            let two = all(&[3, 4, 5, 6, 7, 8, 9, 10, 11], false);
            let three = all(&[4, 8, 9, 10, 11], false);
            let six = all(&[5, 6, 7], false);
            let others = [(1, one), (2, two), (3, three), (6, six), (7, vec![])];
            let mut heard = said(others, lost.then_some(3));
            if up {
                let more = all(&[12, 13], false);
                let four = vec![says(2, 5, true, Some((1, 7))), says(3, 5, false, None)];
                let five = vec![says(2, 5, false, None), says(3, 5, true, Some((2, 7)))];
                let (four, five) = ([four, more.clone()].concat(), [five, more].concat());
                heard.extend(said([(4, four), (5, five)], None));
            }
            heard
        };
        let nodes = register(7, if lost { &[] } else { &[3] });
        let (mut found, mut asked) = (Memory::new(3, at(0)), Memory::new(3, at(0)));
        for (at_, from) in [(0, 1), (1, 2)] {
            let (from, to) = (ServerId(from), ServerId(7));
            asked.moves.ask(&ranges[at_], from, to, at(0));
        }
        for now in (0..=patience + 500).step_by(100) {
            let begins = |memory: &mut Memory| {
                let heard = heard(!gone || now == 0);
                let (view, _) = whole_round(memory, (&nodes, &ranges), &heard, now);
                let mut step = step(&view, &Settings::default());
                step.retain(|action| matches!(action, Action::Move { .. }));
                step
            };
            let (found, asked) = (begins(&mut found), begins(&mut asked));
            let case = format!("at {now} ms, lost {lost}, gone {gone}");
            assert_eq!(found, asked, "{case}: found moves count as its own do");
            let from_3 = |action: &Action| matches!(action, Action::Move { from, to, .. } if (from.0, to.0) == (3, 6));
            assert_eq!(
                found.iter().any(from_3),
                now >= patience,
                "{case}: {found:?}"
            );
        }
    }
}
