//! Schedules of a review. They only print, so that one text serves every patch.
use super::*;

fn joint(group: &Group) -> bool {
    group.core(1).membership().new_voters.is_some()
}

/// The three changes to fewer voters of the sixth case.
#[test]
fn last_fewer_voters() {
    let fewer: [[&[u64]; 3]; 3] = [
        [&[1, 2, 3], &[1, 3], &[3]],
        [&[1, 2, 3, 4, 5], &[1, 2, 3], &[2, 3]],
        [&[1, 2, 3, 4, 5], &[1, 2, 3, 6], &[2, 3]],
    ];
    for [from, to, lost] in fewer {
        let arriving: Vec<u64> = to.iter().copied().filter(|id| !from.contains(id)).collect();
        let mut group = Group::begin(from, &arriving, Variants::default());
        for &id in lost {
            group.lose(id);
        }
        group.beat(1, &[&[1][..], lost].concat());
        group.step(1, Input::Change(ids(to)));
        let at_once = joint(&group);
        group.beat(1, &[&[1][..], &arriving].concat());
        let after_a_beat = joint(&group);
        let all = [from, &arriving].concat();
        let on = group.goes_on(1, &all);
        let later = on || group.comes_back(&all);
        let changed = group.has_changed_to(1, to);
        let verdict = group.verdict();
        group.restart(1);
        let elected = group.comes_back(&all);
        println!(
            "LAST fewer {from:?} to {to:?}, lost {lost:?}: joint entry at once {at_once}, after a \
             beat {after_a_beat}, goes on {on}, later {later}, changed {changed}, verdict \
             {verdict:?}; leader 1 restarts: comes back {elected}"
        );
    }
}

/// Server 3 is away, server 2 has lost its store, server 4 arrives and loses its store, and leader
/// 1 hears of that before server 3 is back. Then leader 1 restarts.
#[test]
fn last_two_losses() {
    for phase in 0..10 {
        let mut group = Group::begin(&[1, 2, 3], &[4], Variants::default());
        group.pass(&[1, 2, 3], phase);
        group.lose(2);
        group.beat(1, &[1, 2]);
        group.step(1, Input::Change(ids(&[1, 2, 4])));
        group.settle(&[1, 4]);
        for _ in 0..2 {
            if !joint(&group) {
                group.beat(1, &[1, 4]);
            }
        }
        let brought_in = joint(&group);
        group.lose(4);
        group.beat(1, &[1, 4]);
        let all = [1, 2, 3, 4];
        let on = group.goes_on(1, &all);
        let later = on || group.comes_back(&all);
        let changed = group.has_changed_to(1, &[1, 2, 4]);
        let verdict = group.verdict();
        group.restart(1);
        let elected = group.comes_back(&all);
        println!(
            "LAST two losses, phase {phase}: joint entry in {brought_in}, goes on {on}, later \
             {later}, changed {changed}, verdict {verdict:?}; leader 1 restarts: comes back \
             {elected}"
        );
    }
}

/// Server 4 has lost its store before the joint entry, or it has not. Server 2 goes away with that
/// entry. Leader 1 goes on, and then it restarts.
#[test]
fn last_a_told_server_and_another_leader() {
    for (name, variants) in [("the rule", Variants::default()), ("before D-212", before())] {
        for loses in [false, true] {
            let mut group = Group::begin(&[1, 2, 3], &[4], variants);
            if loses {
                group.lose(4);
            }
            group.step(1, Input::Change(ids(&[1, 2, 4])));
            'brought_in: for _ in 0..20 {
                while !group.wire.is_empty() {
                    if joint(&group) {
                        break 'brought_in;
                    }
                    let (from, to, message) = group.wire.remove(0);
                    group.deliver(from, to, message);
                }
                if joint(&group) {
                    break;
                }
                group.clock += TICK * HEARTBEAT;
                group.tick(1, HEARTBEAT);
            }
            let brought_in = joint(&group);
            group.drop_all_of(2);
            let on = group.goes_on(1, &[1, 3, 4]);
            group.restart(1);
            let without = group.comes_back(&[1, 3, 4]);
            let with = group.comes_back(&[1, 2, 3, 4]);
            println!(
                "LAST told, {name}, server 4 lost its store {loses}: joint entry in {brought_in}, \
                 server 2 away: goes on {on}; leader 1 restarts: comes back {without}, with \
                 server 2 {with}; verdict {:?}",
                group.verdict()
            );
        }
    }
}
