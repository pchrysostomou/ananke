//! Three nodes found a cluster over the wire, once (ananke#43, D-309).

use ananke_shard::identity::Variant;
use ananke_sim::founding::{Mishap, Report, Shape, run};
use ananke_sim::{seeds, sweep};

fn right(shape: Shape, mishap: Mishap) -> Vec<Report> {
    let reports = sweep(seeds(), |seed| run(seed, shape, mishap, Variant::Correct));
    let wrong = reports
        .iter()
        .filter_map(|r| Some((r.seed, r.check().err()?)));
    let wrong: Vec<(u64, String)> = wrong.collect();
    let (of, first) = (wrong.len(), wrong.first());
    assert!(
        of == 0,
        "{shape:?}, {mishap:?}: {of} seeds are wrong, the first is {first:?}"
    );
    reports
}

/// The most runs of each broken node, at any tier. The right node has a run on every seed.
const BROKEN: u64 = 200;

/// The least runs of a broken node that few seeds catch.
const RARE: u64 = 100;

/// How many seeds catch `rules`, and what the first of them says.
fn broken(shape: Shape, mishap: Mishap, rules: Variant) -> (u64, Option<String>) {
    let least = if mishap == Mishap::MemberLost {
        RARE
    } else {
        1
    };
    let of = seeds().clamp(least, BROKEN);
    let reports = sweep(of, |seed| run(seed, shape, mishap, rules));
    let why: Vec<String> = reports.iter().filter_map(|r| r.check().err()).collect();
    println!(
        "{shape:?}, {mishap:?}, {rules:?}: {} caught, {:?}",
        why.len(),
        why.first()
    );
    (why.len() as u64, why.into_iter().next())
}

#[test]
fn three_nodes_found_one_cluster_whatever_is_lost_or_late() {
    for mishap in [
        Mishap::None,
        Mishap::SecondInit,
        Mishap::Crash,
        Mishap::DiskLost,
        Mishap::LostAtMember,
    ] {
        let orders: usize = right(Shape::Three, mishap).iter().map(|r| r.orders).sum();
        println!("{mishap:?}: {orders} orders taken");
    }
    // Two disks have the list of a member that is gone, and nobody but its person knows of it. So they found
    // nothing before that person has given it up.
    let lost = right(Shape::Three, Mishap::MemberLost);
    let gave_up = lost.iter().filter(|r| r.gave_up() == Some(true)).count();
    assert_eq!(gave_up, lost.len(), "a cluster without a person's word");
    // A first node that is a member before the others have the list is caught here too, when it is given up.
    let rules = Variant::MemberBeforeAllHaveTheList;
    let (caught, why) = broken(Shape::Three, Mishap::MemberLost, rules);
    assert!(caught > 0, "MemberBeforeAllHaveTheList is caught");
    assert!(why.is_some_and(|why| why.contains("a disk has left a cluster that has a member")));
}

#[test]
fn more_machines_than_numbers_found_no_two_clusters() {
    let any: &[Mishap] = &[Mishap::None, Mishap::DiskLost, Mishap::SecondInit];
    // A wrong word where two numbers have two machines each can make two clusters (D-309).
    let one = [any, &[Mishap::WrongWord]].concat();
    for (shape, mishaps) in [(Shape::TwoFirsts, &*one), (Shape::TwoOfTwo, any)] {
        for mishap in mishaps {
            let reports = right(shape, *mishap);
            let founded = reports.iter().filter(|r| !r.clusters().is_empty()).count();
            let gave_up = |rightly| {
                let gave = reports.iter().filter_map(Report::gave_up);
                gave.filter(|word| *word == rightly).count()
            };
            let (rightly, wrongly) = (gave_up(true), gave_up(false));
            println!(
                "{shape:?}, {mishap:?}: {founded} of {} founded, a founding was given up rightly on \
                 {rightly} and wrongly on {wrongly}",
                reports.len()
            );
            assert!(wrongly == 0 || *mishap == Mishap::WrongWord, "a wrong word");
            if *mishap == Mishap::WrongWord {
                assert!(wrongly > 0, "nobody said a wrong word");
            }
        }
    }
    let (caught, why) = broken(
        Shape::TwoFirsts,
        Mishap::SecondInit,
        Variant::LeavesWithTheList,
    );
    assert!(caught > 0, "LeavesWithTheList is caught");
    assert!(why.is_some_and(|why| why.contains("a disk has left a cluster that has a member")));
}

/// A person corrects the files in the middle of a founding, and types `init` again. As long as two files
/// differ in `[cluster]`, no order is taken.
#[test]
fn files_that_a_person_corrects_stop_no_founding() {
    for mishap in [Mishap::Corrected, Mishap::Exchanged] {
        let reports = right(Shape::Three, mishap);
        let orders: usize = reports.iter().map(|r| r.orders).sum();
        let differ = reports.iter().filter(|r| r.differ > 0).count();
        println!("{mishap:?}: {orders} orders taken, and one refused for a file on {differ} seeds");
        assert_eq!(differ > 0, mishap == Mishap::Corrected, "{differ} seeds");
    }
}

#[test]
fn a_crash_behind_any_write_stops_no_founding() {
    let _ = right(Shape::Three, Mishap::AfterAWrite);
    let _ = right(Shape::Three, Mishap::AfterTheList);
    let _ = right(Shape::Three, Mishap::AfterMember);
    let all = seeds().min(BROKEN);
    let (caught, why) = broken(Shape::Three, Mishap::AfterTheList, Variant::ListAlone);
    assert_eq!(caught, all, "ListAlone is caught on every seed");
    assert!(why.is_some_and(|why| why.contains("nobody says for whom it waits")));
    let (caught, why) = broken(Shape::Three, Mishap::AfterMember, Variant::MemberFirst);
    assert_eq!(caught, all, "MemberFirst is caught on every seed");
    assert!(why.is_some_and(|why| why.contains("a node ends on its own disk")));
}

/// Two machines are node 1. One of them is a member and loses its power at once, for longer than the others
/// wait for a silent first node. They have the list by then, so they stay with it. Where the first one asks
/// nobody whether they have it, one of them goes to the other node 1, out of a cluster that has a member.
#[test]
fn a_first_node_is_a_member_only_once_the_others_have_the_list() {
    let _ = right(Shape::TwoFirsts, Mishap::AfterMember);
    let rules = Variant::MemberBeforeAllHaveTheList;
    let (caught, why) = broken(Shape::TwoFirsts, Mishap::AfterMember, rules);
    assert!(caught > 0, "MemberBeforeAllHaveTheList is caught");
    assert!(why.is_some_and(|why| why.contains("a disk has left a cluster that has a member")));
}
