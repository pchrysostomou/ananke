//! Trial only.
use ananke_raft::revs2::{PLANT, TELL};
use ananke_sim::returning::{self, Judged2, Rules};
use ananke_sim::sweep;
use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::Ordering::SeqCst;

fn var(name: &str) -> u64 {
    std::env::var(name).unwrap().parse().unwrap()
}

fn text(panic: &(dyn std::any::Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().cloned();
    let text = text.or_else(|| panic.downcast_ref::<&str>().map(|one| (*one).to_owned()));
    text.unwrap_or_default().replace('\n', " ")
}

/// What is left of a sentence without its numbers.
fn kind(why: &str) -> String {
    let kept: String = why.chars().filter(|c| !c.is_ascii_digit()).collect();
    kept.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(150)
        .collect()
}

fn count(of: impl Iterator<Item = String>) -> BTreeMap<String, usize> {
    let mut counted = BTreeMap::new();
    for one in of {
        *counted.entry(one).or_default() += 1;
    }
    counted
}

fn run(what: &str, from: u64, to: u64, rules: Rules, still: bool, whole: bool) {
    let rows: Vec<Result<Judged2, (u64, String)>> = sweep(to - from, |at| {
        let walk = from + at;
        let ran = catch_unwind(AssertUnwindSafe(|| {
            returning::revs2(walk, rules, still, whole)
        }));
        ran.map_err(|panic| (walk, text(&*panic)))
    });
    let ended: Vec<&Judged2> = rows.iter().filter_map(|row| row.as_ref().ok()).collect();
    let panics: Vec<&(u64, String)> = rows.iter().filter_map(|row| row.as_ref().err()).collect();
    let of = |f: &dyn Fn(&Judged2) -> bool| ended.iter().filter(|row| f(row)).count();
    let only: Vec<&&Judged2> = ended
        .iter()
        .filter(|row| row.both.is_some() && row.alone.is_none())
        .collect();
    println!(
        "\nR|{what}|still {still}|walks {from}..{to}|panics {}|main's form {}|both questions {}|the new alone {}|strict only {}|main's and not both {}|main's and not the new alone {}|another check {}|strict only and no other check {}|the new alone and no other check {}|walks with a still leader {}|voters {}, gone on {}",
        panics.len(),
        of(&|row| row.mains.is_some()),
        of(&|row| row.both.is_some()),
        of(&|row| row.alone.is_some()),
        only.len(),
        of(&|row| row.mains.is_some() && row.both.is_none()),
        of(&|row| row.mains.is_some() && row.alone.is_none()),
        of(&|row| row.others.is_some()),
        only.iter().filter(|row| row.others.is_none()).count(),
        of(&|row| row.alone.is_some() && row.others.is_none()),
        of(&|row| row.stood_still > 0),
        ended.iter().map(|row| row.judged.voters).sum::<usize>(),
        ended.iter().map(|row| row.judged.gone_on).sum::<usize>(),
    );
    let class = |row: &Judged2| row.class.split('|').next().unwrap_or_default().to_owned();
    let another = |row: &Judged2| {
        if row.others.is_some() {
            ", and another check fails"
        } else {
            ""
        }
    };
    println!(
        "C|{what}|strict only, by what the servers did: {:?}",
        count(only.iter().map(|row| class(row) + another(row)))
    );
    println!(
        "C|{what}|the new alone says: {:?}",
        count(
            ended
                .iter()
                .filter_map(|row| row.alone.as_deref())
                .map(kind)
        )
    );
    println!(
        "C|{what}|other checks: {:?}",
        count(
            ended
                .iter()
                .filter_map(|row| row.others.as_deref())
                .map(|why| why.split(':').next().unwrap_or_default().to_owned())
        )
    );
    println!(
        "C|{what}|panics: {:?}",
        count(panics.iter().map(|(_, why)| kind(why)))
    );
    let first = |walks: Vec<u64>| walks.into_iter().take(60).collect::<Vec<_>>();
    println!(
        "L|{what}|both questions: {:?}",
        first(
            ended
                .iter()
                .filter(|row| row.both.is_some())
                .map(|row| row.walk)
                .collect()
        )
    );
    println!(
        "L|{what}|the new alone: {:?}",
        first(
            ended
                .iter()
                .filter(|row| row.alone.is_some())
                .map(|row| row.walk)
                .collect()
        )
    );
    println!(
        "L|{what}|strict only: {:?}",
        first(only.iter().map(|row| row.walk).collect())
    );
    println!(
        "L|{what}|panics: {:?}",
        first(panics.iter().map(|(walk, _)| *walk).collect())
    );
    let mut shown: BTreeMap<String, usize> = BTreeMap::new();
    for row in &only {
        let seen = shown.entry(class(row)).or_default();
        *seen += 1;
        if *seen <= 8 {
            println!(
                "W|{what}|walk {}|{}|others {:?}|23 {:?}|{}",
                row.walk,
                row.both.as_deref().unwrap_or_default(),
                row.others,
                row.check_23,
                row.class
            );
        }
    }
}

const ANY: Rules = Rules {
    generation: false,
    ..Rules::CORRECT
};
const NOOP: Rules = Rules {
    noop: false,
    ..Rules::CORRECT
};

#[test]
fn revs2_right_plain() {
    run(
        "right",
        var("REVS_FROM"),
        var("REVS_TO"),
        Rules::CORRECT,
        false,
        false,
    );
}

#[test]
fn revs2_right_still() {
    run(
        "right",
        var("REVS_FROM"),
        var("REVS_TO"),
        Rules::CORRECT,
        true,
        false,
    );
}

#[test]
fn revs2_any_plain() {
    std::panic::set_hook(Box::new(|_| {}));
    run(
        "any checkpoint",
        var("REVS_FROM"),
        var("REVS_TO"),
        ANY,
        false,
        false,
    );
}

#[test]
fn revs2_plants_a() {
    std::panic::set_hook(Box::new(|_| {}));
    for plant in [0, 1, 2, 3, 4, 5, 6] {
        PLANT.store(plant, SeqCst);
        run(
            &format!("plant {plant}"),
            0,
            var("REVS_TO"),
            Rules::CORRECT,
            true,
            true,
        );
    }
}

#[test]
fn revs2_plants_b() {
    std::panic::set_hook(Box::new(|_| {}));
    for plant in [7, 8, 9, 12] {
        PLANT.store(plant, SeqCst);
        run(
            &format!("plant {plant}"),
            0,
            var("REVS_TO"),
            Rules::CORRECT,
            true,
            true,
        );
    }
    PLANT.store(0, SeqCst);
    run("before the no-op", 0, var("REVS_TO"), NOOP, true, true);
    run("before the no-op", 0, var("REVS_TO"), NOOP, false, true);
    run("any checkpoint", 0, var("REVS_TO"), ANY, true, true);
    run(
        "by the lease",
        0,
        var("REVS_TO"),
        Rules {
            by_lease: true,
            ..Rules::CORRECT
        },
        true,
        true,
    );
    run(
        "no term kept",
        0,
        var("REVS_TO"),
        Rules {
            term: false,
            ..Rules::CORRECT
        },
        true,
        true,
    );
}

#[test]
fn revs2_tell() {
    for (walk, rules, still) in [
        (885_718, ANY, false),
        (362_414, ANY, false),
        (44_239, Rules::CORRECT, true),
    ] {
        TELL.store(1, SeqCst);
        println!("\nT|BEGIN|{walk}");
        let ran = catch_unwind(AssertUnwindSafe(|| {
            returning::revs2(walk, rules, still, true)
        }));
        TELL.store(0, SeqCst);
        match ran {
            Ok(row) => println!("T|END|{walk}|{row:?}"),
            Err(panic) => println!("T|END|{walk}|PANIC {}", text(&*panic)),
        }
    }
}

#[test]
fn revs2_list() {
    use returning::{Claim, Ending};
    for walk in std::env::var("REVS_LIST").unwrap().split('+') {
        let row = returning::revs2(walk.parse().unwrap(), Rules::CORRECT, true, true);
        println!(
            "\nI|{walk}|strict {:?}|new {:?}|others {:?}|stood_still counted {}|made still {}|{}",
            row.both, row.alone, row.others, row.stood_still, row.made_still, row.class
        );
    }
    for (claim, ending) in [
        (Claim::AddedBack, Ending::Cut),
        (Claim::TakenInTheMove, Ending::Cut),
        (Claim::Late, Ending::Crash),
        (Claim::AddedBack, Ending::Fed),
    ] {
        for rules in [Rules::CORRECT, ANY] {
            let ended: Vec<_> = (0..200)
                .filter_map(|seed| returning::claimed(seed, rules, claim, ending).ok())
                .collect();
            let voters: usize = ended
                .iter()
                .map(|one| one.ended.counted.judged.voters)
                .sum();
            let by_13 = ended
                .iter()
                .filter(|one| {
                    one.ended
                        .broken
                        .as_ref()
                        .is_some_and(|why| why.starts_with("incoming"))
                })
                .count();
            println!(
                "D|claimed {claim:?} {ending:?}|generation {}|{} schedules|check 13 compared {voters} voters|and failed {by_13}",
                rules.generation,
                ended.len()
            );
        }
    }
    let ended: Vec<_> = (0..200)
        .filter_map(|seed| returning::suspended(seed, Rules::CORRECT).ok())
        .collect();
    println!(
        "D|suspended|{} schedules|check 13 compared {} voters",
        ended.len(),
        ended
            .iter()
            .map(|one| one.ended.counted.judged.voters)
            .sum::<usize>()
    );
}

#[test]
fn revs2_tell_still() {
    TELL.store(1, SeqCst);
    println!("\nT|BEGIN|44239");
    let row = returning::revs2(44_239, Rules::CORRECT, true, true);
    TELL.store(0, SeqCst);
    println!("T|END|44239|{row:?}");
}

#[test]
fn revs2_split() {
    let rows = sweep(var("REVS_TO"), |walk| {
        let row = returning::revs2(walk, Rules::CORRECT, true, false);
        (row.made_still > 0, row.stood_still > 0, row.both.is_some())
    });
    let of = |f: &dyn Fn(&(bool, bool, bool)) -> bool| rows.iter().filter(|row| f(row)).count();
    println!(
        "\nP|{} walks of the still kind|a leader was made to stand still in {}|and went on by itself in {}|strict fails {}, of them with none made still {}",
        rows.len(),
        of(&|r| r.0),
        of(&|r| r.1),
        of(&|r| r.2),
        of(&|r| r.2 && !r.0)
    );
}

#[test]
fn revs2_plain_story() {
    TELL.store(1, SeqCst);
    println!("\nT|BEGIN|2581982");
    let row = returning::revs2(2_581_982, Rules::CORRECT, false, true);
    TELL.store(0, SeqCst);
    println!("T|END|2581982|{row:?}");
    println!(
        "T|by the tier's own way|{:?}",
        returning::walk(2_581_982, Rules::CORRECT).broken
    );
}

#[test]
fn revs2_rules_alone() {
    std::panic::set_hook(Box::new(|_| {}));
    run("before the no-op", 0, var("REVS_TO"), NOOP, true, true);
    run("before the no-op", 0, var("REVS_TO"), NOOP, false, true);
    run("any checkpoint", 0, var("REVS_TO"), ANY, true, true);
}
