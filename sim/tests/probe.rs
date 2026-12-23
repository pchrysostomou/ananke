//! A trial, not for any branch: the random schedules of the cores with reads, restarts, hand-overs
//! and changes of the voters together, on the core that has D-212, D-213, D-215 and D-219.

use ananke_raft::core::{Variant, Variants};
use ananke_sim::cores::schedules::{Ends, Runs, WORLDS, World, ends, replay, run};
use ananke_sim::sweep;

const SCHEDULES: u64 = 300;

fn swept(seeds: u64, world: World, variants: Variants) -> Runs {
    let mut sum = Runs::default();
    for runs in sweep(seeds, |seed| {
        run(world, variants, seed * SCHEDULES..(seed + 1) * SCHEDULES)
    }) {
        sum.add(runs);
    }
    sum
}

#[test]
fn the_correct_core_holds() {
    let mut wrong = 0;
    for world in &WORLDS[6..] {
        let runs = swept(1000, *world, Variants::default());
        println!(
            "PROBE correct, {}: {} broken {:?}, first {:?}; {:?}",
            world.name,
            runs.broken.len(),
            runs.kinds(),
            runs.broken.first(),
            runs.tally
        );
        if let Some((number, _)) = runs.broken.first() {
            println!("{}", replay(*world, Variants::default(), *number));
        }
        wrong += runs.broken.len();
    }
    assert_eq!(wrong, 0);
}

#[test]
fn the_groups_go_on() {
    let mut wrong = 0;
    for world in &WORLDS[6..] {
        let mut sum = Ends::default();
        for one in sweep(300, |seed| {
            ends(
                *world,
                Variants::default(),
                seed * SCHEDULES..(seed + 1) * SCHEDULES,
            )
        }) {
            sum.went_on += one.went_on;
            sum.beyond += one.beyond;
            sum.wrong.extend(one.wrong);
        }
        println!(
            "PROBE ends, {}: {} went on, {} lost more, wrong {}, first {:?}",
            world.name,
            sum.went_on,
            sum.beyond,
            sum.wrong.len(),
            sum.wrong.first()
        );
        wrong += sum.wrong.len();
    }
    assert_eq!(wrong, 0);
}

#[test]
fn what_each_variant_does() {
    for variant in Variant::BUGS.iter().copied() {
        let set = Variants::of(&[variant]);
        for world in &WORLDS[6..] {
            let runs = swept(20, *world, set);
            println!(
                "PROBE {variant:?}, {}: {} broken {:?}, first {:?}",
                world.name,
                runs.broken.len(),
                runs.kinds(),
                runs.broken
                    .first()
                    .map(|(number, why)| (number, why.chars().take(200).collect::<String>())),
            );
        }
    }
}

/// The four variants of D-215 on as many schedules as the correct core had.
#[test]
fn what_the_lease_variants_do() {
    for variant in [
        Variant::LeaseOutlivesHandOver,
        Variant::HandOverMarkKept,
        Variant::PromiseForgottenAtStart,
        Variant::PromiseForgottenAtAnswer,
    ] {
        for world in &WORLDS[6..] {
            let runs = swept(1000, *world, Variants::of(&[variant]));
            println!(
                "PROBE {variant:?}, {}: {} broken {:?}, first {:?}",
                world.name,
                runs.broken.len(),
                runs.kinds(),
                runs.broken.first(),
            );
        }
    }
}
