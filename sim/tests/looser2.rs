//! Never committed: every seed that fails, and what an install that loses a key is named by.
use ananke_raft::apply::user_key;
use ananke_raft::core::{Variant, Variants};
use ananke_raft::trial;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;
use ananke_sim::{install, reseed, shard, sweep};
use std::collections::BTreeMap;

fn var(name: &str, or: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| or.to_owned())
}

fn plants() -> Vec<(u64, u64)> {
    let one = |p: &str| {
        let (kind, arg) = p.split_once(':').expect("kind:argument");
        (kind.parse().unwrap(), arg.parse().unwrap())
    };
    var("LOOSER_PLANTS", "0:0").split(',').map(one).collect()
}

fn core() -> Variants {
    match var("LOOSER_CORE", "correct").as_str() {
        "ignores" => Variants::of(&[Variant::IgnoreIncarnation]),
        _ => Variants::correct(),
    }
}

fn kind(verdict: &str) -> String {
    let text = verdict.split_once(": ").map_or(verdict, |(_, rest)| rest);
    let mut out = String::new();
    for c in text.chars() {
        if !c.is_ascii_digit() {
            out.push(c);
        } else if !out.ends_with('#') {
            out.push('#');
        }
    }
    out.chars().take(110).collect()
}

fn tell(what: &str, plant: (u64, u64), found: &[(u64, u64, Result<(), String>)]) {
    let acted = found.iter().filter(|f| f.1 > 0).count();
    println!("Q|{what}|{}:{}|{} runs, the plant acted in {acted}", plant.0, plant.1, found.len());
    let mut by: BTreeMap<String, Vec<u64>> = BTreeMap::new();
    for (seed, acts, verdict) in found {
        match verdict {
            Err(why) => by.entry(kind(why)).or_default().push(*seed),
            Ok(()) if *acts > 0 => by.entry("ACTED AND PASSES".to_owned()).or_default().push(*seed),
            Ok(()) => {}
        }
    }
    for (why, seeds) in by {
        println!("Q|{what}|{}:{}|{} x {why}|{seeds:?}", plant.0, plant.1, seeds.len());
    }
}

#[test]
fn e_seeds() {
    let seeds: u64 = var("LOOSER_SEEDS", "20").parse().unwrap();
    for plant in plants() {
        trial::set(plant.0, plant.1);
        let found = sweep(seeds, |seed| {
            trial::start_run();
            let report = shard::run_of(seed, core(), NodeVariants::correct(), RangeVariants::correct());
            (seed, trial::run_acts(), report.check())
        });
        tell("sharded", plant, &found);
        println!("Q|sharded|{}:{}|a voter's split made no right half: it held one or a part of one, or had left it: {:?}", plant.0, plant.1, trial::notes());
    }
}

#[test]
fn f_installs() {
    let seeds: u64 = var("LOOSER_SEEDS", "20").parse().unwrap();
    trial::set(0, 0);
    for plant in plants() {
        ananke_storage::trial::set(plant.0, plant.1, &user_key(&[]));
        for what in ["install", "reseed", "sharded"] {
            let found = sweep(seeds, |seed| {
                ananke_storage::trial::start_run();
                let (core, node) = (Variants::correct(), NodeVariants::correct());
                let verdict = match what {
                    "install" => install::run(seed, core, node).check(),
                    "reseed" => reseed::run(seed, core, node).check(),
                    _ => shard::run_of(seed, core, node, RangeVariants::correct()).check(),
                };
                (seed, ananke_storage::trial::run_acts(), verdict)
            });
            tell(what, plant, &found);
        }
    }
}
