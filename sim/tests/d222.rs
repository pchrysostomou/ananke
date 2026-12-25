//! Never committed: the two repairs of D-222 over many seeds.
use std::collections::BTreeMap;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::quorum::{self, Half};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep};

fn open(from: u64, count: u64) {
    let rows = sweep(count, |step| {
        let seed = from + step;
        let report = quorum::run(seed, Variant::Correct, Half::Open);
        let hold = report.hold().expect("a hold");
        let (cut, _) = report.cut.expect("a cut");
        let commit = hold
            .commit_after_install
            .map(|at| at.duration_since(cut).as_secs_f64() * 1e3);
        (seed, report.check().err(), hold.installs, commit)
    });
    let mut by: BTreeMap<usize, Vec<f64>> = BTreeMap::new();
    for (seed, verdict, installs, commit) in &rows {
        by.entry(installs.len()).or_default().push(commit.unwrap_or(f64::NAN));
        if let Some(why) = verdict {
            println!("FAILS|{seed}|{why:.300}");
        }
        if installs.len() > 2 {
            println!("MANY|{seed}|{installs:?}|{commit:?}");
        }
    }
    for (installs, mut all) in by {
        all.sort_by(f64::total_cmp);
        println!("BY|{from}|installs {installs}|{} runs|median {:.0}|last {:.0}", all.len(), all[all.len() / 2], all[all.len() - 1]);
    }
    let failed = rows.iter().filter(|r| r.1.is_some()).count();
    println!("DONE|{from}|{} runs, {failed} fail", rows.len());
    assert_eq!(failed, 0);
}

#[test]
fn d222_open_0() {
    open(0, 2_500);
}

#[test]
fn d222_open_1() {
    open(2_500, 2_500);
}

#[test]
fn d222_open_2() {
    open(5_000, 2_500);
}

#[test]
fn d222_open_3() {
    open(7_500, 2_500);
}

/// With a plant that drops every client write that range 5 receives from 3.0 s of the node's own
/// clock on: which runs does the clause see?
#[test]
fn d222_wedge() {
    let rows = sweep(2_500, |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        (
            seed,
            report.uniform(),
            report.write_asked_after_heal_of(5),
            report.time_to_write_after_heal_of(5).is_some(),
            report.write_heard_after_heal_of(5),
            report.check().err(),
        )
    });
    let uniform: Vec<_> = rows.iter().filter(|r| r.1).collect();
    let wedged: Vec<_> = uniform.iter().filter(|r| r.2 && !r.3).collect();
    let heard = wedged.iter().filter(|r| r.4).count();
    let original = wedged
        .iter()
        .filter(|r| r.5.as_ref().is_some_and(|v| v.contains("no client write of range 5 completed after the last heal")))
        .count();
    let failing = wedged.iter().filter(|r| r.5.is_some()).count();
    println!(
        "WEDGE|{} uniform runs|{} asked for a write of range 5 and completed none|{heard} of them heard one|{failing} fail|{original} by the clause|{} not asked|{} completed one",
        uniform.len(),
        wedged.len(),
        uniform.iter().filter(|r| !r.2).count(),
        uniform.iter().filter(|r| r.3).count(),
    );
    for r in wedged.iter().filter(|r| !r.5.as_ref().is_some_and(|v| v.contains("no client write of range 5 completed after the last heal"))) {
        println!("OTHER|seed {}|heard {}|{:?}", r.0, r.4, r.5);
    }
}
