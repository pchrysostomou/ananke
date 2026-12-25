//! Never committed: which runs fail, by what the check says.
use std::collections::BTreeMap;

use ananke_raft::core::{Variant, Variants};
use ananke_sim::quorum::{self, Half};
use ananke_sim::raft::Cluster;
use ananke_sim::{membership, sweep};

/// A verdict without its numbers.
fn kind(verdict: &str) -> String {
    let text = verdict.split_once(": ").map_or(verdict, |(_, rest)| rest);
    let mut out = String::new();
    for c in text.chars() {
        if c.is_ascii_digit() {
            if !out.ends_with('#') {
                out.push('#');
            }
        } else {
            out.push(c);
        }
    }
    out.chars().take(78).collect()
}

fn show(name: &str, rows: &[(u64, Option<String>)]) {
    let mut by: BTreeMap<String, u64> = BTreeMap::new();
    for (_, verdict) in rows {
        if let Some(why) = verdict {
            *by.entry(kind(why)).or_default() += 1;
        }
    }
    let of = |fails: bool| -> Vec<u64> {
        rows.iter().filter(|r| r.1.is_some() == fails).map(|r| r.0).collect()
    };
    let (failing, passing) = (of(true), of(false));
    println!("B|{name}|plant {:?}|{} runs|{} fail|{} pass", ananke_raft::trial::plant(), rows.len(), failing.len(), passing.len());
    for (why, count) in &by {
        println!("B|{name}|{count} x {why}");
    }
    if failing.len() <= 80 {
        println!("B|{name}|failing {failing:?}");
    }
    if passing.len() <= 80 {
        println!("B|{name}|passing {passing:?}");
    }
}

/// The membership scenario on the node: the uniform runs of 2,000 seeds.
#[test]
fn b_members() {
    let rows = sweep(2_000, |seed| {
        let report = membership::run_on(Cluster::Node, seed, Variants::correct());
        (seed, report.uniform(), report.check().err())
    });
    let rows: Vec<_> = rows.into_iter().filter(|r| r.1).map(|r| (r.0, r.2)).collect();
    show("members", &rows);
}

/// The open half of the quorum scenario over 1,000 seeds.
#[test]
fn b_open() {
    let rows = sweep(1_000, |seed| {
        let report = quorum::run(seed, Variant::Correct, Half::Open);
        (seed, report.check().err())
    });
    show("open", &rows);
}
