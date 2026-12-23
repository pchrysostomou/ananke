//! Not committed: the records of the runs the pins of D-166's merge read, one line each, so
//! that the same file run on two trees shows the first record in which a run parts.
//!
//! Each test runs one group. Each run prints a header, and its lines through
//! `xz -9e | base64`, between two markers.
//!
//! A message's payload is written as its length, a hash and its first bytes, so that a changed
//! encoding and a changed schedule can be told apart.

use std::fmt::Write as _;
use std::io::Write as _;
use std::process::{Command, Stdio};
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::{Variant, Variants};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use ananke_shard::variant::{NodeVariant, NodeVariants};
use ananke_sim::raft::{self, Cluster};
use ananke_sim::{membership, shard};

fn fnv(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

fn line(record: &TraceRecord) -> String {
    let mut out = String::new();
    let node = record.node.map_or(0, |node| node.get());
    write!(out, "{:?}", record.at).unwrap();
    if record.decided != record.at {
        write!(out, " decided {:?}", record.decided).unwrap();
    }
    write!(out, " n{node} ").unwrap();
    if let TraceEvent::MessageSent {
        id,
        from,
        to,
        payload,
    } = &record.event
    {
        let head: String = payload.iter().take(40).fold(String::new(), |mut s, b| {
            write!(s, "{b:02x}").unwrap();
            s
        });
        write!(
            out,
            "MessageSent {id:?} {from} -> {to} len {} hash {:016x} head {head}",
            payload.len(),
            fnv(payload)
        )
        .unwrap();
    } else {
        write!(out, "{:?}", record.event).unwrap();
    }
    out
}

fn dump(name: &str, records: &[TraceRecord], verdict: Result<(), String>) {
    let verdict = verdict.map_or_else(|why| why.lines().next().unwrap_or("").to_owned(), |()| "Ok".to_owned());
    let verdict: String = verdict.chars().take(300).collect();
    let text: String = records.iter().fold(String::new(), |mut s, record| {
        s.push_str(&line(record).replace('\n', "\\n"));
        s.push('\n');
        s
    });
    println!(
        "PARTING {name} records {} bytes {} hash {:016x} verdict {verdict}",
        records.len(),
        text.len(),
        fnv(text.as_bytes())
    );
    let mut child = Command::new("sh")
        .args(["-c", "xz -9e -T1 | base64 -w 4000"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("xz");
    let mut stdin = child.stdin.take().expect("a pipe");
    let writer = std::thread::spawn(move || stdin.write_all(text.as_bytes()).expect("written"));
    let packed = child.wait_with_output().expect("packed");
    writer.join().expect("the writer");
    assert!(packed.status.success());
    println!("PARTING-BEGIN {name}");
    print!("{}", String::from_utf8(packed.stdout).expect("base64"));
    println!("PARTING-END {name}");
}

fn node_run(
    seed: u64,
    change: impl FnOnce(&mut raft::Schedule),
    variants: impl Into<Variants>,
    nodes: NodeVariants,
    ranges: RangeVariants,
) -> raft::Report {
    let mut schedule = raft::Schedule::draw_on_the_node(seed);
    change(&mut schedule);
    raft::run_on(Cluster::Node, seed, schedule, variants, nodes, ranges)
}

fn quiet(micros: u64) -> impl FnOnce(&mut raft::Schedule) {
    move |schedule| {
        assert_eq!(schedule.gaps[3], Duration::from_millis(608));
        schedule.gaps[3] = Duration::from_micros(micros);
    }
}

fn runs_of(group: &str) {
    let correct = NodeVariants::correct;
    let whole = RangeVariants::correct;
    let overlaps = || RangeVariants::of(&[RangeVariant::SnapshotOverlapsReplica]);
    let node = |name: &str, report: raft::Report| dump(name, &report.records, report.check());
    match group {
        "small" => node("n2", node_run(2, |_| {}, Variants::correct(), correct(), whole())),
        "gate522a" => {
            node("n522v-drawn", node_run(522, |_| {}, Variants::correct(), correct(), overlaps()));
            node(
                "n522v-1500",
                node_run(522, quiet(1_500), Variants::correct(), correct(), overlaps()),
            );
        }
        "gate522b" => {
            node(
                "n522v-15000",
                node_run(522, quiet(15_000), Variants::correct(), correct(), overlaps()),
            );
            node(
                "n522c-1500",
                node_run(522, quiet(1_500), Variants::correct(), correct(), whole()),
            );
        }
        "gate522f" => {
            let found = || correct().with(NodeVariant::UnheldLocalDropped);
            node(
                "n522vf-drawn",
                node_run(522, |_| {}, Variants::correct(), found(), overlaps()),
            );
            node(
                "n522vf-15000",
                node_run(522, quiet(15_000), Variants::correct(), found(), overlaps()),
            );
        }
        "wedge" => {
            for seed in [204, 8] {
                node(
                    &format!("n{seed}v"),
                    node_run(seed, |_| {}, Variant::SharedSnapshotDir, correct(), whole()),
                );
            }
            node(
                "n8v-100ms",
                node_run(
                    8,
                    |schedule| {
                        *schedule.gaps.last_mut().expect("a gap") = Duration::from_millis(100);
                    },
                    Variant::SharedSnapshotDir,
                    correct(),
                    whole(),
                ),
            );
        }
        "membership" => {
            for seed in [1969, 1972, 1973] {
                let report = membership::run_on_node(
                    Cluster::Node,
                    seed,
                    Variants::default(),
                    correct(),
                    whole(),
                );
                dump(&format!("m{seed}"), &report.records, report.check());
            }
        }
        "ties" => {
            for seed in [2, 3] {
                node(
                    &format!("n{seed}"),
                    node_run(seed, |_| {}, Variants::correct(), correct(), whole()),
                );
            }
        }
        "meta" => {
            for seed in [12, 20, 30] {
                node(
                    &format!("n{seed}m"),
                    node_run(
                        seed,
                        |_| {},
                        Variants::correct(),
                        correct(),
                        RangeVariants::of(&[RangeVariant::MetaOverwritesByArrival]),
                    ),
                );
            }
        }
        "shard" => {
            let mut schedule = shard::Schedule::draw(1137);
            let before_last = schedule.gaps.len() - 2;
            schedule.gaps[before_last] += Duration::from_millis(100);
            let report = shard::run_with(
                1137,
                schedule,
                Variants::correct(),
                correct().with(NodeVariant::UnheldLocalDropped),
                whole(),
            );
            dump("s1137f", report.records(), report.check());
        }
        other => panic!("no group {other}"),
    }
}

#[test]
fn zz_small() {
    runs_of("small");
}

#[test]
fn zz_gate522a() {
    runs_of("gate522a");
}

#[test]
fn zz_gate522b() {
    runs_of("gate522b");
}

#[test]
fn zz_gate522f() {
    runs_of("gate522f");
}

#[test]
fn zz_wedge() {
    runs_of("wedge");
}

#[test]
fn zz_membership() {
    runs_of("membership");
}

#[test]
fn zz_ties() {
    runs_of("ties");
}

#[test]
fn zz_meta() {
    runs_of("meta");
}

#[test]
fn zz_shard() {
    runs_of("shard");
}
