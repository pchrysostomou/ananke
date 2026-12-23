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

use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::collection;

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

#[test]
fn zz_born() {
    for shape in collection::Shape::ALL {
        if !matches!(shape.name(), "collection-created-late" | "collection-led-out") {
            continue;
        }
        for seed in 0..3 {
            let report = collection::run(seed, shape, RangeVariants::correct());
            dump(&format!("{}-{seed}", shape.name()), &report.records, Ok(()));
        }
    }
}
