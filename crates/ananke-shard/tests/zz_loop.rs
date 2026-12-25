//! The plants of the trial, one after another in one build directory.
#![allow(missing_docs, clippy::all)]
fn part(n: u32) {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    let status = std::process::Command::new("bash").args(["scripts/zz_loop.sh", &n.to_string(), "3"]).current_dir(root).status().unwrap();
    assert!(status.success());
}
#[test]
fn part_0() { part(0); }
#[test]
fn part_1() { part(1); }
#[test]
fn part_2() { part(2); }
