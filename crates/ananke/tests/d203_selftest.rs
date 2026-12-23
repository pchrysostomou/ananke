//! Trial only, never merged (D-203): runs the self-test of the two scripts, with stand-ins
//! for cargo and gh, under the shell of the machine that runs it.

use std::process::Command;

fn selftest(extra: &[&str]) {
    let root = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
    let status = Command::new("python3")
        .args(["-I", "selftest/selftest.py", "selftest"])
        .args(extra)
        .current_dir(root)
        .status()
        .expect("python3 runs");
    assert!(status.success(), "the self-test ended with {status}");
}

#[test]
fn every_outcome_and_every_refusal() {
    selftest(&[]);
}

#[test]
fn every_rule_planted_out_is_noticed() {
    selftest(&["--mutants", "4"]);
}
