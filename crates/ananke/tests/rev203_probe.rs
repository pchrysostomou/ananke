//! The review's probes of the two scripts of D-203. Never merged.
use std::path::Path;
use std::process::Command;

fn python(args: &[&str]) {
    let top = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let status = Command::new("python3")
        .arg("-I")
        .args(args)
        .current_dir(top)
        .status()
        .expect("python3");
    assert!(status.success(), "{args:?}: {status}");
}

#[test]
fn plant_sh_with_stand_ins() {
    python(&["rev203/probe.py", "scripts"]);
}

#[test]
fn what_gh_gets_is_what_the_manifest_holds() {
    let top = std::fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap();
    let script = top.join("scripts/plants-dispatch.sh");
    let bin = top.join("rev203/bin");
    python(&["rev203/fuzz.py", script.to_str().unwrap(), bin.to_str().unwrap(), "400"]);
}

#[test]
fn a_disk_that_is_really_full() {
    python(&["rev203/full.py", "scripts", "rev203/old"]);
}

#[test]
fn the_self_test_notices_the_reviews_changes() {
    python(&["rev203/mutants.py", ".", "--mutants", "4"]);
}
