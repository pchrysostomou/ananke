//! Trial only, never merged (D-203): runs the runner's shellcheck on the two scripts.

use std::process::Command;

#[test]
fn shellcheck_finds_nothing() {
    let status = Command::new("shellcheck")
        .args(["--version"])
        .status()
        .expect("shellcheck runs");
    assert!(status.success());
    let status = Command::new("shellcheck")
        .args([
            "-x",
            "selftest/scripts/plant.sh",
            "selftest/scripts/plants-dispatch.sh",
        ])
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .status()
        .expect("shellcheck runs");
    assert!(status.success(), "shellcheck ended with {status}");
}
