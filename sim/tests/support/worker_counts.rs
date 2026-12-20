//! Run the same measurement with a fresh process-wide seed pool each time.

pub const REPLAY: &str = "ANANKE_TEST_WORKER_REPLAY";

pub fn record(test: &str, workers: &str, prefix: &str) -> String {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--nocapture"])
        .env(REPLAY, "1")
        .env("ANANKE_RELEASED_SEEDS", "20")
        .env("RAYON_NUM_THREADS", workers)
        .output()
        .expect("the test binary can replay its measurement");
    let stderr = String::from_utf8(output.stderr).unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(output.status.success(), "{stdout}\n{stderr}");
    stderr
        .lines()
        .chain(stdout.lines())
        .find(|line| line.starts_with(prefix))
        .expect("the exact test printed its measurement")
        .to_owned()
}
