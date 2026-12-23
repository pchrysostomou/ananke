//! Replay the measurement in a fresh worker pool. The released sweep always uses
//! seeds 0–19. The caller exercises ties outside that sample with directed reports.

pub const REPLAY: &str = "ANANKE_TEST_WORKER_REPLAY";

pub fn records(test: &str, workers: &str, prefix: &str) -> Vec<String> {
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
    let records: Vec<_> = stderr
        .lines()
        .chain(stdout.lines())
        .filter(|line| line.starts_with(prefix))
        .map(str::to_owned)
        .collect();
    assert!(!records.is_empty(), "{test} printed no {prefix:?} records");
    records
}
