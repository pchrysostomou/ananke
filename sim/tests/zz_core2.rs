//! Temporary, never committed: why a leader's own log begins behind a snapshot that it streamed.
use ananke_raft::core::Variants;
use ananke_sim::{membership, sweep};
use std::sync::atomic::Ordering::Relaxed;

fn why(from: u64, count: u64) {
    sweep(count, |at| {
        ananke_env::SEED.set(from + at);
        let _ = membership::run(from + at, Variants::correct());
    });
    println!("B {count} seeds from {from}: streams begun {}, installs heard by their leader {}", ananke_env::STREAMS.load(Relaxed), ananke_env::HEARD.load(Relaxed));
}

#[test]
fn why_0() {
    why(0, 10_000);
}

#[test]
fn why_2() {
    why(20_000, 10_000);
}
