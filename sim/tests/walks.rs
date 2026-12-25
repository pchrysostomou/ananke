//! Temporary, never committed: every walk's report and its whole trace, as one digest.
use std::hash::Hasher as _;

#[test]
fn walks() {
    ananke_raft::forced::set(36);
    let lines = ananke_sim::sweep(3000, |seed| {
        let ended = ananke_sim::returning::walk(seed, ananke_sim::returning::Rules::CORRECT);
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        hash.write(format!("{ended:?}").as_bytes());
        format!("SAYS wcoll walk-trace {seed} {:016x} {}", hash.finish(), ended.trace.0)
    });
    println!("{}", lines.join("\n"));
}
