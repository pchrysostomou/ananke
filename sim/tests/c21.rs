//! Never committed: how often a stream answers with a file that its sender does not have, on the correct one-group server.
use ananke_raft::core::Variants;
use ananke_raft::snapshot::trial;
use ananke_sim::{raft, seeds, sweep};

fn ms(nanos: u64) -> f64 {
    nanos as f64 / 1e6
}

fn count(name: &str, from: u64) {
    let runs = sweep(seeds() * 5, |step| {
        trial::UNKNOWN.with(|all| all.borrow_mut().clear());
        let run = raft::run(from + step, Variants::correct());
        let verdict = run.check().err();
        let end = run.records.last().map_or(0, |last| last.at.as_nanos());
        let all = trial::UNKNOWN.with(|all| all.borrow().clone());
        (from + step, verdict, end, run.last_heal.as_nanos(), all)
    });
    let mut stuck: Vec<(f64, String)> = Vec::new();
    let (mut any, mut nine, mut fail) = (0, 0, 0);
    for (seed, verdict, end, heal, all) in &runs {
        fail += usize::from(verdict.is_some());
        any += usize::from(!all.is_empty());
        nine += usize::from(all.iter().any(|one| one.5 >= 9));
        for one in all {
            stuck.push((ms(one.4 - one.3), format!("seed {seed}: s{} to s{} at {}: {} answers, {:.0}..{:.0} ms, heal {:.0}, end {:.0}, run {}", one.0, one.1, one.2, one.5, ms(one.3), ms(one.4), ms(*heal), ms(*end), verdict.as_deref().unwrap_or("ok").chars().take(90).collect::<String>())));
        }
    }
    stuck.sort_by(|a, b| b.0.total_cmp(&a.0));
    println!("UNKNOWN|{name}|{} runs, {fail} fail|{any} with such an answer, {nine} with nine or more|over 500 ms: {}, over 1000: {}, over 2000: {}", runs.len(),
        stuck.iter().filter(|s| s.0 > 500.0).count(), stuck.iter().filter(|s| s.0 > 1000.0).count(), stuck.iter().filter(|s| s.0 > 2000.0).count());
    for (long, what) in stuck.iter().take(8) {
        println!("STUCK|{name}|{long:.0} ms|{what}");
    }
}

#[test]
fn w_plain_0() {
    count("one group 0", 0);
}
#[test]
fn w_plain_1() {
    count("one group 1", seeds() * 5);
}
