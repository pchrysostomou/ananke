//! Never committed: how long a client's write waits for its entry at the leader in the open half.
use ananke_raft::core::Variant;
use ananke_raft::trial;
use ananke_sim::quorum::{self, Disk, Half};
use ananke_sim::sweep;

#[derive(Clone)]
struct Row { seed: u64, fails: Option<String>, commits: bool, writes: usize, never: usize, waits: Vec<u128> }

fn row(seed: u64, disk: Disk) -> Row {
    trial::starts();
    let report = quorum::run_on(seed, Variant::Correct, Half::Open, disk);
    let fails = report.check().err();
    let Some(hold) = report.hold() else { return Row { seed, fails, commits: false, writes: 0, never: 0, waits: Vec::new() } };
    let end = hold.commit_after_install;
    let heard: Vec<_> = hold.writes.values().filter(|(at, _)| end.is_none_or(|end| *at <= end)).collect();
    Row { seed, fails, commits: end.is_some(), writes: heard.len(), never: heard.iter().filter(|(_, t)| t.is_none()).count(),
        waits: heard.iter().filter_map(|(at, t)| t.map(|t| t.duration_since(*at).as_nanos())).collect() }
}

fn writes(from: u64, count: u64, disk: Disk) {
    let rows = sweep(count, |n| row(from + n, disk));
    let name = format!("{disk:?}|{from}+{count}");
    println!("T|{name}|runs that fail {}|{:?}", rows.iter().filter(|r| r.fails.is_some()).count(), rows.iter().find_map(|r| r.fails.clone()).map(|w| w.chars().take(200).collect::<String>()));
    for commits in [true, false] {
        let of: Vec<&Row> = rows.iter().filter(|r| r.commits == commits).collect();
        if of.is_empty() { continue; }
        let mut waits: Vec<(u128, u64)> = of.iter().flat_map(|r| r.waits.iter().map(|w| (*w, r.seed))).collect();
        waits.sort_unstable_by(|a, b| b.cmp(a));
        let mut each: Vec<usize> = of.iter().map(|r| r.writes).collect(); each.sort_unstable();
        println!("W|{name}|commit {commits}|{} runs|{} writes, none in {} runs, median {} a run, most {}|never taken {} in {} runs, first {:?}|over 0 ns: {}|longest {:?}", of.len(),
            of.iter().map(|r| r.writes).sum::<usize>(), of.iter().filter(|r| r.writes == 0).count(), each[each.len() / 2], each[each.len() - 1],
            of.iter().map(|r| r.never).sum::<usize>(), of.iter().filter(|r| r.never > 0).count(), of.iter().find(|r| r.never > 0).map(|r| r.seed),
            waits.iter().filter(|w| w.0 > 0).count(), &waits[..waits.len().min(6)]);
    }
}
#[test] fn w0() { writes(0, 10_000, Disk::Instant); }
#[test] fn w1() { writes(10_000, 10_000, Disk::Instant); }
#[test] fn w2() { writes(20_000, 10_000, Disk::Instant); }
#[test] fn w3() { writes(30_000, 10_000, Disk::Instant); }
#[test] fn w4() { writes(40_000, 10_000, Disk::Instant); }
#[test] fn w5() { writes(50_000, 10_000, Disk::Instant); }
#[test] fn wd() { writes(0, 10_000, Disk::Sweep); }
