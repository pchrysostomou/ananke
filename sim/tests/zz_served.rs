//! Temporary, never committed: what stands between R's leader and the first answered write.
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::split::placeholder::run_lost_and_behind;
use ananke_sim::{seeds, sweep};

#[test]
fn story() {
    for seed in [0_u64, 1] {
        let run = run_lost_and_behind(seed, RangeVariants::correct());
        let since = &run.records[run.from..];
        let start = since[0].at;
        let served = run.served().expect("served");
        println!("T seed {seed}: x {} stays {} crashed {} right {} leaders {:?} served {served:?}", run.x, run.stays, run.crashed, run.right, run.leaders());
        let range = format!("range: {},", run.right);
        let mut lines = 0;
        for record in since {
            let after = record.at.duration_since(start);
            if after > served + Duration::from_millis(1) || lines > 70 {
                break;
            }
            let whole = format!("{:?}", record.event);
            if !(whole.contains(&range) || whole.contains(&format!("range: {} }}", run.right))) {
                continue;
            }
            if whole.starts_with("RaftPersisted") || whole.starts_with("Message") || whole.starts_with("RaftHeartbeat") {
                continue;
            }
            lines += 1;
            println!("T {after:?} n{} {}", record.node.map_or(0, |at| u64::from(at.get())), &whole[..whole.len().min(170)]);
        }
    }
}

/// Of each seed: the leader, x's replica, the first commit in the leader's term, the first write
/// proposed since, and the first answer.
#[test]
fn times() {
    let all = sweep(seeds(), |seed| {
        let run = run_lost_and_behind(seed, RangeVariants::correct());
        let since = &run.records[run.from..];
        let start = since[0].at;
        let leaders = run.leaders();
        let led = leaders.first().map(|led| led.2);
        let first = |of: &dyn Fn(&TraceEvent, u64) -> bool| {
            since
                .iter()
                .find(|record| of(&record.event, record.node.map_or(0, |at| u64::from(at.get()))))
                .map(|record| record.at.duration_since(start))
        };
        let right = run.right;
        let (x, stays, lost) = (run.x, run.stays, run.crashed);
        let made = |who: u64| first(&move |event, node| node == who && matches!(event, TraceEvent::RangeCreated { range, .. } if *range == right));
        let commit = first(&|event, node| node == stays && matches!(event, TraceEvent::RaftCommit { range, .. } if *range == right));
        let proposed = first(&|event, _| matches!(event, TraceEvent::RaftProposed { range, client: 1, .. } if *range == right));
        (seed, led, made(x), made(lost), commit, proposed, run.served(), leaders.len())
    });
    let spread = |what: &str, of: &dyn Fn(&(u64, Option<Duration>, Option<Duration>, Option<Duration>, Option<Duration>, Option<Duration>, Option<Duration>, usize)) -> Option<Duration>| {
        let mut found: Vec<(Duration, u64)> = all.iter().filter_map(|one| of(one).map(|at| (at, one.0))).collect();
        found.sort_unstable();
        let n = found.len();
        if n == 0 {
            println!("Q {what}: none");
            return;
        }
        println!("Q {what}: {n} of {}: least {:?}, median {:?}, 99 of 100 {:?}, most {:?}, {:?}", all.len(), found[0].0, found[n / 2].0, found[(n * 99 / 100).min(n - 1)].0, found[n - 1], found[n.saturating_sub(4)..].to_vec());
    };
    spread("leader", &|one| one.1);
    spread("x has R", &|one| one.2);
    spread("the lost store has R", &|one| one.3);
    spread("first commit of the leader", &|one| one.4);
    spread("first write proposed", &|one| one.5);
    spread("first write answered", &|one| one.6);
    spread("answered after the leader", &|one| one.6.zip(one.1).map(|(a, b)| a - b));
    spread("answered after x has R", &|one| one.6.zip(one.2).map(|(a, b)| a.saturating_sub(b)));
    println!("Q leaders: {:?}", all.iter().map(|one| one.7).fold(std::collections::BTreeMap::<usize, usize>::new(), |mut by, n| { *by.entry(n).or_default() += 1; by }));
    for one in all.iter().take(6) {
        println!("Q {one:?}");
    }
}
