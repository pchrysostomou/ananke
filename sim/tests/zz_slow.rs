//! Temporary, never committed: how the take of R and its offices grow with the disk of the node that is left.
use ananke_sim::split::placeholder::run_slow_take;
use ananke_sim::{seeds, sweep};
use std::collections::BTreeMap;
use std::time::Duration;

#[test]
fn a_disks() {
    for each in [5, 10, 20, 30, 40, 60] {
        let all = sweep(seeds(), |seed| {
            let run = run_slow_take(seed, Duration::from_millis(each));
            let (takes, copied) = (run.takes(), run.copied());
            let first = takes.first().copied();
            let within = first.map_or(0, |(from, to)| run.leaders().iter().filter(|led| led.2 > from && led.2 < to).count());
            let before = copied.map_or(takes.len(), |at| takes.iter().filter(|take| take.0 < at).count());
            (seed, run.check().err().or(run.is_behind().err()), first, within, before, run.offices(), run.served(), copied, run.leaders().first().map(|led| led.2))
        });
        let spread = |mut of: Vec<Duration>| { of.sort_unstable(); (of.first().copied(), of.get(of.len() / 2).copied(), of.last().copied(), of.len()) };
        let count = |of: Vec<usize>| { let mut by = BTreeMap::<usize, usize>::new(); for one in of { *by.entry(one).or_default() += 1; } by };
        println!("S disk {each} ms: {} seeds, red {}", all.len(), all.iter().filter(|one| one.1.is_some()).count());
        println!("S   first take lasted {:?}", spread(all.iter().filter_map(|one| one.2.map(|take| take.1 - take.0)).collect()));
        println!("S   offices begun in it {:?}; takes begun before the second copy {:?}; offices before the answer {:?}", count(all.iter().map(|one| one.3).collect()), count(all.iter().map(|one| one.4).collect()), count(all.iter().map(|one| one.5).collect()));
        println!("S   first leader {:?}; answered {:?}", spread(all.iter().filter_map(|one| one.8).collect()), spread(all.iter().filter_map(|one| one.6).collect()));
        for one in all.iter().filter(|one| one.1.is_some() || one.6.is_none()).take(2) {
            let line = format!("{one:?}");
            println!("S   {}", &line[..line.len().min(300)]);
        }
    }
}
