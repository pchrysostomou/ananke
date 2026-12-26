//! Temporary, never committed: what is red on a slow disk, and what an office of R does once its take is written.
use ananke_env::TraceEvent;
use ananke_sim::split::placeholder::{Stood, run_slow_take};
use ananke_sim::{seeds, sweep};
use std::collections::BTreeMap;
use std::time::Duration;

/// Of each office after the first take: how long until it opened a stream, and until it lost its majority.
fn offices(run: &Stood) -> Vec<(Option<Duration>, Option<Duration>)> {
    let start = run.records[run.from].at;
    let Some(written) = run.takes().first().map(|take| take.1) else { return Vec::new() };
    let mut out: Vec<(Option<Duration>, Option<Duration>)> = Vec::new();
    let mut began = None;
    for record in &run.records[run.from..] {
        let at = record.at.duration_since(start);
        match &record.event {
            TraceEvent::RaftLeader { server, range, .. } if (*server, *range) == (run.stays, run.right) && at > written => {
                began = Some(at);
                out.push((None, None));
            }
            TraceEvent::RaftSnapshotStreams { server, range, .. } if (*server, *range) == (run.stays, run.right) => {
                if let (Some(began), Some(last)) = (began, out.last_mut()) { last.0.get_or_insert(at - began); }
            }
            TraceEvent::RaftQuorumLost { server, range, .. } if (*server, *range) == (run.stays, run.right) => {
                if let (Some(began), Some(last)) = (began, out.last_mut()) { last.1.get_or_insert(at - began); }
            }
            _ => {}
        }
    }
    out
}

#[test]
fn a_reds() {
    println!();
    for each in [5, 10, 20] {
        let all = sweep(seeds(), |seed| {
            let run = run_slow_take(seed, Duration::from_millis(each));
            (seed, run.check().err(), run.is_behind().err(), run.served().is_some(), offices(&run))
        });
        let mut by = BTreeMap::<(&str, String), Vec<u64>>::new();
        for one in &all {
            for (what, why) in [("CHECK", &one.1), ("premise", &one.2)] {
                if let Some(why) = why {
                    let plain: String = why.split_once(": ").map_or(why.as_str(), |two| two.1).chars().map(|c| if c.is_ascii_digit() { '#' } else { c }).collect();
                    by.entry((what, plain.chars().take(170).collect())).or_default().push(one.0);
                }
            }
        }
        println!("T disk {each} ms: {} seeds, checks red {}, premise red {}, answered {}", all.len(), all.iter().filter(|one| one.1.is_some()).count(), all.iter().filter(|one| one.2.is_some()).count(), all.iter().filter(|one| one.3).count());
        for ((what, why), on) in &by {
            println!("T   {what} on {} seeds {:?}: {why}", on.len(), &on[..on.len().min(4)]);
        }
        let after: Vec<_> = all.iter().flat_map(|one| one.4.iter().copied()).collect();
        let spread = |mut of: Vec<Duration>| { of.sort_unstable(); (of.first().copied(), of.get(of.len() / 2).copied(), of.last().copied()) };
        println!("T   offices after the first take {}, that opened a stream {}; to the stream {:?}; to the lost majority {:?}", after.len(), after.iter().filter(|one| one.0.is_some()).count(), spread(after.iter().filter_map(|one| one.0).collect()), spread(after.iter().filter_map(|one| one.1).collect()));
    }
}

/// All that is said of R in the first whole office after the take, on one seed.
#[test]
fn b_story() {
    println!();
    let run = run_slow_take(0, Duration::from_millis(10));
    let start = run.records[run.from].at;
    let written = run.takes().first().expect("a take").1;
    let after: Vec<_> = run.leaders().into_iter().filter(|led| led.2 > written).collect();
    println!("V seed 0 at 10 ms: x {} stays {} lost {}, takes {:?}, the offices after the first take {:?}", run.x, run.stays, run.crashed, run.takes(), after.iter().take(3).collect::<Vec<_>>());
    let range = format!("range: {},", run.right);
    for record in &run.records[run.from..] {
        let at = record.at.duration_since(start);
        if at < after[0].2 || at > after[1].2 { continue; }
        let whole = format!("{:?}", record.event);
        if whole.contains(&range) {
            println!("V {at:?} n{} {}", record.node.map_or(0, |at| u64::from(at.get())), &whole[..whole.len().min(120)]);
        }
    }
}
