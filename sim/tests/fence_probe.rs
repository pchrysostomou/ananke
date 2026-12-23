//! Temporary, never committed: the fence behind a rebuilt store that a change brings in.
use ananke_env::TraceEvent;
use ananke_env::sim::TraceRecord;
use ananke_raft::core::HELD;
use ananke_shard::range_variant::RangeVariants;
use ananke_sim::collection::{self, Back, Mark, Shape};
use ananke_sim::{seeds, sweep};

fn ms(record: &TraceRecord, from: &TraceRecord) -> f64 {
    record.at.duration_since(from.at).as_micros() as f64 / 1000.0
}

#[test]
fn fences_of_the_ranges_that_come_back() {
    for how in [Back::StoreLost, Back::SplitAgain] {
        let shape = Shape::Back(how);
        let lines = sweep(seeds(), |seed| {
            HELD.with(|held| held.borrow_mut().clear());
            let report = collection::run(seed, shape, RangeVariants::correct());
            let held = HELD.with(|held| held.borrow().clone());
            let (range, n) = (report.range, report.asker);
            let from = report.at(Mark::Added);
            let added = &report.records[from];
            let mut said = String::new();
            let mut fence = None;
            for record in &report.records[from..] {
                match &record.event {
                    TraceEvent::RangeCreated { range: r, .. } if *r == range => {
                        said += &format!(" created@{:.1}", ms(record, added));
                    }
                    TraceEvent::RaftFenced {
                        range: r,
                        follower,
                        index,
                        server,
                        ..
                    } if *r == range && *follower == n => {
                        fence = Some((*server, *index));
                        said += &format!(" fenced@{:.1}(s{server},i{index})", ms(record, added));
                    }
                    TraceEvent::RaftCommit {
                        server,
                        range: r,
                        index,
                        ..
                    } if *r == range => {
                        if let Some((leader, at)) = fence
                            && *server == leader
                            && *index >= at
                        {
                            said += &format!(" committed@{:.1}", ms(record, added));
                            fence = None;
                        }
                    }
                    TraceEvent::RaftLearnerRound {
                        range: r,
                        learner,
                        ticks,
                        caught_up,
                        ..
                    } if *r == range && *learner == n => {
                        said += &format!(" round@{:.1}({ticks}t,{caught_up})", ms(record, added));
                    }
                    TraceEvent::RaftConfig {
                        server,
                        range: r,
                        joint: true,
                        new,
                        ..
                    } if *r == range && *server == report.leader && new.contains(&n) => {
                        said += &format!(" joint@{:.1}", ms(record, added));
                    }
                    TraceEvent::RaftReseedSettled {
                        server, range: r, ..
                    } if *r == range && *server == n => {
                        said += &format!(" settled@{:.1}", ms(record, added));
                    }
                    _ => {}
                }
            }
            let held: Vec<_> = held.iter().filter(|h| (h.0, h.1) == (range, n)).collect();
            format!("FENCE {} {seed} held {}{said}", shape_name(how), held.len())
        });
        println!("{}", lines.join("\n"));
    }
}

fn shape_name(how: Back) -> &'static str {
    match how {
        Back::StoreLost => "store-lost",
        _ => "split-again",
    }
}
