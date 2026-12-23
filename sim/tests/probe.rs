//! A probe that is not kept: how long a node's re-seed takes, over the seeds.
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_shard::variant::NodeVariants;
use ananke_sim::reseed_cut_short::{self, Crash};
use ananke_sim::{seeds, sweep};

#[test]
fn how_long_a_reseed_takes() {
    let rows = sweep(seeds(), |seed| {
        let crash = Crash { after: Duration::from_millis(400), cleared: false };
        let run = reseed_cut_short::run(seed, crash, NodeVariants::correct());
        let refused = run
            .records
            .iter()
            .position(|r| matches!(r.event, TraceEvent::RaftRefused { .. }))
            .expect("refused");
        let at = run.records[refused].at;
        let mut marks = Vec::new();
        let mut first_state = None;
        for r in &run.records[refused..] {
            match &r.event {
                TraceEvent::RaftReseeded { server: 3, .. } if marks.len() < 6 => {
                    marks.push(r.at.duration_since(at));
                }
                TraceEvent::RaftRecovered { server: 3, .. } if first_state.is_none() => {
                    first_state = Some(r.at.duration_since(at));
                }
                _ => {}
            }
        }
        (seed, marks, first_state, run.whole, run.check())
    });
    for (seed, marks, state, whole, check) in rows {
        println!("ROW {seed} marks {marks:?} restated {state:?} whole {whole} check {check:?}");
    }
}
