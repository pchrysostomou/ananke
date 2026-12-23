//! The second look's own probe of D-198. It is on a trial branch only and never merges.
#![allow(clippy::all, clippy::disallowed_methods, clippy::disallowed_types)]

use std::panic::{AssertUnwindSafe, catch_unwind};

use ananke_env::sim::{Sim, SimConfig, catch_sim_panic};

fn tiny(seed: u64) -> Sim {
    let mut sim = Sim::new(SimConfig::new(seed));
    sim.add_node();
    sim
}

fn left_by(run: impl FnOnce()) -> (String, Option<(u64, bool)>) {
    let failure = catch_sim_panic(AssertUnwindSafe(run)).unwrap_err();
    let text = failure.payload.downcast_ref::<&str>().unwrap().to_string();
    (text, failure.trace.map(|trace| (trace.seed(), trace.partial())))
}

/// A handled panic, with no outer simulator alive, and then a panic of the closure's own.
#[test]
fn a_handled_panic_then_the_closures_own() {
    let left = left_by(|| {
        let handled = catch_unwind(|| {
            let _sim = tiny(2);
            panic!("handled by the closure");
        });
        assert!(handled.is_err());
        panic!("the closure's own, later");
    });
    println!("HANDLED THEN OWN {left:?}");
}

/// The same with a finished simulation between the two.
#[test]
fn a_handled_panic_then_a_finished_simulation_then_the_closures_own() {
    let left = left_by(|| {
        let handled = catch_unwind(|| {
            let _sim = tiny(2);
            panic!("handled by the closure");
        });
        assert!(handled.is_err());
        drop(tiny(3));
        panic!("the closure's own, later");
    });
    println!("HANDLED THEN FINISHED THEN OWN {left:?}");
}

/// The engine sweep's shape: the closure looks at the payload and lets another one go on.
#[test]
fn a_handled_panic_that_is_resumed() {
    let left = left_by(|| {
        let handled = catch_unwind(|| {
            let _sim = tiny(2);
            panic!("not the assertion the sweep waits for");
        });
        std::panic::resume_unwind(handled.unwrap_err());
    });
    println!("RESUMED {left:?}");
}
