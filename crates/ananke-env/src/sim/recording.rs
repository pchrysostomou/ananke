//! Capturing the last simulation reached by a harness invocation (D-198).

use std::any::Any;
use std::cell::RefCell;
use std::panic::{UnwindSafe, catch_unwind};

use std::sync::Arc;

use super::{RunHeader, Shared, State, Trace};
use crate::moirae::{Decoder, Export};

/// A simulation interrupted by an unwind, or the last completed run before the panic.
pub struct PanicTrace {
    header: RunHeader,
    records: Trace,
    decoder: &'static Decoder,
    partial: bool,
}

impl PanicTrace {
    /// The simulator's seed, which may differ from the sweep input.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.header.config.seed
    }

    /// Whether this simulation was still running when it unwound.
    #[must_use]
    pub fn partial(&self) -> bool {
        self.partial
    }

    /// Exports the captured prefix using the scenario's decoder.
    ///
    /// # Errors
    ///
    /// Returns the same format errors as [`RunHeader::to_moirae`].
    pub fn jsonl(&self) -> Result<String, moirae_trace::Error> {
        self.header
            .to_moirae(&self.records, &Export::new(self.decoder))
    }
}

/// A panic that escaped the closure passed to [`catch_sim_panic`].
pub struct SimulationPanic {
    /// The original payload, suitable for `resume_unwind`.
    pub payload: Box<dyn Any + Send>,
    /// The captured simulation, absent when the closure started none.
    pub trace: Option<Box<PanicTrace>>,
}

struct Live {
    source: Arc<Shared>,
    decoder: &'static Decoder,
}

impl Live {
    fn left(&self, header: RunHeader, records: Trace, partial: bool) -> Box<PanicTrace> {
        Box::new(PanicTrace {
            header,
            records,
            decoder: self.decoder,
            partial,
        })
    }
}

#[derive(Default)]
struct Capture {
    active: Vec<Live>,
    last: Option<Box<PanicTrace>>,
}

impl Capture {
    fn interrupted(mut self) -> Option<Box<PanicTrace>> {
        if self.last.as_ref().is_some_and(|last| last.partial) {
            return self.last;
        }
        // A closure can hand the simulator to another owner before it panics.
        if let Some(live) = self.active.pop() {
            // That owner may run it on, so this one trace is copied.
            let state = live.source.lock();
            let records = Trace::from(state.trace.clone());
            return Some(live.left(RunHeader::from_state(&state), records, true));
        }
        self.last
    }
}

thread_local! {
    static CAPTURE: RefCell<Option<Capture>> = const { RefCell::new(None) };
}

/// Runs a closure and retains its latest simulator recording only if it panics.
/// Nested invocations have independent recordings. If the closure handles a
/// simulator's panic and later panics itself, the recording is still the handled
/// simulator's, unless another one has started or finished since.
///
/// # Errors
///
/// Returns the escaping payload and any available trace.
pub fn catch_sim_panic<T>(run: impl FnOnce() -> T + UnwindSafe) -> Result<T, SimulationPanic> {
    let previous = CAPTURE.replace(Some(Capture::default()));
    let result = catch_unwind(run);
    let current = CAPTURE.replace(previous);
    result.map_err(|payload| SimulationPanic {
        payload,
        trace: current.and_then(Capture::interrupted),
    })
}

pub(super) fn started(source: &Arc<Shared>, decoder: &'static Decoder) {
    CAPTURE.with_borrow_mut(|scope| {
        if let Some(scope) = scope {
            scope.last = None;
            scope.active.push(Live {
                source: source.clone(),
                decoder,
            });
        }
    });
}

impl Capture {
    /// Takes the simulation out of those that run. A Sim may have been constructed outside
    /// this invocation.
    fn take(&mut self, source: &Arc<Shared>) -> Option<Live> {
        let of_source = |live: &Live| Arc::ptr_eq(&live.source, source);
        let index = self.active.iter().rposition(of_source)?;
        Some(self.active.remove(index))
    }
}

/// A run handed its trace over ([`super::Sim::finish`]): the invocation holds the same records.
pub(super) fn finished(source: &Arc<Shared>, header: &RunHeader, trace: &Trace) {
    CAPTURE.with_borrow_mut(|scope| {
        let Some(scope) = scope else { return };
        if let Some(live) = scope.take(source) {
            scope.last = Some(live.left(header.clone(), trace.clone(), false));
        }
    });
}

/// A simulator is dropped that did not hand its trace over.
pub(super) fn finishing(source: &Arc<Shared>, state: &mut State) {
    CAPTURE.with_borrow_mut(|scope| {
        let Some(scope) = scope else { return };
        let Some(live) = scope.take(source) else {
            return;
        };
        let partial = std::thread::panicking();
        if partial && scope.last.as_ref().is_some_and(|last| last.partial) {
            return;
        }
        // The records are moved out and not copied. Sim still tears down futures now; what
        // their destructors trace comes after these records, and nobody reads it.
        let records = Trace::from(std::mem::take(&mut state.trace));
        scope.last = Some(live.left(RunHeader::from_state(state), records, partial));
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moirae::bytes_decoder;
    use crate::sim::{Sim, SimConfig, SimEnv};
    use crate::{Environment, TraceEvent};
    use std::panic::AssertUnwindSafe;

    /// What a panic in `run` leaves: the simulation's seed, and whether it was still running.
    fn left_by(run: impl FnOnce()) -> Option<(u64, bool)> {
        let failure = catch_sim_panic(AssertUnwindSafe(run)).unwrap_err();
        failure.trace.map(|trace| (trace.seed(), trace.partial()))
    }

    #[test]
    fn only_a_sim_started_in_this_invocation_is_evidence() {
        let outside = Sim::new(SimConfig::new(1));
        let escaped = catch_sim_panic(AssertUnwindSafe(|| {
            drop(outside);
            panic!("before this invocation started a simulator");
        }))
        .unwrap_err();
        assert!(escaped.trace.is_none());
    }

    #[test]
    fn a_sim_that_outlives_the_invocation_retains_its_panic_prefix() {
        let mut saved = None;
        let failure = catch_sim_panic(AssertUnwindSafe(|| {
            let mut sim = Sim::new(SimConfig::new(53));
            sim.add_node();
            saved = Some(sim);
            panic!("after handing the simulator to another owner");
        }))
        .unwrap_err();
        let recording = failure.trace.unwrap();
        assert!(recording.partial());
        assert_eq!(recording.seed(), 53);
        let before = recording.jsonl().unwrap();
        let sim = saved.as_mut().unwrap();
        assert_eq!(before, sim.to_moirae(&Export::new(&bytes_decoder)).unwrap());
        // The new owner changes the header and adds a record.
        let node = sim.add_node();
        sim.restart(node);
        // Header, prefix and seed all belong to the instant where the panic escaped.
        assert_eq!(recording.jsonl().unwrap(), before);
        assert_ne!(sim.to_moirae(&Export::new(&bytes_decoder)).unwrap(), before);
    }

    /// Traces an event when it is dropped, as something that a task owns may.
    struct TracesOnDrop(SimEnv);

    impl Drop for TracesOnDrop {
        fn drop(&mut self) {
            let node = self.0.node();
            self.0.trace(TraceEvent::NodeRestarted { node });
        }
    }

    #[test]
    fn what_the_teardown_traces_is_not_in_the_recording() {
        let mut at_the_panic = String::new();
        let mut state = None;
        let failure = catch_sim_panic(AssertUnwindSafe(|| {
            let mut sim = Sim::new(SimConfig::new(7));
            let node = sim.add_node();
            let owned = TracesOnDrop(sim.env(node));
            sim.env(node).spawn("task", async move {
                let _owned = owned;
                std::future::pending::<()>().await;
            });
            sim.run_steps(1);
            at_the_panic = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
            state = Some(sim.shared.clone());
            panic!("while the task waits");
        }))
        .unwrap_err();
        let recording = failure.trace.unwrap();
        assert_eq!(recording.jsonl().unwrap(), at_the_panic);
        // The destructor did trace its event, after the end of the recording.
        assert_eq!(state.unwrap().lock().trace.len(), 1);
    }

    /// A check that panics after the run still leaves the run's trace, and no second copy of it:
    /// the invocation and the scenario's report hold the same records.
    // D-NNN: a finished trace is shared and not copied.
    #[test]
    fn a_check_that_panics_after_the_run_shares_the_reports_trace() {
        let mut report = None;
        let mut at_the_end = String::new();
        let mut simulators = std::ptr::null();
        let failure = catch_sim_panic(AssertUnwindSafe(|| {
            let mut sim = Sim::new(SimConfig::new(11));
            let node = sim.add_node();
            let owned = TracesOnDrop(sim.env(node));
            sim.env(node).spawn("task", async move {
                let _owned = owned;
                std::future::pending::<()>().await;
            });
            sim.run_steps(1);
            at_the_end = sim.to_moirae(&Export::new(&bytes_decoder)).unwrap();
            let copy = sim.trace();
            simulators = sim.shared.lock().trace.as_ptr();
            let (header, trace) = sim.finish();
            assert_eq!(trace.to_vec(), copy);
            report = Some((header, trace));
            panic!("the check of the report");
        }))
        .unwrap_err();
        let recording = failure.trace.unwrap();
        let (header, trace) = report.unwrap();
        assert!(recording.records.shares_with(&trace), "two traces");
        assert_eq!(trace.as_ptr(), simulators, "finish copied the records");
        assert!(!recording.partial());
        assert_eq!(recording.jsonl().unwrap(), at_the_end);
        let written = header.to_moirae(&trace, &Export::new(&bytes_decoder));
        assert_eq!(written.unwrap(), at_the_end);
    }

    /// An input of a sweep may run a sweep of its own on the same thread.
    #[test]
    fn an_invocation_keeps_its_recording_around_a_nested_one() {
        let left = left_by(|| {
            let _outer = Sim::new(SimConfig::new(1));
            let nested = left_by(|| {
                let _inner = Sim::new(SimConfig::new(2));
                panic!("in the nested invocation");
            });
            assert_eq!(nested, Some((2, true)));
            panic!("in the outer invocation");
        });
        assert_eq!(left, Some((1, true)));
    }

    #[test]
    fn a_new_simulation_replaces_one_whose_panic_was_handled() {
        let left = left_by(|| {
            let handled = catch_unwind(|| {
                let _first = Sim::new(SimConfig::new(1));
                panic!("handled by the closure");
            });
            assert!(handled.is_err());
            let _second = Sim::new(SimConfig::new(2));
            panic!("while the second one runs");
        });
        assert_eq!(left, Some((2, true)));
    }

    #[test]
    fn of_two_live_simulators_the_inner_one_is_kept() {
        let left = left_by(|| {
            let _outer = Sim::new(SimConfig::new(1));
            let _inner = Sim::new(SimConfig::new(2));
            panic!("while both are alive");
        });
        assert_eq!(left, Some((2, true)));
    }
}
