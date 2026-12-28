//! **An ended range that stands in the way** (SHARD.md §6, §7, Q27). The runs of [`across`], [`resplit`],
//! [`moved`] and [`outside`] up to the end of the cut, on nodes to which no other range's descriptor proves
//! that a range has ended ([`RangeVariant::EndedRangeStandsInTheWay`]). The server that was away has its old
//! replica of the right range still. So it refuses every snapshot over that one's keys, as a node did before
//! it knew such a proof, and no collector lets the replica go. Where the merged range was split again, the
//! left one has none of those keys any more, and its snapshot comes in. The new one's never does.
//!
//! The server only gets nothing: no value is lost, and nobody reads an old one. The checks of a trace ask what
//! has happened, and so they name nothing here. The bound on a stall (§8) is for a replica that its log led to
//! the merge, and the log never brings this one there. What names it is that the right range's end does not
//! come, which each of those runs waits for.
// D-272, D-276

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::{RangeRemovedCause, RangeState, TraceEvent};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};

use super::coordinated::STUCK;
use super::moved::{Away, Ending, WAITS};
use super::resplit::Hears;
use super::{LEFT, Pair, RIGHT, Report, SLICE, across, moved, outside, resplit};
use crate::split::watch;

/// Which run it is until the cut ends, and what comes after that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Run {
    /// The server was cut off across the merge ([`across::across`]).
    Across,
    /// The merged range was split again while it was away ([`resplit::resplit`]).
    Resplit(Hears),
    /// It was moved out of both ranges before they merged ([`moved::moved`]).
    Moved(Ending),
    /// It lost its place in the merged range while it was away ([`outside::outside`]).
    Outside,
}

/// What became of the server that was away.
pub struct Unfed {
    /// The run.
    pub run: Report,
    /// The range that has the right one's keys in the end: the left one, or the new one where that was split.
    pub heir: u64,
    /// How the server held the right range as the cut ended.
    pub held: Option<RangeState>,
    /// Why the left range left it after that and why the right one did, each time.
    pub gone: [Vec<RangeRemovedCause>; 2],
    /// The ranges of the clients' keys whose snapshots it installed after that, one for each snapshot.
    pub installed: Vec<u64>,
    /// The ranges whose snapshots it refused for a replica in their way.
    pub refused: BTreeSet<u64>,
    /// How long the run went on after the cut.
    pub looked: Duration,
}

/// One run. It goes on after the cut for as long as the correct one would wait, or until the right range has
/// left the server after all.
#[must_use]
pub fn unfed(seed: u64, of: Run) -> Unfed {
    let variants = RangeVariants::of(&[RangeVariant::EndedRangeStandsInTheWay]);
    let (mut pair, server, new) = match of {
        Run::Across => {
            let (pair, server) = across::cut_off(seed, variants);
            (pair, server, None)
        }
        Run::Resplit(_) => {
            let (pair, server, new) = resplit::cut_off(seed, variants);
            (pair, server, Some(new))
        }
        Run::Moved(_) => {
            let Away { pair, server, .. } = moved::away(seed, variants);
            (pair, server, None)
        }
        Run::Outside => {
            let (pair, server) = outside::away(seed, variants);
            (pair, server, None)
        }
    };
    let held = pair.holds_right(server);
    let from = pair.cluster.sim.trace_len();
    let mut back = pair.cluster.sim.now();
    match (of, new) {
        (Run::Resplit(hears), Some(new)) => {
            // Where the first word does not come, the run has waited for it as long as the correct one would.
            if pair.hears_first(server, new, hears) {
                pair.looks_for_the_end(server, from, STUCK);
            }
        }
        (Run::Moved(Ending::Back), _) => (back, _) = pair.takes_back(STUCK),
        (Run::Moved(Ending::Outside) | Run::Outside, _) => {
            pair.cluster.sim.heal();
            pair.looks_for_the_end(server, from, WAITS);
        }
        _ => {
            pair.cluster.sim.heal();
            pair.looks_for_the_end(server, from, STUCK);
        }
    }
    let looked = pair.cluster.sim.now() - back;
    let heir = new.unwrap_or(LEFT);
    let node = Some(pair.cluster.node(server).0);
    let run = pair.end();
    let (mut gone, mut installed, mut refused) = ([vec![], vec![]], vec![], BTreeSet::new());
    for record in &run.records[from..] {
        match record.event {
            TraceEvent::RangeRemoved {
                range: range @ (LEFT | RIGHT),
                cause,
                ..
            } if record.node == node => gone[usize::from(range == RIGHT)].push(cause),
            TraceEvent::RaftSnapshot {
                server: by,
                range: range @ LEFT..,
                taken: false,
                ..
            } if by == server => installed.push(range),
            TraceEvent::RaftSnapshotOverlapped { range, to, .. } if to == server => {
                refused.insert(range);
            }
            _ => {}
        }
    }
    Unfed {
        run,
        heir,
        held,
        gone,
        installed,
        refused,
        looked,
    }
}

impl Pair {
    /// Runs for `long`, or until the right range has left `server`.
    fn looks_for_the_end(&mut self, server: u64, from: usize, long: Duration) {
        let node = Some(self.cluster.node(server).0);
        watch(&mut self.cluster.sim, from, long, SLICE, |record| {
            let ends = matches!(record.event, TraceEvent::RangeRemoved { range: RIGHT, .. });
            (ends && record.node == node).then_some(())
        });
    }
}
