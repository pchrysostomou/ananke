//! How often a range's jobs and its install waited for each other on a node, and for how long
//! (SHARD.md §5; D-220).
//!
//! A node holds a range for each job of its `apply` task and for the range's install, so the two
//! never run together. Where they meet one waits, and the node traces `RaftSwitchWaited` when it
//! goes on. The drawn sweeps print this count at every tier and assert nothing of it. A sweep in
//! which nothing waited has said nothing of the rule.
// D-220

use std::collections::BTreeSet;
use std::fmt;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{NodeId, TraceEvent};

/// How often one side waited, and how long.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Waited {
    /// How often.
    pub times: usize,
    /// How long in all.
    pub total: Duration,
    /// How long at most.
    pub longest: Duration,
}

impl Waited {
    fn add(&mut self, other: Self) {
        self.times += other.times;
        self.total += other.total;
        self.longest = self.longest.max(other.longest);
    }
}

impl fmt::Display for Waited {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            times,
            total,
            longest,
        } = self;
        write!(f, "{times} times, {total:?} in all and {longest:?} at most")
    }
}

/// The waits of one run, or of many.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SwitchWaits {
    /// The installs that switched a range on a node that was up.
    pub installs: usize,
    /// The jobs that waited for an install or a collection of their range, or for the write that
    /// ends a split of it (D-262): an entry, a take or a record.
    pub jobs: Waited,
    /// The installs that waited for a job of their range.
    pub for_jobs: Waited,
    /// The runs in which either waited.
    pub runs: usize,
}

impl SwitchWaits {
    /// What the trace of one run says of it.
    ///
    /// A start restates what a node's store holds in the same record that an install ends with,
    /// so an install is counted on a node that has restated everything.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Self {
        let mut found = Self::default();
        let mut up: BTreeSet<NodeId> = BTreeSet::new();
        for record in records {
            let Some(node) = record.node else {
                continue;
            };
            match record.event {
                TraceEvent::RangesRestated { .. } => {
                    up.insert(node);
                }
                TraceEvent::NodeCrashed { .. } | TraceEvent::RaftRefused { .. } => {
                    up.remove(&node);
                }
                TraceEvent::RaftSnapshot { taken: false, .. } => {
                    found.installs += usize::from(up.contains(&node));
                }
                TraceEvent::RaftSwitchWaited { install, .. } => {
                    let took = record.at.duration_since(record.decided);
                    let side = if install {
                        &mut found.for_jobs
                    } else {
                        &mut found.jobs
                    };
                    side.add(Waited {
                        times: 1,
                        total: took,
                        longest: took,
                    });
                    found.runs = 1;
                }
                _ => {}
            }
        }
        found
    }

    /// Adds another run's, or other runs'.
    pub fn add(&mut self, other: Self) {
        let Self {
            installs,
            jobs,
            for_jobs,
            runs,
        } = other;
        self.installs += installs;
        self.jobs.add(jobs);
        self.for_jobs.add(for_jobs);
        self.runs += runs;
    }
}

impl fmt::Display for SwitchWaits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} installs on nodes that were up; a job waited for its range's install {}; an \
             install waited for a job of its range {}; on {} seeds",
            self.installs, self.jobs, self.for_jobs, self.runs
        )
    }
}

#[cfg(test)]
mod tests {
    use ananke_env::Instant;

    use super::*;

    /// The count over a trace in which each side waits once, one of them twice as long, and over
    /// two such traces. The read-back that a start restates is no install, and neither is one of
    /// a node that has not restated its ranges.
    // D-220
    #[test]
    fn the_waits_of_both_sides_are_counted_apart() {
        let at = |ms: u64| Instant::from_nanos(ms * 1_000_000);
        let on = |node: u32, decided: u64, ended: u64, event: TraceEvent| TraceRecord {
            at: at(ended),
            decided: at(decided),
            node: Some(NodeId::new(node)),
            event,
        };
        let installed = || TraceEvent::RaftSnapshot {
            server: 1,
            range: 2,
            last_index: 9,
            last_term: 1,
            taken: false,
        };
        let waited = |install| TraceEvent::RaftSwitchWaited {
            server: 1,
            range: 2,
            install,
        };
        let restated = || TraceEvent::RangesRestated {
            ranges: vec![2],
            run: 1,
            departed: Vec::new(),
        };
        let crashed = |node| TraceEvent::NodeCrashed {
            node: NodeId::new(node),
        };
        let records = [
            on(1, 1, 1, installed()),
            on(1, 2, 2, restated()),
            on(1, 10, 40, waited(false)),
            on(1, 5, 41, installed()),
            on(1, 50, 65, waited(true)),
            on(1, 65, 90, installed()),
            on(2, 91, 91, installed()),
            on(1, 92, 92, crashed(1)),
            on(1, 93, 93, installed()),
        ];
        let of = |times: usize, total, longest| Waited {
            times,
            total: Duration::from_millis(total),
            longest: Duration::from_millis(longest),
        };
        let mut waits = SwitchWaits::of(&records);
        let one = SwitchWaits {
            installs: 2,
            jobs: of(1, 30, 30),
            for_jobs: of(1, 15, 15),
            runs: 1,
        };
        assert_eq!(waits, one);
        waits.add(one);
        assert_eq!(
            waits,
            SwitchWaits {
                installs: 4,
                jobs: of(2, 60, 30),
                for_jobs: of(2, 30, 15),
                runs: 2,
            }
        );
        assert_eq!(SwitchWaits::of(&records[..2]), SwitchWaits::default());
    }
}
