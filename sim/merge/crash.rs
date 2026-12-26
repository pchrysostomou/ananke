//! A node that crashes at one entry of a merge (SHARD.md §6): before the entry's batch is on its
//! disk, between the batch and the entry's record in the trace, or after that record.
//!
//! A replica writes what an entry changes in one synced batch, and traces it after that. So a crash
//! between the two leaves a change that no record of the node tells of. Its next start states the
//! descriptor that the change left, and the checks read the entry from there (D-244).
//!
//! **Where the crash lands.** A seed's run is the same each time, step by step. So the run is made
//! once without a crash. It gives the entry's index, from the node's own record of the entry, and it
//! counts the scheduler's steps from the sending of the entry to the node's commit of it and to that
//! record. The run itself crashes the node after as many steps: as many as to the commit, one less
//! than to the record, or as many as to the record.
// D-NNN

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{Instant, NodeId, RangeState, TraceEvent};
use ananke_raft::apply::Command;

use super::{AGAIN, LEFT, Pair, RIGHT, Report, SLICE, STEP, aborts, unfreezes};
use crate::raft::leader_of_range;
use crate::ranges::NODES;
use crate::ranges::fixture::start;
use crate::split::watch;

/// The entries of an attempt that is given up, in their order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Entry {
    /// `MergeBegin`, in [`LEFT`]'s log.
    Begin,
    /// `Subsume`, in [`RIGHT`]'s.
    Freeze,
    /// `MergeAbort`, in [`LEFT`]'s.
    Abort,
    /// `Unfreeze`, in [`RIGHT`]'s.
    Unfreeze,
}

impl Entry {
    pub(super) const ALL: [Self; 4] = [Self::Begin, Self::Freeze, Self::Abort, Self::Unfreeze];

    /// The range whose log holds it.
    #[must_use]
    pub fn range(self) -> u64 {
        match self {
            Self::Begin | Self::Abort => LEFT,
            Self::Freeze | Self::Unfreeze => RIGHT,
        }
    }

    /// Whether `state` is the one that this entry at `index` leaves its range in.
    pub(super) fn leaves(self, state: &RangeState, index: u64) -> bool {
        match (self, state) {
            (Self::Begin, RangeState::Merging { begun: at, .. })
            | (Self::Freeze, RangeState::Subsumed { index: at, .. }) => *at == index,
            (Self::Abort | Self::Unfreeze, RangeState::Live) => true,
            _ => false,
        }
    }

    /// This entry's index, if `event` is a replica's own record of it. `MergeBegin` has none but the
    /// descriptor.
    pub(super) fn recorded_by(self, event: &TraceEvent) -> Option<u64> {
        match (self, event) {
            (
                Self::Begin,
                TraceEvent::RangeDescriptor {
                    range: LEFT,
                    state: RangeState::Merging { begun: index, .. },
                    ..
                },
            )
            | (
                Self::Freeze,
                TraceEvent::RangeSubsumed {
                    range: RIGHT,
                    index,
                    ..
                },
            )
            | (
                Self::Abort,
                TraceEvent::RangeMergeAborted {
                    range: LEFT, index, ..
                },
            )
            | (
                Self::Unfreeze,
                TraceEvent::RangeUnfrozen {
                    range: RIGHT,
                    index,
                    ..
                },
            ) => Some(*index),
            _ => None,
        }
    }
}

/// When a node crashes at an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moment {
    /// It has committed the entry and written nothing of it.
    Committed,
    /// The entry's batch is on its disk, and the trace has no record of the entry from it.
    Synced,
    /// The trace has that record.
    Traced,
}

/// Which node crashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    /// The leader of [`LEFT`].
    LeadsLeft,
    /// The leader of [`RIGHT`].
    LeadsRight,
    /// The node that leads neither.
    Follows,
}

/// A crash at an entry.
#[derive(Clone, Copy, Debug)]
pub struct Crash {
    /// The entry.
    pub entry: Entry,
    /// When.
    pub moment: Moment,
    /// Which node.
    pub place: Place,
    /// How long the node stays down.
    pub down: Duration,
}

impl Crash {
    /// The crash of `seed`: nine seeds have each moment at each place, and 27 with each time that
    /// the node stays down.
    #[must_use]
    pub fn drawn(seed: u64, entry: Entry) -> Self {
        let third = |of: u64| usize::try_from(of % 3).expect("small");
        Self {
            entry,
            moment: [Moment::Committed, Moment::Synced, Moment::Traced][third(seed)],
            place: [Place::LeadsLeft, Place::LeadsRight, Place::Follows][third(seed / 3)],
            down: Duration::from_millis([50, 200, 600][third(seed / 9)]),
        }
    }
}

/// An attempt at a merge up to some entry.
pub(super) struct Attempt {
    pub(super) pair: Pair,
    /// The index of its `MergeBegin`, and of its `Subsume`.
    pub(super) begun: u64,
    pub(super) frozen: u64,
}

/// What a run without a crash shows of an entry on one server.
struct Found {
    /// The entry's index in its range's log.
    index: u64,
    /// The scheduler's steps from the entry's sending to the server's commit of it, and to its own
    /// record of it.
    steps: [u64; 2],
}

impl Attempt {
    /// The attempt on a pair with clients at work.
    pub(super) fn up_to(seed: u64, entry: Entry) -> Self {
        let mut pair = Pair::new(seed);
        pair.run_for(Duration::from_millis(300));
        Self::on(pair, entry)
    }

    /// Gives the ranges of `pair` two leaders and takes every entry of an attempt before `entry`.
    pub(super) fn on(mut pair: Pair, entry: Entry) -> Self {
        pair.lead_apart();
        let mut attempt = Self {
            pair,
            begun: 0,
            frozen: 0,
        };
        for before in Entry::ALL.into_iter().filter(|before| *before < entry) {
            attempt.take(before);
        }
        attempt
    }

    /// Proposes `entry` until it has taken effect on every node.
    pub(super) fn take(&mut self, entry: Entry) {
        match entry {
            Entry::Begin => self.begun = self.pair.begin(),
            Entry::Freeze => self.frozen = self.pair.freeze(self.begun),
            Entry::Abort => self.pair.abort(self.begun),
            Entry::Unfreeze => self.pair.unfreeze(self.begun, self.frozen),
        }
    }

    pub(super) fn command(&self, entry: Entry) -> Command {
        match entry {
            Entry::Begin => self.pair.begins(),
            Entry::Freeze => self.pair.freezes(self.begun),
            Entry::Abort => aborts(self.begun),
            Entry::Unfreeze => unfreezes(self.begun, self.frozen),
        }
    }

    /// The server that `place` names now.
    pub(super) fn server(&self, place: Place) -> u64 {
        let [left, right] =
            [LEFT, RIGHT].map(|range| leader_of_range(&self.pair.cluster.sim, range));
        match place {
            Place::LeadsLeft => left,
            Place::LeadsRight => right,
            Place::Follows => (1..=NODES)
                .find(|id| *id != left && *id != right)
                .expect("three nodes, two of them leaders"),
        }
    }

    /// Sends `entry` to its range's leader, and again after every [`AGAIN`], and takes the
    /// scheduler's steps one by one until `done` finds what it looks for. It is told the steps so
    /// far and the last one's records.
    pub(super) fn step_until<T>(
        &mut self,
        entry: Entry,
        mut done: impl FnMut(u64, &[TraceRecord]) -> Option<T>,
    ) -> T {
        let command = self.command(entry);
        let limit = self.pair.cluster.sim.now() + STEP;
        let mut seen = self.pair.cluster.sim.trace_len();
        let (mut steps, mut again) = (0, self.pair.cluster.sim.now());
        while self.pair.cluster.sim.now() < limit {
            if self.pair.cluster.sim.now() >= again {
                self.pair.send(entry.range(), command.clone());
                again = self.pair.cluster.sim.now() + AGAIN;
            }
            self.pair.cluster.sim.run_steps(1);
            steps += 1;
            let fresh = self.pair.cluster.sim.trace_from(seen);
            seen += fresh.len();
            if let Some(found) = done(steps, &fresh) {
                return found;
            }
        }
        self.pair
            .give_up(&format!("{entry:?} was not reached within {STEP:?}"))
    }

    /// Sends `entry` and runs until `server`'s own record of it. The index comes from that record
    /// and not from a proposal: the leader may lose the first copy's entry to another leader.
    fn find(&mut self, entry: Entry, server: u64) -> Found {
        let node = self.pair.cluster.node(server).0;
        let mut commits = Vec::new();
        self.step_until(entry, |steps, fresh| {
            let own = fresh.iter().filter(|record| record.node == Some(node));
            let mut recorded = None;
            for record in own {
                match &record.event {
                    TraceEvent::RaftCommit { range, index, .. } if *range == entry.range() => {
                        commits.push((*index, steps));
                    }
                    event => recorded = recorded.or(entry.recorded_by(event)),
                }
            }
            let index = recorded?;
            let (_, committed) = commits
                .iter()
                .find(|(up_to, _)| *up_to >= index)
                .expect("a replica applies what it has committed");
            Some(Found {
                index,
                steps: [*committed, steps],
            })
        })
    }

    /// Starts `victim`, which crashed at its entry at `index` as `crash` says, and asks that the
    /// crash came at its moment: whether it had recorded the entry before, and the first descriptor
    /// of the range that it states now. The run ends here if that is not so. When it started.
    pub(super) fn comes_back(&mut self, crash: Crash, victim: u64, index: u64) -> Instant {
        let (entry, range) = (crash.entry, crash.entry.range());
        let node = self.pair.cluster.node(victim).0;
        let before = self.pair.cluster.sim.trace();
        let own: Vec<_> = before
            .iter()
            .filter(|record| record.node == Some(node))
            .collect();
        let committed = own.iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftCommit { range: of, index: up_to, .. }
                if *of == range && *up_to >= index)
        });
        let recorded = own
            .iter()
            .any(|record| entry.recorded_by(&record.event) == Some(index));
        let again = self.pair.cluster.sim.now();
        self.pair.start_again(victim);
        let sim = &mut self.pair.cluster.sim;
        let stated = watch(sim, before.len(), STEP, SLICE, |record| {
            match &record.event {
                TraceEvent::RangeDescriptor {
                    range: of,
                    applied,
                    state,
                    ..
                } if *of == range && record.node == Some(node) => Some((*applied, state.clone())),
                _ => None,
            }
        });
        let wrong = match stated {
            _ if !committed || recorded != (crash.moment == Moment::Traced) => format!(
                "it had committed the entry at {index}: {committed}, and recorded it: {recorded}"
            ),
            None => "it stated no descriptor when it started".into(),
            Some((applied, state))
                if (applied >= index) == (crash.moment == Moment::Committed)
                    || entry.leaves(&state, index) != (applied >= index) =>
            {
                format!(
                    "it came back with range {range} {} and {applied} applied, and the entry \
                     stands at {index}",
                    state.as_str()
                )
            }
            Some(_) => return again,
        };
        self.pair
            .give_up(&format!("{crash:?} of server {victim}: {wrong}"))
    }

    /// Runs until every node's newest descriptor of `entry`'s range is one that the entry at
    /// `index` leaves. The one that `victim` states must be from after `crashed`.
    pub(super) fn settles(
        &mut self,
        entry: Entry,
        index: u64,
        from: usize,
        victim: u64,
        crashed: Instant,
    ) {
        let victim = self.pair.cluster.node(victim).0;
        let nodes: Vec<NodeId> = self.pair.cluster.nodes.iter().map(|(id, _)| *id).collect();
        let mut settled: Vec<NodeId> = Vec::new();
        let found = watch(&mut self.pair.cluster.sim, from, STEP, SLICE, |record| {
            let TraceEvent::RangeDescriptor {
                range,
                applied,
                state,
                ..
            } = &record.event
            else {
                return None;
            };
            let node = record.node.filter(|_| *range == entry.range())?;
            settled.retain(|one| *one != node);
            let lives = node != victim || record.at > crashed;
            if lives && *applied >= index && entry.leaves(state, index) {
                settled.push(node);
            }
            (settled.len() == nodes.len()).then_some(())
        });
        if found.is_none() {
            self.pair.give_up(&format!(
                "after the crash {entry:?} at {index} stood on nodes {settled:?} alone within \
                 {STEP:?}"
            ));
        }
    }
}

impl Pair {
    /// Gives [`RIGHT`]'s lead away if one node leads both ranges.
    fn lead_apart(&mut self) {
        let [left, right] = [LEFT, RIGHT].map(|range| leader_of_range(&self.cluster.sim, range));
        if left == right {
            self.give_the_lead(RIGHT, left % NODES + 1);
        }
    }

    /// Runs until server `to` leads `range`.
    pub(super) fn give_the_lead(&mut self, range: u64, to: u64) {
        let limit = self.cluster.sim.now() + STEP;
        while leader_of_range(&self.cluster.sim, range) != to {
            if self.cluster.sim.now() >= limit {
                self.give_up(&format!("server {to} does not lead range {range}"));
            }
            self.send(range, Command::Transfer { to });
            self.run_for(AGAIN);
        }
    }

    /// Starts `server`, which has crashed, on what its disk holds.
    pub(super) fn start_again(&mut self, server: u64) {
        let (node, config) = self.cluster.node(server);
        self.cluster.sim.restart(node);
        start(&self.cluster.sim, node, config);
    }
}

/// What a run with a crash left.
pub struct Crashed {
    /// The run.
    pub run: Report,
    /// Its crash.
    pub crash: Crash,
    /// When the node started again.
    pub again: Instant,
    /// How long the driver kept [`RIGHT`] frozen to ask the node for a change of its voters.
    pub held: Duration,
}

/// One attempt at a merge that is given up while the clients work, and a node that crashes at
/// `entry` as [`Crash::drawn`] says. The attempt goes on once every node has the entry, and the run
/// ends two seconds after its last entry.
///
/// Where `entry` leaves its range merging or frozen, the node leads the range next and is asked for
/// a change of its voters. A leader takes or refuses one by the descriptor that it has in memory,
/// and what it states in the trace says nothing of that.
///
/// # Panics
///
/// If the node comes back with another state than its disk had at that moment, if it answers the
/// change with anything but a refusal that names that state, or if an entry does not take effect on
/// every node.
#[must_use]
pub fn crash_at(seed: u64, entry: Entry) -> Crashed {
    let crash = Crash::drawn(seed, entry);
    let mut attempt = Attempt::up_to(seed, entry);
    let victim = attempt.server(crash.place);
    let from = attempt.pair.cluster.sim.trace_len();
    let Found { index, steps } = Attempt::up_to(seed, entry).find(entry, victim);
    let crashes = match crash.moment {
        Moment::Committed => steps[0],
        Moment::Synced => steps[1] - 1,
        Moment::Traced => steps[1],
    };
    attempt.step_until(entry, |taken, _| (taken == crashes).then_some(()));
    let crashed = attempt.pair.cluster.sim.now();
    let node = attempt.pair.cluster.node(victim).0;
    attempt.pair.cluster.sim.crash(node);
    attempt.pair.run_for(crash.down);
    let again = attempt.comes_back(crash, victim, index);
    attempt.settles(entry, index, from, victim, crashed);
    let settled = attempt.pair.cluster.sim.now();
    if matches!(entry, Entry::Begin | Entry::Freeze) {
        let change = Command::Change { voters: vec![1, 2] };
        attempt.answers(entry, index, victim, &change, false);
    }
    let asked = attempt.pair.cluster.sim.now().duration_since(settled);
    let mut held = Duration::ZERO;
    match entry {
        Entry::Begin => attempt.begun = index,
        Entry::Freeze => (attempt.frozen, held) = (index, asked),
        Entry::Abort | Entry::Unfreeze => {}
    }
    for after in Entry::ALL.into_iter().filter(|after| *after > entry) {
        attempt.take(after);
    }
    attempt.pair.run_for(Duration::from_secs(2));
    Crashed {
        run: attempt.pair.end(),
        crash,
        again,
        held,
    }
}
