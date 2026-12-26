//! A node that crashes at one entry of a merge (SHARD.md §6): before the entry's batch is on its
//! disk, between the batch and the entry's record in the trace, or after that record.
//!
//! A replica writes what an entry changes in one synced batch, and traces it after that. So a crash
//! between the two leaves a change that no record of the node tells of. Its next start states the
//! descriptor that the change left, and the checks read the entry from there (D-244).
//!
//! **Where the crash lands.** A seed's run is the same each time, step by step. So the run is made
//! once without a crash, which counts the scheduler's steps from the sending of the entry to its
//! record on the node. The run itself crashes the node one step before that. The other two moments
//! are records of the node, its commit of the entry and the entry's own, and the node crashes in the
//! step that writes them.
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
    const ALL: [Self; 4] = [Self::Begin, Self::Freeze, Self::Abort, Self::Unfreeze];

    /// The range whose log holds it.
    #[must_use]
    pub fn range(self) -> u64 {
        match self {
            Self::Begin | Self::Abort => LEFT,
            Self::Freeze | Self::Unfreeze => RIGHT,
        }
    }

    /// Whether `state` is the one that this entry at `index` leaves its range in.
    fn leaves(self, state: &RangeState, index: u64) -> bool {
        match (self, state) {
            (Self::Begin, RangeState::Merging { begun: at, .. })
            | (Self::Freeze, RangeState::Subsumed { index: at, .. }) => *at == index,
            (Self::Abort | Self::Unfreeze, RangeState::Live) => true,
            _ => false,
        }
    }

    /// Whether `event` is this entry's own record. `MergeBegin` has none but the descriptor.
    pub(super) fn is_recorded_by(self, event: &TraceEvent) -> bool {
        match (self, event) {
            (Self::Begin, TraceEvent::RangeDescriptor { range, state, .. }) => {
                *range == LEFT && matches!(state, RangeState::Merging { .. })
            }
            (Self::Freeze, TraceEvent::RangeSubsumed { range, .. })
            | (Self::Unfreeze, TraceEvent::RangeUnfrozen { range, .. }) => *range == RIGHT,
            (Self::Abort, TraceEvent::RangeMergeAborted { range, .. }) => *range == LEFT,
            _ => false,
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

impl Attempt {
    /// The attempt on a pair with clients at work.
    fn up_to(seed: u64, entry: Entry) -> Self {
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

    fn command(&self, entry: Entry) -> Command {
        match entry {
            Entry::Begin => self.pair.begins(),
            Entry::Freeze => self.pair.freezes(self.begun),
            Entry::Abort => aborts(self.begun),
            Entry::Unfreeze => unfreezes(self.begun, self.frozen),
        }
    }

    /// The server that `place` names now.
    fn server(&self, place: Place) -> u64 {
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
    /// scheduler's steps one by one until `done`, which is told the steps so far, the index of the
    /// entry once it is proposed, and the step's records. The steps, and that index.
    fn step_until(
        &mut self,
        entry: Entry,
        mut done: impl FnMut(u64, Option<u64>, &[TraceRecord]) -> bool,
    ) -> (u64, Option<u64>) {
        let command = self.command(entry);
        let limit = self.pair.cluster.sim.now() + STEP;
        let mut seen = self.pair.cluster.sim.trace_len();
        let (mut asked, mut again) = (Vec::new(), self.pair.cluster.sim.now());
        let (mut steps, mut index) = (0, None);
        while self.pair.cluster.sim.now() < limit {
            if self.pair.cluster.sim.now() >= again {
                asked.push(self.pair.send(entry.range(), command.clone()));
                again = self.pair.cluster.sim.now() + AGAIN;
            }
            self.pair.cluster.sim.run_steps(1);
            steps += 1;
            let fresh = self.pair.cluster.sim.trace_from(seen);
            seen += fresh.len();
            index = index.or_else(|| {
                fresh.iter().find_map(|record| match &record.event {
                    TraceEvent::RaftProposed {
                        range, seq, index, ..
                    } if *range == entry.range() && asked.contains(seq) => Some(*index),
                    _ => None,
                })
            });
            if done(steps, index, &fresh) {
                return (steps, index);
            }
        }
        self.pair
            .give_up(&format!("{entry:?} was not reached within {STEP:?}"))
    }

    /// Sends `entry` and runs until `server`'s record of it: the steps, and the entry's index.
    fn until_recorded(&mut self, entry: Entry, server: u64) -> (u64, u64) {
        let node = self.pair.cluster.node(server).0;
        let (steps, index) = self.step_until(entry, |_, _, fresh| {
            let own = |record: &TraceRecord| record.node == Some(node);
            fresh
                .iter()
                .any(|record| own(record) && entry.is_recorded_by(&record.event))
        });
        (
            steps,
            index.expect("an entry that took effect was proposed"),
        )
    }

    /// Sends `entry` and runs until `server` has committed it. The entry's index.
    pub(super) fn until_committed(&mut self, entry: Entry, server: u64) -> u64 {
        let (_, index) = self.step_until(entry, |_, proposed, fresh| {
            fresh.iter().any(|record| {
                matches!(&record.event, TraceEvent::RaftCommit { server: of, range, index, .. }
                    if *of == server
                        && *range == entry.range()
                        && proposed.is_some_and(|proposed| *index >= proposed))
            })
        });
        index.expect("an entry that is committed was proposed")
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

    /// Crashes `server`, and starts it on what its disk holds after `down`.
    fn crash(&mut self, server: u64, down: Duration) {
        let node = self.cluster.node(server).0;
        self.cluster.sim.crash(node);
        self.run_for(down);
        self.start_again(server);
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
    /// The server that crashed.
    pub victim: u64,
    /// The entry's index in its range's log.
    pub index: u64,
}

/// One attempt at a merge that is given up while the clients work, and a node that crashes at
/// `entry` as [`Crash::drawn`] says. The attempt goes on once every node has the entry, and the run
/// ends two seconds after its last entry.
#[must_use]
pub fn crash_at(seed: u64, entry: Entry) -> Crashed {
    let crash = Crash::drawn(seed, entry);
    let mut attempt = Attempt::up_to(seed, entry);
    let victim = attempt.server(crash.place);
    let from = attempt.pair.cluster.sim.trace_len();
    let index = match crash.moment {
        Moment::Committed => attempt.until_committed(entry, victim),
        Moment::Synced => {
            let (steps, index) = Attempt::up_to(seed, entry).until_recorded(entry, victim);
            attempt.step_until(entry, |taken, _, _| taken + 1 == steps);
            index
        }
        Moment::Traced => attempt.until_recorded(entry, victim).1,
    };
    let crashed = attempt.pair.cluster.sim.now();
    attempt.pair.crash(victim, crash.down);
    attempt.settles(entry, index, from, victim, crashed);
    match entry {
        Entry::Begin => attempt.begun = index,
        Entry::Freeze => attempt.frozen = index,
        Entry::Abort | Entry::Unfreeze => {}
    }
    for after in Entry::ALL.into_iter().filter(|after| *after > entry) {
        attempt.take(after);
    }
    attempt.pair.run_for(Duration::from_secs(2));
    Crashed {
        run: attempt.pair.end(),
        crash,
        victim,
        index,
    }
}

impl Crashed {
    /// That the crash came at its moment, read off the victim's records: whether it had recorded
    /// the entry before it crashed, and the first descriptor of the range that it stated after.
    /// When it started again.
    ///
    /// # Errors
    ///
    /// What was not so, with the seed.
    pub fn came_back(&self) -> Result<Instant, String> {
        let Self {
            run, crash, victim, ..
        } = self;
        let (entry, index) = (crash.entry, self.index);
        let named =
            |what: String| format!("seed {}: {crash:?} of server {victim}: {what}", run.seed);
        let of_victim =
            |record: &&TraceRecord| record.node.map(|node| u64::from(node.get())) == Some(*victim);
        let own: Vec<&TraceRecord> = run.records.iter().filter(of_victim).collect();
        let at = |is: fn(&TraceEvent) -> bool| own.iter().position(|record| is(&record.event));
        let (Some(crashed), Some(again)) = (
            at(|event| matches!(event, TraceEvent::NodeCrashed { .. })),
            at(|event| matches!(event, TraceEvent::NodeRestarted { .. })),
        ) else {
            return Err(named("it did not crash and start again".into()));
        };
        let committed = own[..crashed].iter().any(|record| {
            matches!(&record.event, TraceEvent::RaftCommit { range, index: up_to, .. }
                if *range == entry.range() && *up_to >= index)
        });
        let recorded = own[..crashed]
            .iter()
            .any(|record| entry.is_recorded_by(&record.event));
        if !committed || recorded != (crash.moment == Moment::Traced) {
            return Err(named(format!(
                "it had committed the entry at {index}: {committed}, and recorded it: {recorded}"
            )));
        }
        let stated = own[again..].iter().find_map(|record| match &record.event {
            TraceEvent::RangeDescriptor {
                range,
                applied,
                state,
                ..
            } if *range == entry.range() => Some((*applied, state)),
            _ => None,
        });
        let Some((applied, state)) = stated else {
            return Err(named("it stated no descriptor when it started".into()));
        };
        let written = applied >= index;
        if written == (crash.moment == Moment::Committed) || entry.leaves(state, index) != written {
            return Err(named(format!(
                "it came back with range {} {} and {applied} applied, and the entry stands at \
                 {index}",
                entry.range(),
                state.as_str(),
            )));
        }
        Ok(own[again].at)
    }
}
