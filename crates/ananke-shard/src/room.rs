//! New work that waits at the node until its engine has room for it (SHARD.md §4; D-334).
//!
//! A disk can be slower than the clients. The engine has a bound on the full memtables that it keeps for its
//! flusher, and whoever brings new work asks for room before that work gets a number (D-331). Two kinds of work come
//! to the `raft` task, which asks for both before the step that would write them:
//!
//! - *A client's write* waits before it is proposed. The ones of all ranges stand in one line (`Writes`).
//! - *An append that brings entries* waits before its step, and so does each one behind it for its range (`Kept`).
//!
//! The `raft` task itself never waits. It goes on with its ticks, heartbeats, votes, answers and reads, so a slow
//! disk costs no leader its office and has no follower call an election. Who waits has a place, across both kinds, and
//! the first one whose core can take a step goes on as there is room.
//!
//! **What a leader hears meanwhile.** A heartbeat names the last entry that was sent, which a follower that keeps
//! appends does not have. It would say no, and be sent everything again. So while an append is kept, the core is
//! given the heartbeat with the previous entry of the first one that is kept. Its leader could have sent that,
//! and the yes to it moves nothing: what is kept stays in flight, of which there are eight appends at most. Of each
//! append that is kept the core hears at once, in the same form, that its leader is there.
//!
//! **Neither line grows without a bound.** The writes take as many bytes as the node's inbox may, and the
//! appends half as many.
// D-334

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

use ananke_env::Environment;
use ananke_raft::core::{ENTRY_COST, Role};
use ananke_raft::{Entry, Index, Payload, Raft, Term};
use ananke_storage::Engine;

use crate::RangeId;

/// The node's engine, as its tasks ask it for room.
pub trait Space: Send + Sync {
    /// Whether there is room and nobody waits for it.
    fn has_room(&self) -> bool;
    /// Resolves once there is.
    fn room(&self) -> Pin<Box<dyn Future<Output = ()> + Send>>;
    /// Counts `bytes` of work that was let on, until what this returns is dropped.
    fn let_on(&self, bytes: u64) -> Box<dyn Send + Sync>;
}

impl<E: Environment> Space for Engine<E> {
    fn has_room(&self) -> bool {
        Self::has_room(self)
    }

    fn room(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(Self::room(self))
    }

    fn let_on(&self, bytes: u64) -> Box<dyn Send + Sync> {
        Box::new(Self::let_on(self, bytes))
    }
}

/// A node with no engine, as a check of its host alone has it: there is always room.
#[cfg(test)]
pub(crate) struct AlwaysRoom;

#[cfg(test)]
impl Space for AlwaysRoom {
    fn has_room(&self) -> bool {
        true
    }

    fn room(&self) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        Box::pin(std::future::ready(()))
    }

    fn let_on(&self, _bytes: u64) -> Box<dyn Send + Sync> {
        Box::new(())
    }
}

/// An append that waits for room, or that one came for which there was no space.
pub(crate) struct Kept<H> {
    /// Its place among all who wait at the node.
    pub(crate) place: u64,
    /// The term of its leader.
    pub(crate) term: Term,
    /// The entry before its first one.
    pub(crate) prev: (Index, Term),
    /// The append. Nothing where what the node keeps would have gone past its bound: the entries are gone then as a
    /// lost packet is. Only the first of a range leaves its mark for all that, so that the heartbeats go on as above.
    /// When there is room the mark goes, the next heartbeat gets a no, and the leader sends the entries again.
    pub(crate) held: Option<H>,
}

/// Whether an append of `term` behind `prev` would bring `core` entries that it has to write. One that it refuses, or
/// whose entries it has, writes nothing, so it has nothing to wait for.
pub(crate) fn brings(core: &Raft, term: Term, prev: (Index, Term), entries: &[Entry]) -> bool {
    if term < core.term() || core.role() == Role::Leader || core.stalled() {
        return false;
    }
    let (cut, _) = core.snapshot();
    let follows = prev.0 < cut || core.term_at(prev.0) == Some(prev.1);
    follows
        && entries
            .iter()
            .any(|entry| entry.index > cut && core.term_at(entry.index) != Some(entry.term))
}

/// What the engine accounts for an entry at most, in the log or applied.
pub(crate) fn bytes_of(entry: &Entry) -> u64 {
    let command = match &entry.payload {
        Payload::Command(command) => command.len() as u64,
        Payload::Noop | Payload::Config(_) => 0,
    };
    command + ENTRY_COST
}

/// A client's write, as the line of those that wait sees it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewWork {
    /// The client and the number it gave the write.
    pub number: (u64, u64),
    /// What it takes of the node's memory.
    pub bytes: usize,
}

/// The clients' writes that wait for room, each for the core of its range, in the order in which they came.
///
/// They take as many bytes as the node's inbox may ([`Writes::wait`]). A second copy of one that waits is none of them.
pub(crate) struct Writes<L> {
    of: BTreeMap<RangeId, BTreeMap<u64, (NewWork, L)>>,
    numbers: BTreeSet<(RangeId, u64, u64)>,
    bytes: usize,
}

impl<L> Default for Writes<L> {
    fn default() -> Self {
        Self {
            of: BTreeMap::new(),
            numbers: BTreeSet::new(),
            bytes: 0,
        }
    }
}

impl<L> Writes<L> {
    /// Whether one of `range` waits.
    pub(crate) fn waits(&self, range: RangeId) -> bool {
        self.of.contains_key(&range)
    }

    /// The ranges of which one waits.
    pub(crate) fn ranges(&self) -> impl Iterator<Item = RangeId> + '_ {
        self.of.keys().copied()
    }

    /// Takes a write into the line, at `place`.
    ///
    /// A copy of one that waits already is dropped: the other one gets the answer that is for both. To refuse the copy
    /// would send the client on to another server, and the write could be done there and here.
    ///
    /// # Errors
    ///
    /// The write, if all that wait would take more than `bound` bytes with it. One alone may.
    pub(crate) fn wait(
        &mut self,
        range: RangeId,
        place: u64,
        work: NewWork,
        write: L,
        bound: usize,
    ) -> Result<(), L> {
        let number = (range, work.number.0, work.number.1);
        if self.numbers.contains(&number) {
            return Ok(());
        }
        if self.bytes > 0 && self.bytes.saturating_add(work.bytes) > bound {
            return Err(write);
        }
        self.numbers.insert(number);
        self.bytes += work.bytes;
        self.of
            .entry(range)
            .or_default()
            .insert(place, (work, write));
        Ok(())
    }

    /// The place of the first one of `range`.
    pub(crate) fn first(&self, range: RangeId) -> Option<u64> {
        self.of.get(&range)?.keys().next().copied()
    }

    /// Takes the first one of `range` out of the line.
    pub(crate) fn take(&mut self, range: RangeId) -> Option<L> {
        let waiting = self.of.get_mut(&range)?;
        let (_, (work, write)) = waiting.pop_first()?;
        if waiting.is_empty() {
            self.of.remove(&range);
        }
        self.numbers.remove(&(range, work.number.0, work.number.1));
        self.bytes -= work.bytes;
        Some(write)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LEFT: RangeId = RangeId(2);
    const RIGHT: RangeId = RangeId(3);

    fn work(client: u64, bytes: usize) -> NewWork {
        NewWork {
            number: (client, 1),
            bytes,
        }
    }

    /// The writes of a range go on in the order of coming, and what they took of the memory is free again.
    #[test]
    fn writes_go_on_in_the_order_in_which_they_came() {
        let mut writes = Writes::default();
        for (place, range) in [(1, RIGHT), (2, LEFT), (3, RIGHT)] {
            assert_eq!(
                writes.wait(range, place, work(place, 10), place, 30),
                Ok(())
            );
        }
        assert_eq!(
            (writes.first(LEFT), writes.first(RIGHT)),
            (Some(2), Some(1))
        );
        assert_eq!(
            writes.wait(LEFT, 4, work(4, 1), 4, 30),
            Err(4),
            "past the bound"
        );
        assert_eq!(
            [(); 3].map(|()| writes.take(RIGHT)),
            [Some(1), Some(3), None]
        );
        assert_eq!(writes.wait(LEFT, 5, work(5, 20), 5, 30), Ok(()));
        assert_eq!(writes.ranges().collect::<Vec<_>>(), [LEFT]);
        assert_eq!(
            [(); 3].map(|()| writes.take(LEFT)),
            [Some(2), Some(5), None]
        );
        assert!(!writes.waits(LEFT) && writes.bytes == 0);
    }

    /// A copy of a write that waits is neither kept nor refused, also where the line is full.
    #[test]
    fn a_copy_of_a_write_that_waits_is_dropped() {
        let mut writes = Writes::default();
        assert_eq!(
            writes.wait(LEFT, 1, work(7, 40), "first", 30),
            Ok(()),
            "one alone may"
        );
        assert_eq!(writes.wait(LEFT, 2, work(7, 40), "copy", 30), Ok(()));
        assert_eq!(writes.wait(LEFT, 3, work(8, 1), "other", 30), Err("other"));
        assert_eq!([(); 2].map(|()| writes.take(LEFT)), [Some("first"), None]);
        // Once it has gone on, its copy is for the range's own record of what it proposed.
        assert_eq!(writes.wait(LEFT, 4, work(7, 40), "late", 30), Ok(()));
        assert_eq!(writes.take(LEFT), Some("late"));
    }
}
