//! A replica that a snapshot brings up to date while its range merges, or is frozen for a merge
//! (SHARD.md §6).
//!
//! The replica is away when the entry comes. Copies of the entry apply as nothing and make the log
//! longer, until the leader has a snapshot from behind the entry and has cut its log there. So the
//! replica gets the range's state with the snapshot's table, and never sees the entry. Then it leads
//! the range and is asked for what the state forbids. The attempt is given up while it leads.
// D-NNN

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::TraceEvent;
use ananke_raft::apply::Command;
use ananke_raft::client::Reply;
use ananke_shard::descriptor::RangeDescriptor;
use bytes::Bytes;

use super::crash::{Attempt, Entry, Place};
use super::{AGAIN, LEFT, Pair, RIGHT, Report, SLICE, STEP};
use crate::raft::{leader_of_range, server_addr};
use crate::ranges::fixture;
use crate::split::watch;

/// A leader takes a snapshot once its log has outgrown the last one by this many entries.
const THRESHOLD: u64 = 16;
/// How often a copy of the entry comes.
const FILLS: Duration = Duration::from_millis(5);

/// What a run left in which a snapshot brought a replica the state of its range.
pub struct Fed {
    /// The run.
    pub run: Report,
    /// The entry's index.
    pub index: u64,
    /// The index of the snapshot that the replica installed.
    pub installed: u64,
    /// Whether the replica refused a change of voters as the leader, or what it answered.
    pub change: Result<(), String>,
    /// The same of a put.
    pub put: Result<(), String>,
}

/// One attempt at a merge while the clients work, in which the node that leads neither range is away
/// from before `entry` until the leader's log begins behind it.
///
/// # Panics
///
/// If no snapshot brings the replica over the entry, or if it brings another state than the entry
/// left.
#[must_use]
pub fn fed(seed: u64, entry: Entry) -> Fed {
    let mut pair = Pair::configured(seed, 0.05, |node| {
        let mut config = fixture::config(node);
        config.raft.snapshot_threshold = THRESHOLD;
        config
    });
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    let mut attempt = Attempt::on(pair, entry);
    let away = attempt.server(Place::Follows);
    let node = attempt.pair.cluster.node(away).0;
    attempt.pair.cluster.sim.crash(node);
    let copy = attempt.command(entry);
    let mut have = BTreeSet::new();
    let index = attempt.step_until(entry, |_, fresh| {
        let mut own = fresh.iter().filter_map(|record| {
            let index = entry.recorded_by(&record.event)?;
            have.insert(record.node);
            Some(index)
        });
        own.next_back().filter(|_| have.len() == 2)
    });
    match entry {
        Entry::Begin => attempt.begun = index,
        _ => attempt.frozen = index,
    }
    attempt.pair.cut_the_log(entry.range(), &copy, index);
    let from = attempt.pair.cluster.sim.trace_len();
    attempt.pair.start_again(away);
    let installed = attempt.is_fed(entry, index, away, from);
    let change = Command::Change { voters: vec![1, 2] };
    let put = Command::Put {
        key: Bytes::from_static(if entry.range() == LEFT { b"k0" } else { b"k2" }),
        value: Bytes::from_static(b"fed"),
    };
    let [change, put] = [change, put].map(|asked| attempt.refuses(entry, index, away, &asked));
    for after in [Entry::Freeze, Entry::Abort, Entry::Unfreeze] {
        if after > entry {
            attempt.take(after);
        }
    }
    attempt.pair.run_for(Duration::from_secs(1));
    Fed {
        run: attempt.pair.end(),
        index,
        installed,
        change,
        put,
    }
}

impl Pair {
    /// Sends `copy` to `range`'s leader again and again, until that leader's log begins behind
    /// `index`.
    fn cut_the_log(&mut self, range: u64, copy: &Command, index: u64) {
        let from = self.cluster.sim.trace_len();
        let limit = self.cluster.sim.now() + STEP;
        while self.cluster.sim.now() < limit {
            self.send(range, copy.clone());
            // The other follower cuts its own log, and may do so first.
            let leader = leader_of_range(&self.cluster.sim, range);
            let cut = watch(&mut self.cluster.sim, from, FILLS, SLICE, |record| {
                matches!(&record.event, TraceEvent::RaftCompacted { server, range: of, through }
                    if (*server, *of) == (leader, range) && *through >= index)
                .then_some(())
            });
            if cut.is_some() {
                return;
            }
        }
        self.give_up(&format!("range {range}'s log still held {index}"));
    }
}

impl Attempt {
    /// Runs until a snapshot has brought `away` over `entry` at `index`, and asks that it brought
    /// the state that the entry left. The snapshot's index.
    fn is_fed(&mut self, entry: Entry, index: u64, away: u64, from: usize) -> u64 {
        let node = self.pair.cluster.node(away).0;
        let mut installed = None;
        let sim = &mut self.pair.cluster.sim;
        let stated = watch(sim, from, STEP, SLICE, |record| match &record.event {
            _ if record.node != Some(node) => None,
            TraceEvent::RaftSnapshot {
                range,
                last_index,
                taken: false,
                ..
            } if *range == entry.range() => {
                installed = Some(*last_index);
                None
            }
            TraceEvent::RangeDescriptor {
                range,
                applied,
                state,
                ..
            } if *range == entry.range() && *applied >= index => Some((*applied, state.clone())),
            _ => None,
        });
        let wrong = match (installed, stated) {
            (Some(at), Some((applied, state))) if applied == at && entry.leaves(&state, index) => {
                return at;
            }
            (at, stated) => format!("a snapshot at {at:?}, and then {stated:?}"),
        };
        self.pair.give_up(&format!(
            "server {away} was away for {entry:?} at {index}, and came to its state by {wrong}"
        ))
    }

    /// Asks `away`, as the leader of `entry`'s range, for `asked` until it answers. An error if the
    /// answer is not a refusal that names the range in the state that `entry` at `index` left.
    fn refuses(
        &mut self,
        entry: Entry,
        index: u64,
        away: u64,
        asked: &Command,
    ) -> Result<(), String> {
        let limit = self.pair.cluster.sim.now() + STEP;
        while self.pair.cluster.sim.now() < limit {
            self.pair.give_the_lead(entry.range(), away);
            let to = server_addr(away);
            let (_, answer) = (self.pair.cluster).send_at(entry.range(), asked.clone(), to);
            self.pair.run_for(AGAIN);
            let answer = answer.lock().unwrap().take();
            match answer {
                None | Some(Reply::NotLeader { .. }) => {}
                Some(Reply::RangeMismatch { descriptors })
                    if descriptors.iter().any(|own| {
                        RangeDescriptor::decode(own.clone())
                            .is_ok_and(|own| entry.leaves(&own.state, index))
                    }) =>
                {
                    return Ok(());
                }
                Some(other) => return Err(format!("{asked:?} got {other:?}")),
            }
        }
        Err(format!("{asked:?} got no answer within {STEP:?}"))
    }
}

/// The range that serves nothing while the state of `entry` holds, if one does.
#[must_use]
pub fn closed_by(entry: Entry) -> Option<u64> {
    (entry == Entry::Freeze).then_some(RIGHT)
}
