//! **What a placeholder's vote is for, and what its node keeps of it** (SHARD.md §5, Q22; D-251):
//! directed runs on the four nodes of [`split`](super), with P on nodes 1 to 3. P splits while the
//! follower `x` is cut off, so the other two make the right half R and `x` does not. R's leader
//! crashes as `x` comes back. Of R's voters one is left that has its log, and it can lead R only
//! with the vote of `x`, which holds a placeholder of R.
//!
//! **One store lost, another node behind** ([`run_lost_and_behind`], ananke#220). P's log is
//! compacted past the split, so `x`'s P passes it by a snapshot, which makes no R. The node that
//! crashed starts again at once, on an empty store: its placeholder of R never votes, because
//! nobody can say what the lost store had promised. All three nodes run and are connected from
//! then on. If `x` does not vote either, R has no leader for as long as the run lasts, though one
//! store was lost and no write.
//!
//! **Two candidates in one term** ([`run_two_candidates`]). R's leader comes back on its own
//! disk, so R has two voters with its log, and either can stand. The driver keeps them apart: `x`
//! votes for the one that was left, which takes office in that term and is cut off. Then the
//! other comes back, and hears `x` alone. Its first election is for the same term. In between
//! `x`'s vote has to last through one of two things ([`Between`]): a restart, or the apply of the
//! split, which makes a replica of R where the placeholder was. If it is lost, two servers lead
//! R in one term.
// D-251

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::{Sim, TraceRecord};
use ananke_env::{Environment, NodeId, RangeCause, TraceEvent};
use ananke_raft::client::Reply;
use ananke_raft::core::Variants;
use ananke_raft::store::mark_store_lost;
use ananke_shard::client::RangedResponse;
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;

use super::restated::step_until;
use super::{
    NODES, PARENT, Prefix, Report, SETTLE, SLICE, SPLIT_BUDGET, Shape, checked, cut_and_split,
    leader_of, prefix, server_config_with, spawn,
};
use crate::raft::client_addr;

/// The longest frame that reaches `x` from P's leader until `x` has voted, where the run holds P's
/// log back: a request for a vote is shorter, and an append with one of the writer's values is
/// longer.
pub const VOTE_FRAME: usize = 512;
/// How long [`run_lost_and_behind`] runs from the loss on: more than twenty of the longest
/// election timeouts.
pub const AFTER_THE_LOSS: Duration = Duration::from_secs(8);
/// How long after the loss R has a leader, at most: more than twice the longest of seeds 0 to 9,999,
/// 208 ms.
pub const LEADER_WITHIN: Duration = Duration::from_millis(500);
/// How long after the loss a client has its first answer to a write, at most: nearly twice the
/// longest of seeds 0 to 9,999, 806 ms. The write waits for a second replica of R. A placeholder
/// acknowledges nothing, so the leader streams its snapshot to `x` and to the store that was lost
/// first. On 602 of the first 1,000 seeds it loses its office meanwhile, because it hears no voter
/// with a replica for an election timeout, and is elected once more.
pub const ANSWERED_WITHIN: Duration = Duration::from_millis(1_500);
/// How often a server takes office in R until a client has its first answer, at most. The first
/// office can end before the first chunk of R's snapshot is acknowledged, and one more while the
/// followers install what they have. That makes three, and seeds 0 to 9,999 have no more. Two more
/// are let go for runs that nobody has seen.
pub const MOST_OFFICES: usize = 5;
/// The same in [`run_long`]. Seeds 0 to 9,999 have five at most, and 25 at least where an
/// acknowledged chunk counts for nothing and a stream is of one office. Where the stream outlives
/// its office it is 17 at least, on seeds 0 to 999.
pub const MOST_OFFICES_LONG: usize = 6;
/// How long R's snapshot streams in [`run_long`], at least: ten windows of check quorum.
pub const LONG_STREAM: Duration = Duration::from_secs(1);
/// How long each operation of its disk takes on the node that is left, in the runs with a slow disk
/// there ([`run_slow_disk`]), and how long after the loss a client has its first answer to a write
/// there, at most: one pair for each seed, in turn. The longest of seeds 0 to 999 took 2.7 s, 6.7 s
/// and 20.0 s.
///
/// At 30 ms the node cannot lead at all. An office's first entry is on the disk after 114 ms, and
/// check quorum asks after 100 ms who has answered. A whole range has another server that leads.
pub const SLOW_DISKS: [(Duration, Duration); 3] = [
    (Duration::from_millis(5), Duration::from_secs(5)),
    (Duration::from_millis(10), Duration::from_secs(12)),
    (Duration::from_millis(20), Duration::from_secs(35)),
];
/// The disk of 30 ms an operation, on which only a whole range serves.
pub const SLOWEST_DISK: Duration = Duration::from_millis(30);
/// How long the second candidate has `x` alone.
const APART: Duration = Duration::from_millis(1_500);

/// What stands between the two candidates' requests to `x`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Between {
    /// `x` crashes and starts again on its disk.
    Restart,
    /// `x` applies P's split, and has a replica of R.
    TheSplit,
}

/// What one of the runs built and traced.
#[derive(Clone, Debug)]
pub struct Stood {
    /// The seed.
    pub seed: u64,
    /// The node that was cut off while P split.
    pub x: u64,
    /// The node that had R and was not crashed.
    pub stays: u64,
    /// R's leader before, which crashed: its store was lost, or it stands second.
    pub crashed: u64,
    /// Whether the driver took the store of the one that crashed. Every other store is the run's
    /// to keep: nothing is wrong with any disk here but what a crash tears.
    pub taken: bool,
    /// The right half's id.
    pub right: u64,
    /// The place among the records of the crash.
    pub from: usize,
    /// The records of the whole run.
    pub records: Vec<TraceRecord>,
    /// The start of the run, for what is asked of `x`'s P there.
    report: Report,
}

fn on(record: &TraceRecord, node: u64) -> bool {
    record.node.map(|at| u64::from(at.get())) == Some(node)
}

impl Stood {
    /// Every check of the run, to its end, and that no server gave a store up that the driver left
    /// alone. A server that comes back without its ranges makes these runs show nothing.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    // D-266: a crash alone never costs a store.
    pub fn check(&self) -> Result<(), String> {
        checked(self.seed, &self.records, None)?;
        for record in &self.records {
            if let TraceEvent::RaftRefused { server, reason } = &record.event
                && !(self.taken && *server == self.crashed)
            {
                let seed = self.seed;
                return Err(format!(
                    "seed {seed}: a crash cost server {server} its store: {reason}"
                ));
            }
        }
        Ok(())
    }

    /// The moment that the first night of ananke#422 found, on the node that crashed. The last
    /// record of a memtable had no sync yet when its table was written. The flush synced the log
    /// through it before the manifest named it, and the crash came before another sync. The
    /// number of that record, or `None` where the crash met another moment. A correct server
    /// writes without a sync only where it ends the record of an open split
    /// (`open_splits::close`), so it is the end of a split.
    // D-266: the log is synced through what a manifest names as flushed.
    #[must_use]
    pub fn flushed_the_end_of_a_split(&self) -> Option<u64> {
        let before = self.records[..self.from].iter();
        let before = before.filter(|record| on(record, self.crashed));
        let before: Vec<_> = before.map(|record| &record.event).collect();
        // Through which record the log is synced after the first `count` events.
        let synced = |count: usize| {
            let mut last = before[..count].iter().rev();
            last.find_map(|event| match event {
                TraceEvent::WalSynced { up_to, .. } => Some(*up_to),
                _ => None,
            })
        };
        let named = |event: &TraceEvent| match event {
            TraceEvent::ManifestWritten { flushed_seq, .. } => Some(*flushed_seq),
            _ => None,
        };
        let end = before.iter().rev().find_map(|event| named(event))?;
        let manifest = before.iter().position(|event| named(event) == Some(end))?;
        let table = before[..manifest].iter().rposition(
            |event| matches!(event, TraceEvent::SstWritten { max_seq, .. } if *max_seq == end),
        )?;
        let own = synced(table) < Some(end) && synced(manifest) == Some(end);
        (own && synced(before.len()) == Some(end)).then_some(end)
    }

    /// That `x`'s P passed the split by a snapshot, and that `x` had nothing of R but what a
    /// snapshot brought.
    ///
    /// # Errors
    ///
    /// What was not so.
    pub fn is_behind(&self) -> Result<(), String> {
        let mut report = self.report.clone();
        report.records.clone_from(&self.records);
        report.premise()
    }

    /// Who took office in R since the crash: the server, its term, and how long after the crash.
    #[must_use]
    pub fn leaders(&self) -> Vec<(u64, u64, Duration)> {
        let since = &self.records[self.from..];
        let led = since.iter().filter_map(|record| match record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if range == self.right => Some((server, term, self.after(record))),
            _ => None,
        });
        led.collect()
    }

    /// The first term that two servers led R in, over the whole run, and whether the first of the
    /// two took office before the crash.
    #[must_use]
    pub fn led_twice(&self) -> Option<(u64, bool)> {
        let mut led = BTreeMap::new();
        let records = self.records.iter().enumerate();
        let mut twice = records.filter_map(|(at, record)| match record.event {
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } if range == self.right => {
                let &mut (first, of) = led.entry(term).or_insert((server, at));
                (first != server).then_some((term, of < self.from))
            }
            _ => None,
        });
        twice.next()
    }

    /// How often a server took office in R from the crash to the first answered write, or to the
    /// end of the run where none was answered.
    #[must_use]
    pub fn offices(&self) -> usize {
        let served = self.served().unwrap_or(Duration::MAX);
        self.leaders().iter().filter(|led| led.2 <= served).count()
    }

    /// For how long the stream that gave R its second replica since the crash went on in one office,
    /// the one in which it ended: from its opening to the replica, or from the last time that a
    /// server took office in R, if that came later. `None` where no snapshot of R was installed.
    #[must_use]
    pub fn second_copy(&self) -> Option<Duration> {
        let since = &self.records[self.from..];
        let made = self.second_made()?;
        let at = u64::from(since[made].node?.get());
        let opened = since[..made].iter().rfind(|record| {
            matches!(record.event, TraceEvent::RaftSnapshotStreams { range, to, .. }
                if (range, to) == (self.right, at))
        })?;
        let (from, to) = (self.after(opened), self.after(&since[made]));
        let leaders = self.leaders();
        let offices = leaders.iter().map(|led| led.2).filter(|led| *led < to);
        Some(to - offices.fold(from, Duration::max))
    }

    /// How long after the crash the second replica of R was made by a snapshot.
    #[must_use]
    pub fn copied(&self) -> Option<Duration> {
        let made = self.second_made()?;
        Some(self.after(&self.records[self.from + made]))
    }

    /// The place of that replica's creation among the records since the crash.
    fn second_made(&self) -> Option<usize> {
        self.records[self.from..].iter().position(|record| {
            matches!(record.event, TraceEvent::RangeCreated { range, cause: RangeCause::Snapshot, .. }
                if range == self.right)
        })
    }

    /// The votes that `x` gave in R since the crash: for whom, the term, and whether `x` had a
    /// replica of R.
    #[must_use]
    pub fn votes_of_x(&self) -> Vec<(u64, u64, bool)> {
        let mut made = false;
        let mut votes = Vec::new();
        for record in self.records[self.from..]
            .iter()
            .filter(|record| on(record, self.x))
        {
            match record.event {
                TraceEvent::RangeCreated { range, .. } if range == self.right => made = true,
                TraceEvent::RaftVote {
                    range,
                    term,
                    candidate,
                    granted: true,
                    pre: false,
                    ..
                } if range == self.right && candidate != self.x => {
                    votes.push((candidate, term, made));
                }
                _ => {}
            }
        }
        votes
    }

    /// How long after the crash the writer had the first answer to a write that R's leader
    /// proposed since.
    #[must_use]
    pub fn served(&self) -> Option<Duration> {
        let mut proposed = BTreeSet::new();
        let mut answers = BTreeMap::new();
        for record in &self.records[self.from..] {
            match &record.event {
                TraceEvent::RaftProposed {
                    range, client, seq, ..
                } if (*range, *client) == (self.right, 1) => {
                    proposed.insert(*seq);
                }
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if *to == client_addr(1) => {
                    if let Ok(answer) = RangedResponse::decode(payload.bytes().clone())
                        && matches!(answer.response.reply, Reply::Outcome(_))
                        && proposed.contains(&answer.response.seq)
                    {
                        answers.insert(*id, answer.response.seq);
                    }
                }
                TraceEvent::MessageDelivered { id, .. } if answers.contains_key(id) => {
                    return Some(self.after(record));
                }
                _ => {}
            }
        }
        None
    }

    fn after(&self, record: &TraceRecord) -> Duration {
        record.at.duration_since(self.records[self.from].at)
    }
}

/// `prefix` or `cut_and_split`, whose shape every seed reaches.
fn built(seed: u64, prefix: Result<Prefix, Box<Report>>) -> Prefix {
    prefix.unwrap_or_else(|report| panic!("seed {seed}: {:?}", report.unbuilt))
}

/// The node of server `id`.
fn node(nodes: &[NodeId], id: u64) -> NodeId {
    nodes[usize::try_from(id - 1).expect("small")]
}

/// Cuts the servers `a` and `b` off from each other.
fn cut(sim: &mut Sim, nodes: &[NodeId], a: u64, b: u64) {
    sim.block(node(nodes, a), node(nodes, b));
    sim.block(node(nodes, b), node(nodes, a));
}

/// Whether every voter of R but `x` has R, and who leads it.
fn led_by_one_of_two(sim: &Sim, right: u64) -> Option<u64> {
    let records = sim.trace();
    let made = records.iter().filter(
        |record| matches!(record.event, TraceEvent::RangeCreated { range, .. } if range == right),
    );
    let made: BTreeSet<_> = made.filter_map(|record| record.node).collect();
    leader_of(&records, right).filter(|_| made.len() == 2)
}

/// ananke#220 on one seed: R's leader loses its store, `x` is behind, and the third node, which
/// has R, is left. All three run from then on, with every link open.
///
/// # Panics
///
/// The start of the shape was not built. The message names the seed.
#[must_use]
pub fn run_lost_and_behind(seed: u64, variants: RangeVariants) -> Stood {
    let correct = NodeVariants::correct();
    lost_and_behind(seed, variants, correct, Shape::Vote, None, Store::Lost)
}

/// [`run_lost_and_behind`] with an R so long that its snapshot streams for tens of the windows in
/// which a leader has to hear a majority, on cores with Raft's variants `raft`.
///
/// # Panics
///
/// The start of the shape was not built. The message names the seed.
#[must_use]
pub fn run_long(seed: u64, raft: Variants, nodes: NodeVariants) -> Stood {
    let correct = RangeVariants::correct();
    let long = Shape::Long(raft);
    lost_and_behind(seed, correct, nodes, long, None, Store::Lost)
}

/// [`run_lost_and_behind`] where each operation of the disk of the node that is left takes `disk`
/// from the loss on, for `lasts`. So its take of R, which its followers need before the first chunk,
/// can last for several of the windows in which a leader has to hear a majority. So can the opening
/// of a stream, and reading one chunk can take most of a window. No office is sure to see a chunk
/// acknowledged.
///
/// # Panics
///
/// The start of the shape was not built. The message names the seed.
#[must_use]
pub fn run_slow_disk(
    seed: u64,
    variants: RangeVariants,
    nodes: NodeVariants,
    (disk, lasts): (Duration, Duration),
) -> Stood {
    let slow = Some((disk, lasts));
    lost_and_behind(seed, variants, nodes, Shape::Vote, slow, Store::Lost)
}

/// [`run_slow_disk`] for [`AFTER_THE_LOSS`], where the node that crashed comes back on its own store.
/// R has two copies from the start then: what a disk of that speed lets a whole range do.
///
/// # Panics
///
/// The start of the shape was not built. The message names the seed.
#[must_use]
pub fn run_slow_disk_whole(seed: u64, disk: Duration) -> Stood {
    let (ranges, nodes) = (RangeVariants::correct(), NodeVariants::correct());
    let slow = Some((disk, AFTER_THE_LOSS));
    lost_and_behind(seed, ranges, nodes, Shape::Vote, slow, Store::Kept)
}

/// What the node that crashed comes back on.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Store {
    /// An empty store: its own is marked as lost.
    Lost,
    /// Its own.
    Kept,
}

fn lost_and_behind(
    seed: u64,
    variants: RangeVariants,
    of_nodes: NodeVariants,
    of: Shape,
    slow: Option<(Duration, Duration)>,
    store: Store,
) -> Stood {
    let shape = prefix(seed, variants, of_nodes, of);
    let Prefix {
        mut sim,
        nodes,
        report,
        ..
    } = built(seed, shape);
    let (x, right) = (report.x, report.split.expect("P has split").1);
    let lost = led_by_one_of_two(&sim, right);
    let lost = lost.unwrap_or_else(|| panic!("seed {seed}: R had no leader at the loss"));
    let from = sim.trace_len();
    let at = node(&nodes, lost);
    sim.crash(at);
    sim.heal();
    if let Some((disk, _)) = slow {
        sim.set_disk_delay(node(&nodes, left(x, lost)), disk, disk);
    }
    sim.restart(at);
    let env = sim.env(at);
    env.clone().spawn("node", async move {
        let config = server_config_with(lost, variants, of_nodes, of);
        if store == Store::Lost {
            mark_store_lost(&env, &config.engine.dir, "lost by the run")
                .await
                .expect("the mark is written");
        }
        let _ = ananke_shard::server::run(env, config).await;
    });
    sim.run_for(slow.map_or(AFTER_THE_LOSS, |(_, lasts)| lasts));
    stood(&sim, report, (lost, right, from), x, true)
}

/// The one of R's three voters that is neither `a` nor `b`.
fn left(a: u64, b: u64) -> u64 {
    let left = (1..NODES).find(|id| *id != a && *id != b);
    left.expect("three nodes had P")
}

fn stood(
    sim: &Sim,
    report: Report,
    (crashed, right, from): (u64, u64, usize),
    x: u64,
    taken: bool,
) -> Stood {
    Stood {
        seed: report.seed,
        x,
        stays: left(x, crashed),
        crashed,
        taken,
        right,
        from,
        records: sim.trace(),
        report,
    }
}

/// Two candidates of R in one term on one seed, with `between` between their requests to `x`.
///
/// # Panics
///
/// A step of the run did not happen on a live cluster. The message names the seed.
#[must_use]
pub fn run_two_candidates(seed: u64, variants: RangeVariants, between: Between) -> Stood {
    let correct = NodeVariants::correct();
    let (shape, start) = match between {
        Between::Restart => (Shape::Vote, prefix(seed, variants, correct, Shape::Vote)),
        Between::TheSplit => (
            Shape::Behind,
            cut_and_split(seed, variants, correct, Shape::Behind),
        ),
    };
    let Prefix {
        mut sim,
        nodes,
        report,
        ..
    } = built(seed, start);
    let (x, right) = (report.x, report.split.expect("P has split").1);
    let give_up = sim.now() + SPLIT_BUDGET;
    let second = loop {
        if let Some(leader) = led_by_one_of_two(&sim, right) {
            break leader;
        }
        assert!(sim.now() < give_up, "seed {seed}: R had no leader");
        sim.run_for(SLICE);
    };
    let first = (1..NODES).find(|id| *id != x && *id != second);
    let first = first.expect("three nodes had P");
    let start_again = |sim: &mut Sim, id: u64| {
        sim.restart(node(&nodes, id));
        spawn(sim, node(&nodes, id), id, (variants, correct), shape);
    };
    let from = sim.trace_len();
    let mut seen = from;
    sim.crash(node(&nodes, second));
    sim.heal();
    if between == Between::TheSplit {
        sim.limit_frames(node(&nodes, first), node(&nodes, x), VOTE_FRAME);
    }
    // `x` votes for the first, which takes office.
    let voted = step_until(&mut sim, &mut seen, "x did not vote", |record| {
        on(record, x)
            && matches!(record.event, TraceEvent::RaftVote {
                range, candidate, granted: true, pre: false, ..
            } if (range, candidate) == (right, first))
    });
    let TraceEvent::RaftVote { term: of, .. } = voted else {
        unreachable!("found by its event");
    };
    step_until(&mut sim, &mut seen, "the first did not lead", |record| {
        matches!(record.event, TraceEvent::RaftLeader { server, range, term, .. }
            if (server, range, term) == (first, right, of))
    });
    sim.heal();
    match between {
        Between::Restart => {
            cut(&mut sim, &nodes, first, x);
            sim.crash(node(&nodes, x));
            start_again(&mut sim, x);
        }
        Between::TheSplit => {
            step_until(&mut sim, &mut seen, "x did not split P", |record| {
                on(record, x)
                    && matches!(record.event, TraceEvent::RangeCreated {
                        range, cause: RangeCause::Split, ..
                    } if range == right)
            });
            cut(&mut sim, &nodes, first, x);
        }
    }
    // The second comes back to `x` alone.
    cut(&mut sim, &nodes, first, second);
    start_again(&mut sim, second);
    sim.run_for(APART);
    sim.heal();
    sim.run_for(SETTLE);
    debug_assert_ne!(right, PARENT);
    stood(&sim, report, (second, right, from), x, false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The stream that gave R its second replica is measured in the office in which it ended. If a
    /// server takes office in R in the middle of it, what came behind that is the measure. An
    /// office of another range changes nothing, and neither does one that begins when the replica
    /// is there.
    // D-270, D-049
    #[test]
    fn a_stream_is_measured_in_the_office_in_which_it_ends() {
        let run = run_long(0, Variants::correct(), NodeVariants::correct());
        let took = run.second_copy().expect("a stream gives R its second copy");
        let made = run.from + run.second_made().expect("R has a second copy");
        let ended = run.after(&run.records[made]);
        let with_an_office = |place: usize, range: u64| {
            let mut run = run.clone();
            let mut led = run.records[place].clone();
            led.event = TraceEvent::RaftLeader {
                server: run.stays,
                range,
                term: u64::MAX,
                last_index: 0,
            };
            run.records.insert(place, led);
            run.second_copy()
        };
        let inside = run.records[..made]
            .iter()
            .rposition(|record| run.after(record) + took / 2 <= ended)
            .expect("records stand inside the stream");
        let left = ended - run.after(&run.records[inside]);
        assert!(took / 2 <= left && left < took, "{left:?} of {took:?}");
        assert_eq!(with_an_office(inside, run.right), Some(left));
        assert_eq!(with_an_office(inside, run.right + 1), Some(took));
        assert_eq!(with_an_office(made + 1, run.right), Some(took));
    }
}
