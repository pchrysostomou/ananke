//! **Taken in again by the log** (SHARD.md §6, §7 step 2). As in `moved`, an operator gives a server's
//! place in both ranges to a fourth node while the server is cut off, the left range takes the right one in,
//! and the server gets its place in the merged range again as the cut ends. But here no leader ever cuts a log. So the
//! entries lead the server from where it was to the merge, and there it stands still: it has a replica of the
//! right range that is live, which no `Merge` may take in.
//!
//! - On nodes as they are, the leader does not count the server before it has applied the merge. It gets a
//!   snapshot from the merge or later, which ends the old replica, and only then it is a voter.
//! - Under `JoinWithoutTheMerge` the leader counts it as soon as it has the log. Then the server is a voter
//!   that stands still. [`leaderless`] cuts the leader off at that moment, so nobody has a majority without
//!   the server's vote. This is the run in which a stalled replica is asked for its vote: elsewhere only a
//!   server that lost its store stalls, and that one votes for nobody anyhow (RAFT.md §3).
//! - In [`left_out`] the leader that is taking the server in crashes while the server stands still. The change
//!   goes with that leader's office, and nobody asks for it again. So no snapshot comes, and the server's node
//!   has to delete the replica (§7, step 5).
//! - In [`never_fed`] no snapshot can come: to the server's node nothing proves that the right range has ended
//!   (`EndedRangeStandsInTheWay`), so its old replica refuses each one. This is the run that breaks the bound
//!   on a stall (§8).
// D-276, D-NNN

use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{ClientOp, Instant, NodeId, TraceEvent};
use ananke_raft::apply::Command;
use ananke_shard::invariants::{LEFT_OUT_BOUND, STALL_BOUND};
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use bytes::Bytes;

use super::apart::AWAY;
use super::coordinated::STUCK;
use super::{AGAIN, FAULTS, LEFT, Pair, RIGHT, Report, SLICE, across};
use crate::raft;
use crate::ranges::NODES;
use crate::split::watch;

/// No log comes to so many entries in a run.
const NEVER: u64 = 1 << 40;
/// How long the merged range is without its leader: five elections' time at the least. A replica that stood
/// still and led all the same would collect the clients' reads, and its node stops itself at too many.
const LEADERLESS: Duration = Duration::from_secs(1);

/// What a run left.
pub struct Whole {
    /// The run.
    pub run: Report,
    /// The server that was taken in again.
    pub server: u64,
    /// The merge's index in the left range's log.
    pub merge: u64,
    /// The voters of each configuration that names the server as a voter and that a leader appended behind the
    /// cut, each with whether the server had applied the merge by then.
    pub joined: Vec<bool>,
    /// When it first said that it stands still, and when the snapshot was installed that ended this.
    pub stood: (Instant, Instant),
    /// What it was asked for while it stood still as a voter: the candidate, and whether it granted the vote.
    pub votes: Vec<(u64, bool)>,
    /// The first role but a follower's that it took while it stood still, if any.
    pub stood_as: Option<&'static str>,
    /// What clients that ask it first got of the two keys that were written behind the merge.
    pub read: [Option<Option<Bytes>>; 2],
    /// Whether it answered each itself.
    pub answered: [bool; 2],
}

/// The server is a voter only behind the merge.
#[must_use]
pub fn taken_in(seed: u64) -> Whole {
    run(seed, RangeVariants::correct(), false)
}

/// The server is a voter that stands still, and the merged range loses its leader.
#[must_use]
pub fn leaderless(seed: u64) -> Whole {
    run(
        seed,
        RangeVariants::of(&[RangeVariant::JoinWithoutTheMerge]),
        true,
    )
}

/// A run on nodes with `variants` up to the merge, whose index comes last. The server between is cut off, and
/// its place in both ranges is another's. No leader cuts a log.
fn moved_out(seed: u64, variants: RangeVariants) -> (Pair, u64, u64) {
    let config = move |node| {
        let mut config = across::config(variants)(node);
        config.raft.snapshot_threshold = NEVER;
        config
    };
    let mut pair = Pair::of(seed, FAULTS, 1..=AWAY, config);
    pair.registers(AWAY);
    pair.clients_work();
    pair.run_for(Duration::from_millis(300));
    let server = pair.one_is_down();
    for range in [LEFT, RIGHT] {
        pair.moves(range, server, AWAY);
    }
    pair.asks_until_the_merge_is_proposed();
    let merge = pair.merges_and_is_written();
    (pair, server, merge)
}

/// When `record` says that the replica of the merged range on `node` stands still.
fn stalls(record: &TraceRecord, node: NodeId) -> Option<Instant> {
    let stalls = matches!(
        record.event,
        TraceEvent::RangeMergeStalled { range: LEFT, .. }
    );
    (stalls && record.node == Some(node)).then_some(record.at)
}

/// The first role but a follower's that `server` took in the merged range, in the `records` from where it
/// stands still to the end of that. A candidate's own vote is not in the trace, and its role is.
fn stands<'a>(
    records: impl IntoIterator<Item = &'a TraceRecord>,
    server: u64,
    stalls: impl Fn(&TraceRecord) -> Option<Instant>,
    ends: impl Fn(&TraceRecord) -> Option<Instant>,
) -> Option<&'static str> {
    let still = records
        .into_iter()
        .skip_while(|&record| stalls(record).is_none());
    let mut still = still.take_while(|&record| ends(record).is_none());
    still.find_map(|record| match record.event {
        TraceEvent::RaftTerm {
            server: by,
            range: LEFT,
            role,
            ..
        } if by == server && role != "follower" => Some(role),
        _ => None,
    })
}

/// What a run left in which the server was left out while it stood still.
pub struct LeftOut {
    /// The run.
    pub run: Report,
    /// How long after the crash of the leader that was taking it in its node had deleted the replica, if it did
    /// within the bound.
    pub took: Option<Duration>,
}

/// The change that is to take the server in is gone with its leader while the server stands still.
#[must_use]
pub fn left_out(seed: u64) -> LeftOut {
    let (mut pair, server, _) = moved_out(seed, RangeVariants::correct());
    let node = pair.cluster.node(server).0;
    let from = pair.cluster.sim.trace_len();
    pair.begins_to_take_in();
    pair.until(from, "the stall at the merge", |record| {
        stalls(record, node)
    });
    let leader = raft::leader_of_range(&pair.cluster.sim, LEFT);
    pair.cluster.sim.crash(pair.cluster.node(leader).0);
    let crashed = pair.cluster.sim.now();
    let from = pair.cluster.sim.trace_len();
    // Long enough for the check to name a replica that stays.
    let long = LEFT_OUT_BOUND + Duration::from_secs(1);
    let gone = watch(&mut pair.cluster.sim, from, long, SLICE, |record| {
        let gone = matches!(record.event, TraceEvent::RangeRemoved { range: LEFT, .. });
        (gone && record.node == Some(node)).then_some(record.at)
    });
    pair.start_again(leader);
    let whole = pair.cluster.sim.trace_len();
    pair.every_key(whole, |op| matches!(op, ClientOp::Get { .. }));
    LeftOut {
        run: pair.end(),
        took: gone.map(|at| at.duration_since(crashed)),
    }
}

/// The server stands still at the merge, and its old right range refuses every snapshot that would end this.
/// Nothing is cut off after that and no node crashes. The run, which is over a second behind the bound on a
/// stall, and when the server first said that it stands still.
// D-NNN
#[must_use]
pub fn never_fed(seed: u64) -> (Report, Instant) {
    let variants = RangeVariants::of(&[RangeVariant::EndedRangeStandsInTheWay]);
    let (mut pair, server, _) = moved_out(seed, variants);
    let node = pair.cluster.node(server).0;
    let from = pair.cluster.sim.trace_len();
    pair.begins_to_take_in();
    let stood = pair.until(from, "the stall at the merge", |record| {
        stalls(record, node)
    });
    pair.run_for(STALL_BOUND + Duration::from_secs(1));
    (pair.end(), stood)
}

fn run(seed: u64, variants: RangeVariants, cuts_the_leader: bool) -> Whole {
    let (mut pair, server, merge) = moved_out(seed, variants);
    let node = pair.cluster.node(server).0;
    let from = pair.cluster.sim.trace_len();
    let stalls = |record: &TraceRecord| stalls(record, node);
    let installs = |record: &TraceRecord| match record.event {
        TraceEvent::RaftSnapshot {
            range: LEFT,
            last_index,
            taken: false,
            ..
        } if record.node == Some(node) && last_index >= merge => Some(record.at),
        _ => None,
    };
    // A leader appends the configuration before anybody else has it, so its own record is the first.
    let counts = |record: &TraceRecord| match &record.event {
        TraceEvent::RaftConfig {
            range: LEFT,
            old,
            new,
            ..
        } if record.node != Some(node) => {
            (old.contains(&server) || new.contains(&server)).then_some(())
        }
        _ => None,
    };
    let mut cut = None;
    if cuts_the_leader {
        pair.begins_to_take_in();
        pair.until(from, "the server as a voter", counts);
        pair.until(from, "the stall at the merge", stalls);
        let leader = raft::leader_of_range(&pair.cluster.sim, LEFT);
        // The change has to outlive the leader, and somebody who stays has to ask the server for its vote: so
        // another voter of the new configuration has the entry before the cut. One that leaves does not stand.
        pair.until(from, "the change on a voter that stays", |record| {
            let TraceEvent::RaftConfig {
                server: by,
                range: LEFT,
                new,
                ..
            } = &record.event
            else {
                return None;
            };
            let stays = *by != leader && *by != server && new.contains(by);
            (stays && new.contains(&server)).then_some(())
        });
        pair.cluster.isolate(pair.cluster.node(leader).0);
        let begun = pair.cluster.sim.trace_len();
        pair.run_for(LEADERLESS);
        cut = Some(begun..pair.cluster.sim.trace_len());
        // A server that stands now goes on with that, and the snapshot that this run waits for may never come.
        let so_far = pair.cluster.sim.trace_from(from);
        if let Some(role) = stands(&so_far, server, stalls, installs) {
            pair.give_up(&format!(
                "it stands for election while it stands still, as a {role}"
            ));
        }
        pair.cluster.sim.heal();
    } else if !pair.takes_back(STUCK).1 {
        pair.give_up("the merged range did not take the server in again");
    }
    pair.until(from, "a snapshot from the merge or later", installs);
    pair.leads_next(server);
    let (read, answered) = pair.both_are_read_at(server);
    let run = pair.end();
    let stood = run.records[from..].iter().find_map(stalls);
    let ended = run.records[from..].iter().find_map(installs);
    let past = |at: usize| {
        run.records[from..at]
            .iter()
            .any(|record| installs(record).is_some())
    };
    let joined = (from..run.records.len()).filter(|at| counts(&run.records[*at]).is_some());
    let votes = cut.map_or(&[][..], |cut| &run.records[cut]).iter();
    let votes = votes.filter_map(|record| match record.event {
        TraceEvent::RaftVote {
            server: by,
            range: LEFT,
            candidate,
            granted,
            ..
        } if by == server => Some((candidate, granted)),
        _ => None,
    });
    Whole {
        server,
        merge,
        joined: joined.map(past).collect(),
        stood: (
            stood.unwrap_or_else(|| {
                panic!("seed {seed}: the server never stood still at the merge")
            }),
            ended.expect("the run waited for it"),
        ),
        votes: votes.collect(),
        stood_as: stands(&run.records[from..], server, stalls, installs),
        read,
        answered,
        run,
    }
}

impl Pair {
    /// The operator asks for the voters as they were before the server was moved out, and the cut ends as soon
    /// as a leader has begun that change.
    fn begins_to_take_in(&mut self) {
        let voters: Vec<u64> = (1..=NODES).collect();
        let limit = self.cluster.sim.now() + STUCK;
        while self.cluster.sim.now() < limit {
            let from = self.cluster.sim.trace_len();
            let command = Command::Change {
                voters: voters.clone(),
            };
            self.send(LEFT, command);
            let begun = watch(&mut self.cluster.sim, from, AGAIN, SLICE, |record| {
                matches!(&record.event, TraceEvent::RaftChangeAccepted { range: LEFT, voters: to, .. }
                    if *to == voters)
                .then_some(())
            });
            if begun.is_some() {
                return self.cluster.sim.heal();
            }
        }
        self.give_up("no leader began to take the server in again")
    }
}
