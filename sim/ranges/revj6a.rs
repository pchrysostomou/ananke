//! Temporary, never merged: a node that lost its store leaves two ranges while their streams hold
//! both of its receive slots. Does the third range come back?
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{MessageId, TraceEvent};
use ananke_raft::message::{Message, SnapshotStatus};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::variant::NodeVariants;

use super::placeholder::Run;
use super::{FIRST_RANGE, NODES};
use crate::raft::{messages_of, server_addr};

const D: u64 = 3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum What {
    /// The two ranges leave the node.
    Leaves,
    /// Nothing changes: the control.
    Stays,
}

#[derive(Clone, Debug)]
pub struct Found {
    pub waits: usize,
    pub back: Option<Duration>,
    pub back_after_a_start: Option<Duration>,
    pub removed: usize,
    pub text: String,
}

fn installed(records: &[TraceRecord], range: u64) -> Option<usize> {
    records.iter().position(|record| {
        matches!(&record.event, TraceEvent::RaftSnapshot { server: D, range: of, taken: false, .. } if *of == range)
    })
}

fn caught_up(records: &[TraceRecord], range: u64) -> Option<usize> {
    records.iter().position(|record| {
        matches!(&record.event, TraceEvent::RaftApply { server: D, range: of, .. } if *of == range)
    })
}

fn first_chunk(sent: &mut BTreeMap<MessageId, u64>, record: &TraceRecord) -> Option<u64> {
    match &record.event {
        TraceEvent::MessageSent { id, to, payload, .. } if *to == server_addr(D) => {
            if let [(range, Message::InstallSnapshot { .. })] = messages_of(payload)[..] {
                sent.insert(*id, range);
            }
            None
        }
        TraceEvent::MessageDelivered { id, .. } => sent.get(id).copied(),
        _ => None,
    }
}

pub fn left(seed: u64, node: NodeVariants, what: What, feed: u64, streams: bool) -> Result<Found, String> {
    let mut run = Run::of(seed, NODES + 1, |config| config.range_variants = RangeVariants::correct())?;
    let users = [FIRST_RANGE, FIRST_RANGE + 1, FIRST_RANGE + 2];
    for (range, leader) in users.into_iter().zip([1, 2, 2]) {
        run.write(range, 8)?;
        run.lead(range, leader, [1, 2, 3])?;
    }
    run.crash(D);
    let (a, b, d) = (run.node(1), run.node(2), run.node(D));
    run.sim().partition(&[d], &[b]);
    let from = run.restart(D, true, |config| {
        config.node = node.clone();
        config.snapshot_cap = 2;
    });
    let slice = Duration::from_micros(50);
    let mut sent = BTreeMap::new();
    let mut held = Vec::new();
    if streams {
        run.until_by(slice, from, "node 1's stream did not reach node 3", |record| {
            first_chunk(&mut sent, record) == Some(users[0])
        })?;
    } else {
        run.sim().run_for(Duration::from_millis(40));
    }
    held.push(users[0]);
    run.sim().partition(&[d], &[a]);
    run.sim().run_for(Duration::from_millis(60));
    run.sim().heal();
    run.sim().partition(&[d], &[a]);
    let at = run.sim().trace_len();
    let mut second = None;
    let mut sent = BTreeMap::new();
    if streams {
        run.until_by(slice, at, "node 2's stream did not reach node 3", |record| {
            let chunk = first_chunk(&mut sent, record).filter(|range| users.contains(range));
            second = second.or(chunk);
            chunk.is_some()
        })?;
    } else {
        run.sim().run_for(Duration::from_millis(40));
    }
    let second = second.unwrap_or(users[1]);
    held.push(second);
    let third = users.into_iter().find(|range| !held.contains(range)).expect("three");
    run.sim().partition(&[d], &[b]);
    run.sim().run_for(Duration::from_millis(60));
    let cut = run.sim().trace_len();
    match what {
        What::Leaves => {
            for range in &held {
                run.change(*range, [1, 2, NODES + 1])?;
            }
        }
        What::Stays => run.sim().run_for(Duration::from_millis(500)),
    }
    // Longer than a leader goes on with a stream that nobody answers.
    run.sim().run_for(Duration::from_secs(2));
    let healed = run.sim().trace_len();
    let healed_at = run.sim().now();
    run.sim().heal();
    run.sim().run_for(Duration::from_secs(feed));
    let records = run.sim().trace_from(healed);
    let until = |at: Option<usize>| at.map(|at| records[at].at.duration_since(healed_at));
    let back = until(installed(&records, third)).or_else(|| until(caught_up(&records, third)));
    let waits = records
        .iter()
        .filter(|record| match &record.event {
            TraceEvent::MessageSent { from, payload, .. } if *from == server_addr(D) => messages_of(payload)
                .iter()
                .any(|(range, message)| {
                    *range == third
                        && matches!(message, Message::InstallSnapshotResponse { status: SnapshotStatus::Waiting, .. })
                }),
            _ => false,
        })
        .count();
    let removed = records
        .iter()
        .filter(|record| matches!(&record.event, TraceEvent::RangeRemoved { range, .. } if held.contains(range)))
        .count();
    let installs: BTreeSet<u64> = users.into_iter().filter(|range| installed(&records, *range).is_some()).collect();
    let before = run.sim().trace_from(from);
    let early: Vec<u64> = users.into_iter().filter(|range| installed(&before[..cut - from], *range).is_some()).collect();
    run.crash(D);
    let again = run.restart(D, false, |config| {
        config.node = node;
        config.snapshot_cap = 2;
    });
    let started = run.sim().now();
    run.sim().run_for(Duration::from_secs(3));
    let after = run.sim().trace_from(again);
    let back_after_a_start = installed(&after, third)
        .or_else(|| caught_up(&after, third))
        .map(|at| after[at].at.duration_since(started));
    Ok(Found {
        waits,
        back,
        back_after_a_start,
        removed,
        text: format!("held {held:?} third {third} installed before the heal {early:?}, after it {installs:?}"),
    })
}
