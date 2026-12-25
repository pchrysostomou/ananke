//! A learner that applies a split from the log (SHARD.md §5, Q23; §10). X splits, and the
//! operator moves X's left half from node 3 to node 4 at once. X's last checkpoint is from before
//! the split, so node 4 installs X with its old span, right half and all, and then applies the
//! split as any follower does. It is a learner by then and no voter, so it narrows X, deletes the
//! right half's keys and makes no replica of the right half. Nodes 1, 2 and 3 make one each.
//!
//! **What is asserted per seed**: the shape itself, from the trace ([`ReplayedSplit::learner`]).
//! Node 4's install lies below the split and holds a key of the right half, node 4 applies the
//! split, and every configuration entry that names node 4 as a voter lies above it. What node 4
//! did with the right half is [`Learner::did`]. The verdict is [`ReplayedSplit::check`], the one
//! of every move.
// D-NNN

use ananke_env::RangeCause;
use ananke_raft::apply::user_key;

use super::*;

/// The first key of the right half.
const CUT: &[u8] = b"k5";
/// A key of the right half, written before X's checkpoint.
const RIGHT_KEY: &[u8] = b"k7";

/// One run in which node 4 applies X's split as a learner.
pub struct ReplayedSplit {
    /// The seed.
    pub seed: u64,
    /// The records, from the first start to a while after the move's end.
    pub records: Vec<TraceRecord>,
}

/// Node 4's apply of the split, from the trace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Learner {
    /// The right half's id.
    pub right: u64,
    /// The index of the split in X's log.
    pub split: u64,
    /// The index of the first configuration entry of X that names node 4 as a voter.
    pub voter_from: u64,
    /// What node 4 did with the right half at the split.
    pub did: Did,
}

/// What a replica did with the right half at a split.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Did {
    /// It deleted the right half's span in the step that applied the split.
    pub deleted: bool,
    /// It made a replica of the right half.
    pub made: bool,
}

impl ReplayedSplit {
    /// Every check of the run, as [`HeldMove::check`] asks them.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn check(&self) -> Result<IncomingJudged, String> {
        checked(self.seed, &self.records)
    }

    /// What node 4 did at the split, once the trace shows that it applied it as a learner.
    ///
    /// # Errors
    ///
    /// The run has another shape: what is missing, with the seed.
    pub fn learner(&self) -> Result<Learner, String> {
        let lost = |what: &str| format!("seed {}: the replayed split: {what}", self.seed);
        let on_4 = |record: &&TraceRecord| record.node.map(id) == Some(INCOMING);
        let (right, split, cut) = (self.records.iter())
            .find_map(|record| match &record.event {
                TraceEvent::RangeSplit {
                    range: FIRST_RANGE,
                    right,
                    index,
                    key,
                } => Some((*right, *index, key.clone())),
                _ => None,
            })
            .ok_or_else(|| lost("X did not split"))?;
        let written = (self.records.iter())
            .find_map(|record| match &record.event {
                TraceEvent::RaftApply {
                    range: FIRST_RANGE,
                    index,
                    key: Some(key),
                    ..
                } if *key == user_key(RIGHT_KEY) => Some(*index),
                _ => None,
            })
            .ok_or_else(|| lost("no write of a right half's key"))?;
        let (installed, end) = (self.records.iter().filter(on_4))
            .find_map(|record| match &record.event {
                TraceEvent::RangeCreated {
                    range: FIRST_RANGE,
                    cause: RangeCause::Snapshot,
                    floor_index,
                    end,
                    ..
                } => Some((*floor_index, end.clone())),
                _ => None,
            })
            .ok_or_else(|| lost("node 4 installed no snapshot of X"))?;
        if !(written <= installed && installed < split && cut < end) {
            return Err(lost(&format!(
                "node 4's snapshot at index {installed} is not from between the write at \
                 {written} and the split at {split}"
            )));
        }
        let voter_from = (self.records.iter())
            .filter_map(|record| match &record.event {
                TraceEvent::RaftConfig {
                    range: FIRST_RANGE,
                    index,
                    old,
                    new,
                    ..
                } if old.contains(&INCOMING) || new.contains(&INCOMING) => Some(*index),
                _ => None,
            })
            .min()
            .ok_or_else(|| lost("no configuration took node 4 on as a voter"))?;
        if voter_from <= split {
            return Err(lost(&format!(
                "node 4 is a voter from index {voter_from} on, and the split is at {split}"
            )));
        }
        let mine: Vec<&TraceEvent> = (self.records.iter().filter(on_4))
            .map(|record| &record.event)
            .collect();
        let applied = mine
            .iter()
            .position(|event| {
                matches!(event, TraceEvent::RangeSplit { range: FIRST_RANGE, right: made, index, .. }
                    if (*made, *index) == (right, split))
            })
            .ok_or_else(|| lost("node 4 did not apply the split"))?;
        // The step that applies the split begins after the apply of the entry before it.
        let step = mine[..applied]
            .iter()
            .rposition(|event| matches!(event, TraceEvent::RaftApply { .. }))
            .map_or(0, |before| before + 1);
        let gone = (cut, end);
        let deleted = mine[step..applied].iter().any(|event| {
            matches!(event, TraceEvent::SpanInstalled { spans, added, .. }
                if added.is_empty() && spans.contains(&gone))
        });
        let made = (mine.iter()).any(
            |event| matches!(event, TraceEvent::RangeCreated { range, .. } if *range == right),
        );
        Ok(Learner {
            right,
            split,
            voter_from,
            did: Did { deleted, made },
        })
    }
}

/// The replayed split on one seed.
///
/// # Panics
///
/// X did not compact, split or move on a live cluster. The message names the seed.
#[must_use]
pub fn replay_a_split(seed: u64, variants: RangeVariants) -> ReplayedSplit {
    let mut cluster = ready_cluster(seed, variants);
    let put = Command::Put {
        key: Bytes::from_static(RIGHT_KEY),
        value: Bytes::from_static(b"right"),
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, put),
        Reply::Outcome(Outcome::Done),
        "seed {seed}: the right half's key"
    );
    // The checkpoint goes first and the split next to it, so that the split and the learner's
    // no-op are in the log behind the checkpoint that node 4 is fed.
    compact_first_range(&mut cluster);
    let leader = leader_of_range(&cluster.sim, FIRST_RANGE);
    let takes = |cluster: &Cluster| {
        let of_x = |record: &&TraceRecord| {
            matches!(record.event, TraceEvent::RaftCompacted { server, range: FIRST_RANGE, .. }
                if server == leader)
        };
        cluster.sim.trace().iter().filter(of_x).count()
    };
    let before = takes(&cluster);
    let key = Bytes::from_static(b"k0");
    for _ in 0..8 {
        if takes(&cluster) > before {
            break;
        }
        cluster.write_first_range(&key, 1);
    }
    assert!(
        takes(&cluster) > before,
        "seed {seed}: X's leader {leader} took no checkpoint before the split"
    );
    let split = Command::Split {
        key: Bytes::from_static(CUT),
        right: 0,
    };
    assert_eq!(
        cluster.call(FIRST_RANGE, split),
        Reply::Outcome(Outcome::Done),
        "seed {seed}: X's split"
    );
    let left = match cluster.call(META_RANGE, Command::Lookup { key }) {
        Reply::Outcome(Outcome::Value(Some(bytes))) => RangeDescriptor::decode(bytes)
            .unwrap_or_else(|why| panic!("seed {seed}: meta's record of X: {why}")),
        other => panic!("seed {seed}: meta holds no descriptor of X: {other:?}"),
    };
    assert_eq!(
        (left.range, &left.end),
        (RangeId(FIRST_RANGE), &user_key(CUT)),
        "seed {seed}: meta has not heard of the split"
    );
    let attempt = start_move(&mut cluster, left, OUTGOING, INCOMING);
    cluster.sim.run_for(Duration::from_secs(3));
    assert_eq!(
        *attempt.lock().unwrap(),
        Some(MoveResult::Finished(RebalancePhase::Done)),
        "seed {seed}: the move did not end"
    );
    ReplayedSplit {
        seed,
        records: cluster.sim.trace(),
    }
}
