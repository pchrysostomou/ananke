//! A split that a node's log brings it after the right half has (SHARD.md §5; D-214).
//!
//! A node loses its store. Configuration names range P to it, and P's leader has P's whole log,
//! so P comes back by that log from the first entry. It holds no descriptor on the node until
//! the log reaches P's split. No configuration names the right half R. R's leader reaches the
//! node before P's does and has it install R, which overlaps nothing the node holds. Then the
//! log brings the split. On a node that has no R, the split's apply makes R, or removes the keys
//! of R's span where the node was no voter of P. Here R is on the node already.
//!
//! [`beside`] builds that on every seed, in three ways ([`Case`]). No message is lost at random,
//! as in `super::placeholder` and for its reason. Duplicates, delays, reordering and the disk's
//! latency stay.
// D-214

use std::collections::BTreeSet;
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};
use ananke_raft::apply::{Command, user_key};
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::reseed::generation_dir;
use bytes::Bytes;

use super::placeholder::{Run, on, sound};
use super::{FIRST_RANGE, NODES};
use crate::raft;
use crate::reseed::keys_on_disk;

/// The range that splits, `[k0, k2)`.
pub const PARENT: u64 = FIRST_RANGE;
/// The key it splits at, which is the right half's first.
const SPLIT_KEY: &str = "k1";
/// The key past the right half's last.
const RIGHT_END: &str = "k2";
/// The right half's keys, written after the split. P's log names none of them, so no replay of
/// it writes one.
pub const KEYS: [&str; 4] = [SPLIT_KEY, "k10", "k11", "k12"];
/// The right half's key that is written once the node has applied the split.
const AFTER: &str = "k13";
/// The node that joins, for [`Case::NonVoter`].
const JOINER: u64 = NODES + 1;
/// How long a run goes on after [`AFTER`] is answered, for the node to be fed it.
const SETTLE: Duration = Duration::from_millis(500);

/// What the node is to P at the split, and whether it starts again before the split reaches it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    /// A voter of P. The apply as it was makes R there.
    Voter,
    /// The same, and the node starts again between R's install and the split, on the store that
    /// holds R.
    Restarted,
    /// No voter of P: P leaves the node before the split and comes back after it. The apply as
    /// it was removes the keys of R's span.
    NonVoter,
}

/// One run of [`beside`].
#[derive(Clone, Debug)]
pub struct Beside {
    /// The seed.
    pub seed: u64,
    /// The way it was built.
    pub case: Case,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The node that lost its store.
    pub node: u64,
    /// The right half's id.
    pub right: u64,
    /// The index of the split in P's log.
    pub split: u64,
    /// Where the node installed the right half.
    pub installed: usize,
    /// Where it applied the split.
    pub applied: usize,
    /// The right half's user keys on the node's disk at the end.
    pub keys: BTreeSet<Bytes>,
}

/// What a split found on the node, and what it left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Found {
    /// How far past the split the node's right half was when the split came.
    pub ahead: u64,
    /// How many of [`KEYS`] the node had at the end.
    pub kept: usize,
    /// Whether it had [`AFTER`], so whether its right half followed its leader past the split.
    pub follows: bool,
}

/// The split beside its right half, for `seed`, every node under `range`.
///
/// Where the node was a voter of P, P's leader is cut off from it from its loss until R is
/// installed. R's leader is the third node. Where it was none, node 4 has its place in P, and
/// after the loss R takes the node in first and P second. The first of P's leaders took a
/// checkpoint for node 4 and compacted its log, so another leads P from then on.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn beside(seed: u64, case: Case, range: RangeVariants) -> Result<Beside, String> {
    let last = NODES + u64::from(case == Case::NonVoter);
    let mut run = Run::of(seed, last, |config| config.range_variants = range)?;
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    run.done(
        PARENT,
        Command::Put {
            key: Bytes::from("k10"),
            value: Bytes::from("old"),
        },
    )?;
    let (right, split) = if case == Case::NonVoter {
        let voters = [first, second, JOINER];
        run.change(PARENT, voters)?;
        run.lead(PARENT, second, voters)?;
        let made = run.split(PARENT, SPLIT_KEY, voters)?;
        run.lead(made.0, second, voters)?;
        made
    } else {
        let voters = [1, 2, 3];
        let made = run.split(PARENT, SPLIT_KEY, voters)?;
        run.lead(made.0, second, voters)?;
        run.lead(PARENT, first, voters)?;
        made
    };
    for key in KEYS {
        put(&mut run, right, key)?;
    }

    run.crash(node);
    let (lost, parents_leader) = (run.node(node), run.node(first));
    if case != Case::NonVoter {
        run.sim().partition(&[lost], &[parents_leader]);
    }
    let from = run.restart(node, true, |_| {});
    let back = [first, second, node];
    if case == Case::NonVoter {
        run.change(right, back)?;
    }
    let installed = run.until(from, "the node was not fed the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == right)
    })?;
    if case == Case::Restarted {
        run.crash(node);
        let from = run.restart(node, false, |_| {});
        run.until(from, "the node did not start again", |record| {
            on(record, node) && matches!(record.event, TraceEvent::RangesRestated { .. })
        })?;
    }
    if case == Case::NonVoter {
        run.change(PARENT, back)?;
    } else {
        run.sim().heal();
    }
    let applied = run.until(from, "the parent's log did not bring the split", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                if index == split)
    })?;
    put(&mut run, right, AFTER)?;
    run.sim().run_for(SETTLE);

    let records = run.sim().trace();
    let at = usize::try_from(node - 1).expect("small");
    let store = generation_dir(&run.cluster.nodes[at].1.engine.dir, 1);
    run.crash(node);
    run.sim().restart(lost);
    let span = (
        user_key(SPLIT_KEY.as_bytes()),
        user_key(RIGHT_END.as_bytes()),
    );
    let values = crate::reseed::values_on_disk(
        run.sim(),
        lost,
        &store,
        span.0.clone(),
        span.1.clone(),
    );
    println!("PROBE window 2, {case:?}, {range}, seed {seed}: {values:?}");
    let Some(keys) = keys_on_disk(run.sim(), lost, &store, span.0, span.1) else {
        return run.not_built("the node's disk was not read");
    };
    Ok(Beside {
        seed,
        case,
        records,
        node,
        right,
        split,
        installed,
        applied,
        keys,
    })
}

/// Puts `key` in the right half.
fn put(run: &mut Run, right: u64, key: &'static str) -> Result<(), String> {
    let (key, value) = (Bytes::from(key), Bytes::from(key));
    run.done(right, Command::Put { key, value }).map(|_| ())
}

impl Beside {
    /// The correct node's verdict: the split changed P and nothing else. The run is sound, so
    /// no node refused an entry. The node made one replica of R since its loss, the install's.
    /// It has every key of R, the one written after the split too. The fold counts the one split
    /// that found its right half.
    ///
    /// One clause fails in [`Case::NonVoter`], **asserted open** (D-214). P's log changes P's
    /// voters below the split, and that change's apply gives P a descriptor over its whole old
    /// span, beside R (D-160). So check 8's overlap clause names the two from there, before
    /// the split. Every other check holds.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Found, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let mut wrong = Vec::new();
        match (sound(self.seed, &self.records), self.overlap_before()) {
            (Ok(()), None) if self.case != Case::NonVoter => {}
            (Err(why), Some(overlap)) if self.case == Case::NonVoter && why.ends_with(&overlap) => {
            }
            other => wrong.push(format!(
                "sound, and the overlap before the split: {other:?}"
            )),
        }
        for (fold, verdict) in folds.verdicts() {
            if let Err(why) = verdict
                && (self.case, fold) != (Case::NonVoter, Fold::Overlap)
            {
                wrong.push(why);
            }
        }
        let counted = folds.owners().splits_beside_their_right_half();
        let (made, found) = (self.made(), self.found());
        if (counted, made) != (1, 1) {
            wrong.push(format!(
                "{counted} splits found their right half, and the node made {made} replicas of it"
            ));
        }
        if found.kept < KEYS.len() || !found.follows {
            wrong.push(format!("{found:?}, keys {:?}", self.keys));
        }
        self.verdict(wrong, found)
    }

    /// The verdict on `SplitIgnoresHeldRightHalf`'s run, `Ok` where check 8 catches it as the
    /// case says.
    ///
    /// On a voter of P the split makes R a second time, and the created-twice clause names it.
    /// R's store is the split's from then on, at the split's index, and its core is still the
    /// install's. So the node refuses the next entry that R commits, and that replica applies
    /// nothing more. On a node that was no voter the split removes every key that R had, and the
    /// install clause names it.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn caught(&self) -> Result<Found, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let mut wrong = Vec::new();
        let failed: Vec<Fold> = folds
            .verdicts()
            .into_iter()
            .filter_map(|(fold, verdict)| verdict.is_err().then_some(fold))
            .collect();
        let (named, made): (&[Fold], usize) = match self.case {
            Case::Voter | Case::Restarted => (&[Fold::CreatedTwice], 2),
            Case::NonVoter => (&[Fold::Overlap, Fold::InstallSpan], 1),
        };
        if failed != named {
            wrong.push(format!("the folds that fail are {failed:?}, not {named:?}"));
        }
        let found = self.found();
        let (right, split) = (self.right, self.split);
        let next = split + found.ahead + 1;
        let (kept, refused) = match self.case {
            Case::Voter | Case::Restarted => (
                KEYS.len(),
                vec![format!("range {right}: apply of {next} after {split}")],
            ),
            Case::NonVoter => (0, Vec::new()),
        };
        let left = Found {
            ahead: found.ahead,
            kept,
            follows: refused.is_empty(),
        };
        let did = (self.made(), found, self.refused());
        if did != (made, left, refused) {
            wrong.push(format!(
                "the replicas made, what is left, what is refused: {did:?}"
            ));
        }
        self.verdict(wrong, found)
    }

    fn verdict(&self, wrong: Vec<String>, found: Found) -> Result<Found, String> {
        if wrong.is_empty() {
            return Ok(found);
        }
        let (seed, case) = (self.seed, self.case);
        Err(format!("seed {seed}, {case:?}: {}", wrong.join("; ")))
    }

    /// Check 8's overlap clause over the records before the node applied the split.
    fn overlap_before(&self) -> Option<String> {
        let folds = invariants::folded(&self.records[..self.applied]);
        folds.verdict_of(Fold::Overlap).err()
    }

    /// How many replicas of the right half the node made from its install on.
    fn made(&self) -> usize {
        self.records[self.installed..]
            .iter()
            .filter(|record| {
                on(record, self.node)
                    && matches!(record.event, TraceEvent::RangeCreated { range, .. }
                        if range == self.right)
            })
            .count()
    }

    fn found(&self) -> Found {
        let at = self.records[self.installed..self.applied]
            .iter()
            .filter(|record| on(record, self.node))
            .filter_map(|record| match record.event {
                TraceEvent::RangeCreated {
                    range, floor_index, ..
                } if range == self.right => Some(floor_index),
                TraceEvent::RaftApply { range, index, .. } if range == self.right => Some(index),
                _ => None,
            })
            .max()
            .expect("the run found the right half's creation there");
        let has = |key: &str| self.keys.contains(key.as_bytes());
        Found {
            ahead: at.saturating_sub(self.split),
            kept: KEYS.into_iter().filter(|key| has(key)).count(),
            follows: has(AFTER),
        }
    }

    /// Why the node's `apply` task gave an entry up, each time (`RaftServerFailed`).
    fn refused(&self) -> Vec<String> {
        self.records
            .iter()
            .filter(|record| on(record, self.node))
            .filter_map(|record| match &record.event {
                TraceEvent::RaftServerFailed { reason, .. } => Some(reason.clone()),
                _ => None,
            })
            .collect()
    }
}
