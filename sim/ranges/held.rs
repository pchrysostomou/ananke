//! A split that a node's log brings it after the right half has (SHARD.md §5; D-214).
//!
//! A node loses its store. Configuration names range P to it, and P's leader has P's whole log,
//! so P comes back by that log from the first entry. It holds no descriptor on the node until
//! the log brings one: the split's, an earlier split's, or that of a change of P's voters. No
//! configuration names the right half R. R's leader reaches the node before P's does and has it
//! install R, which overlaps nothing the node holds. Then the log brings the split. On a node
//! that has no R, the split's apply makes R, or removes the keys of R's span where the node was no
//! voter of P. Here R is on the node already. Or R has split since, and the node holds R's own
//! right half and no R.
//!
//! [`beside`] builds that on every seed, in six ways ([`Case`]). No message is lost at random,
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
/// P's end, which is the right half's too, but in [`Case::Twice`].
const END: &str = "k2";
/// The key P splits at first in [`Case::Twice`], which is the right half's end there.
const EARLIER_KEY: &str = "k15";
/// The right half's keys, written after the split. P's log names none of them, so no replay of
/// it writes one. Where the right half splits too, it splits at the second.
const KEYS: [&str; 4] = [SPLIT_KEY, "k10", "k11", "k12"];
/// The key that is written once the node has applied the split, in the range that it holds.
const AFTER: &str = "k13";
/// [`KEYS`] and [`AFTER`] of the first split's right half in [`Case::Twice`].
const EARLIER_KEYS: [&str; 4] = [EARLIER_KEY, "k16", "k17", "k18"];
const EARLIER_AFTER: &str = "k19";
/// The node that joins, and has the place in a range that the node which loses its store has
/// left.
const JOINER: u64 = NODES + 1;
/// How long a run goes on after the last write is answered, for the node to be fed it.
const SETTLE: Duration = Duration::from_millis(500);

/// What the node is to P at the split, what it holds of the right half R when the split reaches
/// it, and whether it starts again before that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Case {
    /// A voter of P. The apply as it was makes R there.
    Voter,
    /// The same, and the node starts again between R's install and the split, on the store that
    /// holds R.
    Restarted,
    /// A voter of P, and P has split before, past R's keys. That split's right half reaches the
    /// node before P's log too, so the log brings two splits, each beside its own right half. The
    /// first gives P a descriptor, which covers R's span. The apply as it was makes both right
    /// halves a second time.
    Twice,
    /// No voter of P: P leaves the node before the split and comes back after it. The apply as
    /// it was removes the keys of R's span.
    NonVoter,
    /// A voter of P, and R has split since. R left the node before that and does not come back,
    /// so the node holds R's right half alone. The apply as it was makes R over it.
    Part,
    /// The same on no voter of P.
    NonVoterPart,
}

impl Case {
    /// Whether the node is a voter of P at the split.
    fn votes(self) -> bool {
        !matches!(self, Self::NonVoter | Self::NonVoterPart)
    }

    /// Whether the node holds R's own right half, and no R.
    fn in_part(self) -> bool {
        matches!(self, Self::Part | Self::NonVoterPart)
    }

    /// Whether P's log gives P a descriptor on the node before it brings the split: at an earlier
    /// split, or at the change of P's voters that takes the node in again.
    fn described_early(self) -> bool {
        self == Self::Twice || !self.votes()
    }

    /// The keys, written after the split, of the range that the node holds.
    #[must_use]
    pub fn keys(self) -> &'static [&'static str] {
        if self.in_part() { &KEYS[1..] } else { &KEYS }
    }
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
    /// P's splits, in the order of its log. The last is the one that the case is about.
    splits: Vec<Split>,
    /// The user keys from the last split's to P's old end on the node's disk at the end.
    pub keys: BTreeSet<Bytes>,
}

/// A split of P's, and the range that the node holds when the split reaches it.
#[derive(Clone, Copy, Debug, Default)]
struct Split {
    /// Its index in P's log.
    index: u64,
    /// The right half's id.
    right: u64,
    /// The range that the node holds: the right half, or the right half's own.
    held: u64,
    /// The keys of that range, written after the split.
    keys: &'static [&'static str],
    /// The key that is written to it once the node has applied the split.
    after: &'static str,
    /// Where the node installed that range.
    installed: usize,
    /// Where it applied the split.
    applied: usize,
}

/// What a split found on the node, and what it left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Found {
    /// How far past the split the node's range was when the split came.
    pub ahead: u64,
    /// How many of the keys written to that range before the split came the node had at the end.
    pub kept: usize,
    /// Whether it had the key written after that, so whether its range followed its leader
    /// past the split.
    pub follows: bool,
}

/// The split beside its right half, for `seed`, every node under `range`.
///
/// Where the node was a voter of P, P's leader is cut off from it from its loss until the range
/// that it is to hold is installed and runs. That range's leader is the third node. Where it was
/// none, node 4 has its place in P, and after the loss that range takes the node in first and P
/// second. The first of P's leaders took a checkpoint for node 4 and compacted its log, so
/// another leads P from then on. Where the node holds a part of R alone, node 4 has its place
/// in R before R splits. Where P splits twice, the third node leads the first right half too, and
/// the node is given both before P's leader reaches it.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn beside(seed: u64, case: Case, range: RangeVariants) -> Result<Beside, String> {
    let joins = !case.votes() || case.in_part();
    let mut run = Run::of(seed, NODES + u64::from(joins), |config| {
        config.range_variants = range;
    })?;
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    let (configured, joined) = ([1, 2, 3], [first, second, JOINER]);
    let voters = if case.votes() { configured } else { joined };
    if !case.votes() {
        run.change(PARENT, voters)?;
        run.lead(PARENT, second, voters)?;
    }
    let mut splits = Vec::new();
    if case == Case::Twice {
        let (right, index) = run.split(PARENT, EARLIER_KEY, voters)?;
        run.lead(right, second, voters)?;
        splits.push(Split {
            index,
            right,
            held: right,
            keys: &EARLIER_KEYS,
            after: EARLIER_AFTER,
            ..Split::default()
        });
    }
    let (right, index) = run.split(PARENT, SPLIT_KEY, voters)?;
    run.lead(right, second, voters)?;
    let mut held = right;
    if case.in_part() {
        if case.votes() {
            run.change(right, joined)?;
        }
        (held, _) = run.split(right, KEYS[1], joined)?;
        run.lead(held, second, joined)?;
    }
    if case.votes() {
        run.lead(PARENT, first, voters)?;
    }
    splits.push(Split {
        index,
        right,
        held,
        keys: case.keys(),
        after: AFTER,
        ..Split::default()
    });
    for split in &splits {
        for key in split.keys {
            put(&mut run, split.held, key)?;
        }
    }

    run.crash(node);
    let (lost, parents_leader) = (run.node(node), run.node(first));
    if case.votes() {
        run.sim().partition(&[lost], &[parents_leader]);
    }
    let from = run.restart(node, true, |_| {});
    let back = [first, second, node];
    if joins {
        run.change(held, back)?;
    }
    for split in &mut splits {
        split.installed = run.until(from, "the node was not fed the right half", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeCreated {
                    range, cause: RangeCause::Snapshot, ..
                } if range == split.held)
        })?;
        // The creation is traced at the switch. The replica runs once its store is open.
        run.until(split.installed, "the range did not start there", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RaftRecovered { range, .. }
                    if range == split.held)
        })?;
    }
    if case == Case::Restarted {
        run.crash(node);
        let from = run.restart(node, false, |_| {});
        run.until(from, "the node did not start again", |record| {
            on(record, node) && matches!(record.event, TraceEvent::RangesRestated { .. })
        })?;
    }
    if case.votes() {
        run.sim().heal();
    } else {
        run.change(PARENT, back)?;
    }
    for split in &mut splits {
        split.applied = run.until(from, "the parent's log did not bring the split", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                    if index == split.index)
        })?;
    }
    for split in &splits {
        put(&mut run, split.held, split.after)?;
    }
    run.sim().run_for(SETTLE);

    let records = run.sim().trace();
    let at = usize::try_from(node - 1).expect("small");
    let store = generation_dir(&run.cluster.nodes[at].1.engine.dir, 1);
    run.crash(node);
    run.sim().restart(lost);
    let span = (user_key(SPLIT_KEY.as_bytes()), user_key(END.as_bytes()));
    let Some(keys) = keys_on_disk(run.sim(), lost, &store, span.0, span.1) else {
        return run.not_built("the node's disk was not read");
    };
    Ok(Beside {
        seed,
        case,
        records,
        node,
        splits,
        keys,
    })
}

/// Puts `key` in `range`.
fn put(run: &mut Run, range: u64, key: &'static str) -> Result<(), String> {
    let (key, value) = (Bytes::from(key), Bytes::from(key));
    run.done(range, Command::Put { key, value }).map(|_| ())
}

impl Beside {
    /// The correct node's verdict: the split changed P and nothing else. The run is sound, so
    /// no node refused an entry. Since its loss the node made one replica in R's span, the
    /// install's. It has every key of that range, the one written after the split too. Where P
    /// splits twice, the first split's right half is asked the same. The fold counts each split
    /// that found its right half, which is every one of P's. Where the node voted in the split and
    /// has a part of R alone, the fold has it wait for R from its apply on. It made none.
    ///
    /// One clause fails where P's log gives P a descriptor before it brings the split, **asserted
    /// open** (D-214, the fourth window). The apply of an earlier split does, or that of a change
    /// of P's voters, which gives P its whole old span (D-160). The descriptor covers what is
    /// there, so check 8's overlap clause names the two from then on, before the split. Every
    /// other check holds.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Vec<Found>, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let early = self.case.described_early();
        let mut wrong = Vec::new();
        match (sound(self.seed, &self.records), self.overlap_before()) {
            (Ok(()), None) if !early => {}
            (Err(why), Some(overlap)) if early && why.ends_with(&overlap) => {}
            other => wrong.push(format!(
                "sound, and the overlap before the split: {other:?}"
            )),
        }
        for (fold, verdict) in folds.verdicts() {
            if let Err(why) = verdict
                && (early, fold) != (true, Fold::Overlap)
            {
                wrong.push(why);
            }
        }
        let counted = folds.owners().splits_beside_their_right_half();
        if counted != self.splits.len() {
            wrong.push(format!("{counted} splits found their right half"));
        }
        let found = self.found();
        for (split, found) in self.splits.iter().zip(&found) {
            let made = self.made(split);
            if made != 1 || found.kept < split.keys.len() || !found.follows {
                wrong.push(format!(
                    "range {}: replicas made in its span {made}, {found:?}, keys {:?}",
                    split.right, self.keys
                ));
            }
        }
        let waits: Vec<_> = folds
            .owners()
            .installed_voters()
            .iter()
            .filter(|wait| wait.node == self.node)
            .map(|wait| (wait.parent, wait.index, wait.right, wait.ended.is_none()))
            .collect();
        let last = self.last();
        let waits_for: Vec<_> = (self.case.votes() && self.case.in_part())
            .then_some((PARENT, last.index, last.right, true))
            .into_iter()
            .collect();
        if waits != waits_for {
            wrong.push(format!("the node waits for {waits:?}, not {waits_for:?}"));
        }
        self.verdict(wrong, found)
    }

    /// The verdict on `SplitIgnoresHeldRightHalf`'s run, `Ok` where check 8 catches it as the
    /// case says.
    ///
    /// On a voter of P the split makes R. Where R is there, that is a second time, and the
    /// created-twice clause names it. R's store is the split's from then on, at the split's
    /// index, and its core is still the install's. So the node refuses the next entry that R
    /// commits, and that replica applies nothing more. Where P splits twice, the first split does
    /// all that to its own right half, and leaves the overlap that [`Beside::check`] asserts.
    /// Where a part of R is there, R lies over it, and the overlap clause names the two. On a node
    /// that was no voter the split removes every key that was there, and the install clause names
    /// it.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn caught(&self) -> Result<Vec<Found>, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let mut wrong = Vec::new();
        let failed: Vec<Fold> = folds
            .verdicts()
            .into_iter()
            .filter_map(|(fold, verdict)| verdict.is_err().then_some(fold))
            .collect();
        let named: &[Fold] = match self.case {
            Case::Voter | Case::Restarted => &[Fold::CreatedTwice],
            Case::Twice => &[Fold::Overlap, Fold::CreatedTwice],
            Case::Part => &[Fold::Overlap],
            Case::NonVoter | Case::NonVoterPart => &[Fold::Overlap, Fold::InstallSpan],
        };
        if failed != named {
            wrong.push(format!("the folds that fail are {failed:?}, not {named:?}"));
        }
        let votes = self.case.votes();
        let made_again = votes && !self.case.in_part();
        let found = self.found();
        let mut refuses = Vec::new();
        for (split, found) in self.splits.iter().zip(&found) {
            let left = Found {
                ahead: found.ahead,
                kept: if votes { split.keys.len() } else { 0 },
                follows: !made_again,
            };
            let made = self.made(split);
            if (made, *found) != (1 + usize::from(votes), left) {
                wrong.push(format!(
                    "range {}: replicas made in its span {made}, {found:?}, not {left:?}",
                    split.right
                ));
            }
            if made_again {
                let next = split.index + found.ahead + 1;
                refuses.push(format!(
                    "range {}: apply of {next} after {}",
                    split.right, split.index
                ));
            }
        }
        // Of two ranges either can be fed its entry first.
        let mut refused = self.refused();
        refused.sort();
        refuses.sort();
        if refused != refuses {
            wrong.push(format!("the node refuses {refused:?}, not {refuses:?}"));
        }
        self.verdict(wrong, found)
    }

    fn verdict(&self, wrong: Vec<String>, found: Vec<Found>) -> Result<Vec<Found>, String> {
        if wrong.is_empty() {
            return Ok(found);
        }
        let (seed, case) = (self.seed, self.case);
        Err(format!("seed {seed}, {case:?}: {}", wrong.join("; ")))
    }

    fn last(&self) -> &Split {
        self.splits.last().expect("P splits in every case")
    }

    /// Check 8's overlap clause over the records before the node applied the last split.
    fn overlap_before(&self) -> Option<String> {
        let folds = invariants::folded(&self.records[..self.last().applied]);
        folds.verdict_of(Fold::Overlap).err()
    }

    /// How many replicas the node made in the span of `split`'s right half, from its install on.
    fn made(&self, split: &Split) -> usize {
        self.records[split.installed..]
            .iter()
            .filter(|record| {
                on(record, self.node)
                    && matches!(record.event, TraceEvent::RangeCreated { range, .. }
                        if range == split.right || range == split.held)
            })
            .count()
    }

    /// What each split found, and what it left.
    fn found(&self) -> Vec<Found> {
        self.splits
            .iter()
            .map(|split| self.found_by(split))
            .collect()
    }

    fn found_by(&self, split: &Split) -> Found {
        let at = self.records[split.installed..split.applied]
            .iter()
            .filter(|record| on(record, self.node))
            .filter_map(|record| match record.event {
                TraceEvent::RangeCreated {
                    range, floor_index, ..
                } if range == split.held => Some(floor_index),
                TraceEvent::RaftApply { range, index, .. } if range == split.held => Some(index),
                _ => None,
            })
            .max()
            .expect("the run found the range's creation there");
        let has = |key: &str| self.keys.contains(key.as_bytes());
        Found {
            ahead: at.saturating_sub(split.index),
            kept: split.keys.iter().filter(|key| has(key)).count(),
            follows: has(split.after),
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

/// The probe.
pub fn window_four(seed: u64, range: RangeVariants, cut: bool) -> Result<String, String> {
    let mut run = Run::of(seed, NODES + 1, |config| {
        config.raft.snapshot_threshold = 1_000;
        config.range_variants = range;
    })?;
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    let joined = [first, second, JOINER];
    let back = [first, second, node];
    run.change(PARENT, joined)?;
    run.lead(PARENT, second, joined)?;
    fill(&mut run, second, 700)?;
    let (right, split) = run.split(PARENT, SPLIT_KEY, joined)?;
    run.lead(right, second, joined)?;
    for key in KEYS {
        put(&mut run, right, key)?;
    }
    run.crash(node);
    let lost = run.node(node);
    let from = run.restart(node, true, |_| {});
    run.change(right, back)?;
    run.until(from, "the node was not fed the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == right)
    })?;
    // P takes the node back. The change waits for the node to catch up, so it is not waited for.
    let target = crate::raft::server_addr(raft::leader_of_range(&run.cluster.sim, PARENT));
    let asked = Command::Change {
        voters: back.to_vec(),
    };
    let _ = run.cluster.send_at(PARENT, asked, target);
    let whole = run.until(from, "P got no descriptor there", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeDescriptor { range: PARENT, index, .. }
                if index < split)
    })?;
    let others: Vec<_> = joined.iter().map(|id| run.node(*id)).collect();
    if cut {
        run.sim().partition(&[lost], &others);
    } else {
        run.crash(node);
    }
    fill(&mut run, second, 1_200)?;
    let applied = {
        let records = run.sim().trace();
        records[whole..]
            .iter()
            .filter(|record| on(record, node))
            .any(|record| matches!(record.event, TraceEvent::RangeSplit { range: PARENT, .. }))
    };
    let from = if cut {
        let from = run.sim().trace_len();
        run.sim().heal();
        from
    } else {
        run.restart(node, false, |_| {})
    };
    let sent = run.until(from, "no snapshot of P came", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RaftSnapshot { range: PARENT, taken: false, last_index, .. }
                if last_index > split)
    });
    run.sim().run_for(SETTLE);
    let records = run.sim().trace();
    let at = usize::try_from(node - 1).expect("small");
    let store = generation_dir(&run.cluster.nodes[at].1.engine.dir, 1);
    run.crash(node);
    run.sim().restart(lost);
    let span = (user_key(SPLIT_KEY.as_bytes()), user_key(END.as_bytes()));
    let keys = keys_on_disk(run.sim(), lost, &store, span.0, span.1);
    let folds = invariants::folded_for_moves(&records);
    let failed: Vec<_> = folds
        .verdicts()
        .into_iter()
        .filter_map(|(fold, verdict)| verdict.err().map(|_| format!("{fold:?}")))
        .collect();
    Ok(format!(
        "split at {split}, applied before P's leader had compacted: {applied}, the snapshot of P: \
         {}, keys of R on the disk at the end: {keys:?}; folds: {failed:?}",
        sent.map_or_else(|why| why, |_| "installed".to_owned()),
    ))
}

/// Writes `k0` in P `times` over at `leader`, fifty at a time.
fn fill(run: &mut Run, leader: u64, times: usize) -> Result<(), String> {
    let target = crate::raft::server_addr(leader);
    for _ in 0..times / 50 {
        let answers: Vec<_> = (0..50)
            .map(|_| {
                let (key, value) = (Bytes::from("k0"), Bytes::from("k0"));
                run.cluster.send_at(PARENT, Command::Put { key, value }, target).1
            })
            .collect();
        let mut waits = 0;
        while answers.iter().any(|answer| answer.lock().expect("an answer").is_none()) {
            waits += 1;
            if waits > 8_000 {
                return run.not_built("fifty writes of P were not answered");
            }
            run.sim().run_for(Duration::from_millis(1));
        }
    }
    Ok(())
}
