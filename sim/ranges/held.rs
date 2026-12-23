//! A split that a node's log brings it after the right half has (SHARD.md §5; D-214).
//!
//! A node loses its store. Configuration names range P to it, and P's leader has P's whole log,
//! so P comes back by that log from the first entry. It holds no descriptor on the node until
//! the log reaches P's split. No configuration names the right half R. R's leader reaches the
//! node before P's does and has it install R, which overlaps nothing the node holds. Then the
//! log brings the split. On a node that has no R, the split's apply makes R, or removes the keys
//! of R's span where the node was no voter of P. Here R is on the node already. Or R has split
//! since, and the node holds R's own right half and no R.
//!
//! [`beside`] builds that on every seed, in five ways ([`Case`]). No message is lost at random,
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
/// it writes one. Where the right half splits too, it splits at the second.
const KEYS: [&str; 4] = [SPLIT_KEY, "k10", "k11", "k12"];
/// The key that is written once the node has applied the split, in the range that it holds.
const AFTER: &str = "k13";
/// The node that joins, and has the place in a range that the node which loses its store has
/// left.
const JOINER: u64 = NODES + 1;
/// How long a run goes on after [`AFTER`] is answered, for the node to be fed it.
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
    /// The right half's id.
    pub right: u64,
    /// The range that the node holds when the split reaches it: the right half, or the right
    /// half's own.
    pub held: u64,
    /// The index of the split in P's log.
    pub split: u64,
    /// Where the node installed that range.
    pub installed: usize,
    /// Where it applied the split.
    pub applied: usize,
    /// The user keys of the right half's old span on the node's disk at the end.
    pub keys: BTreeSet<Bytes>,
}

/// What a split found on the node, and what it left.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Found {
    /// How far past the split the node's range was when the split came.
    pub ahead: u64,
    /// How many of [`Case::keys`] the node had at the end.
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
/// in R before R splits.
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
    let (right, split) = run.split(PARENT, SPLIT_KEY, voters)?;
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
    for key in case.keys() {
        put(&mut run, held, key)?;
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
    let installed = run.until(from, "the node was not fed the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == held)
    })?;
    // The creation is traced at the switch. The replica runs once its store is open.
    run.until(installed, "the range did not start there", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. } if of == held)
    })?;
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
    let applied = run.until(from, "the parent's log did not bring the split", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                if index == split)
    })?;
    put(&mut run, held, AFTER)?;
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
    let Some(keys) = keys_on_disk(run.sim(), lost, &store, span.0, span.1) else {
        return run.not_built("the node's disk was not read");
    };
    Ok(Beside {
        seed,
        case,
        records,
        node,
        right,
        held,
        split,
        installed,
        applied,
        keys,
    })
}

/// A reviewer's probe (D-211): one run of [`left_first`].
#[derive(Clone, Debug)]
pub struct LeftFirst {
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// The node that lost its store.
    pub node: u64,
    /// The right half's id.
    pub right: u64,
    /// Where the node deleted its replica of it, applied the split and made its next replica.
    pub at: [usize; 3],
}

/// A reviewer's probe (D-211). The node that lost its store is fed the right half R before P's
/// log comes. R then leaves the node, which deletes it in that same run. After that P's log
/// brings the split. R comes back at the end.
///
/// # Errors
///
/// What of this did not come about, with the seed.
pub fn left_first(seed: u64, range: RangeVariants) -> Result<LeftFirst, String> {
    let mut run = Run::of(seed, JOINER, |config| config.range_variants = range)?;
    let first = raft::leader_of_range(&run.cluster.sim, PARENT);
    let second = first % NODES + 1;
    let node = (1..=NODES).sum::<u64>() - first - second;
    let (configured, joined) = ([1, 2, 3], [first, second, JOINER]);
    let (right, split) = run.split(PARENT, SPLIT_KEY, configured)?;
    run.lead(right, second, configured)?;
    run.lead(PARENT, first, configured)?;
    for key in KEYS {
        put(&mut run, right, key)?;
    }
    // The node reads the meta range and range 0 while P's leader cannot reach it.
    for system in 0..FIRST_RANGE {
        for _ in 0..40 {
            let leader = raft::leader_of_range(&run.cluster.sim, system);
            if leader == second {
                break;
            }
            let target = raft::server_addr(leader);
            let to = Command::Transfer { to: second };
            let _ = run.cluster.send_at(system, to, target);
            run.sim().run_for(Duration::from_millis(100));
        }
        if raft::leader_of_range(&run.cluster.sim, system) != second {
            return run.not_built(format!("server {second} does not lead range {system}"));
        }
    }

    run.crash(node);
    let (lost, parents_leader) = (run.node(node), run.node(first));
    run.sim().partition(&[lost], &[parents_leader]);
    let from = run.restart(node, true, |_| {});
    let installed = run.until(from, "the node was not fed the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == right)
    })?;
    run.until(installed, "the range did not start there", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. } if of == right)
    })?;
    run.change(right, joined)?;
    let left = run.until(installed, "the node kept the right half", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeRemoved { range: of, .. } if of == right)
    })?;
    run.sim().heal();
    let applied = run.until(from, "the parent's log did not bring the split", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeSplit { range: PARENT, index, .. }
                if index == split)
    })?;
    run.sim().run_for(SETTLE);
    sound(seed, &run.sim().trace())?;
    run.change(right, [first, second, node])?;
    let back = run.until(applied, "the right half did not come back", |record| {
        on(record, node)
            && matches!(record.event, TraceEvent::RangeCreated {
                range: of, cause: RangeCause::Snapshot, ..
            } if of == right)
    })?;
    put(&mut run, right, AFTER)?;
    run.sim().run_for(SETTLE);
    let records = run.sim().trace();
    Ok(LeftFirst {
        records,
        node,
        right,
        at: [left, applied, back],
    })
}

impl LeftFirst {
    /// The run is sound, and the node made no right half between its removal and its return.
    ///
    /// # Errors
    ///
    /// What does not hold.
    pub fn check(&self, seed: u64) -> Result<String, String> {
        let [left, applied, back] = self.at;
        if !(left < applied && applied < back) {
            return Err(format!("seed {seed}: not in this order: {:?}", self.at));
        }
        sound(seed, &self.records)?;
        let made: Vec<_> = self.records[left..back]
            .iter()
            .filter(|record| {
                on(record, self.node)
                    && matches!(record.event, TraceEvent::RangeCreated { range, .. }
                        if range == self.right)
            })
            .collect();
        if !made.is_empty() {
            return Err(format!("seed {seed}: made between: {made:?}"));
        }
        Ok(format!(
            "{:?} then {:?}",
            self.records[left].event, self.records[back].event
        ))
    }
}

/// Puts `key` in `range`.
fn put(run: &mut Run, range: u64, key: &'static str) -> Result<(), String> {
    let (key, value) = (Bytes::from(key), Bytes::from(key));
    run.done(range, Command::Put { key, value }).map(|_| ())
}

impl Beside {
    /// The correct node's verdict: the split changed P and nothing else. The run is sound, so
    /// no node refused an entry. Since its loss the node made one replica in R's span, the
    /// install's. It has every key of that range, the one written after the split too. The fold
    /// counts the one split that found its right half. Where the node voted in the split and has
    /// a part of R alone, the fold has it wait for R from its apply on. It made none.
    ///
    /// One clause fails where the node was no voter of P, **asserted open** (D-214). P's log
    /// changes P's voters below the split, and that change's apply gives P a descriptor over its
    /// whole old span, beside what is there (D-160). So check 8's overlap clause names the two
    /// from there, before the split. Every other check holds.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn check(&self) -> Result<Found, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let votes = self.case.votes();
        let mut wrong = Vec::new();
        match (sound(self.seed, &self.records), self.overlap_before()) {
            (Ok(()), None) if votes => {}
            (Err(why), Some(overlap)) if !votes && why.ends_with(&overlap) => {}
            other => wrong.push(format!(
                "sound, and the overlap before the split: {other:?}"
            )),
        }
        for (fold, verdict) in folds.verdicts() {
            if let Err(why) = verdict
                && (votes, fold) != (false, Fold::Overlap)
            {
                wrong.push(why);
            }
        }
        let counted = folds.owners().splits_beside_their_right_half();
        let (made, found) = (self.made(), self.found());
        if (counted, made) != (1, 1) {
            wrong.push(format!(
                "{counted} splits found their right half, and the node made {made} replicas in \
                 its span"
            ));
        }
        let waits: Vec<_> = folds
            .owners()
            .installed_voters()
            .iter()
            .filter(|wait| wait.node == self.node)
            .map(|wait| (wait.parent, wait.index, wait.right, wait.ended.is_none()))
            .collect();
        let waits_for: Vec<_> = (votes && self.case.in_part())
            .then_some((PARENT, self.split, self.right, true))
            .into_iter()
            .collect();
        if waits != waits_for {
            wrong.push(format!("the node waits for {waits:?}, not {waits_for:?}"));
        }
        if found.kept < self.case.keys().len() || !found.follows {
            wrong.push(format!("{found:?}, keys {:?}", self.keys));
        }
        self.verdict(wrong, found)
    }

    /// The verdict on `SplitIgnoresHeldRightHalf`'s run, `Ok` where check 8 catches it as the
    /// case says.
    ///
    /// On a voter of P the split makes R. Where R is there, that is a second time, and the
    /// created-twice clause names it. R's store is the split's from then on, at the split's
    /// index, and its core is still the install's. So the node refuses the next entry that R
    /// commits, and that replica applies nothing more. Where a part of R is there, R lies over
    /// it, and the overlap clause names the two. On a node that was no voter the split removes
    /// every key that was there, and the install clause names it.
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
        let named: &[Fold] = match self.case {
            Case::Voter | Case::Restarted => &[Fold::CreatedTwice],
            Case::Part => &[Fold::Overlap],
            Case::NonVoter | Case::NonVoterPart => &[Fold::Overlap, Fold::InstallSpan],
        };
        if failed != named {
            wrong.push(format!("the folds that fail are {failed:?}, not {named:?}"));
        }
        let found = self.found();
        let (right, split) = (self.right, self.split);
        let next = split + found.ahead + 1;
        let refused = if matches!(self.case, Case::Voter | Case::Restarted) {
            vec![format!("range {right}: apply of {next} after {split}")]
        } else {
            Vec::new()
        };
        let votes = self.case.votes();
        let left = Found {
            ahead: found.ahead,
            kept: if votes { self.case.keys().len() } else { 0 },
            follows: refused.is_empty(),
        };
        let did = (self.made(), found, self.refused());
        if did != (1 + usize::from(votes), left, refused) {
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

    /// How many replicas the node made in the right half's span, from its install on.
    fn made(&self) -> usize {
        self.records[self.installed..]
            .iter()
            .filter(|record| {
                on(record, self.node)
                    && matches!(record.event, TraceEvent::RangeCreated { range, .. }
                        if range == self.right || range == self.held)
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
                } if range == self.held => Some(floor_index),
                TraceEvent::RaftApply { range, index, .. } if range == self.held => Some(index),
                _ => None,
            })
            .max()
            .expect("the run found the range's creation there");
        let has = |key: &str| self.keys.contains(key.as_bytes());
        Found {
            ahead: at.saturating_sub(self.split),
            kept: self.case.keys().iter().filter(|key| has(key)).count(),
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
