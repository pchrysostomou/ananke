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
//! The correct node makes no such replica of P any more: a user range comes back to it by a
//! snapshot, which brings a descriptor (D-225). So these runs are of the node before that,
//! `ReseedMakesUserRanges`. They keep D-214's rule tested for the day when a log can again give P
//! a span that another range holds, as a merge will (SHARD.md §12, Stage E).
//!
//! [`beside`] builds that on every seed, in six ways ([`Case`]). No message is lost at random,
//! as in `super::placeholder` and for its reason. Duplicates, delays, reordering and the disk's
//! latency stay.
// D-214
// D-225: on the node that replays.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{RangeCause, TraceEvent};
use ananke_raft::apply::{Command, user_key};
use ananke_raft::invariants::{no_vote_after_a_loss, settled_once};
use ananke_shard::invariants::{self, Fold};
use ananke_shard::range_variant::RangeVariants;
use ananke_shard::reseed::generation_dir;
use ananke_shard::variant::{NodeVariant, NodeVariants};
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
/// The key P splits at first in [`Case::Twice`], which is the right half's end there. The first
/// split's right half begins at it, and it is written there after that split.
const EARLIER_KEY: &str = "k15";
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
/// What the node says of a store whose log begins with a gap: it does not open.
const DOES_NOT_OPEN: &str = "log indices not consecutive";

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
    /// halves a second time, or the first alone ([`Beside::caught`]).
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

    /// The voters that the run takes on, one with each of its changes: node 4 in P, node 4 in R,
    /// the node in the range that it is to hold, and the node in P.
    // D-216
    fn taken_on(self) -> usize {
        match self {
            Self::Voter | Self::Restarted | Self::Twice => 0,
            Self::Part => 2,
            Self::NonVoter | Self::NonVoterPart => 3,
        }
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
    /// Where the node installed that range, and in [`Case::Twice`] the first split's right half:
    /// one range for each split of P's.
    pub installed: BTreeMap<u64, usize>,
    /// Where it applied the split, or gave it up.
    pub applied: usize,
    /// The user keys from the split's to P's old end on the node's disk at the end.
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

/// The node of these runs: `ReseedMakesUserRanges`, the node before D-225, whose range P comes
/// back by its log. On the correct node P comes back with a descriptor over R's span, the overlap
/// rule keeps R out until P has applied the split, and no split finds R there.
// D-225
pub(super) fn replays() -> NodeVariants {
    NodeVariants::of(&[NodeVariant::ReseedMakesUserRanges])
}

/// The split beside its right half, for `seed`, every node under `range` and `replays`.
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
        config.node = replays();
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
    let mut given = Vec::new();
    if case == Case::Twice {
        let (earlier, _) = run.split(PARENT, EARLIER_KEY, voters)?;
        run.lead(earlier, second, voters)?;
        put(&mut run, earlier, EARLIER_KEY)?;
        given.push(earlier);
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
    given.push(held);
    let mut installed = BTreeMap::new();
    for range in given {
        let at = run.until(from, "the node was not fed the right half", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RangeCreated {
                    range: of, cause: RangeCause::Snapshot, ..
                } if of == range)
        })?;
        // The creation is traced at the switch. The replica runs once its store is open.
        run.until(at, "the range did not start there", |record| {
            on(record, node)
                && matches!(record.event, TraceEvent::RaftRecovered { range: of, .. }
                    if of == range)
        })?;
        installed.insert(range, at);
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
    // Where P splits twice, the variant's node can give the second split up with the first.
    let applied = run.until(from, "the parent's log did not bring the split", |record| {
        let brought = match &record.event {
            TraceEvent::RangeSplit {
                range: PARENT,
                index,
                ..
            } => *index == split,
            TraceEvent::RaftServerFailed { reason, .. } => reason == DOES_NOT_OPEN,
            _ => false,
        };
        brought && on(record, node)
    })?;
    put(&mut run, held, AFTER)?;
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
        right,
        held,
        split,
        installed,
        applied,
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
    /// splits twice, the first right half is made once as well, and its key is there. The fold
    /// counts each split that found its right half, which is every one of P's. Where the node
    /// voted in the split and has a part of R alone, the fold has it wait for R from its apply
    /// on. It made none.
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
    pub fn check(&self) -> Result<Found, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let early = self.case.described_early();
        let mut wrong = Vec::new();
        let sound = sound(self.seed, &self.records, self.case.taken_on());
        match (sound, self.overlap_before()) {
            (Ok(()), None) if !early => {}
            (Err(why), Some(overlap)) if early && why.ends_with(&overlap) => {}
            other => wrong.push(format!(
                "sound, and the overlap before the split: {other:?}"
            )),
        }
        // Where there is an overlap, `sound` ends at it and does not come to these two.
        // D-212
        if let Err(why) = settled_once(crate::traced(&self.records))
            .and_then(|()| no_vote_after_a_loss(crate::traced(&self.records)))
        {
            wrong.push(why);
        }
        // D-224: with what waited until the run's end, where `sound` does not come to it.
        for (fold, verdict) in folds.ends() {
            if let Err(why) = verdict
                && (early, fold) != (true, Fold::Overlap)
            {
                wrong.push(why);
            }
        }
        let splits = 1 + usize::from(self.case == Case::Twice);
        let counted = folds.owners().splits_beside_their_right_half();
        let (made, found) = (self.made(), self.found());
        if counted != splits || made != vec![1; splits] {
            wrong.push(format!(
                "{counted} splits found their right half, and the node made {made:?} replicas in \
                 their spans"
            ));
        }
        let waits: Vec<_> = folds
            .owners()
            .installed_voters()
            .iter()
            .filter(|wait| wait.node == self.node)
            .map(|wait| (wait.parent, wait.index, wait.right, wait.ended.is_none()))
            .collect();
        let waits_for: Vec<_> = (self.case.votes() && self.case.in_part())
            .then_some((PARENT, self.split, self.right, true))
            .into_iter()
            .collect();
        if waits != waits_for {
            wrong.push(format!("the node waits for {waits:?}, not {waits_for:?}"));
        }
        let earlier = splits == 1 || self.keys.contains(EARLIER_KEY.as_bytes());
        if found.kept < self.case.keys().len() || !found.follows || !earlier {
            wrong.push(format!("{found:?}, keys {:?}", self.keys));
        }
        self.verdict(wrong, found)
    }

    /// The verdict on `SplitIgnoresHeldRightHalf`'s run, `Ok` where check 8 catches it as the
    /// case says.
    ///
    /// On a voter of P the split makes R. Where R is there, that is a second time, and the
    /// created-twice clause names it. The node ends at the first thing that it refuses then
    /// (`given_up`): the store that the split made, or the next entry that R commits. It says so
    /// once, commits nothing after that, and never has the key that is written after the split.
    /// Where P splits twice, the first split does the same with its own right half, and leaves
    /// the overlap that [`Beside::check`] asserts. If that right half does not open, the second
    /// split does not come. Where a part of R is there, R lies over it, and the overlap clause
    /// names the two. On a node that was no voter the split removes every key that was there, and
    /// the install clause names it. In both the node refuses nothing and goes on.
    ///
    /// # Errors
    ///
    /// Every clause that does not hold, with the seed.
    pub fn caught(&self) -> Result<Found, String> {
        let folds = invariants::folded_for_moves(&self.records);
        let mut wrong = Vec::new();
        // D-224: with what waited until the run's end.
        let failed: Vec<Fold> = folds
            .ends()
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
        let found = self.found();
        let votes = self.case.votes();
        let refused: Vec<String> = if votes && !self.case.in_part() {
            self.given_up().into_iter().collect()
        } else {
            Vec::new()
        };
        // The range that the node holds goes on where the node does.
        // D-294
        let left = Found {
            ahead: found.ahead,
            kept: if votes { self.case.keys().len() } else { 0 },
            follows: refused.is_empty(),
        };
        let did = (self.made(), found, self.refused());
        let again = |of: &u64| votes && (self.case.in_part() || self.split_of(*of).is_some());
        let made: Vec<usize> = self
            .installed
            .keys()
            .map(|of| 1 + usize::from(again(of)))
            .collect();
        if did != (made, left, refused) {
            wrong.push(format!(
                "the replicas made, what is left, what is refused: {did:?}"
            ));
        }
        let after = self.committed_after_its_end();
        if after > 0 {
            wrong.push(format!("the node committed {after} times after its end"));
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

    /// How many replicas the node made in the span of each split's right half, from the install
    /// there on.
    fn made(&self) -> Vec<usize> {
        let made = |(&held, &installed): (&u64, &usize)| {
            let right = if held == self.held { self.right } else { held };
            self.records[installed..]
                .iter()
                .filter(|record| {
                    on(record, self.node)
                        && matches!(record.event, TraceEvent::RangeCreated { range, .. }
                            if range == right || range == held)
                })
                .count()
        };
        self.installed.iter().map(made).collect()
    }

    /// What ends the node where the planted split makes a right half a second time, under the core
    /// that an install gave it. The second store begins at the split's index. If the right half's
    /// log had an entry by then, it lies past that index with a gap between, and the store does
    /// not open. The leader's no-op for a voter that comes back from a loss is such an entry
    /// (D-212). If the log had none, the second store opens, and the `apply` task refuses the
    /// next entry that the right half commits. That task has one job at a time, and the job that
    /// makes a second store opens it. So a store that does not open comes before each entry that
    /// waits behind that job.
    // D-214
    // D-294: the node ends at the first. It went on before, and this was a list.
    fn given_up(&self) -> Option<String> {
        let end = self.end();
        let mut entries = Vec::new();
        for &range in self.installed.keys() {
            // The jobs that wait at the node's end are still done, so a split can come after it.
            let Some((at, split)) = self.split_of(range).filter(|(at, _)| *at < end) else {
                continue;
            };
            let had_a_log = self.since(range).take_while(|(here, _)| *here < at).any(|(_, record)| {
                matches!(record.event, TraceEvent::RaftAppend { range: of, .. } if of == range)
            });
            if had_a_log {
                return Some(DOES_NOT_OPEN.into());
            }
            entries.extend(self.refused_of(range, self.reached(range, at), split));
        }
        entries.into_iter().min().map(|(_, why)| why)
    }

    /// The first entry of `range` that the `apply` task refuses, with the place of its commit. The
    /// task has seen the entries up to `seen`, and the store that the split made stands at
    /// `stands`.
    // D-214
    fn refused_of(&self, range: u64, seen: u64, stands: u64) -> Option<(usize, String)> {
        let mut later = (self.committed()).filter(|(_, of, to)| *of == range && *to > seen);
        let (at, ..) = later.next().filter(|_| seen != stands)?;
        let why = format!("range {range}: apply of {} after {stands}", seen + 1);
        Some((at, why))
    }

    /// Each time that a replica of the node had committed more, from its first install on: the
    /// place in the trace, the range and how far.
    fn committed(&self) -> impl Iterator<Item = (usize, u64, u64)> {
        let from = *self.installed.values().min().expect("an install");
        let records = self.records.iter().enumerate().skip(from);
        records.filter_map(|(at, record)| match record.event {
            TraceEvent::RaftCommit { range, index, .. } if on(record, self.node) => {
                Some((at, range, index))
            }
            _ => None,
        })
    }

    /// Where the node ended, by its first `RaftServerFailed`, or where the trace does.
    // D-294
    fn end(&self) -> usize {
        let failed = |record: &TraceRecord| {
            on(record, self.node) && matches!(record.event, TraceEvent::RaftServerFailed { .. })
        };
        let end = self.records.iter().position(failed);
        end.unwrap_or(self.records.len())
    }

    /// How often a replica of the node had committed more after the node's end.
    // D-294
    fn committed_after_its_end(&self) -> usize {
        let end = self.end();
        self.committed().filter(|(at, ..)| *at > end).count()
    }

    /// The node's records from its install of `range` on, each with its place in the trace.
    fn since(&self, range: u64) -> impl Iterator<Item = (usize, &TraceRecord)> {
        let records = self.records.iter().enumerate().skip(self.installed[&range]);
        records.filter(|(_, record)| on(record, self.node))
    }

    /// Where the node applied the split that `range` comes from since it installed the range, and
    /// that split's index. It may have applied it before too, in the store that it lost.
    fn split_of(&self, range: u64) -> Option<(usize, u64)> {
        self.since(range)
            .find_map(|(at, record)| match record.event {
                TraceEvent::RangeSplit { right, index, .. } if right == range => Some((at, index)),
                _ => None,
            })
    }

    /// How far the node's replica of `range` had applied its log at the record `until`.
    fn reached(&self, range: u64, until: usize) -> u64 {
        self.records[self.installed[&range]..until]
            .iter()
            .filter(|record| on(record, self.node))
            .filter_map(|record| match record.event {
                TraceEvent::RangeCreated {
                    range: of,
                    floor_index,
                    ..
                } if of == range => Some(floor_index),
                TraceEvent::RaftApply {
                    range: of, index, ..
                } if of == range => Some(index),
                _ => None,
            })
            .max()
            .expect("the run found the range's creation there")
    }

    fn found(&self) -> Found {
        let at = self.reached(self.held, self.applied);
        let has = |key: &str| self.keys.contains(key.as_bytes());
        Found {
            ahead: at.saturating_sub(self.split),
            kept: self.case.keys().iter().filter(|key| has(key)).count(),
            follows: has(AFTER),
        }
    }

    /// Why the node ended, each time that it says so (`RaftServerFailed`).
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A node of a finished run states P one generation later over a span that nobody committed,
    /// and serves a read by it. Check 9 waits for that generation until the run's end. Where
    /// check 8 names an overlap on the correct node, [`sound`] ends there, so [`Beside::check`]
    /// has to ask each check its end.
    // D-224
    #[test]
    fn a_verdict_beside_the_overlap_asks_what_waits_at_the_runs_end() {
        for case in [Case::Twice, Case::NonVoter, Case::NonVoterPart] {
            for seed in 0..5 {
                let mut run = beside(seed, case, RangeVariants::correct()).expect("the split");
                run.check().expect("the correct node");
                let folds = invariants::folded_for_moves(&run.records);
                let last = folds.descriptors().at(PARENT, u64::MAX).expect("a value");
                let node = last.voters[0];
                let applied = (run.records.iter().filter(|record| on(record, node)))
                    .filter_map(|record| match record.event {
                        TraceEvent::RaftApply { range, index, .. } => {
                            (range == PARENT).then_some(index)
                        }
                        _ => None,
                    })
                    .max()
                    .expect("an apply");
                let mut wrong = (run.records.iter().rfind(|record| on(record, node)))
                    .expect("a record")
                    .clone();
                wrong.event = TraceEvent::RangeDescriptor {
                    range: PARENT,
                    index: applied,
                    applied,
                    start: user_key(b"zzz"),
                    end: user_key(b"zzzzz"),
                    generation: last.generation + 1,
                    voters: last.voters.clone(),
                    state: last.state.clone(),
                };
                let mut read = wrong.clone();
                read.event = TraceEvent::RaftRead {
                    server: node,
                    range: PARENT,
                    index: applied,
                    lease: false,
                    key: Bytes::from_static(b"zzzz"),
                    applied,
                };
                run.records.extend([wrong, read]);
                let after = run.check().expect_err("a wrong read");
                assert!(
                    after.contains("serving within span: server")
                        && after.contains("where the run ends"),
                    "seed {seed}, {case:?}: {after}"
                );
            }
        }
    }
}
