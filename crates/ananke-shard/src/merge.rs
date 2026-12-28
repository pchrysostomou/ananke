//! The rules of a merge, each as a function that takes what a node has read and gives what the
//! node does (SHARD.md §6; D-191, D-208, D-243).
//!
//! A merge takes a range L and the range R to its right into one, under L's id. It writes three
//! entries: [`MergeBegin`] in L's log, at index `h`; [`Subsume`] in R's, at `f`, which freezes R;
//! and [`Merge`] in L's, at `m`. L's leader drives it and is called its *coordinator*. Where it
//! gives up it writes [`MergeAbort`] in L's log, and [`Unfreeze`] in R's once that has taken effect.
//! One try is an *attempt*, and `h` names it.
//!
//! Nothing here reads a disk, sends a message or looks at a clock. The node reads, calls and then
//! writes what it was told:
//!
//! - **Between the log and the rules**: [`Entry`] reads a [`Command`] and gives one back.
//! - **At an entry's apply**: [`begin`], [`subsume`], [`merge`] with [`right_is_here`], [`abort`] and
//!   [`unfreeze`]. Each takes the descriptor before the entry and the configuration at the entry's own
//!   index, and gives the descriptor after it, or says that the entry applies as nothing. All but
//!   [`right_is_here`] read only what every replica of the range shares, so all replicas decide alike.
//! - **On L's leader**: [`request`] judges an operator's request, and [`Coordinator`] drives the attempt.
//! - **On R's leader**: [`Question`] is the coordinator's read of R. [`keys_to_ask`], [`ask_is_due`] and
//!   [`unfreeze_on`] are how a frozen R finds out for itself what became of the attempt.
//! - **Where a replica of R ends**: [`second_proof`] for a collector, and [`replaced`] for a snapshot.
//! - **What L's leader asks of a replica after the merge**: [`may_send`] and [`may_join`].
//! - **Abort records**: [`AbortRecord`], [`records_after_merge`] and [`records_after_split`].
//!
//! [`Rule`] names each rule that can be left out, with the harm that follows. `merge/model.rs` runs all
//! of this in a small model, in every order that the model's bounds allow: once with every rule, and once
//! without each.

use std::io;

use ananke_env::RangeState;
use ananke_raft::types::Configuration;
use ananke_raft::{Command, ServerId};
use bytes::Bytes;

use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;

#[cfg(test)]
mod model;
#[cfg(test)]
mod tests;

/// The entry in L's log that begins an attempt. Its index is `h`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeBegin {
    /// The right range.
    pub right: u64,
    /// The right range's generation.
    pub right_generation: u64,
    /// The key where L ends and R begins.
    pub boundary: Bytes,
    /// The voters of both ranges.
    pub voters: Vec<ServerId>,
}

/// The entry in R's log that freezes it. Its index is `f`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Subsume {
    /// The left range.
    pub into: u64,
    /// The left range's start key.
    pub into_start: Bytes,
    /// `h`.
    pub begun: u64,
    /// R's generation.
    pub right_generation: u64,
    /// The voters of both ranges.
    pub voters: Vec<ServerId>,
}

/// The entry in L's log that merges. Its index is `m`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Merge {
    /// R's descriptor at `f`.
    pub right: RangeDescriptor,
    /// `h`.
    pub begun: u64,
    /// `f`.
    pub right_index: u64,
}

/// The entry in L's log that ends an attempt without a merge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeAbort {
    /// The right range.
    pub right: u64,
    /// `h`.
    pub begun: u64,
}

/// The entry in R's log that ends its freeze.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Unfreeze {
    /// The left range of the attempt.
    pub from: u64,
    /// `h`.
    pub begun: u64,
    /// `f`.
    pub index: u64,
}

/// One of the merge's five entries, as the rules read it. The log holds the [`Command`] of the same
/// name, which has the voters as numbers and R's descriptor as bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entry {
    /// [`Command::MergeBegin`], for [`begin`].
    Begin(MergeBegin),
    /// [`Command::Subsume`], for [`subsume`].
    Subsume(Subsume),
    /// [`Command::Merge`], for [`merge`] and [`right_is_here`].
    Merge(Merge),
    /// [`Command::MergeAbort`], for [`abort`].
    Abort(MergeAbort),
    /// [`Command::Unfreeze`], for [`unfreeze`].
    Unfreeze(Unfreeze),
}

impl Entry {
    /// The entry that `command` is, or nothing where it is none of a merge's. The operator's request and
    /// the read `MergeStatus` are none: no log holds them.
    ///
    /// # Errors
    ///
    /// R's descriptor in a `Merge` does not decode.
    pub fn of(command: &Command) -> io::Result<Option<Self>> {
        let servers = |voters: &[u64]| voters.iter().copied().map(ServerId).collect();
        Ok(Some(match command {
            Command::MergeBegin {
                right,
                right_generation,
                boundary,
                voters,
            } => Self::Begin(MergeBegin {
                right: *right,
                right_generation: *right_generation,
                boundary: boundary.clone(),
                voters: servers(voters),
            }),
            Command::Subsume {
                into,
                into_start,
                begun,
                right_generation,
                voters,
            } => Self::Subsume(Subsume {
                into: *into,
                into_start: into_start.clone(),
                begun: *begun,
                right_generation: *right_generation,
                voters: servers(voters),
            }),
            Command::Merge {
                right,
                begun,
                right_index,
            } => Self::Merge(Merge {
                right: RangeDescriptor::decode(right.clone())?,
                begun: *begun,
                right_index: *right_index,
            }),
            Command::MergeAbort { right, begun } => Self::Abort(MergeAbort {
                right: *right,
                begun: *begun,
            }),
            Command::Unfreeze { from, begun, index } => Self::Unfreeze(Unfreeze {
                from: *from,
                begun: *begun,
                index: *index,
            }),
            _ => return Ok(None),
        }))
    }

    /// The command that the log holds for it.
    #[must_use]
    pub fn command(&self) -> Command {
        let numbers = |voters: &[ServerId]| voters.iter().map(|voter| voter.0).collect();
        match self {
            Self::Begin(entry) => Command::MergeBegin {
                right: entry.right,
                right_generation: entry.right_generation,
                boundary: entry.boundary.clone(),
                voters: numbers(&entry.voters),
            },
            Self::Subsume(entry) => Command::Subsume {
                into: entry.into,
                into_start: entry.into_start.clone(),
                begun: entry.begun,
                right_generation: entry.right_generation,
                voters: numbers(&entry.voters),
            },
            Self::Merge(entry) => Command::Merge {
                right: entry.right.encode(),
                begun: entry.begun,
                right_index: entry.right_index,
            },
            Self::Abort(entry) => Command::MergeAbort {
                right: entry.right,
                begun: entry.begun,
            },
            Self::Unfreeze(entry) => Command::Unfreeze {
                from: entry.from,
                begun: entry.begun,
                index: entry.index,
            },
        }
    }
}

/// The rules that can be left out, each with the harm that follows. The model shows each harm, but for the
/// three rules that say so: [`Rule::Gate`], [`Rule::ProofLeavesNodeOut`] and [`Rule::FreshTake`].
/// The first five are the merge's known-buggy variants (SHARD.md §10). The rest are never left out
/// by a node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Rule {
    /// Both ranges have the same voters. Left out: `MergeDivergentReplicas`. A node merges that
    /// has no data for one half.
    SameVoters,
    /// `Merge` waits until every replica of R has applied `f`, and each node asks its own.
    /// Left out: `MergeBeforeRightApplied`, which waits for a majority. Writes are lost.
    EveryRightApplied,
    /// The merged range's generation is above both. Left out: `MergeTakesLeftGeneration`. Meta
    /// goes on naming R.
    HigherGeneration,
    /// R is unfrozen only once the abort has taken effect. Left out:
    /// `UnfreezeBeforeAbortCommitted`. R and the merged range both own R's keys.
    UnfreezeOnRecord,
    /// A new leader of L goes on with the attempt that it finds. Left out: `MergeNotResumed`. Both
    /// ranges stay as they are for good.
    Resume,
    /// A coordinator proposes `Merge` or `MergeAbort` only once it has applied an entry of its own
    /// term, and no abort after its own `Merge` (D-208, #322). Left out it does no harm in the
    /// model: the checks at apply hold alone. It is a second line.
    Gate,
    /// The coordinator reads R's descriptor as it stands, and last. Left out: as it was at `f`. A
    /// change of R's voters that ends after `f` goes unseen.
    ReadLast,
    /// R's leader looks at the freeze before it looks for a change in flight. Left out: after it. A
    /// change that it accepts in between goes unseen.
    FreezeFirst,
    /// That read is linearizable. Left out, a leader of R answers that has applied no entry of its
    /// own term, and a joint entry which it does not hold can still commit.
    ConfirmedRead,
    /// R's leader takes all three looks in one term of its office. Left out, a node that lost the office
    /// goes on with what it saw before once it leads again. A joint entry that it did not have then can
    /// have committed since, and R's voters change after the merge.
    LooksInOneTerm,
    /// `Subsume` goes out once `h` has applied on the coordinator's node. Left out: once
    /// `MergeBegin` is proposed. R is frozen for good, for an attempt that never was.
    SubsumeAfterBegin,
    /// An abort record names L as well as `h`. Left out, a range that took L in answers with the
    /// record of an attempt of its own.
    RecordNamesLeft,
    /// The records of a range go to the one that takes it in. Left out, R stays frozen for good.
    RecordFollowsMerge,
    /// A split gives a record to the half that holds L's start key. Left out, R stays frozen for
    /// good.
    RecordFollowsSplit,
    /// R's leader asks again after every bound. Left out: once. R stays frozen for good.
    AskAgain,
    /// It asks with R's own start key too. Left out, two replicas of R that L's voters have left
    /// behind go on without an end.
    AskByOwnStart,
    /// A collector's second proof leaves its node out. Left out it does no harm in the model, since
    /// [`Rule::ProofSparesNeeded`] holds alone. Without both, voters of L delete the R that they still need,
    /// and L can end with no leader.
    ProofLeavesNodeOut,
    /// The proof covers R's start key at a higher generation than R's. Left out, a voter of a live
    /// range deletes its replica.
    ProofCovers,
    /// A collector keeps an R that the node's own L still needs. Left out, voters of L delete the R
    /// that they still need once L was split again after the merge, and with one failure more L can
    /// be left with no leader for good.
    ProofSparesNeeded,
    /// A snapshot of another range that holds R's start key at a higher generation ends R. Left
    /// out, an R that the merge left behind keeps that range off its node for good.
    LeftBehindEnds,
    /// But not an R that the node's own L may still need. Left out, that L comes to `m` without R.
    NeededStays,
    /// Only an L that has data needs one. Left out, a placeholder of L that nobody feeds keeps the
    /// other range out for good.
    NeedyHasData,
    /// Nor does an L need one that the same snapshot ends. Left out, an L that has ended too keeps
    /// the range out that took it in, as long as that range's leader lives.
    NeedyEndsToo,
    /// L's leader sends no snapshot from below a merge that it has applied. Left out, a node that joins
    /// L later comes to `m` without R (SHARD.md §6, what the merged range inherits). That does no harm in the
    /// model, where [`Rule::JoinsPastMerge`] keeps it from voting: it costs one snapshot more.
    FreshTake,
    /// A server that a change adds counts as caught up only once it has *applied* the last merge that
    /// the leader has applied, or has installed a snapshot from at or above it, and not when it has the
    /// log (D-208, point 6). Left out, it can become a voter with an L from below `m` and no R, and
    /// come to `m` then. With one failure more L can be left with no leader for good.
    JoinsPastMerge,
}

/// Which rules hold. A node passes [`Rules::ALL`], or leaves one out under a variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rules(u32);

impl Rules {
    /// Every rule holds.
    pub const ALL: Self = Self(0);

    /// Every rule but `rule`.
    #[must_use]
    pub const fn without(rule: Rule) -> Self {
        Self(1 << rule as u8)
    }

    /// The same rules without `rule` too.
    #[must_use]
    pub const fn and_without(self, rule: Rule) -> Self {
        Self(self.0 | 1 << rule as u8)
    }

    /// Whether `rule` holds.
    #[must_use]
    pub const fn hold(self, rule: Rule) -> bool {
        self.0 & (1 << rule as u8) == 0
    }
}

/// Whether two lists name the same voters.
fn same(one: &[ServerId], other: &[ServerId]) -> bool {
    one.len() == other.len() && one.iter().all(|voter| other.contains(voter))
}

/// Whether `at`, a range's configuration at an entry's own index, is plain with exactly `voters`.
fn plain(at: &Configuration, voters: &[ServerId], rules: Rules) -> bool {
    at.new_voters.is_none()
        && at.learners.is_empty()
        && (!rules.hold(Rule::SameVoters) || same(&at.voters, voters))
}

/// Whether a leader takes a split or a change of the voters of its range, as far as merges go: not of
/// one that merges or is frozen, and not from the moment that it has proposed `MergeBegin`
/// (`begin_pending`) until that entry has applied or the leader has left office.
#[must_use]
pub fn may_change(descriptor: &RangeDescriptor, begin_pending: bool) -> bool {
    descriptor.state == RangeState::Live && !begin_pending
}

/// Why an operator's request for a merge is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// L does not end where R begins.
    NotAdjacent,
    /// One of the two merges already or is frozen.
    NotLive,
    /// One of the two has a change of its voters in flight.
    Changing,
    /// R has a split that is open on its leader's node (SHARD.md §5).
    // D-262
    SplitOpen,
    /// The voter sets differ. The operator learns both, and so which replica to move (D-208).
    Voters {
        /// L's voters.
        left: Vec<ServerId>,
        /// R's voters.
        right: Vec<ServerId>,
    },
    /// This node was given no bound for a coordinator's wait (D-191).
    NoBound,
}

/// The entry that begins a merge, where L's leader may propose it. `right` and `right_changing` are
/// what R's leader answered, and not what meta says, which may lag. `bound` is the coordinator's wait,
/// in ticks.
///
/// It does not ask for a split in flight, which SHARD.md §6 excludes too. That needs no refusal here: a split
/// that takes effect first moves L's end or raises R's generation, so [`begin`] or [`subsume`] applies as
/// nothing.
///
/// A split that has taken effect can still be open (SHARD.md §5), and then the range neither merges nor is
/// frozen. `right_open` says so of R. L's leader asks its own node of L before it asks anybody of R.
///
/// # Errors
///
/// Why not.
pub fn request(
    (left, left_changing): (&RangeDescriptor, bool),
    (right, right_changing, right_open): (&RangeDescriptor, bool, bool),
    bound: Option<u64>,
    rules: Rules,
) -> Result<MergeBegin, Refusal> {
    if bound.is_none() {
        return Err(Refusal::NoBound);
    }
    if left.end != right.start {
        return Err(Refusal::NotAdjacent);
    }
    if left.state != RangeState::Live || right.state != RangeState::Live {
        return Err(Refusal::NotLive);
    }
    if left_changing || right_changing {
        return Err(Refusal::Changing);
    }
    if right_open {
        return Err(Refusal::SplitOpen);
    }
    if rules.hold(Rule::SameVoters) && !same(&left.voters, &right.voters) {
        return Err(Refusal::Voters {
            left: left.voters.clone(),
            right: right.voters.clone(),
        });
    }
    Ok(MergeBegin {
        right: right.range.get(),
        right_generation: right.generation,
        boundary: right.start.clone(),
        voters: left.voters.clone(),
    })
}

/// L's descriptor after `MergeBegin` at index `h`, or nothing. `at` is L's configuration at `h`.
#[must_use]
pub fn begin(
    left: &RangeDescriptor,
    at: &Configuration,
    entry: &MergeBegin,
    h: u64,
    rules: Rules,
) -> Option<RangeDescriptor> {
    let holds = left.state == RangeState::Live
        && left.end == entry.boundary
        && plain(at, &entry.voters, rules);
    holds.then(|| RangeDescriptor {
        state: RangeState::Merging {
            right: entry.right,
            right_generation: entry.right_generation,
            begun: h,
        },
        ..left.clone()
    })
}

/// R's descriptor after `Subsume` at index `f`, or nothing. `at` is R's configuration at `f`.
#[must_use]
pub fn subsume(
    right: &RangeDescriptor,
    at: &Configuration,
    entry: &Subsume,
    f: u64,
    rules: Rules,
) -> Option<RangeDescriptor> {
    let holds = right.state == RangeState::Live
        && right.generation == entry.right_generation
        && plain(at, &entry.voters, rules);
    holds.then(|| RangeDescriptor {
        state: RangeState::Subsumed {
            into: entry.into,
            into_start: entry.into_start.clone(),
            begun: entry.begun,
            index: f,
        },
        ..right.clone()
    })
}

/// What `Merge` does to L, by what every replica of L shares.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergeEffect {
    /// Nothing: the attempt has ended already.
    Nothing,
    /// The attempt ends as an abort, as [`MergeAbort`] ends one: L's descriptor, and the record.
    Aborts(RangeDescriptor, AbortRecord),
    /// L takes R in. A replica writes this descriptor only if [`right_is_here`] too. Otherwise it
    /// stops before the entry and waits for a snapshot of L at or above it. Before the batch the
    /// node raises its mark of R to *never* (D-211).
    Merges(RangeDescriptor),
}

/// What `Merge` does. `at` is L's configuration at the entry's own index.
#[must_use]
pub fn merge(
    left: &RangeDescriptor,
    at: &Configuration,
    entry: &Merge,
    rules: Rules,
) -> MergeEffect {
    let RangeState::Merging {
        right,
        right_generation,
        begun,
    } = left.state
    else {
        return MergeEffect::Nothing;
    };
    if begun != entry.begun {
        return MergeEffect::Nothing;
    }
    let holds = entry.right.range.get() == right
        && entry.right.generation == right_generation
        && entry.right.state == frozen_for(left, begun, entry.right_index)
        && left.end == entry.right.start
        && plain(at, &entry.right.voters, rules);
    if !holds {
        return match abort(left, &MergeAbort { right, begun }) {
            Some((descriptor, record)) => MergeEffect::Aborts(descriptor, record),
            None => MergeEffect::Nothing,
        };
    }
    MergeEffect::Merges(merged(left, &entry.right, rules))
}

/// The descriptor of L once it has taken R in: both spans, live, at a generation above both. `left`
/// is L's at the entry's index and `right` is R's at its freeze. Every replica of L computes the
/// same one from what the entry and L's state say.
#[must_use]
pub fn merged(left: &RangeDescriptor, right: &RangeDescriptor, rules: Rules) -> RangeDescriptor {
    let above = if rules.hold(Rule::HigherGeneration) {
        left.generation.max(right.generation)
    } else {
        left.generation
    };
    RangeDescriptor {
        end: right.end.clone(),
        generation: above + 1,
        state: RangeState::Live,
        // D-267
        since: above + 1,
        ..left.clone()
    }
}

/// The state of an R that is frozen at `index` for the attempt `begun` of `left`.
fn frozen_for(left: &RangeDescriptor, begun: u64, index: u64) -> RangeState {
    RangeState::Subsumed {
        into: left.range.get(),
        into_start: left.start.clone(),
        begun,
        index,
    }
}

/// What a node holds of a range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    /// The replica's own descriptor.
    pub descriptor: RangeDescriptor,
    /// Whether it has data. A placeholder has none.
    pub initialised: bool,
    /// The last entry that it has applied.
    pub applied: u64,
}

/// Whether this node's own replica of R lets `Merge` apply here: it has data, is frozen at `f` and has
/// applied at least `f`. The coordinator has waited for that on every node, but a node can lose its
/// store since.
#[must_use]
pub fn right_is_here(right: Option<&Held>, entry: &Merge, rules: Rules) -> bool {
    !rules.hold(Rule::EveryRightApplied)
        || right.is_some_and(|held| {
            held.initialised
                && held.applied >= entry.right_index
                && held.descriptor.state == entry.right.state
        })
}

/// L's descriptor after `MergeAbort`, with the record that the same batch writes, or nothing.
#[must_use]
pub fn abort(left: &RangeDescriptor, entry: &MergeAbort) -> Option<(RangeDescriptor, AbortRecord)> {
    match left.state {
        RangeState::Merging { right, begun, .. }
            if right == entry.right && begun == entry.begun =>
        {
            let record = AbortRecord {
                left: left.range.get(),
                left_start: left.start.clone(),
                begun,
            };
            let state = RangeState::Live;
            Some((
                RangeDescriptor {
                    state,
                    ..left.clone()
                },
                record,
            ))
        }
        _ => None,
    }
}

/// R's descriptor after `Unfreeze`, or nothing.
#[must_use]
pub fn unfreeze(right: &RangeDescriptor, entry: &Unfreeze) -> Option<RangeDescriptor> {
    match right.state {
        RangeState::Subsumed {
            into, begun, index, ..
        } if (into, begun, index) == (entry.from, entry.begun, entry.index) => {
            Some(RangeDescriptor {
                state: RangeState::Live,
                ..right.clone()
            })
        }
        _ => None,
    }
}

/// Says for good that the attempt `begun` of the range `left` ended without a merge. It needs both:
/// `begun` is an index of L's log, and a range that takes L in has a log of its own. `left_start` is
/// L's start key. The record goes where that key goes, since R's leader looks there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AbortRecord {
    /// L's id.
    pub left: u64,
    /// L's start key.
    pub left_start: Bytes,
    /// `h`.
    pub begun: u64,
}

/// The records of the merged range: those of both. They go in the batch of the merge, which
/// deletes R's table with the ones that R held.
#[must_use]
pub fn records_after_merge(
    left: &[AbortRecord],
    right: &[AbortRecord],
    rules: Rules,
) -> Vec<AbortRecord> {
    let taken = if rules.hold(Rule::RecordFollowsMerge) {
        right
    } else {
        &[]
    };
    left.iter().chain(taken).cloned().collect()
}

/// The records of the two halves of a split at `key`. Each goes with its `left_start`, in the batch of
/// the split.
#[must_use]
pub fn records_after_split(
    records: &[AbortRecord],
    key: &Bytes,
    rules: Rules,
) -> (Vec<AbortRecord>, Vec<AbortRecord>) {
    let stays =
        |record: &AbortRecord| record.left_start < *key || !rules.hold(Rule::RecordFollowsSplit);
    records.iter().cloned().partition(stays)
}

/// What R's leader looks at next for a coordinator that asks how R stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LookAt {
    /// R's applied descriptor on the leader's node: [`Question::saw_freeze`].
    Freeze,
    /// Whether the leader's core has a change in flight, from its acceptance until `C_new` has
    /// committed (`Raft::changing`): [`Question::saw_change`].
    Change,
    /// R's descriptor as it stands, by a linearizable read, for [`Question::answer`].
    Descriptor,
}

/// A coordinator's question to R's leader, `MergeStatus`. The leader looks at three things, in the order
/// of [`Question::next`]. Once R is frozen no change is accepted. So a leader that finds R frozen and then
/// no change in flight has none left that could end, but for one that ended between the freeze and the
/// look. The descriptor shows that one, since it is read last.
///
/// All of this is true of one log. A node that loses R's office and leads R again can have a joint entry
/// that it did not have before. So a question belongs to the term in which it began, and ends with it.
/// Then it gives no answer, and the coordinator, which has heard none, asks again ([`Act::Freeze`]). That
/// is a new question, which knows nothing of what the old one saw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Question {
    /// L's id.
    pub into: u64,
    /// `h`.
    pub begun: u64,
    /// The term in which this node leads R and began to look.
    pub term: u64,
    frozen: Option<bool>,
    changing: Option<bool>,
}

impl Question {
    /// The question about the attempt `begun` of the range `into`, which came to R's leader in `term`.
    #[must_use]
    pub const fn new(into: u64, begun: u64, term: u64) -> Self {
        Self {
            into,
            begun,
            term,
            frozen: None,
            changing: None,
        }
    }

    /// Whether it goes on, where this node leads R in `term` now, or leads R no more.
    fn goes_on(&self, term: Option<u64>, rules: Rules) -> bool {
        !rules.hold(Rule::LooksInOneTerm) || term == Some(self.term)
    }

    /// What to look at next. `term` is the one in which this node leads R now, or nothing where it leads R
    /// no more. Nothing means that the question has ended.
    #[must_use]
    pub fn next(&self, term: Option<u64>, rules: Rules) -> Option<LookAt> {
        self.goes_on(term, rules)
            .then_some(match (self.frozen, self.changing) {
                (Some(_), Some(_)) => LookAt::Descriptor,
                (None, Some(_)) => LookAt::Freeze,
                (Some(_), None) => LookAt::Change,
                (None, None) if rules.hold(Rule::FreezeFirst) => LookAt::Freeze,
                (None, None) => LookAt::Change,
            })
    }

    /// R's applied descriptor on the leader's node was `right`.
    pub fn saw_freeze(&mut self, right: &RangeDescriptor) {
        self.frozen = Some(matches!(
            right.state,
            RangeState::Subsumed { into, begun, .. } if (into, begun) == (self.into, self.begun)
        ));
    }

    /// The leader's core had a change in flight, or had none.
    pub fn saw_change(&mut self, changing: bool) {
        self.changing = Some(changing);
    }

    /// The answer, with R's descriptor as it stands, or nothing where the question has ended. `open` says
    /// whether the leader's node has a split of R open, looked at after the descriptor: so it speaks of every
    /// split that the descriptor has behind it. `term` is the one in which that read was confirmed, or
    /// nothing where this node leads R no more. A look that was not taken counts against going on.
    #[must_use]
    pub fn answer(
        self,
        (right, open): (RangeDescriptor, bool),
        term: Option<u64>,
        rules: Rules,
    ) -> Option<Status> {
        self.goes_on(term, rules).then(|| Status {
            frozen: self.frozen.unwrap_or(false),
            changing: self.changing.unwrap_or(true),
            open,
            right,
        })
    }
}

/// How R stands, as its leader answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Status {
    /// R was frozen for this attempt when the leader looked.
    pub frozen: bool,
    /// After that look, the leader's core had a change in flight.
    pub changing: bool,
    /// The leader's node had a split of R open (SHARD.md §5).
    // D-262
    pub open: bool,
    /// R's descriptor after both looks.
    pub right: RangeDescriptor,
}

/// A range's whole answer to `MergeStatus`. The range cannot tell whether it is asked as R, or as the one
/// that holds L's records, since the read names the attempt alone. So it says both.
// D-259
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    /// How the range stands as R.
    pub status: Status,
    /// Whether its table holds the record that the attempt was given up ([`AbortRecord`]).
    pub given_up: bool,
}

impl Standing {
    /// The answer's bytes: one for the four facts, and the descriptor.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let facts = [
            self.status.frozen,
            self.status.changing,
            self.given_up,
            self.status.open,
        ];
        let facts = facts
            .iter()
            .rev()
            .fold(0, |byte, fact| (byte << 1) | u8::from(*fact));
        let mut bytes = vec![facts];
        bytes.extend_from_slice(&self.status.right.encode());
        bytes.into()
    }

    /// The answer in `bytes`.
    ///
    /// # Errors
    ///
    /// `InvalidData` where the bytes are no answer of this kind.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let facts = match bytes.first() {
            Some(&facts) if facts < 16 => facts,
            _ => {
                let what = "no answer to how a range stands in a merge";
                return Err(io::Error::new(io::ErrorKind::InvalidData, what));
            }
        };
        Ok(Self {
            status: Status {
                frozen: facts & 1 != 0,
                changing: facts & 2 != 0,
                open: facts & 8 != 0,
                right: RangeDescriptor::decode(bytes.split_off(1))?,
            },
            given_up: facts & 4 != 0,
        })
    }
}

/// What a coordinator does next. It repeats a command until it reads the effect. A copy applies as
/// nothing, since every entry names its attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Act {
    /// Send this to R's leader, and ask how R stands ([`Question`]).
    Freeze(Subsume),
    /// Ask these replicas of R how far they have applied.
    AskApplied(Vec<ServerId>),
    /// Propose this to L.
    Merge(Merge),
    /// Propose this to L.
    Abort(MergeAbort),
    /// Send this to R's leader.
    Unfreeze(Unfreeze),
}

/// What L's leader has read when it asks what to do next.
#[derive(Clone, Copy, Debug)]
pub struct View<'a> {
    /// L's descriptor, as applied on this node.
    pub left: &'a RangeDescriptor,
    /// The abort records in L's table on this node.
    pub records: &'a [AbortRecord],
    /// Whether this node has applied an entry of its own term as leader.
    pub own_term_applied: bool,
    /// Whether L's core has a change in flight.
    pub changing: bool,
    /// How far each replica of R has said that it has applied.
    pub applied: &'a [(ServerId, u64)],
    /// The node's ticks now.
    pub now: u64,
    /// The coordinator's wait, in ticks (D-191).
    pub bound: Option<u64>,
}

/// One attempt in the hands of L's leader. It lives in memory alone, and for one term. A node makes one
/// for every range that it leads and whose applied descriptor is `Merging`, once it has applied an entry
/// of its own term: before that it can have the end of the attempt in its log. It asks for it at each
/// tick and not at an event, since a leader can take office before `MergeBegin` has applied on it.
///
/// It keeps it until the attempt has ended and [`Coordinator::next`] has given the `Unfreeze` that follows an
/// abort. L is no longer `Merging` then. With the office it drops it, and makes a new one if it leads L
/// again. One that it kept could wait for good for a `Merge` of its own that was cut from the log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coordinator {
    begun: u64,
    right: u64,
    right_generation: u64,
    /// When the wait began.
    since: Option<u64>,
    /// `f`, once R was read frozen for this attempt.
    index: Option<u64>,
    /// R's descriptor at `f`, once an answer lets the merge go on.
    frozen: Option<RangeDescriptor>,
    /// R was read with another generation or other voters, or with a split open before it was frozen.
    refused: bool,
    merge_proposed: bool,
    abort_proposed: bool,
}

impl Coordinator {
    /// The coordinator of the attempt that `left` is in, if it is in one. `found` says that this
    /// leader did not begin the attempt in its own term. Its wait runs from `now`: from its first apply
    /// of an entry of its own term, or from its apply of `MergeBegin` where that comes later. The wait of
    /// a leader that began the attempt runs from its first ask.
    #[must_use]
    pub fn of(left: &RangeDescriptor, found: bool, now: u64, rules: Rules) -> Option<Self> {
        let RangeState::Merging {
            right,
            right_generation,
            begun,
        } = left.state
        else {
            return None;
        };
        (!found || rules.hold(Rule::Resume)).then_some(Self {
            begun,
            right,
            right_generation,
            since: found.then_some(now),
            index: None,
            frozen: None,
            refused: false,
            merge_proposed: false,
            abort_proposed: false,
        })
    }

    /// The attempt: `h`.
    #[must_use]
    pub const fn begun(&self) -> u64 {
        self.begun
    }

    /// The first ask was due at `now`: answered or not, and also where no leader of R is known to send it to.
    /// One who waits for a leader first never starts the bound, and L stays `Merging`.
    pub fn asked(&mut self, now: u64) {
        self.since.get_or_insert(now);
    }

    /// The node has proposed `act` to its log. One that was refused does not count.
    pub fn proposed(&mut self, act: &Act) {
        self.merge_proposed |= matches!(act, Act::Merge(_));
        self.abort_proposed |= matches!(act, Act::Abort(_));
    }

    /// R's leader has answered. The merge goes on only if R was frozen for this attempt, had no change
    /// in flight after that, and is still what `MergeBegin` named. An R with another generation or other
    /// voters never comes back to them, so the attempt is given up. On any other answer the coordinator
    /// asks again.
    ///
    /// Nor does it go on where R's leader has a split of R open. That leader proposes no `Subsume`, and the
    /// split can stay open there for as long as it leads. It can be so only where another node leads R than
    /// the one that answered L's leader before the attempt. If R is frozen for this attempt the answer does
    /// not count: whoever proposed the `Subsume` knew that the split had closed, and to close is for good.
    pub fn heard(&mut self, status: &Status, left: &RangeDescriptor, rules: Rules) {
        let right = &status.right;
        let frozen_here = self.finds_the_freeze(right, left);
        let as_named = right.range.get() == self.right
            && right.generation == self.right_generation
            && (!rules.hold(Rule::SameVoters) || same(&right.voters, &left.voters));
        if !as_named || (status.open && !frozen_here) {
            self.refused = true;
        } else if frozen_here && status.frozen && !status.changing {
            self.frozen = Some(right.clone());
        }
    }

    /// Whether `right` is frozen for this attempt. Then the coordinator knows the freeze's index.
    fn finds_the_freeze(&mut self, right: &RangeDescriptor, left: &RangeDescriptor) -> bool {
        let RangeState::Subsumed { index, .. } = right.state else {
            return false;
        };
        let frozen_here = right.state == frozen_for(left, self.begun, index);
        if frozen_here {
            self.index = Some(index);
        }
        frozen_here
    }

    /// The node's own replica of R, as its table has it. A coordinator that keeps
    /// [`Rule::UnfreezeOnRecord`] never looks at it: it knows of the freeze what R's leader has said. One that
    /// does not frees R by what it sees here, in the same round in which it proposes the abort, whether or
    /// not it has heard from R's leader (SHARD.md §10, `UnfreezeBeforeAbortCommitted`).
    // D-271
    pub fn saw_own(&mut self, right: &RangeDescriptor, left: &RangeDescriptor, rules: Rules) {
        if !rules.hold(Rule::UnfreezeOnRecord) {
            self.finds_the_freeze(right, left);
        }
    }

    /// What to do next. Nothing means: wait.
    #[must_use]
    pub fn next(&self, view: &View<'_>, rules: Rules) -> Vec<Act> {
        let unfreeze = self.index.map(|index| {
            Act::Unfreeze(Unfreeze {
                from: view.left.range.get(),
                begun: self.begun,
                index,
            })
        });
        match view.left.state {
            RangeState::Merging { begun, .. } if begun == self.begun => {}
            _ => {
                let left = view.left.range.get();
                let aborted = view
                    .records
                    .iter()
                    .any(|record| (record.left, record.begun) == (left, self.begun));
                return unfreeze.filter(|_| aborted).into_iter().collect();
            }
        }
        let gated = rules.hold(Rule::Gate);
        if self.abort_proposed || (self.merge_proposed && gated) {
            // Without the rule it asks for the unfreeze from the abort's proposal on, and again until R's
            // leader has answered, as a correct one does from the record on.
            let early = self.abort_proposed && !rules.hold(Rule::UnfreezeOnRecord);
            return unfreeze.filter(|_| early).into_iter().collect();
        }
        let may_propose = view.own_term_applied || !gated;
        let waited = match (view.bound, self.since) {
            (None, _) => true,
            (Some(bound), Some(since)) => view.now.saturating_sub(since) >= bound,
            (Some(_), None) => false,
        };
        if self.refused || waited {
            if !may_propose {
                return Vec::new();
            }
            let mut acts = vec![Act::Abort(MergeAbort {
                right: self.right,
                begun: self.begun,
            })];
            if !rules.hold(Rule::UnfreezeOnRecord) {
                acts.extend(unfreeze);
            }
            return acts;
        }
        let (Some(right), Some(index)) = (&self.frozen, self.index) else {
            return vec![Act::Freeze(Subsume {
                into: view.left.range.get(),
                into_start: view.left.start.clone(),
                begun: self.begun,
                right_generation: self.right_generation,
                voters: view.left.voters.clone(),
            })];
        };
        let behind: Vec<ServerId> = right
            .voters
            .iter()
            .copied()
            .filter(|voter| {
                !view
                    .applied
                    .iter()
                    .any(|(server, applied)| server == voter && *applied >= index)
            })
            .collect();
        let enough = if rules.hold(Rule::EveryRightApplied) {
            behind.is_empty()
        } else {
            behind.len() * 2 < right.voters.len()
        };
        if !enough {
            return vec![Act::AskApplied(behind)];
        }
        if !may_propose || view.changing || self.merge_proposed {
            return Vec::new();
        }
        vec![Act::Merge(Merge {
            right: right.clone(),
            begun: self.begun,
            right_index: index,
        })]
    }
}

/// The keys with which the leader of a frozen R looks in meta for whom to ask: L's start key, for
/// the range that holds an abort record, and R's own, for one that has taken R in. After a merge L
/// can be split at R's start key or below, and then the two are not the same range.
#[must_use]
pub fn keys_to_ask(right: &RangeDescriptor, rules: Rules) -> Vec<Bytes> {
    match &right.state {
        RangeState::Subsumed { into_start, .. } if rules.hold(Rule::AskByOwnStart) => {
            vec![into_start.clone(), right.start.clone()]
        }
        RangeState::Subsumed { into_start, .. } => vec![into_start.clone()],
        _ => Vec::new(),
    }
}

/// Whether the leader of a frozen R asks now, by its ticks: once R has been frozen for `bound`, and
/// again after every such bound. At one ask the attempt can still be open.
#[must_use]
pub fn ask_is_due(frozen: u64, last: Option<u64>, now: u64, bound: u64, rules: Rules) -> bool {
    match last {
        None => now.saturating_sub(frozen) >= bound,
        Some(last) => rules.hold(Rule::AskAgain) && now.saturating_sub(last) >= bound,
    }
}

/// The entry that the leader of a frozen R proposes on `records`, read from the applied state of any
/// replica of the range that holds L's start key.
#[must_use]
pub fn unfreeze_on(
    right: &RangeDescriptor,
    records: &[AbortRecord],
    rules: Rules,
) -> Option<Unfreeze> {
    let RangeState::Subsumed {
        into, begun, index, ..
    } = right.state
    else {
        return None;
    };
    let names = |record: &AbortRecord| {
        record.begun == begun && (record.left == into || !rules.hold(Rule::RecordNamesLeft))
    };
    records.iter().any(names).then_some(Unfreeze {
        from: into,
        begun,
        index,
    })
}

/// The replica in `held` that may still need `right`, a frozen R of the same node: the one of L, if it has
/// data and has not come to the end of the attempt. It applies `m` itself later, and asks for R then.
fn needed_by<'a>(right: &RangeDescriptor, held: &'a [Held], rules: Rules) -> Option<&'a Held> {
    let RangeState::Subsumed { into, begun, .. } = right.state else {
        return None;
    };
    held.iter().find(|left| {
        let merging =
            matches!(left.descriptor.state, RangeState::Merging { begun: h, .. } if h == begun);
        left.descriptor.range.get() == into
            && (left.initialised || !rules.hold(Rule::NeedyHasData))
            && (left.applied < begun || merging)
    })
}

/// Whether `other` shows that `own`'s range was merged away: another range holds its start key at a
/// higher generation. A range holds its start key as long as it lives, and the owners of a key have
/// rising generations (SHARD.md §1).
#[must_use]
pub fn merged_away(own: &RangeDescriptor, other: &RangeDescriptor) -> bool {
    other.range != own.range && other.contains(&own.start) && other.generation > own.generation
}

/// Whether `node` may delete its replica `own` on the descriptor of another range: a collector's
/// second proof (D-208, point 6). The first is a descriptor of its own range (D-166). `answer` must
/// come from that range's leader, after a round, and the leader refuses a node that its configuration
/// or its change in flight names (D-166, D-211). `held` is what the node holds. After it the node's
/// mark of R is *never*.
#[must_use]
pub fn second_proof(
    node: ServerId,
    own: &RangeDescriptor,
    answer: &RangeDescriptor,
    held: &[Held],
    rules: Rules,
) -> bool {
    answer.range != own.range
        && (!answer.voters.contains(&node) || !rules.hold(Rule::ProofLeavesNodeOut))
        && (merged_away(own, answer) || !rules.hold(Rule::ProofCovers))
        && (needed_by(own, held, rules).is_none() || !rules.hold(Rule::ProofSparesNeeded))
}

/// Whether a leader may send the snapshot that it took at `take`, where `merged` is the index of the last
/// merge that it has applied. The merge's batch keeps that index in the range's table, and a snapshot of the
/// range takes it along, so each later leader has it too (D-208, point 6). A replica fed an older one
/// replays that merge and has no R for it. One that is on its way already still comes in. It can come to a
/// server of a change that was given up, which never had R: [`may_join`] holds that one back.
#[must_use]
pub fn may_send(take: u64, merged: Option<u64>, rules: Rules) -> bool {
    !rules.hold(Rule::FreshTake) || merged.is_none_or(|merged| take >= merged)
}

/// Whether a server that a change adds to a range has come far enough for the joint entry, as far as
/// merges go (D-208, point 6). `applied` is how far its replica has come, by the log or by a snapshot, and
/// `merged` is the last merge that the leader has applied. Both are indexes of the log, or both are
/// generations that a merge gave the range: a node asks a server for its descriptor, which has the second.
/// A replica that is there from before the merge has no R for it: a change
/// that was given up left it, or the node was a voter once.
#[must_use]
pub fn may_join(applied: u64, merged: Option<u64>, rules: Rules) -> bool {
    !rules.hold(Rule::JoinsPastMerge) || merged.is_none_or(|merged| applied >= merged)
}

/// The replicas of other ranges that a snapshot of `incoming` ends on a node that holds `held`: each
/// whose span it overlaps. Before the switch the node raises its marks of them to *never* (D-211).
///
/// # Errors
///
/// The one that keeps the snapshot out. The node answers `Overlaps`, and its leader sends one again
/// later (SHARD.md §5).
pub fn replaced(
    incoming: &RangeDescriptor,
    held: &[Held],
    rules: Rules,
) -> Result<Vec<RangeId>, RangeId> {
    let mut ended = Vec::new();
    for replica in held.iter().filter(|replica| in_the_way(incoming, replica)) {
        if !ends(incoming, replica, held, rules) {
            return Err(replica.descriptor.range);
        }
        ended.push(replica.descriptor.range);
    }
    Ok(ended)
}

/// Whether `replica` has data in the span of `incoming`, a range other than its own.
fn in_the_way(incoming: &RangeDescriptor, replica: &Held) -> bool {
    let own = &replica.descriptor;
    replica.initialised
        && own.range != incoming.range
        && incoming.start < own.end
        && own.start < incoming.end
}

/// Whether a snapshot of `incoming` ends `replica`. It always has to show that the replica's range was
/// merged away. The range that a frozen replica was frozen into may end it. So may any other range, but
/// not if a replica of this node still needs it. One that the same snapshot ends needs nothing any more.
/// The search ends, since a range is always frozen into one to its left.
fn ends(incoming: &RangeDescriptor, replica: &Held, held: &[Held], rules: Rules) -> bool {
    let own = &replica.descriptor;
    if !merged_away(own, incoming) {
        return false;
    }
    if matches!(own.state, RangeState::Subsumed { into, .. } if into == incoming.range.get()) {
        return true;
    }
    if !rules.hold(Rule::LeftBehindEnds) || !rules.hold(Rule::NeededStays) {
        return rules.hold(Rule::LeftBehindEnds);
    }
    needed_by(own, held, rules).is_none_or(|left| {
        rules.hold(Rule::NeedyEndsToo)
            && in_the_way(incoming, left)
            && ends(incoming, left, held, rules)
    })
}
