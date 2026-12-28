//! Collecting a silent replica requires a read from its range leader (SHARD.md §7, Q27).
//!
//! The collector's reads name the node that asks ([`CollectionRead`]). The leader refuses the
//! descriptor read while its configuration in force names that node, on either side, or its
//! change in flight does (`refusal`), and a change asked of it takes back the reads still
//! waiting there. A descriptor it does answer with is committed state, and where that leaves
//! the node out, nothing after it in the leader's log names the node when it answers. So a
//! descriptor equal to the replica's own is proof as well as one of a later generation
//! (`Candidate::exclusion`). It answers only once a majority has acknowledged it in a round of
//! heartbeats that it sent at or after the question. Its lease does not count here.
//!
//! A replica whose range a merge took in has no leader of its own to ask. Meta names the range that
//! holds its first key today, and that one's leader is asked in the same words, with the same refusal
//! and after the same round. Its answer proves that the replica's range has ended
//! ([`merge::second_proof`]).
//!
//! Before the replica goes, the node writes down for good what it may not forget (`Mark`): the
//! generation of the answer, and the replica's last term and vote. Whoever makes a replica of the
//! range on this node again asks that first (`Marks`). So the node comes back into the range only
//! at or above its removal, in no lower term, and with no second vote in one term.
// D-166
// D-211: only a majority may tell a node that it is out, and it comes back at or above that.
// D-272, D-208: the second proof.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::{CollectionRefusal, Environment, File, FileSystem, Instant, OpenOptions, Socket};
use ananke_raft::apply::{Command, Outcome, user_key_of};
use ananke_raft::client::{Reply, Request};
use ananke_raft::{Index, Raft, Role, ServerId, Term};
use bytes::Bytes;

use crate::client::{CollectionRead, RangedResponse};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::merge::{self, Rules};
use crate::open_splits;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::round::Cores;
use crate::server::lock;
use crate::system::META_RANGE;

/// One local incarnation whose leader has been silent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub(crate) descriptor: RangeDescriptor,
    pub(crate) node: ServerId,
    pub(crate) incarnation: u64,
    pub(crate) last_contact: Instant,
}

/// The longest election timeouts that a replica hears no leader before its node asks about it, and
/// that the node waits before it asks again.
pub(crate) const ASKS_AFTER: u32 = 10;

/// One clock per local user range, shared by the existing net and Raft tasks: when a leader was
/// last heard, and when the next question about the replica is due. A word and a question both put
/// that [`ASKS_AFTER`] timeouts on. A replica that stands in the way of a new one is asked about
/// sooner, and the number says after how many timeouts ([`QuietRanges::in_the_way`]).
pub(crate) struct QuietRanges {
    interval: Duration,
    ranges: BTreeMap<RangeId, (Instant, Instant, u32)>,
}

impl QuietRanges {
    pub(crate) fn new(interval: Duration) -> Self {
        Self {
            interval,
            ranges: BTreeMap::new(),
        }
    }

    pub(crate) fn heard(&mut self, range: RangeId, now: Instant) {
        if let Some(clock) = self.ranges.get_mut(&range) {
            *clock = (
                now,
                now.checked_add(self.interval)
                    .unwrap_or(Instant::from_nanos(u64::MAX)),
                1,
            );
        }
    }

    pub(crate) fn due(&mut self, cores: &Cores, now: Instant) -> Vec<(RangeId, Instant)> {
        let mut due = Vec::new();
        let next_probe = now
            .checked_add(self.interval)
            .unwrap_or(Instant::from_nanos(u64::MAX));
        for range in cores.ranges().filter(|range| !range.is_system()) {
            let (last, next, wait) = self.ranges.entry(range).or_insert((now, next_probe, 1));
            if cores
                .core(range)
                .is_some_and(|core| core.role() == Role::Leader)
            {
                *last = now;
                *next = next_probe;
                *wait = 1;
            } else if now >= *next {
                due.push((range, *last));
                *next = next_probe;
            }
        }
        due
    }

    /// The replica of `range` stands in the way of a new one, which this node has just refused to
    /// make over its span. Its question is due now, and so asked at the next tick, where for one
    /// longest election timeout there was neither a word of a leader nor a question about it. A
    /// word and a question both make the next one due [`ASKS_AFTER`] timeouts later, so that is
    /// one comparison. A range without a clock is left alone: a system range never has one, and a
    /// replica gets its own at the first tick that sees it.
    ///
    /// **Each question waits longer after the one before**, two timeouts, then four, then eight, and
    /// never more than [`ASKS_AFTER`], until a leader is heard. A new question makes the answer to
    /// the one before worthless ([`Queries`]). With one timeout between them, a node whose answers
    /// take longer than that would ask for ever and never take one.
    ///
    /// **The length of the silence before a question proves nothing**, and so it may be short. What
    /// the leader's answer is worth rests on the silence from the question to the deletion
    /// ([`refusal`], [`QuietRanges::still_quiet`]), and this moves no last word.
    // D-255
    pub(crate) fn in_the_way(&mut self, range: RangeId, now: Instant) {
        let one = self.interval / ASKS_AFTER;
        // A question that is due already is not asked twice, and does not count twice.
        if let Some((_, next, wait)) = self.ranges.get_mut(&range)
            && *next > now
            && now
                .checked_add(self.interval.saturating_sub(one * *wait))
                .is_some_and(|by| *next <= by)
        {
            *next = now;
            *wait = (*wait * 2).min(ASKS_AFTER);
        }
    }

    pub(crate) fn still_quiet(&self, candidate: &Candidate) -> bool {
        self.ranges
            .get(&candidate.descriptor.range)
            .is_some_and(|&(last, ..)| last == candidate.last_contact)
    }

    pub(crate) fn forget(&mut self, range: RangeId) {
        self.ranges.remove(&range);
    }

    /// The one clock of `range`, which last heard a leader at `last_contact`.
    #[cfg(test)]
    pub(crate) fn silent_since(range: RangeId, last_contact: Instant) -> Self {
        let mut quiet = Self::new(Duration::from_secs(2));
        quiet.ranges.insert(range, (last_contact, last_contact, 1));
        quiet
    }
}

/// A follower for each of `ranges`, on node 3 of three voters, as its node holds them.
#[cfg(test)]
pub(crate) fn followers(ranges: &[RangeId]) -> Cores {
    use ananke_raft::{Configuration, RaftConfig};

    let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    let mut cores = Cores::new(crate::variant::NodeVariants::correct());
    for range in ranges {
        let raft = RaftConfig {
            range: range.get(),
            ..RaftConfig::default()
        };
        cores.insert(*range, Raft::new(ServerId(3), voters.clone(), raft, 7));
    }
    cores
}

/// What the range's leader answered, where it proves that the range dropped the replica
/// (`Candidate::exclusion`): the silent incarnation, the generation of the descriptor that
/// leaves its node out, and the number of the question that the leader answered with it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemovalProof {
    pub(crate) candidate: Candidate,
    pub(crate) excluded_at: u64,
    /// The answer's number, by which the trace names it
    /// ([`TraceEvent::RangeCollectionAnswered`](ananke_env::TraceEvent)).
    // D-211
    pub(crate) seq: u64,
    /// The index and the term of each entry of the range that the answer named as an open split's
    /// (SHARD.md §5). One that the replica holds and has not applied goes before the deletion.
    // D-262
    pub(crate) open: Vec<(Index, Term)>,
    /// Where the replica's range has ended: the range that holds its first key now, as that one's
    /// leader answered. The node is out for good then, and `excluded_at` is [`NEVER`].
    // D-272
    pub(crate) heir: Option<Box<RangeDescriptor>>,
}

/// On what the `snapshot` task deletes a replica, whose core is held.
// D-229
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Collection {
    /// The answer of the range's leader, which proves that the range dropped the replica.
    Proven(RemovalProof),
    /// A configuration in the replica's own log that leaves its node out. The entry need not have
    /// committed, so this proves nothing, and only
    /// [`RangeVariant::GcBeforeRemovalCommitted`] deletes on it.
    Appended {
        /// The replica's descriptor, as its core was held.
        descriptor: RangeDescriptor,
        /// The replica's incarnation.
        incarnation: u64,
    },
}

impl Collection {
    /// The descriptor of the replica that is to go.
    pub(crate) fn descriptor(&self) -> &RangeDescriptor {
        match self {
            Self::Proven(proof) => &proof.candidate.descriptor,
            Self::Appended { descriptor, .. } => descriptor,
        }
    }

    /// The range that has the replica's first key, where the replica's own range has ended.
    // D-272
    pub(crate) fn heir(&self) -> Option<&RangeDescriptor> {
        match self {
            Self::Proven(proof) => proof.heir.as_deref(),
            Self::Appended { .. } => None,
        }
    }

    /// The incarnation of the replica that is to go.
    pub(crate) fn incarnation(&self) -> u64 {
        match self {
            Self::Proven(proof) => proof.candidate.incarnation,
            Self::Appended { incarnation, .. } => *incarnation,
        }
    }

    /// The number of the answer by which the node is out, and the generation at which it is. No
    /// leader has answered a node that goes by its own log. It has no number, which is 0 here,
    /// and it keeps the generation that its replica had: no later one has come into force.
    pub(crate) fn out_at(&self) -> (u64, u64) {
        match self {
            Self::Proven(proof) => (proof.seq, proof.excluded_at),
            Self::Appended { descriptor, .. } => (0, descriptor.generation),
        }
    }
}

/// Why this node refuses `read`, or `None` where the range's core may take it (SHARD.md §7,
/// Q27). A lookup is never refused: it says where the range is and proves nothing.
///
/// **What a leader refuses.** A node its configuration in force names, committed or not and
/// on either side, and a node its change in flight names. A core that does not lead takes
/// the read and refuses it at the step, as it does any other.
///
/// **What an answer is then worth.** A descriptor's voters change only where the plain
/// configuration that ends a joint one applies (`ServerApplier::apply_configuration`), so an
/// answer that leaves the asker out is committed state. A leader appends a configuration
/// only over a committed one (`Raft::on_change`, `Raft::after_commit`), so where the one in
/// force leaves the asker out, no uncommitted one in its log names it. After this check it
/// appends one with nothing asked of it in two places, the joint entry of the change in
/// flight and the `C_new` of the joint entry in force, and the check read whom both name. A
/// change asked of it later takes the read back first (`ServerHost::register_change`). So
/// when the leader answers, nothing after that state in its log names the asker.
///
/// A configuration that an earlier leader left in another log can no longer commit, because
/// a read waits for the first entry of this leader's own term. One that a later leader
/// appends can, and that leader can be there before this one answers, since this one may still
/// be applying what it confirmed. But a majority acknowledged this one in a round that it sent
/// at or after the question, by its own clock (`ServerHost::local_input`). So the later leader
/// was elected after the question came. The asker had not heard it when it asked, and
/// acknowledges nothing of its before it hears it. A collector that has heard a leader since it
/// asked deletes nothing ([`QuietRanges::still_quiet`]). How long the asker had been silent before
/// it asked does not matter: one that stands in the way of a new replica asks after one timeout
/// ([`QuietRanges::in_the_way`]).
///
/// **Why the lease may not answer.** It gives no such order. It runs by the leader's own
/// clock, and a machine that was suspended can wake with a clock that stood still. Its lease is
/// then good, though the others elected a leader long ago, took the asker back and counted its
/// word. The asker would delete entries that count. A client that such a lease answers reads
/// one old value. A deletion cannot be undone.
///
/// **What it does not ask** is whether the range is changing (`Raft::changing`). A change
/// stuck on a dead target would then keep the replica of every node the range dropped before
/// it. So a leader answers under a joint configuration that names the asker on neither side,
/// under a `C_new` not yet committed, and while others catch up. A node such a change is
/// dropping gets no proof of it: the answer names that node until `C_new` applies.
// D-166
// D-211: the round in place of the lease.
pub(crate) fn refusal(core: &Raft, read: &CollectionRead) -> Option<CollectionRefusal> {
    let asker = read.proving()?;
    if read.request.client != crate::server::collection_client(asker) {
        return Some(CollectionRefusal::Mismatch);
    }
    if core.role() != Role::Leader {
        return None;
    }
    if core.membership().is_voter(asker) {
        return Some(CollectionRefusal::Named);
    }
    core.change_in_flight()
        .is_some_and(|change| change.new_voters.contains(&asker))
        .then_some(CollectionRefusal::InChange)
}

/// What this node keeps of a replica that it collected: the range's mark (SHARD.md §7). It is
/// durable outside the engine before anything of the replica goes, in the name of an empty file
/// beside the engine's directories (`mark_name`), so that no loss of the engine takes it along
/// (D-035).
///
/// **The generation** is what keeps the node from standing below its own removal. A replica made
/// again from an older state would hold the configuration of before the removal, and vote in it,
/// while the entry that took the node out counts without it. The replica that comes back at or
/// above this generation has applied that entry and everything before it, so nothing that the old
/// one acknowledged and the node forgot was ever counted above what the new one holds.
///
/// **The term** keeps the votes for the old replica from the new one. Others may have voted for
/// the old one in its last term, and such a vote can still be on its way. A core knows an answer
/// by its term alone. The new replica starts as a follower in that term or a later one, and it
/// stands only in a term above its own, so no such vote counts for it. From a lower term it could
/// win the same term a second time, with another log, and log matching rests on a term having one
/// leader.
///
/// **The vote** is not needed for safety once the other two are kept. It is one word, and with it
/// the node does what it would have done with its replica still there.
///
/// **That there is a mark** says that configuration does not place the range here any more. What
/// configuration places describes the first start only. From the first removal on, the replica's
/// own descriptor says whether it exists, as a right half's does. A mark does not say that the
/// deletion was carried out: a node that crashes before it opens the replica again.
// D-166
// D-211: the generation, the term and the vote.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Mark {
    /// The generation of the answer that told the node it was out. No state of the range from
    /// below it is taken again. At [`NEVER`] none is: the range has ended. A generation grows by one
    /// at a time and does not come there.
    pub(crate) excluded_at: u64,
    /// The last term that the replica stood in.
    pub(crate) term: Term,
    /// Its vote in that term.
    pub(crate) vote: Option<ServerId>,
}

/// The generation of a mark that refuses every state: the range has ended, as one that a merge took
/// in, and no node makes a replica of it again (SHARD.md §6).
// D-260: one way to take a replica off a node.
pub(crate) const NEVER: u64 = u64::MAX;

impl Mark {
    /// Whether the range has ended for good.
    // D-260: one way to take a replica off a node.
    pub(crate) fn never(self) -> bool {
        self.excluded_at == NEVER
    }

    /// What two marks of one range say together: the later removal, and the later term with the
    /// vote given in it. In one term a vote counts over none. Neither number goes down.
    // D-211
    fn and(self, other: Self) -> Self {
        let standing = |mark: &Self| (mark.term, mark.vote.is_some());
        let later = if standing(&other) > standing(&self) {
            other
        } else {
            self
        };
        Self {
            excluded_at: self.excluded_at.max(other.excluded_at),
            ..later
        }
    }
}

/// The marks of this node, one for each range that it has collected a replica of. The `snapshot`
/// task writes them and asks them at an install, the `apply` task asks them at a split, and a
/// start reads them back from the files' names. Nothing takes a mark away or lowers it.
///
/// **They are asked where a replica is made**, and where a placeholder is asked for its vote, which
/// it gives for no range that the node has left. While the node holds a replica of the range, that
/// replica is the later word.
// D-211
// D-251: the placeholder's vote.
#[derive(Clone, Debug, Default)]
pub(crate) struct Marks(Arc<Mutex<BTreeMap<RangeId, Mark>>>);

impl Marks {
    /// The mark of `range`, where this node has collected a replica of it.
    pub(crate) fn of(&self, range: RangeId) -> Option<Mark> {
        lock(&self.0).get(&range).copied()
    }

    /// Whether `range` has ended for good on this node, as one that a merge took in. No message of
    /// it is answered and no chunk of it is staged. Where the merge has not applied yet its leader
    /// goes on, and still writes to this node.
    // D-260: one way to take a replica off a node.
    pub(crate) fn ended(&self, range: RangeId) -> bool {
        self.of(range).is_some_and(Mark::never)
    }

    /// Every marked range with the generation of its mark, in order of the ranges: what a start
    /// states of them ([`TraceEvent::RangesRestated`](ananke_env::TraceEvent)).
    pub(crate) fn departed(&self) -> Vec<(u64, u64)> {
        lock(&self.0)
            .iter()
            .map(|(range, mark)| (range.get(), mark.excluded_at))
            .collect()
    }

    /// Whether a state of `range` at `generation` is from before this node was told that it is
    /// out, so that no replica may be made from it. The generation of the removal itself is let
    /// in: a node that is added back at once is fed exactly that. `ReturnsBelowRemoval` lets
    /// every state in.
    // D-211
    pub(crate) fn refuse(&self, range: RangeId, generation: u64, variants: RangeVariants) -> bool {
        !variants.contains(RangeVariant::ReturnsBelowRemoval)
            && self
                .of(range)
                .is_some_and(|mark| generation < mark.excluded_at)
    }

    /// The term and the vote that a replica of `range` starts with, made from the stream of a
    /// leader of `term`: the mark's, where its term is not below that, and otherwise the
    /// stream's term with no vote. `ReturnsInTheStreamsTerm` starts every replica so.
    // D-211
    pub(crate) fn hard_state(
        &self,
        range: RangeId,
        term: Term,
        variants: RangeVariants,
    ) -> (Term, Option<ServerId>) {
        match self.of(range) {
            Some(mark)
                if mark.term >= term
                    && !variants.contains(RangeVariant::ReturnsInTheStreamsTerm) =>
            {
                (mark.term, mark.vote)
            }
            _ => (term, None),
        }
    }

    /// Raises the mark of `range` by `mark`, for good. A node has one file for each range. The
    /// one with the new numbers is synced, then the directory, and only then does the one with
    /// the old numbers go. A crash in between leaves both, and the next start takes the later of
    /// each number ([`Marks::settle`]). One that cannot be removed now is read there too, so that
    /// is no failure.
    ///
    /// A node that asks its marks for nothing leaves the file of an earlier removal as it is.
    /// That is the node of before D-211, and its file calls are those it made then.
    ///
    /// # Errors
    ///
    /// The new file or its directory could not be made durable. The mark is not in force then,
    /// and the replica stays.
    // D-211
    pub(crate) async fn raise<E: Environment>(
        &self,
        env: &E,
        base: &Path,
        range: RangeId,
        mark: Mark,
        variants: RangeVariants,
    ) -> io::Result<()> {
        let before = self.of(range);
        let after = before.map_or(mark, |before| before.and(mark));
        let asked = !(variants.contains(RangeVariant::ReturnsBelowRemoval)
            && variants.contains(RangeVariant::ReturnsInTheStreamsTerm));
        let written = before.filter(|_| !asked).unwrap_or(after);
        write_mark(env, base, range, written).await?;
        lock(&self.0).insert(range, after);
        if let Some(before) = before.filter(|before| *before != written) {
            let old = inventory_dir(base).join(mark_name(base, range, before));
            let _ = env.fs().remove_file(&old).await;
        }
        Ok(())
    }

    /// The marks that a start read off the names beside its engine. A range that has two of them
    /// was marked again as the node crashed ([`Marks::raise`]). The later of each number is made
    /// durable before the others go, in the same order as there.
    ///
    /// # Errors
    ///
    /// What the later numbers are could not be made durable. The start stops.
    // D-211
    pub(crate) async fn settle<E: Environment>(
        env: &E,
        base: &Path,
        read: Vec<(RangeId, Mark)>,
    ) -> io::Result<Self> {
        let mut ranges: BTreeMap<RangeId, Vec<Mark>> = BTreeMap::new();
        for (range, mark) in read {
            ranges.entry(range).or_default().push(mark);
        }
        let marks = Self::default();
        for (range, read) in ranges {
            let Some(last) = read.iter().copied().reduce(Mark::and) else {
                continue;
            };
            if read.len() > 1 {
                write_mark(env, base, range, last).await?;
                for old in read.into_iter().filter(|mark| *mark != last) {
                    let old = inventory_dir(base).join(mark_name(base, range, old));
                    let _ = env.fs().remove_file(&old).await;
                }
            }
            lock(&marks.0).insert(range, last);
        }
        Ok(marks)
    }

    /// Marks as a node holds them that left each range as said.
    #[cfg(test)]
    pub(crate) fn as_left(left: &[(RangeId, Mark)]) -> Self {
        Self(Arc::new(Mutex::new(left.iter().copied().collect())))
    }
}

/// The file that is `mark` of `range`, made durable: the file first and then its directory.
// D-166
// D-211: the numbers in its name.
async fn write_mark<E: Environment>(
    env: &E,
    base: &Path,
    range: RangeId,
    mark: Mark,
) -> io::Result<()> {
    let directory = inventory_dir(base);
    let file = env
        .fs()
        .open(
            &directory.join(mark_name(base, range, mark)),
            OpenOptions::new().write(true).create(true),
        )
        .await?;
    file.sync().await?;
    env.fs().sync_dir(directory).await
}

/// What stands between an engine's name and a range's id in the name of a mark.
const MARK: &str = "-dynamic-r";

/// The name of the file that is `mark` of `range`, beside the engine configured at `base`:
/// `<engine>-dynamic-r2-g7-t5-v3`, and `-vnone` where the replica had not voted in its last term.
/// The numbers are in the name so that the file and all of what it says become durable at once.
// D-166: the file, which says that configuration does not place this range here.
// D-211: the generation, the term and the vote.
fn mark_name(base: &Path, range: RangeId, mark: Mark) -> OsString {
    let mut name = base
        .file_name()
        .unwrap_or(OsStr::new(".ananke"))
        .to_os_string();
    let vote = mark
        .vote
        .map_or_else(|| "none".to_owned(), |vote| vote.0.to_string());
    name.push(format!(
        "{MARK}{}-g{}-t{}-v{vote}",
        range.get(),
        mark.excluded_at,
        mark.term,
    ));
    name
}

pub(crate) fn inventory_dir(base: &Path) -> &Path {
    let dir = base.parent().unwrap_or(base);
    if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    }
}

/// What a start finds beside the engine configured at `base`, the marks among it; nothing where the
/// directory is not there yet. A mark is a name and no more, and the start goes by it. A process that
/// was killed between a mark and the sync of the directory leaves a name that a loss of power still
/// takes, and with it a vote or a term that the node has gone by since. So the directory is synced
/// before it is read.
///
/// # Errors
///
/// The directory could not be synced or read. The start stops.
// D-166, D-211
// D-275: a start goes by nothing that a loss of power can still take.
pub(crate) async fn beside<E: Environment>(env: &E, base: &Path) -> io::Result<Vec<PathBuf>> {
    let directory = inventory_dir(base);
    let listed = match env.fs().sync_left_behind(directory).await {
        Ok(()) => env.fs().read_dir(directory).await,
        Err(error) => Err(error),
    };
    match listed {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        listed => listed,
    }
}

/// The mark whose file has the name `name`, beside the engine configured at `base`, or `None`
/// where the name is not a mark's of that engine.
///
/// # Errors
///
/// `InvalidData` where it is one and does not say all of what a mark says. The node may not start
/// then. It wrote the file for a promise, and passing over it would forget the promise.
// D-166
// D-211
pub(crate) fn read_mark(base: &Path, name: &OsStr) -> io::Result<Option<(RangeId, Mark)>> {
    let engine = base.file_name().unwrap_or(OsStr::new(".ananke"));
    let Some(said) = name
        .as_encoded_bytes()
        .strip_prefix(engine.as_encoded_bytes())
        .and_then(|rest| rest.strip_prefix(MARK.as_bytes()))
    else {
        return Ok(None);
    };
    let number = |text: &str| {
        let read: u64 = text.parse().ok()?;
        (text == read.to_string()).then_some(read)
    };
    let read = || {
        let (range, rest) = std::str::from_utf8(said).ok()?.split_once("-g")?;
        let (generation, rest) = rest.split_once("-t")?;
        let (term, vote) = rest.split_once("-v")?;
        let range = RangeId(number(range)?);
        let mark = Mark {
            excluded_at: number(generation)?,
            term: number(term)?,
            vote: match vote {
                "none" => None,
                vote => Some(ServerId(number(vote)?)),
            },
        };
        (!range.is_system()).then_some((range, mark))
    };
    read().map(Some).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} marks a replica that this node collected, and its name cannot be read",
                name.to_string_lossy()
            ),
        )
    })
}

impl Candidate {
    /// The proof that the range dropped this replica, where `answer`, the descriptor its
    /// leader confirmed, is one: it is of the replica's range, its voters leave the node out,
    /// and it is of a later generation than the descriptor the replica applied, or it has that
    /// descriptor's generation, span and voters.
    ///
    /// A later generation meets a replica that missed its removal. The same one meets a
    /// replica that has nothing left to hear, and no later generation need ever come: one
    /// that applied its own removal, as the leader that drove it does, or a learner whose
    /// change was abandoned after its install. An answer of an earlier generation is behind
    /// what the replica applied and proves nothing, and neither does one of the same
    /// generation with another span or other voters.
    ///
    /// The state does not count. Within one generation only the entries of a merge move it, and
    /// they change no voter. A node that applied its removal while the range was frozen holds
    /// the replica as frozen, and hears of no thaw.
    ///
    /// Without the leader's refusal ([`refusal`]) neither would do. A learner being added
    /// holds a descriptor that leaves it out from its install until `C_new` applies, and the
    /// leader's own applied descriptor leaves it out for as long.
    ///
    /// `seq` is the number of the question that `answer` came for.
    // D-166
    // D-259: the state does not count.
    fn exclusion(&self, answer: &RangeDescriptor, seq: u64) -> Option<RemovalProof> {
        let own = &self.descriptor;
        let same = (
            answer.generation,
            &answer.start,
            &answer.end,
            &answer.voters,
        ) == (own.generation, &own.start, &own.end, &own.voters);
        (answer.range == own.range
            && !answer.voters.contains(&self.node)
            && (answer.generation > own.generation || same))
            .then(|| RemovalProof {
                candidate: self.clone(),
                excluded_at: answer.generation,
                seq,
                open: Vec::new(),
                heir: None,
            })
    }

    /// The proof that this replica's range has ended, where `answer`, which the leader of another
    /// range confirmed, is one. Whether a replica of the left range still needs this one is asked
    /// where it is deleted, since only the node's tables have that.
    ///
    /// The splits that the answer names are entries of the other range's log, and say nothing of this
    /// replica's. A split of its own range is on a majority: a range with an open one is not merged.
    // D-272, D-208
    fn ended(&self, answer: &RangeDescriptor, seq: u64) -> Option<RemovalProof> {
        merge::second_proof(self.node, &self.descriptor, answer, &[], Rules::ALL).then(|| {
            RemovalProof {
                candidate: self.clone(),
                excluded_at: NEVER,
                seq,
                open: Vec::new(),
                heir: Some(Box::new(answer.clone())),
            }
        })
    }
}

struct Query {
    candidate: Candidate,
    range: RangeId,
    targets: BTreeSet<SocketAddr>,
}

/// The request and its permitted responders. All reads share the node socket.
pub(crate) struct Read {
    targets: BTreeSet<SocketAddr>,
    request: CollectionRead,
}

impl Read {
    pub(crate) async fn send<S: Socket>(&self, socket: &S) {
        let bytes = self.request.encode();
        for target in &self.targets {
            let _ = socket.send(*target, bytes.clone()).await;
        }
    }
}

pub(crate) enum Observed {
    Read(Read),
    Proof(RemovalProof),
}

/// At most one outstanding lookup per range. Sequence numbers are unique to
/// this collection client in this run and across its two read stages: the first
/// read of a run carries the number after the run's nonce, and each read the next.
pub(crate) struct Queries {
    client: u64,
    seq: u64,
    active: BTreeMap<RangeId, u64>,
    requests: BTreeMap<u64, Query>,
}

impl Queries {
    pub(crate) fn new(client: u64, run: u64) -> Self {
        Self {
            client,
            seq: run,
            active: BTreeMap::new(),
            requests: BTreeMap::new(),
        }
    }

    fn read(
        &mut self,
        candidate: Candidate,
        range: RangeId,
        targets: BTreeSet<SocketAddr>,
        generation: u64,
        command: Command,
    ) -> Read {
        self.seq = self.seq.wrapping_add(1);
        let asker = candidate.node;
        if let Some(old) = self.active.insert(candidate.descriptor.range, self.seq) {
            self.requests.remove(&old);
        }
        self.requests.insert(
            self.seq,
            Query {
                candidate,
                range,
                targets: targets.clone(),
            },
        );
        Read {
            targets,
            request: CollectionRead {
                range,
                generation,
                asker,
                request: Request {
                    client: self.client,
                    seq: self.seq,
                    command,
                },
            },
        }
    }

    pub(crate) fn begin(
        &mut self,
        candidate: Candidate,
        meta: BTreeSet<SocketAddr>,
    ) -> Option<Read> {
        if candidate.descriptor.range.is_system() || meta.is_empty() {
            return None;
        }
        let key = Bytes::copy_from_slice(user_key_of(&candidate.descriptor.start)?);
        Some(self.read(
            candidate,
            META_RANGE,
            meta,
            FIRST_GENERATION,
            Command::Lookup { key },
        ))
    }

    pub(crate) fn observe(
        &mut self,
        from: SocketAddr,
        answered: RangedResponse,
        mut address: impl FnMut(ServerId) -> Option<SocketAddr>,
    ) -> Option<Observed> {
        let seq = answered.response.seq;
        let query = self.requests.get(&seq)?;
        if answered.response.client != self.client
            || query.range != answered.range
            || !query.targets.contains(&from)
        {
            return None;
        }
        let Reply::Outcome(Outcome::Value(Some(bytes))) = answered.response.reply else {
            return None;
        };
        // D-262
        let (bytes, open) = open_splits::answered(bytes).ok()?;
        let descriptor = RangeDescriptor::decode(bytes).ok()?;
        // Meta names the range that has the key, and a leader answers for the range that it was asked
        // about. Another one that meta names is of use only from past the replica's own generation:
        // before a split made the range, its parent had the key.
        // D-272
        let own = &query.candidate.descriptor;
        let of_use = if query.range == META_RANGE {
            descriptor.range == own.range || merge::merged_away(own, &descriptor)
        } else {
            descriptor.range == query.range
        };
        if !of_use {
            return None;
        }
        let query = self.requests.remove(&seq)?;
        self.active.remove(&query.candidate.descriptor.range);
        if query.range != META_RANGE && query.range != query.candidate.descriptor.range {
            let ended = query.candidate.ended(&descriptor, seq);
            return ended.map(Observed::Proof);
        }
        if query.range != META_RANGE {
            return query
                .candidate
                .exclusion(&descriptor, seq)
                .map(|proof| Observed::Proof(RemovalProof { open, ..proof }));
        }
        if !descriptor.contains(&query.candidate.descriptor.start) {
            return None;
        }
        let targets: BTreeSet<_> = descriptor
            .voters
            .iter()
            .copied()
            .filter_map(&mut address)
            .collect();
        if targets.is_empty() {
            return None;
        }
        let read = self.read(
            query.candidate,
            descriptor.range,
            targets,
            descriptor.generation,
            Command::DescribeRange,
        );
        Some(Observed::Read(read))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::install::tests::on_a_node;
    use crate::variant::NodeVariants;
    use ananke_env::RangeState;
    use ananke_env::sim::{Sim, SimConfig, SimEnv};
    use ananke_raft::apply::user_key;
    use ananke_raft::client::Response;
    use ananke_raft::{Configuration, Input, RaftConfig};

    fn candidate() -> Candidate {
        Candidate {
            descriptor: RangeDescriptor {
                range: RangeId(2),
                start: user_key(b"a"),
                end: user_key(b"z"),
                generation: 4,
                voters: vec![ServerId(1), ServerId(2), ServerId(3)],
                state: RangeState::Live,
                since: 0,
            },
            node: ServerId(3),
            incarnation: 81,
            last_contact: Instant::ZERO,
        }
    }

    fn reply(read: &Read, descriptor: &RangeDescriptor) -> RangedResponse {
        RangedResponse {
            range: read.request.range,
            response: Response {
                client: read.request.request.client,
                seq: read.request.request.seq,
                reply: Reply::Outcome(Outcome::Value(Some(descriptor.encode()))),
            },
        }
    }

    /// The proof that the collector has about `candidate`, where meta names `shown` for its first key and
    /// the leader of that range answers with `answer`. `None` where it asks nobody, or gets no proof.
    // D-272
    pub(crate) fn told(
        candidate: &Candidate,
        shown: &RangeDescriptor,
        answer: &RangeDescriptor,
    ) -> Option<RemovalProof> {
        let meta = SocketAddr::from(([10, 0, 0, 1], 7000));
        let mut queries = Queries::new(13, 17);
        let asked = queries.begin(candidate.clone(), [meta].into())?;
        let next = queries.observe(meta, reply(&asked, shown), |_| Some(meta));
        let Some(Observed::Read(next)) = next else {
            return None;
        };
        assert_eq!(next.request.range, shown.range);
        let asker = next.request.proving();
        assert_eq!(asker, Some(candidate.node), "no lease answers this one");
        match queries.observe(meta, reply(&next, answer), |_| Some(meta)) {
            Some(Observed::Proof(proof)) => Some(proof),
            _ => None,
        }
    }

    /// A server left the frozen range R, and R was merged away after that. No leader of R is left who could
    /// say so. Meta names the range that has R's first key today, and the word of that one's leader lets the
    /// replica go for good (SHARD.md §7, D-208). No other word does.
    // D-272
    #[test]
    fn a_replica_of_a_range_that_was_merged_away_without_it_goes_on_its_heirs_word() {
        let left = Candidate {
            descriptor: RangeDescriptor {
                voters: vec![ServerId(1), ServerId(2), ServerId(4)],
                state: RangeState::Subsumed {
                    into: 6,
                    into_start: user_key(b""),
                    begun: 9,
                    index: 12,
                },
                ..candidate().descriptor
            },
            ..candidate()
        };
        let heir = RangeDescriptor {
            range: RangeId(6),
            start: user_key(b""),
            generation: 5,
            state: RangeState::Live,
            ..left.descriptor.clone()
        };
        let proof = told(&left, &heir, &heir).expect("a proof");
        assert_eq!(proof.candidate, left);
        assert_eq!((proof.excluded_at, proof.seq), (NEVER, 19));
        assert_eq!(proof.heir.as_deref(), Some(&heir));
        let with = |change: fn(&mut RangeDescriptor)| {
            let mut other = heir.clone();
            other.generation = 6;
            change(&mut other);
            other
        };
        for (what, answer) in [
            ("its voters", with(|own| own.voters.push(ServerId(3)))),
            ("its span", with(|own| own.end = user_key(b"a"))),
            ("its generation", with(|own| own.generation = 4)),
            ("whose it is", with(|own| own.range = RangeId(7))),
        ] {
            assert_eq!(told(&left, &heir, &answer), None, "{what} prove nothing");
        }
        // Meta can be behind, and name the range that this one was split from.
        let parent = with(|own| own.generation = 3);
        assert_eq!(told(&left, &parent, &heir), None, "the owner from before");
    }

    #[test]
    fn new_leader_contact_or_removing_the_local_slot_expires_an_observed_silence() {
        let local = candidate();
        let range = local.descriptor.range;
        let mut quiet = QuietRanges::new(Duration::from_secs(2));
        quiet.ranges.insert(
            range,
            (local.last_contact, Instant::from_nanos(2_000_000_000), 1),
        );
        assert!(quiet.still_quiet(&local));
        quiet.heard(RangeId(7), Instant::from_nanos(3_000_000_000));
        assert!(quiet.still_quiet(&local));
        quiet.heard(range, Instant::from_nanos(3_000_000_000));
        assert!(!quiet.still_quiet(&local));
        let next = Candidate {
            last_contact: Instant::from_nanos(3_000_000_000),
            ..local
        };
        assert!(quiet.still_quiet(&next));
        quiet.forget(range);
        assert!(!quiet.still_quiet(&next));
    }

    fn mark(excluded_at: u64, term: Term, vote: Option<u64>) -> Mark {
        Mark {
            excluded_at,
            term,
            vote: vote.map(ServerId),
        }
    }

    fn at(millis: u64) -> Instant {
        Instant::from_nanos(millis * 1_000_000)
    }

    /// A replica that stands in the way of a new one is asked about at the next tick, where for
    /// one longest election timeout, 200 ms here, there was neither a word of a leader nor a
    /// question. One nanosecond less is too soon, for a word and for a question alike. The
    /// question names the last word as it was, so that the proof can be held against the silence
    /// since. A replica in nobody's way waits ten, before and after.
    // D-255
    #[test]
    fn a_replica_in_the_way_is_asked_about_after_one_timeout_without_a_word_or_a_question() {
        let (old, other) = (RangeId(2), RangeId(7));
        let cores = followers(&[META_RANGE, old, other]);
        let mut quiet = QuietRanges::new(Duration::from_secs(2));
        let early = |millis: u64| Instant::from_nanos(millis * 1_000_000 - 1);
        // Before its first tick a replica has no clock, and nothing is asked of it.
        quiet.in_the_way(old, at(50));
        assert!(quiet.due(&cores, at(100)).is_empty());

        // The clock began at the first tick. The meta range never has one.
        for range in [META_RANGE, old] {
            quiet.in_the_way(range, early(300));
        }
        assert!(quiet.due(&cores, early(300)).is_empty());
        for range in [META_RANGE, old] {
            quiet.in_the_way(range, at(300));
        }
        assert_eq!(quiet.due(&cores, at(310)), [(old, at(100))]);

        // A leader's word is young, and then it is not.
        quiet.heard(old, at(520));
        quiet.in_the_way(old, early(720));
        assert!(quiet.due(&cores, early(720)).is_empty());
        quiet.in_the_way(old, at(720));
        assert_eq!(quiet.due(&cores, at(720)), [(old, at(520))]);
        let asked = |last_contact| Candidate {
            last_contact,
            ..candidate()
        };
        assert!(quiet.still_quiet(&asked(at(520))));
        quiet.heard(old, at(730));
        assert!(!quiet.still_quiet(&asked(at(520))));

        // Whoever stands in nobody's way is asked about ten timeouts after its last word.
        assert!(quiet.due(&cores, early(2100)).is_empty());
        assert_eq!(quiet.due(&cores, at(2100)), [(other, at(100))]);

        // Then it stands in the way. That question is young, and then it is not. The last word
        // stays what it was.
        quiet.in_the_way(other, early(2300));
        assert!(quiet.due(&cores, early(2300)).is_empty());
        quiet.in_the_way(other, at(2300));
        assert_eq!(quiet.due(&cores, at(2300)), [(other, at(100))]);
    }

    /// While the replica stays in the way and no leader is heard, the wait between two questions
    /// doubles: one longest election timeout after the last word, then two, four and eight after
    /// the last question, and never more than the ten of a replica in nobody's way. One nanosecond
    /// less is too soon each time, however often the new replica is refused. A leader's word
    /// starts the waits over.
    // D-255
    #[test]
    fn each_question_about_a_replica_that_stays_in_the_way_waits_twice_as_long() {
        let old = RangeId(2);
        let cores = followers(&[old]);
        let mut quiet = QuietRanges::new(Duration::from_secs(2));
        let mut then = at(100);
        assert!(quiet.due(&cores, then).is_empty());
        for _ in 0..3 {
            let heard = then;
            for timeouts in [1, 2, 4, 8, 10, 10] {
                let wait = Duration::from_millis(200) * timeouts;
                let (early, next) = (then + (wait - Duration::from_nanos(1)), then + wait);
                for refused in [then, early, early] {
                    quiet.in_the_way(old, refused);
                    assert!(quiet.due(&cores, refused).is_empty(), "{timeouts}");
                }
                // Refused twice before the tick, it is asked once and has waited once.
                for _ in 0..2 {
                    quiet.in_the_way(old, next);
                }
                assert_eq!(quiet.due(&cores, next), [(old, heard)], "{timeouts}");
                then = next;
            }
            then += Duration::from_millis(50);
            quiet.heard(old, then);
        }
    }

    /// An answer that takes longer than one longest election timeout still counts, where the new
    /// replica is refused at every tick. Whoever asked again after each timeout would make every
    /// such answer worthless before it came, and the old replica would stand there for good. The
    /// question whose answer counts is the first that has the time: 400 ms, 800 ms, 1.6 s and 2 s.
    // D-255
    #[test]
    fn a_slow_answer_about_a_replica_in_the_way_still_counts() {
        let meta: SocketAddr = "127.0.0.1:91".parse().unwrap();
        let voter: SocketAddr = "127.0.0.1:92".parse().unwrap();
        let old = candidate().descriptor.range;
        let cores = followers(&[old]);
        let mut excluded = candidate().descriptor;
        excluded.generation += 1;
        excluded.voters = vec![ServerId(1), ServerId(2), ServerId(4)];
        // Both reads together, the question that counts, and when its proof is there, all from
        // the last word on.
        for (takes, counts, proven) in [
            (300, 1, 500),
            (600, 2, 1_200),
            (1_200, 3, 2_600),
            (1_900, 4, 4_900),
        ] {
            let mut quiet = QuietRanges::new(Duration::from_secs(2));
            let mut queries = Queries::new(13, 17);
            let (mut asked, mut answers, mut proof) = (0, Vec::new(), None);
            for now in (0..=10_000).step_by(10) {
                quiet.in_the_way(old, at(now));
                for (range, last_contact) in quiet.due(&cores, at(now)) {
                    assert_eq!(range, old);
                    let silent = Candidate {
                        last_contact,
                        ..candidate()
                    };
                    let read = queries.begin(silent, BTreeSet::from([meta])).unwrap();
                    asked += 1;
                    answers.push((now + takes / 2, meta, reply(&read, &excluded)));
                }
                let (here, later): (Vec<_>, Vec<_>) =
                    answers.into_iter().partition(|(by, ..)| *by <= now);
                answers = later;
                for (_, from, answer) in here {
                    match queries.observe(from, answer, |_| Some(voter)) {
                        Some(Observed::Read(read)) => {
                            answers.push((now + takes / 2, voter, reply(&read, &excluded)));
                        }
                        Some(Observed::Proof(found)) => {
                            assert!(quiet.still_quiet(&found.candidate));
                            proof = proof.or(Some((asked, now)));
                        }
                        None => {}
                    }
                }
                if proof.is_some() {
                    break;
                }
            }
            assert_eq!(proof, Some((counts, proven)), "answers after {takes} ms");
        }
    }

    /// Whoever leads its range hears its leader at every tick, and is asked about by nobody,
    /// however long the node's ticks were held up before it stood in the way.
    // D-255
    #[test]
    fn a_leader_in_the_way_is_never_asked_about() {
        let old = RangeId(2);
        let mut cores = Cores::new(NodeVariants::correct());
        let raft = RaftConfig {
            range: old.get(),
            ..RaftConfig::default()
        };
        let mut leader = Raft::new(ServerId(3), Configuration::of(&[ServerId(3)]), raft, 7);
        for _ in 0..200 {
            leader.step(Input::Tick);
        }
        assert_eq!(leader.role(), Role::Leader);
        cores.insert(old, leader);
        let mut quiet = QuietRanges::new(Duration::from_secs(2));
        assert!(quiet.due(&cores, at(100)).is_empty());
        quiet.in_the_way(old, at(5_000));
        assert!(quiet.due(&cores, at(5_000)).is_empty());
        quiet.in_the_way(old, at(5_100));
        assert!(quiet.due(&cores, at(5_100)).is_empty());
    }

    /// A mark's file name says all of it and is read back to that. It belongs to one engine:
    /// other files beside it are no marks of its. A name that begins as a mark of this engine's
    /// and does not read as one is an error, whatever is wrong with it, since passing over it
    /// would forget what the node wrote it for. The name of before D-211, which had the range
    /// alone, is one of those.
    // D-211
    #[test]
    fn a_marks_name_says_all_of_it_and_one_that_cannot_be_read_is_an_error() {
        let base = Path::new("/data/store");
        let two = RangeId(2);
        let most = u64::MAX;
        for (said, name) in [
            (mark(7, 5, Some(3)), "store-dynamic-r2-g7-t5-v3".to_owned()),
            (mark(7, 5, None), "store-dynamic-r2-g7-t5-vnone".to_owned()),
            (mark(1, 0, None), "store-dynamic-r2-g1-t0-vnone".to_owned()),
            (
                mark(most, most, Some(most)),
                format!("store-dynamic-r2-g{most}-t{most}-v{most}"),
            ),
        ] {
            assert_eq!(mark_name(base, two, said), OsString::from(&name));
            let read = read_mark(base, OsStr::new(&name)).expect("a name that reads");
            assert_eq!(read, Some((two, said)), "{name}");
        }
        for name in [
            "other-dynamic-r2-g7-t5-v3",
            "store",
            "store-g1",
            "store-dynamic",
        ] {
            let read = read_mark(base, OsStr::new(name)).expect("no mark of this engine's");
            assert_eq!(read, None, "{name}");
        }
        for name in [
            "store-dynamic-r2",
            "store-dynamic-r2-g7",
            "store-dynamic-r2-g7-t5",
            "store-dynamic-r2-g7-t5-v",
            "store-dynamic-r2-g7-t5-vNone",
            "store-dynamic-r2-g07-t5-v3",
            "store-dynamic-r2-g7-t+5-v3",
            "store-dynamic-r2-g7-t5-v3x",
            "store-dynamic-r2-t5-g7-v3",
            "store-dynamic-r2-g18446744073709551616-t5-v3",
            "store-dynamic-r02-g7-t5-v3",
            "store-dynamic-r-2-g7-t5-v3",
            "store-dynamic-r0-g7-t5-v3",
            "store-dynamic-r1-g7-t5-v3",
            "store-dynamic-r",
        ] {
            let error = read_mark(base, OsStr::new(name)).expect_err(name);
            assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{name}");
            assert!(error.to_string().starts_with(name), "{error}");
        }
        assert_eq!(inventory_dir(base), Path::new("/data"));
        assert_eq!(inventory_dir(Path::new("store")), Path::new("."));
    }

    /// Two marks of one range together never say less than either: the later removal, and the
    /// later term with the vote given in it. In one term the vote counts and not its absence,
    /// from whichever of the two it comes.
    // D-211
    #[test]
    fn two_marks_together_keep_the_later_removal_and_the_later_terms_vote() {
        for (one, other, both) in [
            (mark(4, 7, Some(1)), mark(6, 9, None), mark(6, 9, None)),
            (
                mark(6, 7, Some(1)),
                mark(4, 9, Some(2)),
                mark(6, 9, Some(2)),
            ),
            (mark(4, 7, Some(1)), mark(6, 7, None), mark(6, 7, Some(1))),
            (mark(4, 7, None), mark(4, 7, None), mark(4, 7, None)),
            (
                mark(4, 7, Some(1)),
                mark(4, 7, Some(1)),
                mark(4, 7, Some(1)),
            ),
        ] {
            assert_eq!(one.and(other), both, "{one:?} and {other:?}");
            assert_eq!(other.and(one), both, "{other:?} and {one:?}");
        }
    }

    /// What a node asks its mark of a range where it makes a replica of it. A state of before
    /// the removal is refused, and one of the removal's own generation is not. The replica goes
    /// on in the mark's term, with the vote of that term, unless the stream's term is later. A
    /// range with no mark is refused nothing and starts in the stream's term. Each variant
    /// leaves out its own half.
    // D-211
    #[test]
    fn a_mark_refuses_what_is_below_it_and_its_term_and_vote_go_on() {
        let correct = RangeVariants::correct();
        let below = RangeVariants::of(&[RangeVariant::ReturnsBelowRemoval]);
        let streams = RangeVariants::of(&[RangeVariant::ReturnsInTheStreamsTerm]);
        let (left, other) = (RangeId(2), RangeId(7));
        let voted = mark(4, 5, Some(3));
        let marks = Marks::as_left(&[(left, voted)]);
        assert_eq!((marks.of(left), marks.of(other)), (Some(voted), None));
        assert_eq!(marks.departed(), [(2, 4)]);
        for (generation, refused) in [(1, true), (3, true), (4, false), (5, false)] {
            assert_eq!(marks.refuse(left, generation, correct), refused);
            assert_eq!(marks.refuse(left, generation, streams), refused);
            assert!(!marks.refuse(left, generation, below));
            assert!(!marks.refuse(other, generation, correct));
        }
        let vote = Some(ServerId(3));
        for (term, starts) in [(4, (5, vote)), (5, (5, vote)), (6, (6, None))] {
            assert_eq!(marks.hard_state(left, term, correct), starts);
            assert_eq!(marks.hard_state(left, term, below), starts);
            assert_eq!(marks.hard_state(left, term, streams), (term, None));
            assert_eq!(marks.hard_state(other, term, correct), (term, None));
        }
    }

    /// The marks that a start finds, and the files that are left once they are settled.
    type Found = (Marks, Vec<PathBuf>);

    /// The marks that a node's directory names after a crash, read as a start reads them.
    async fn read_back(env: &SimEnv, base: &Path) -> Found {
        let directory = inventory_dir(base).to_path_buf();
        let read = beside(env, base)
            .await
            .expect("a directory")
            .iter()
            .filter_map(|entry| read_mark(base, entry.file_name()?).expect("a mark that reads"))
            .collect();
        let marks = Marks::settle(env, base, read)
            .await
            .expect("a settled mark");
        let left = env.fs().read_dir(&directory).await.expect("a directory");
        (marks, left)
    }

    /// A mark whose writer was killed before it synced the directory is read by the next start, which
    /// goes by it: by its vote, by its term, and by the range's having left the node. A loss of power
    /// after that start takes nothing of it. The first life ends after each of its steps, so the name
    /// is there and unsynced on some of them.
    // D-275, D-166, D-211
    #[test]
    fn a_mark_that_a_start_goes_by_is_on_the_disk() {
        let ms = Duration::from_millis(1);
        let base = Path::new("/n1/store");
        let two = RangeId(2);
        let left = mark(3, 4, Some(1));
        let mut read = 0;
        for (seed, steps) in (0..8).flat_map(|seed| (1..40).map(move |steps| (seed, steps))) {
            let mut sim = Sim::new(SimConfig::new(seed));
            let node = sim.add_node();
            sim.set_disk_delay(node, ms, ms);
            let env = sim.env(node);
            env.clone().spawn("the first life", async move {
                (env.fs().create_dir_all(Path::new("/n1")).await).expect("a directory");
                let marks = Marks::default();
                (marks
                    .raise(&env, base, two, left, RangeVariants::correct())
                    .await)
                    .expect("a mark");
                std::future::pending::<()>().await;
            });
            sim.run_steps(steps);
            sim.kill(node);
            let mut starts = [(); 2].map(|()| {
                sim.restart(node);
                let out = Arc::new(Mutex::new(None));
                let (found, env) = (out.clone(), sim.env(node));
                env.clone().spawn("a start", async move {
                    (env.fs().create_dir_all(Path::new("/n1")).await).expect("a directory");
                    let (marks, _) = read_back(&env, base).await;
                    *found.lock().expect("not poisoned") = Some(marks.of(two));
                });
                sim.run_for(200 * ms);
                sim.crash(node);
                let found = out.lock().expect("not poisoned").take();
                found.expect("a start that ended")
            });
            assert_eq!(
                starts[0], starts[1],
                "seed {seed}, killed after {steps} steps: a start went by it, and a loss of power took it"
            );
            read += usize::from(starts[0].take().is_some());
        }
        assert!(read > 100, "a start read the mark in {read} of 312 runs");
    }

    /// A node that leaves a range for the second time has one file of it at the end, with the
    /// later numbers. Whenever it crashes in between, what a start reads is the first mark or
    /// both together, and never less. Once the second is written it is both. A start that finds
    /// both files leaves one. On two hundred seeds the crash lands at each step.
    ///
    /// The second replica stood in an earlier term than the first here, which no correct node
    /// does, so that the numbers of both marks have to be kept. A directory lists its files by
    /// name, and there `g6` stands after `g4` and `g10` before `g9`. So the later mark is the
    /// second of the two that a start reads in the one case, and the first in the other.
    // D-211
    #[test]
    fn a_crash_while_a_mark_is_raised_leaves_the_old_one_or_both() {
        let base = Path::new("/n1/store");
        let two = RangeId(2);
        let correct = RangeVariants::correct();
        for (earlier, later) in [(4, 6), (9, 10)] {
            let (first, second) = (mark(earlier, 9, Some(1)), mark(later, 7, Some(2)));
            let both = mark(later, 9, Some(1));
            let mut seen: BTreeMap<(bool, usize, bool), u64> = BTreeMap::new();
            for seed in 0..200 {
                let mut config = SimConfig::new(seed);
                config.fs.latency_min = Duration::from_millis(1);
                config.fs.latency_max = Duration::from_millis(2);
                let mut sim = Sim::new(config);
                let node = sim.add_node();
                let written: Arc<Mutex<Option<bool>>> = Arc::default();
                sim.env(node).spawn("leaves twice", {
                    let (env, written) = (sim.env(node), written.clone());
                    async move {
                        env.fs()
                            .create_dir_all(Path::new("/n1"))
                            .await
                            .expect("a directory");
                        let marks = Marks::default();
                        marks
                            .raise(&env, base, two, first, correct)
                            .await
                            .expect("a mark");
                        *lock(&written) = Some(false);
                        marks
                            .raise(&env, base, two, second, correct)
                            .await
                            .expect("a mark");
                        assert_eq!(marks.of(two), Some(both));
                        *lock(&written) = Some(true);
                    }
                });
                // Every call takes one or two milliseconds. The first mark is there after four of
                // them, and the second after four more.
                sim.run_for(Duration::from_micros(4_000 + seed * 65));
                sim.crash(node);
                sim.restart(node);
                let was_written = *lock(&written);
                let names = sim.durable_names(node, Path::new("/n1")).len();
                let read: Arc<Mutex<Option<Found>>> = Arc::default();
                sim.env(node).spawn("starts again", {
                    let (env, read) = (sim.env(node), read.clone());
                    async move {
                        *lock(&read) = Some(read_back(&env, base).await);
                    }
                });
                sim.run_for(Duration::from_secs(1));
                let (marks, left) = lock(&read).take().expect("the start read them");
                let Some(second_written) = was_written else {
                    continue;
                };
                let holds = marks.of(two).expect("the first mark is there");
                assert!(
                    holds == both || (holds == first && !second_written),
                    "seed {seed}: {holds:?} of {both:?}, the second written {second_written}"
                );
                let one = PathBuf::from(mark_name(base, two, holds));
                assert_eq!(left, [one], "seed {seed}: one file is left");
                *seen
                    .entry((second_written, names, holds == both))
                    .or_default() += 1;
            }
            println!(
                "raised to {later}: (second written, files after the crash, both kept) {seen:?}"
            );
            // Before the new file's name is durable, with both names, and with the new one alone.
            for crash in [(false, 1, false), (false, 2, true), (true, 1, true)] {
                assert!(
                    seen.contains_key(&crash),
                    "no crash landed at {crash:?}: {seen:?}"
                );
            }
        }
    }

    /// Two files of one range of which neither says all. [`Marks::raise`] leaves no such pair,
    /// since what it writes says both. A start that finds one all the same leaves one file, and
    /// that says both.
    // D-211
    #[test]
    fn a_start_makes_one_file_of_two_marks_that_each_say_a_part() {
        let base = Path::new("/n1/store");
        let two = RangeId(2);
        let ((marks, left), _) = on_a_node(move |env| async move {
            env.fs()
                .create_dir_all(Path::new("/n1"))
                .await
                .expect("a directory");
            for part in [mark(6, 7, Some(1)), mark(4, 9, Some(2))] {
                write_mark(&env, base, two, part).await.expect("a mark");
            }
            read_back(&env, base).await
        });
        let both = mark(6, 9, Some(2));
        assert_eq!(marks.of(two), Some(both));
        assert_eq!(left, [PathBuf::from(mark_name(base, two, both))]);
    }

    /// A node that asks its marks for nothing makes the file calls of before D-211 at a second
    /// removal: it opens the file that is there, and none is made or removed. Under one of the
    /// two variants alone the numbers are still asked for, and so written.
    // D-211
    #[test]
    fn a_node_that_asks_no_mark_writes_no_second_file() {
        let (below, streams) = (
            RangeVariant::ReturnsBelowRemoval,
            RangeVariant::ReturnsInTheStreamsTerm,
        );
        let base = Path::new("/n1/store");
        let two = RangeId(2);
        let (first, second) = (mark(4, 7, Some(1)), mark(6, 9, None));
        for (variants, kept) in [
            (RangeVariants::correct(), second),
            (RangeVariants::of(&[below]), second),
            (RangeVariants::of(&[streams]), second),
            (RangeVariants::of(&[below, streams]), first),
        ] {
            let (left, _) = on_a_node(move |env| async move {
                env.fs()
                    .create_dir_all(Path::new("/n1"))
                    .await
                    .expect("a directory");
                let marks = Marks::default();
                for mark in [first, second] {
                    marks
                        .raise(&env, base, two, mark, variants)
                        .await
                        .expect("a mark");
                }
                assert_eq!(marks.of(two), Some(second));
                env.fs()
                    .read_dir(Path::new("/n1"))
                    .await
                    .expect("a directory")
            });
            assert_eq!(
                left,
                [PathBuf::from(mark_name(base, two, kept))],
                "{variants}"
            );
        }
    }

    #[test]
    fn collection_requires_the_current_queries_second_read_from_a_named_voter() {
        let local = candidate();
        let meta: SocketAddr = "127.0.0.1:91".parse().unwrap();
        let voter: SocketAddr = "127.0.0.1:92".parse().unwrap();
        let outsider: SocketAddr = "127.0.0.1:93".parse().unwrap();
        let mut queries = Queries::new(13, 17);
        let begin = |q: &mut Queries| q.begin(local.clone(), BTreeSet::from([meta])).unwrap();
        let first = begin(&mut queries);
        let current = begin(&mut queries);
        assert_eq!(
            [&first, &current].map(|read| read.request.request.seq),
            [18, 19],
            "a run's reads are numbered from its nonce on"
        );
        assert_eq!(current.request.asker, local.node);
        assert_eq!(current.request.proving(), None, "a location proves nothing");
        let mut excluded = local.descriptor.clone();
        excluded.generation += 1;
        excluded.voters = vec![ServerId(1), ServerId(2), ServerId(4)];
        assert!(
            queries
                .observe(meta, reply(&first, &excluded), |_| Some(voter))
                .is_none()
        );
        assert!(
            queries
                .observe(outsider, reply(&current, &excluded), |_| Some(voter))
                .is_none()
        );
        let Some(Observed::Read(confirm)) =
            queries.observe(meta, reply(&current, &excluded), |_| Some(voter))
        else {
            panic!("meta only locates voters")
        };
        assert_eq!(confirm.request.request.command, Command::DescribeRange);
        assert_eq!(confirm.request.proving(), Some(local.node));
        let mut wrong = reply(&confirm, &excluded);
        wrong.range = META_RANGE;
        assert!(queries.observe(voter, wrong, |_| None).is_none());
        assert!(
            queries
                .observe(meta, reply(&confirm, &excluded), |_| None)
                .is_none()
        );
        let mut wrong = reply(&confirm, &excluded);
        wrong.response.client += 1;
        assert!(queries.observe(voter, wrong, |_| None).is_none());
        let Some(Observed::Proof(proof)) =
            queries.observe(voter, reply(&confirm, &excluded), |_| None)
        else {
            panic!("the range leader confirmed removal")
        };
        assert_eq!((proof.candidate, proof.excluded_at), (local, 5));
        assert_eq!(
            proof.seq, confirm.request.request.seq,
            "the answer it rests on"
        );
        assert!(
            queries
                .observe(voter, reply(&confirm, &excluded), |_| None)
                .is_none()
        );
    }

    /// What proves a replica removed (D-166). For a replica whose own descriptor names its
    /// node, which missed its removal: the leader's, of a later generation, without the node.
    /// For one whose own leaves its node out, which has nothing more to hear: that, or its own
    /// descriptor and no other of its generation. An earlier generation, another range's
    /// descriptor and one that names the node prove nothing to either.
    #[test]
    fn a_later_exclusion_or_the_replicas_own_descriptor_in_any_state_proves_its_removal() {
        let missed = candidate();
        let at = |generation: u64, voters: [u64; 3]| RangeDescriptor {
            generation,
            voters: voters.map(ServerId).to_vec(),
            ..missed.descriptor.clone()
        };
        let applied = Candidate {
            descriptor: at(4, [1, 2, 4]),
            ..missed.clone()
        };
        let proof = |of: &Candidate, excluded_at: u64| {
            Some(RemovalProof {
                candidate: of.clone(),
                excluded_at,
                seq: 18,
                open: Vec::new(),
                heir: None,
            })
        };

        for replica in [&missed, &applied] {
            assert_eq!(
                replica.exclusion(&at(5, [1, 2, 4]), 18),
                proof(replica, 5),
                "a later generation without the node"
            );
            for (what, answer) in [
                ("a later generation with the node", at(5, [1, 2, 3])),
                ("an earlier generation without it", at(3, [1, 2, 4])),
                (
                    "another range's descriptor",
                    RangeDescriptor {
                        range: RangeId(7),
                        ..at(5, [1, 2, 4])
                    },
                ),
                ("one generation, with the node", at(4, [1, 2, 3])),
                ("one generation, other voters", at(4, [1, 2, 5])),
                (
                    "one generation, another start",
                    RangeDescriptor {
                        start: user_key(b"b"),
                        ..at(4, [1, 2, 4])
                    },
                ),
                (
                    "one generation, another end",
                    RangeDescriptor {
                        end: user_key(b"y"),
                        ..at(4, [1, 2, 4])
                    },
                ),
            ] {
                assert_eq!(replica.exclusion(&answer, 18), None, "{what}");
            }
        }
        let frozen = Candidate {
            descriptor: RangeDescriptor {
                state: RangeState::Subsumed {
                    into: 1,
                    into_start: user_key(b""),
                    begun: 9,
                    index: 12,
                },
                ..applied.descriptor.clone()
            },
            ..applied.clone()
        };
        for (what, replica, answer) in [
            ("its own descriptor", &applied, &applied),
            (
                "it left the frozen range, which is live now",
                &frozen,
                &applied,
            ),
            ("the range is frozen now", &applied, &frozen),
        ] {
            assert_eq!(
                replica.exclusion(&answer.descriptor, 18),
                proof(replica, 4),
                "{what}"
            );
        }
        for answer in [&applied, &frozen] {
            assert_eq!(
                missed.exclusion(&answer.descriptor, 18),
                None,
                "the generation it holds, without the node it still names"
            );
        }
    }

    #[test]
    fn a_collector_never_asks_about_a_system_range() {
        let mut system = candidate();
        system.descriptor.range = META_RANGE;
        assert!(
            Queries::new(13, 17)
                .begin(system, BTreeSet::from(["127.0.0.1:91".parse().unwrap()]))
                .is_none()
        );
    }
}
