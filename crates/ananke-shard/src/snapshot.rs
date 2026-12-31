//! The node's `snapshot` task, keyed by range and follower (SHARD.md §4; Q14, Q41).
//!
//! Today one server is one group, so one snapshot task holds one stream, one staging
//! directory sits under the engine directory, a version directory is named by index
//! and take alone, and a sweep deletes every version directory the store's single
//! snapshot record does not name (snapshot.rs:96-101, 119-121, 193-228, 1018-1027;
//! node.rs:1430, 1835). On a node all four are wrong at once: two ranges' takes at one
//! index collide, one range's sweep deletes another range's checkpoints, and the
//! re-seeds heading for one node restart each other (SHARD.md §11, raft 14).
//!
//! What this module is:
//!
//! - **One task, keyed by (range, follower) on the way out and (range, sender) on the
//!   way in.** A send is keyed by the follower it feeds, so a leader feeds every
//!   designated follower of a range at once (D-043), and there is no per-node cap on
//!   streams *sent* (Q14). A receive is keyed by the sender, so there is one assembly
//!   per (range, sender), and a chunk of another range or another sender never
//!   abandons the assembly a stream is using.
//! - **A per-node cap on what is received and assembled** (Q14). Streams over the cap
//!   wait: a chunk for an unadmitted (range, sender) is answered with a restart and
//!   touches nothing, and a freed slot is granted to a waiter on its next chunk — not
//!   reserved for one, because the waiter whose turn it is may be a leader that has since
//!   been replaced. A slot whose stream has got no further for longer than a leader goes on
//!   unanswered is as good as free, and goes to a stream that asks (D-238): this module has
//!   no clock, and is told the time with each chunk. The re-seed shape caps two of a
//!   node's four ranges on purpose, "so that re-seeds toward it wait for one another"
//!   (SHARD.md:2260-2261, where the phrase wraps the line break a grep for it must
//!   cross).
//! - **Paths keyed by range.** [`staging_name`] and [`version_name`] put the range in
//!   the name, and [`Snapshots::sweep`] is a range's own sweep: it proposes for
//!   deletion only version directories of the range it is sweeping.
//! - **Chunks in frames of their own** on the task's own socket handle (Q41): a
//!   256 KiB chunk never shares a frame with a heartbeat, and never goes through the
//!   per-peer outbox.
//! - **Installs as D-066 decided them.** Every install on the node is the live install
//!   of the range's spans into the running engine, with the range's repair carried in
//!   the same switch; the whole-store staged install adopted at the next start is not
//!   kept for a replica's install, and nothing here reopens the engine. `RaftAdopted`
//!   records only a node taking a fresh directory after a whole-node refusal, which is
//!   [`Snapshots::adopt_fresh`] and never an install.
//!
//! Nothing here touches a disk or a socket: the task's discipline is a decision about
//! keys, caps, frames and switches, and it is asserted without a simulation, as
//! [`mod@crate::round`]'s is. The engine call an [`Install`] describes
//! (`Engine::install_spans`, D-068) and the streams' bytes are the node's wiring,
//! which Stage B's scenarios slice puts under the sweeps.
//!
//! Q15's whole-node refusal and its re-seed are a later slice's; what this module
//! builds is the path a follower behind its leader's compacted prefix takes, which is
//! the same path each range of that re-seed will take.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::io;
use std::ops::Range as KeyRange;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ananke_env::{Environment, FileSystem, Instant};
use ananke_raft::types::{Index, ServerId, Term};
use bytes::Bytes;

use crate::frame::{Builder, encoded_len};
use crate::outbox::Oversized;
use crate::range::RangeId;
use crate::variant::{NodeVariant, NodeVariants};

/// The name of the staging directory one (range, sender) assembles into.
///
/// Keyed by range, which §11's raft item 14 asks for, **and** by sender. The two
/// requirements of that item — "staging, versions and the sweep need keying by range"
/// and "one assembly per (range, sender)" — are only consistent together if the
/// staging name carries both: two senders of one range, a leader and the stale leader
/// it replaced, each hold an assembly, and two assemblies staging into one directory
/// write over each other's files exactly as two ranges would.
// PROPOSED(D-075): the staging directory is keyed by range and sender, not by range
// alone, because the receiver keeps an assembly per (range, sender).
#[must_use]
pub fn staging_name(range: RangeId, from: ServerId) -> String {
    format!("staging-{range}-s{}", from.0)
}

/// Whether `name` is of a directory that a stream of `range` stages into, whoever sends it. The
/// name that a range has for all its senders under `StagingKeyedByRange` counts as well.
// D-260: one way to take a replica off a node.
pub(crate) fn stages(name: &str, range: RangeId) -> bool {
    let sent = name.strip_prefix(&format!("staging-{range}"));
    sent.is_some_and(|sent| sent.is_empty() || sent.starts_with("-s"))
}

/// The name of a version directory: `snap-r<range>-<index>-<take>`.
///
/// Today's is `snap-<index>-<take>` (snapshot.rs:119-121), which on a node collides
/// whenever two ranges take a checkpoint at one index — and ranges on a node apply
/// their own streams of commands, so equal indexes are ordinary, not rare.
#[must_use]
pub fn version_name(range: RangeId, index: Index, take: u64) -> String {
    format!("snap-{range}-{index}-{take}")
}

/// The range, index and take a version directory's name carries, or `None` for a name
/// that is not one of this layout's.
///
/// A name in the one-group layout — `snap-<index>-<take>`, or the shared
/// `snap-<index>` — parses as `None` here: on a node it belongs to no range, so a
/// range's sweep must not propose it. What becomes of the old layout's directories in
/// an engine directory that predates the node is the node's start, not its sweep.
#[must_use]
pub fn parse_version(name: &str) -> Option<(RangeId, Index, u64)> {
    let rest = name.strip_prefix("snap-r")?;
    let (range, rest) = rest.split_once('-')?;
    let (index, take) = rest.split_once('-')?;
    Some((
        RangeId(range.parse().ok()?),
        index.parse().ok()?,
        take.parse().ok()?,
    ))
}

/// The version directory a range's take at `index` writes, under `engine_dir`.
///
/// It is a free function as well as [`Snapshots::version`] because the take does not
/// run in the `snapshot` task: a take is the `apply` task's, between two applies
/// (RAFT.md §1, D-036), and that task has no planner. One statement of the name, two
/// callers — which is the point, since the name is what two ranges taking at one
/// index collide on.
// PROPOSED(D-083): the version name is reachable from the `apply` task, which takes.
#[must_use]
pub fn version_dir(
    engine_dir: &Path,
    range: RangeId,
    index: Index,
    take: u64,
    variants: NodeVariants,
    cores: ananke_raft::core::Variants,
) -> PathBuf {
    if cores.contains(ananke_raft::core::Variant::SharedSnapshotDir) {
        // Phase 2's `SharedSnapshotDir` on the node, by its own bit (Q37): one mutable
        // directory **per range and index**, with no take counter, so every take at an
        // index rewrites the directory a stream of that index may have open — the
        // leader as built before D-043 (`ananke_raft::node`'s `Job::Take` arm, which
        // calls `snapshot::checkpoint_dir` at crates/ananke-raft/src/node.rs:1508 —
        // named in full because from inside `ananke-shard` a bare `node.rs` reads as
        // this crate's).
        //
        // The range stays in the name and the take counter goes, which is the node's
        // reading of Phase 2's rule and not a weakening of it. Phase 2's server holds
        // one range, so "one directory per index" and "one directory per (range,
        // index)" are the same directory there; on a node they are not, and dropping
        // the range as well would be [`NodeVariant::VersionDirWithoutRange`], which is
        // D-075's separate variant about two *ranges* colliding. What this variant is
        // about is a re-take at one index scrambling the stream reading it, and that
        // is what the missing take counter does.
        // PROPOSED(D-086): Phase 2's `SharedSnapshotDir` on the node's version names.
        //
        // The take counter is pinned at **zero**, not dropped from the name. Dropping
        // it gave `snap-r<range>-<index>`, which `parse_version` does not parse, so
        // `find_version` could not see the variant's own directories and every stream
        // answered `retake` — a cascade that looked like a 38 % liveness catch and was
        // the lookup failing, not D-043's wedge. Phase 2 has the same shape from the
        // other side: its `find_version` treats take 0 as `checkpoint_dir`, the one
        // mutable directory per index (crates/ananke-raft/src/snapshot.rs:181-185).
        // Pinned at zero the name still parses, every take at an index writes the same
        // directory and rewrites it under whatever stream is reading it, and the rest
        // of the machinery goes on working — which is what lets the variant be caught
        // by its own symptom rather than by the harness tripping over it.
        return engine_dir.join(version_name(range, index, 0));
    }
    if variants.contains(NodeVariant::VersionDirWithoutRange) {
        // The variant: today's `snap-<index>-<take>` (snapshot.rs:119-121), which two
        // ranges taking at one index share.
        return engine_dir.join(format!("snap-{index}-{take}"));
    }
    engine_dir.join(version_name(range, index, take))
}

/// A complete version directory of `range`'s snapshot at `index`, the highest take
/// first, or `None` where the range has none.
///
/// `ananke_raft::snapshot::find_version` keyed by range: the names this layout writes
/// are `snap-r<range>-<index>-<take>`, so a take at a new index or a fresh take at this
/// one leaves earlier versions where they are and this still finds the one a stream
/// asked for. That is what the take counter is for (D-043), and it is why a stream is
/// opened by the index the **core** asked for and not by whatever the store's snapshot
/// record names now: the record moves under the `snapshot` task on every take, and the
/// core's ask does not.
///
/// Completeness is `ananke_raft::snapshot::checkpoint_complete`, the checkpoint's own
/// format record (D-060): a directory a crash left short fails it and the next take is
/// asked for instead.
// PROPOSED(D-086): a stream opens on a complete version of the index asked for.
///
/// # Errors
///
/// The filesystem's, reading the engine directory.
pub async fn find_version<E: Environment>(
    env: &E,
    engine_dir: &Path,
    range: RangeId,
    index: Index,
    recorded: Option<(Index, u64)>,
) -> io::Result<Option<PathBuf>> {
    // The record's own version first, when it names this index: the common case by far,
    // and it costs one `checkpoint_complete` where the scan below costs a `read_dir` of
    // an engine directory that holds a version per take. Measured before it was added:
    // without it the gate's node binary went from about fifty seconds to over ten
    // minutes, because a stream opens often and the directory only grows
    // (PROPOSED D-086).
    //
    // Take **0** is tried beside it, because that is the one name
    // [`NodeVariant`]-free `SharedSnapshotDir` writes — its counter is pinned there —
    // and for a correct node take 0 never exists, so the extra probe is one cheap miss.
    // Without it the variant's own lookups all fell through to the scan, which is where
    // most of the cost was: the directory holds a version per index under it.
    let mut first: Vec<u64> = Vec::new();
    if let Some((at, take)) = recorded
        && at == index
    {
        first.push(take);
    }
    first.push(0);
    for take in first {
        let dir = engine_dir.join(version_name(range, index, take));
        if ananke_raft::snapshot::checkpoint_complete(env, &dir).await? {
            return Ok(Some(dir));
        }
    }
    let mut takes: Vec<u64> = env
        .fs()
        .read_dir(engine_dir)
        .await?
        .iter()
        .filter_map(|name| parse_version(name.to_str()?))
        .filter(|&(of, at, _)| of == range && at == index)
        .map(|(_, _, take)| take)
        .collect();
    takes.sort_unstable_by(|a, b| b.cmp(a));
    for take in takes {
        let dir = engine_dir.join(version_name(range, index, take));
        if ananke_raft::snapshot::checkpoint_complete(env, &dir).await? {
            return Ok(Some(dir));
        }
    }
    Ok(None)
}

/// What a chunk names its stream by, the snapshot's last index and term and its take, as
/// [`ananke_raft::message::Message::InstallSnapshot`] carries them, and the leader's term
/// beside it.
///
/// The term is no part of the name: it says who may send, and the same stream goes on in a
/// later office of its sender ([`names`](Self::names)).
///
/// The sender is not part of it either, because the assembly is already keyed by sender: a
/// chunk which names another stream than the one its (range, sender) assembly holds is
/// that sender starting over, and starts the staging directory over with it.
// D-270: a stream outlives the office that opened it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Identity {
    /// The sending leader's term.
    pub term: Term,
    /// The snapshot's last index.
    pub last_index: Index,
    /// That entry's term.
    pub last_term: Term,
    /// The mark of the take that the stream is of
    /// ([`take_mark`](ananke_raft::message::take_mark)), or 0 where nothing says it.
    // D-226: a stream is known by its take as well.
    pub take: u32,
}

impl Identity {
    /// Whether `other` names the same stream, in whatever term of its sender.
    // D-270: a stream outlives the office that opened it.
    #[must_use]
    pub fn names(&self, other: &Self) -> bool {
        let term = other.term;
        Self { term, ..*self } == *other
    }

    /// What an answer to this stream echoes of it.
    // D-226: a stream is known by its take as well.
    #[must_use]
    pub const fn echoed(&self) -> (Index, Term, u32) {
        (self.last_index, self.last_term, self.take)
    }
}

impl fmt::Display for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "term {} at ({}, {})",
            self.term, self.last_index, self.last_term
        )
    }
}

/// Where a chunk the task is sending travels.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Route {
    /// A frame of its own, on the snapshot task's own socket handle: one message,
    /// which is the chunk (Q41).
    OwnFrame(Bytes),
    /// The per-peer outbox, where the chunk is cut into a frame with whatever else is
    /// queued for that peer. No correct route leads here.
    Outbox,
}

/// What starting a stream to a follower came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Started {
    /// The stream is running, staging on the follower's side under this name.
    Streaming {
        /// The name the follower stages under.
        ///
        /// The follower assembles under `staging_name(range, sender)`, and the sender
        /// is this node: the name is built from the node's own id, never the
        /// follower's. A leader streaming one range to three followers names one
        /// directory, and it is the one each of the three stages under. It is derived
        /// rather than kept per stream ([`Snapshots::staging_sent`]), so there is one
        /// place for it to be right.
        staging: String,
    },
    /// The node is already sending as many streams as it allows. No correct node
    /// answers this: Q14 puts no cap on streams sent.
    Waiting,
}

/// What one arriving chunk came to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Landing {
    /// Staged into this directory, which belongs to this (range, sender) alone.
    Staged {
        /// The staging directory the chunk was written under.
        dir: PathBuf,
        /// The bytes this assembly has staged, this chunk included.
        staged: usize,
    },
    /// The sender started over: its identity differs from the one this assembly held,
    /// so this assembly's staging directory starts again, empty, and the sender is
    /// asked for the stream from its first byte (RAFT.md:203-207). No *other* assembly
    /// is touched, and the chunk that restarted the assembly is not kept — not even
    /// when it is the stream's last, which is what [`NodeVariant::CompleteOnRestart`]
    /// gets wrong.
    // PROPOSED(D-075): a restarting chunk is discarded with the assembly it restarted,
    // because nothing here carries the chunk's offset and so nothing can tell a chunk
    // that starts the new stream from one in the middle of it (snapshot.rs:1018-1027).
    Restarted {
        /// The staging directory, which the node empties: here, or where the next assembly in
        /// it begins, if that fails ([`Snapshots::begins`]).
        dir: PathBuf,
        /// What the assembly has staged now: none of it. The sender's next chunk is
        /// the new stream's first byte.
        staged: usize,
    },
    /// The node is assembling as many streams as its cap allows and this is not one of
    /// them. Nothing was written and no other assembly was disturbed; the sender is
    /// told to restart, and this (range, sender) takes a slot on the first chunk it
    /// sends while one is free.
    Waiting {
        /// How many (range, sender)s asked for a slot before this one and have not
        /// been given one. A queue position, not a reservation: a slot is granted to a
        /// stream that is asking for it, never held for one that may be gone.
        ahead: usize,
    },
    /// A chunk for a range this node does not host (RAFT.md:214-218). Nothing was
    /// written, no slot was
    /// taken and no assembly was disturbed; the sender is told to start over, as an
    /// over-cap chunk is, and finds the range where it now lives.
    ///
    /// `range` and `from` reach [`on_chunk`](Snapshots::on_chunk) from a *peer's*
    /// `InstallSnapshot`, so an unhosted range is something the wire can say: a leader
    /// that has not yet learned the rebalancer moved the range off this node (Q33)
    /// streams to the old replica, and a garbled range id says it too. The node
    /// refuses the chunk rather than failing on it — `Builder::push`'s line, that a
    /// caller's lost message "is its bug and not the wire's" (frame.rs:134-137), cuts
    /// the same way here: the *send* half still fails where the node lost track of a
    /// range ([`stream`](Snapshots::stream)), because there the range is the node's
    /// own claim and not a peer's.
    // PROPOSED(D-075): a chunk of an unhosted range is refused on arrival, before it
    // takes a slot, rather than panicking on the stream's last chunk.
    NotHosted,
    /// This stream's last chunk again, at the identity this assembly already
    /// completed: nothing is staged and nothing is installed a second time. A last
    /// chunk whose answer was lost is resent as a matter of course (RAFT.md:200-202),
    /// and the node answers the resend what it answered the first: installed.
    ///
    /// The assembly remembers it until [`finish`](Snapshots::finish), so the node must
    /// not finish a completed assembly until it has answered the sender.
    // PROPOSED(D-075): a duplicate last chunk is answered idempotently rather than
    // installing again, because nothing here carries an offset and a second install
    // would switch from a staging directory the first switch may already have
    // consumed.
    Installed {
        /// The identity that was installed, which is this chunk's own.
        at: Identity,
    },
    /// The stream's last chunk: what the node installs, and how.
    Complete(Box<Install>),
}

/// The install one completed stream asks for: D-066's live install, in full.
///
/// It is a decision, not a call: the node hands the spans, the staged source and the
/// repair to `Engine::install_spans` (D-068), which removes every key of the spans and
/// adds the staged tables and the repair's writes in one manifest switch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Install {
    /// The range being installed.
    pub range: RangeId,
    /// The sender whose stream completed.
    pub from: ServerId,
    /// The snapshot installed.
    pub at: Identity,
    /// The staging directory the tables are taken from.
    pub source: PathBuf,
    /// The range's key intervals as the plan hosts them at the stream's last chunk, sorted
    /// and disjoint: its Raft state under tenant 0 and its user keys under tenant 2 (D-066,
    /// D-068). A copy, and the correct node's switch reads it nowhere: a replica the node
    /// holds a descriptor of replaces that descriptor's span as the host holds it at the
    /// switch, and one with none the snapshot's (`install::switched_spans`, D-128,
    /// D-132). `InstallReplacesCopiedSpan` reads it.
    pub spans: Vec<KeyRange<Bytes>>,
    /// Whether the range's repair — term, vote, applied index, snapshot record, log
    /// tail, configuration, quarantine and incarnation, with tombstones for the log
    /// keys the tail does not replace (RAFT.md:238-246) — is carried in the switch.
    /// The correct node never switches without it (D-066).
    pub repair_in_switch: bool,
    /// Whether this install ends the node's run-loop incarnation and reopens the
    /// engine. A live install does not: the node's other ranges keep running
    /// (SHARD.md §11, storage 5).
    pub reopens_engine: bool,
    /// Whether this install is what `RaftAdopted` records. It never is: that event is
    /// a node taking a fresh directory after a whole-node refusal, and nothing else
    /// (D-066).
    pub adopted: bool,
}

/// A node taking a fresh directory as its store after a whole-node refusal: the one
/// thing `RaftAdopted` records on the node (D-066, Q15).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Adopted {
    /// The fresh directory, beside the refused one.
    pub dir: PathBuf,
    /// The ranges that had installed into *this* directory when the event was traced:
    /// **zero on every path that returns**, and a constant, like [`Streams::abandoned`]
    /// and named as one here. It is read back from what the task counted per directory
    /// rather than written down, but `installed` is keyed by engine directory and a
    /// fresh directory has no entry of its own, so 0 is the only value that reaches
    /// this field. [`Snapshots::adopt_fresh`]'s assertion is what keeps that true — it
    /// refuses a directory that has taken an install — so the figure is the
    /// assertion's, not an observation's.
    pub ranges_installed: usize,
}

/// What the task is carrying: the measurement §12 asks of the snapshot path, counted
/// rather than timed, so it is deterministic.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Streams {
    /// Streams being sent, keyed by (range, follower). Uncapped (Q14).
    pub sending: usize,
    /// Assemblies open, keyed by (range, sender). At most the receive cap.
    pub receiving: usize,
    /// (range, sender) pairs waiting for a slot.
    pub waiting: usize,
    /// Chunks the task has routed out.
    pub chunks: usize,
    /// Frames those chunks travelled in. One per chunk, on the correct node.
    pub frames: usize,
    /// Assemblies abandoned for a chunk that was not theirs. Zero, on the correct
    /// node: an assembly is only ever restarted by its own sender.
    pub abandoned: usize,
    /// Streams completed into an install, over the task's whole life. What
    /// [`Adopted::ranges_installed`] reads is this count for one directory.
    pub installs: usize,
    /// Assemblies started over for a chunk of another identity of their own sender.
    pub restarts: usize,
    /// Chunks refused because the node does not host the range they name. Nothing was
    /// written and no slot was taken for any of them.
    pub unhosted: usize,
    /// Frames the task dropped because the node holds no route to the peer at their other
    /// end (D-159): a chunk it could not have answered, for which nothing was written and
    /// no slot was taken (SHARD.md §5; D-180), or a chunk of a stream of its own.
    // D-180
    pub unrouted: usize,
    /// Assemblies displaced by a chunk of the same range from a sender at a higher
    /// term: the slot of a leader that range's own Raft has superseded.
    pub displaced: usize,
    /// Slots that went to another stream because their own had stood still for too long.
    // D-238
    pub passed_on: usize,
    /// Last chunks that arrived again at the identity their assembly had already
    /// completed, answered installed and installed no second time.
    pub duplicates: usize,
    /// `RaftAdopted` events. One per fresh directory, none per install.
    pub adoptions: usize,
}

impl Landing {
    /// The directory that the chunk is to be staged into, where it is to be staged at all.
    // D-226: an assembly begins with an empty directory.
    #[must_use]
    pub fn stages_into(&self) -> Option<&Path> {
        match self {
            Self::Staged { dir, .. } => Some(dir),
            Self::Complete(install) => Some(&install.source),
            Self::Restarted { .. }
            | Self::Waiting { .. }
            | Self::NotHosted
            | Self::Installed { .. } => None,
        }
    }
}

/// The moment at which a chunk comes to the planner, which reads no clock and no queue itself.
/// It asks this only for a stream that has no slot, while every slot is taken.
// D-238: a slot whose stream stands still goes to one that asks.
#[derive(Clone, Copy)]
pub struct Moment<'a> {
    /// The time, by the environment's clock.
    pub now: Instant,
    /// For how long a stream may get no further and be sure of its slot.
    pub patience: Duration,
    /// Whether a chunk of this (range, sender) has reached the node and waits to be taken in.
    pub waits: &'a dyn Fn(RangeId, ServerId) -> bool,
}

/// One assembly: one (range, sender)'s staging directory and what it holds.
///
/// `from` and `at` are `None` until the first chunk lands, so that chunk is a stream
/// starting and not a stream restarting. `from` is redundant on the correct node,
/// where the key already carries it, and is what [`NodeVariant::OneAssemblyPerNode`]
/// gets wrong: today's identity is (sender, term, last index, last term), and one
/// assembly for the whole node is abandoned whenever the sender changes
/// (snapshot.rs:1018-1027).
#[derive(Clone, Debug, Default)]
struct Assembly {
    from: Option<ServerId>,
    at: Option<Identity>,
    /// The term of the last chunk that came for this slot: the term of the leader that holds
    /// it. It outlives a start-over, since the leader keeps the slot then with nothing staged.
    // D-226: a slot remembers the term of its leader.
    term: Option<Term>,
    staged: usize,
    /// The identity this assembly has already completed an install for, until the
    /// node [`finish`](Snapshots::finish)es it. A last chunk whose answer was lost is
    /// resent (RAFT.md:200-202), and the resend must not install a second time.
    complete: Option<Identity>,
    /// Whether that install waits for the range's replica here to apply a split of its own log.
    // D-262
    split_first: bool,
    /// The snapshot that `furthest` is about. It outlives a start-over, as `furthest` does, so
    /// that a stream which begins again and again does not seem to get on.
    // D-238: a slot whose stream stands still goes to one that asks.
    of: Option<Identity>,
    /// The most bytes of that snapshot that the slot has ever held.
    // D-238
    furthest: u64,
    /// When that last became more, or when the stream got the slot. `None` where no stream has
    /// it yet ([`NodeVariant::SlotReservedForWaiter`]).
    // D-238
    further_at: Option<Instant>,
}

impl Assembly {
    /// The assembly of a stream that gets its slot at `now`.
    fn given(now: Instant) -> Self {
        Self {
            further_at: Some(now),
            ..Self::default()
        }
    }

    /// Back to where no chunk has landed, in the slot of the same leader. How far the slot has
    /// come, and when, stays.
    fn start_over(&mut self) {
        *self = Self {
            term: self.term,
            of: self.of,
            furthest: self.furthest,
            further_at: self.further_at,
            ..Self::default()
        };
    }
}

/// One stream being sent to one follower of one range.
///
/// The name the follower stages under is not kept here: it is `staging_name(range,
/// self.me)` for every follower of the range, so a copy per stream would be a second
/// place for it to be wrong. [`Snapshots::staging_sent`] derives it.
#[derive(Clone, Debug)]
struct Sending {
    at: Identity,
}

/// The node's `snapshot` task.
///
/// One per node, holding every range's streams both ways. It is stepped by the node:
/// [`stream`](Self::stream) starts a send, [`route`](Self::route) puts a chunk on the
/// wire, [`on_chunk`](Self::on_chunk) takes one off it, and
/// [`finish`](Self::finish) ends an assembly and admits whoever was waiting.
pub struct Snapshots {
    engine_dir: PathBuf,
    me: ServerId,
    cap: usize,
    variants: NodeVariants,
    /// The **cores'** variants, for the two Phase 2 bits this planner reads:
    /// `SharedSnapshotDir`'s one directory per index and its one stream at a time
    /// (Q37 keeps a re-asserted Phase 2 variant's bit). Everything else here is a
    /// [`NodeVariants`] (PROPOSED D-086).
    cores: ananke_raft::core::Variants,
    hosted: BTreeMap<RangeId, Vec<KeyRange<Bytes>>>,
    sending: BTreeMap<(RangeId, ServerId), Sending>,
    receiving: BTreeMap<(RangeId, ServerId), Assembly>,
    waiting: VecDeque<(RangeId, ServerId)>,
    /// The stream whose slot went to another one last, until the task has traced it.
    // D-238
    passed_on: Option<(RangeId, ServerId)>,
    /// Ranges installed into each engine directory this task has had: what
    /// [`Snapshots::adopt_fresh`] reads to answer whether a directory is fresh.
    installed: BTreeMap<PathBuf, usize>,
    meters: Streams,
}

/// The cap the variant [`NodeVariant::CapStreamsSent`] puts on streams sent: one at a
/// time, which is what `SharedSnapshotDir` made of a leader's streams in Phase 2 and
/// what D-043 decided against.
const BUGGY_SEND_CAP: usize = 1;

impl Snapshots {
    /// A task on node `me`, staging under `engine_dir`, assembling at most `cap`
    /// streams at once.
    ///
    /// `me` is the node's own id: the staging name a follower assembles under carries
    /// the *sender*, so the send half can only name the directory its followers stage
    /// under if it knows who it is.
    ///
    /// `cap` is Q14's per-node cap on what is assembled at once. Nothing in the design
    /// documents fixes a default: the re-seed shape sets it to two, below its four
    /// ranges, on purpose, and D-066 leaves the quorum scenario's to the owner. The
    /// recommendation this slice records is that a scenario which is not about the cap
    /// sets it at or above the node's range count **plus the senders a range may have
    /// at once** — a leader and the stale leader it replaced are two assemblies of one
    /// range, by the same decision that keys staging by sender — so no stream waits by
    /// accident. A cap equal to the range count alone starves a range as soon as any
    /// range has two senders.
    ///
    /// It is one cap, on assemblies. `SHARD.md:2231` and `SHARD.md:3035` say "caps",
    /// received *and* assembled; nothing here receives a chunk without assembling it,
    /// so the two are one number in this module, and a separate bound on streams a
    /// node lets in before it assembles them belongs with the sockets the wiring slice
    /// holds.
    // PROPOSED(D-075): the receive cap is a node setting with no default; a scenario
    // not about the cap sets it at or above its range count plus the concurrent
    // senders any of its ranges may have. One cap, on assemblies.
    #[must_use]
    pub fn new(
        engine_dir: impl Into<PathBuf>,
        me: ServerId,
        cap: usize,
        variants: NodeVariants,
    ) -> Self {
        Self::with_cores(
            engine_dir,
            me,
            cap,
            variants,
            ananke_raft::core::Variants::default(),
        )
    }

    /// As [`Snapshots::new`], with the cores' variants too: the two Phase 2 bits this
    /// planner reads are `SharedSnapshotDir`'s (PROPOSED D-086). Every existing caller
    /// and every test of this module uses [`Snapshots::new`], whose cores are correct,
    /// so nothing about the node's own variants moves.
    // PROPOSED(D-086): the planner reads Phase 2's `SharedSnapshotDir` by its own bit.
    #[must_use]
    pub fn with_cores(
        engine_dir: impl Into<PathBuf>,
        me: ServerId,
        cap: usize,
        variants: NodeVariants,
        cores: ananke_raft::core::Variants,
    ) -> Self {
        Self {
            engine_dir: engine_dir.into(),
            me,
            cap,
            variants,
            cores,
            hosted: BTreeMap::new(),
            sending: BTreeMap::new(),
            receiving: BTreeMap::new(),
            waiting: VecDeque::new(),
            passed_on: None,
            installed: BTreeMap::new(),
            meters: Streams::default(),
        }
    }

    /// Tells the task which key intervals a range it hosts lives in: its Raft state
    /// and its user keys (D-066). An install of that range switches exactly these.
    ///
    /// # Panics
    ///
    /// If the spans are not sorted and disjoint, which `Engine::install_spans` refuses
    /// (`SpansOverlap`, D-068), or if there are no spans at all, which it refuses the
    /// same way: `EmptySpan` is "the set is empty **or** any span in it holds no key"
    /// (engine.rs:1799; D-068), and only the second half of that was asserted here. A
    /// caller that hands over overlapping spans, or none, has lost track of what the
    /// range holds, which is a bug here and not a refusal to discover at the switch —
    /// and a range registered with no spans is refused at *every* switch, which is the
    /// permanent refusal this panic exists to prevent.
    pub fn host(&mut self, range: RangeId, spans: Vec<KeyRange<Bytes>>) {
        assert!(
            !spans.is_empty(),
            "{range} is hosted with no spans: every install of it would be refused"
        );
        assert!(
            spans.windows(2).all(|w| w[0].end <= w[1].start),
            "{range}'s spans are not sorted and disjoint"
        );
        assert!(
            spans.iter().all(|s| s.start < s.end),
            "{range} has an empty span"
        );
        self.hosted.insert(range, spans);
    }

    /// The spans the plan hosts `range` at, which an install of it copies at its stream's
    /// last chunk.
    // D-128: what a test of the install's re-host reads.
    #[must_use]
    pub fn hosted_at(&self, range: RangeId) -> Option<&[KeyRange<Bytes>]> {
        self.hosted.get(&range).map(Vec::as_slice)
    }

    pub(crate) fn forget(&mut self, range: RangeId) {
        self.hosted.remove(&range);
        self.sending.retain(|&(r, _), _| r != range);
        self.receiving.retain(|&(r, _), _| r != range);
        self.waiting.retain(|&(r, _)| r != range);
    }

    /// Counts a frame the task dropped for want of a route ([`Streams::unrouted`]).
    // D-180
    pub fn count_unrouted(&mut self) {
        self.meters.unrouted += 1;
    }

    /// What the task is carrying.
    #[must_use]
    pub fn meters(&self) -> Streams {
        Streams {
            sending: self.sending.len(),
            receiving: self.receiving.len(),
            waiting: self.waiting.len(),
            ..self.meters
        }
    }

    /// The staging directory one (range, sender) assembles into.
    #[must_use]
    pub fn staging(&self, range: RangeId, from: ServerId) -> PathBuf {
        if self.variants.contains(NodeVariant::SharedStagingDir) {
            // The variant: today's one staging directory per engine directory
            // (snapshot.rs:96-101). Two assemblies then write over each other's files.
            return self.engine_dir.join("staging");
        }
        if self.variants.contains(NodeVariant::StagingByRangeAlone) {
            // The variant: keyed by range alone, the literal reading of §11 raft 14.
            // The two senders of one range — a leader and the stale leader it replaced
            // — then stage into one directory, each holding an assembly of its own.
            return self.engine_dir.join(format!("staging-{range}"));
        }
        self.engine_dir.join(staging_name(range, from))
    }

    /// The version directory a range's take at `index` writes.
    #[must_use]
    pub fn version(&self, range: RangeId, index: Index, take: u64) -> PathBuf {
        version_dir(
            &self.engine_dir,
            range,
            index,
            take,
            self.variants,
            self.cores,
        )
    }

    /// What a sweep of `range` deletes, given every name in the engine directory and
    /// the (index, take) pairs to keep. Those are the version that `range`'s own snapshot
    /// record names and, while that record is a take's, the ones from the take that the sweep
    /// runs behind, or from an install after that take (D-217). They are also the versions that
    /// the range's streams read and that a wait of its will read (D-043, D-110).
    ///
    /// A range sweeps its own versions and nothing else. Today's sweep deletes every
    /// unpinned version directory (snapshot.rs:193-228), which on a node is every
    /// other range's checkpoints as well as its own debris.
    #[must_use]
    pub fn sweep(
        &self,
        names: &[String],
        range: RangeId,
        keep: &BTreeSet<(Index, u64)>,
    ) -> Vec<String> {
        let across = self.variants.contains(NodeVariant::SweepAcrossRanges);
        names
            .iter()
            .filter(|name| {
                let Some((owner, index, take)) = parse_version(name) else {
                    return false;
                };
                if !across && owner != range {
                    return false;
                }
                // A pinned version of *this* range is kept. Under the variant a pinned
                // version of another range is not: its pairs are not in this record.
                !(owner == range && keep.contains(&(index, take)))
            })
            .cloned()
            .collect()
    }

    /// Starts a stream of `range`'s snapshot to `to`.
    ///
    /// There is no per-node cap on streams sent, so a leader feeds every designated
    /// follower of a range at once (Q14, D-043); a stream already running to that
    /// (range, follower) at another identity is replaced, which is the leader having
    /// moved on.
    ///
    /// # Panics
    ///
    /// If the range is not one this node hosts. A leader of a range is a replica of
    /// it, so the range being streamed is the node's own claim and not a peer's: the
    /// node fails here, where it lost track of the range. The *receive* half answers
    /// the same mistake with [`Landing::NotHosted`], because there the range is a
    /// peer's word.
    pub fn stream(&mut self, range: RangeId, to: ServerId, at: Identity) -> Started {
        assert!(
            self.hosted.contains_key(&range),
            "{range} is streamed to {to} but is not hosted here"
        );
        // The node's own `CapStreamsSent` (D-075) and Phase 2's `SharedSnapshotDir`
        // meet here: D-043's rule is one rule, and the half of the Phase 2 variant
        // that is about streams — "one snapshot stream at a time, every other
        // designated follower queued behind it" (core.rs:100-112) — *is* this cap.
        // Both bits are read because each is asserted on its own: the node's variant
        // by D-083's deterministic checks, Phase 2's under `Fault::RetakeUnderStream`
        // at its Phase 2 tier (PROPOSED D-086).
        if (self.variants.contains(NodeVariant::CapStreamsSent)
            || self
                .cores
                .contains(ananke_raft::core::Variant::SharedSnapshotDir))
            && self.sending.len() >= BUGGY_SEND_CAP
            && !self.sending.contains_key(&(range, to))
        {
            // The variant: a per-node cap on streams sent, so a leader feeds its
            // followers one at a time and the rest wait on the slowest (D-043).
            return Started::Waiting;
        }
        self.sending.insert((range, to), Sending { at });
        Started::Streaming {
            staging: self.staging_sent(range),
        }
    }

    /// The name a follower of `range` stages this node's stream under.
    ///
    /// The follower keys its staging directory by the *sender*, and the sender is this
    /// node: `staging_name(range, self.me)`, never the follower's id. One name serves
    /// every follower of the range, and a name built from a follower's would name a
    /// path that exists on no node.
    #[must_use]
    pub fn staging_sent(&self, range: RangeId) -> String {
        staging_name(range, self.me)
    }

    /// Whether a stream to this (range, follower) is running at this identity, of this
    /// take or of another: a stream stays with the take it opened (D-043), and a newer take
    /// at its index is no reason for a second stream beside it (PROPOSED D-086, D-226).
    #[must_use]
    pub fn is_streaming(&self, range: RangeId, to: ServerId, at: Identity) -> bool {
        self.sending.get(&(range, to)).is_some_and(|running| {
            let take = at.take;
            Identity { take, ..running.at } == at
        })
    }

    /// Ends the stream to this (range, follower).
    pub fn sent(&mut self, range: RangeId, to: ServerId) {
        self.sending.remove(&(range, to));
    }

    /// Puts one chunk of a running stream on the wire: a frame of its own, on the
    /// task's own socket handle (Q41).
    ///
    /// # Errors
    ///
    /// [`Oversized`] when the chunk does not fit a frame at all, which the outbox
    /// refuses the same way: nothing splits a message across frames.
    ///
    /// # Panics
    ///
    /// If no stream to this (range, follower) is running — a chunk framed for a
    /// follower nothing is being streamed to is the send half's two ends having come
    /// apart — or if the chunk carries no bytes, which is the caller's own checkpoint
    /// file, not anything a peer sent. An empty chunk is not an oversized one, and is
    /// not reported as one; `Builder::push` refuses it too (frame.rs:134-137).
    pub fn route(
        &mut self,
        range: RangeId,
        to: ServerId,
        chunk: &[u8],
        largest: usize,
    ) -> Result<Route, Oversized> {
        assert!(
            self.sending.contains_key(&(range, to)),
            "a chunk of {range} routed to {to}, which no stream is running to"
        );
        assert!(
            !chunk.is_empty(),
            "a chunk of {range} for {to} carries no bytes"
        );
        if encoded_len(chunk.len()) > largest {
            return Err(Oversized {
                to,
                range,
                len: chunk.len(),
            });
        }
        self.meters.chunks += 1;
        if self.variants.contains(NodeVariant::ChunksInBatchFrames) {
            // The variant: the chunk goes through the per-peer outbox, where it is cut
            // into a frame with whatever else is queued for that peer — so a 256 KiB
            // chunk spends the frame a round's heartbeats needed (Q41, §10).
            return Ok(Route::Outbox);
        }
        let mut builder = Builder::new(largest);
        builder.push(range, chunk);
        self.meters.frames += 1;
        Ok(Route::OwnFrame(builder.finish()))
    }

    /// Takes one chunk off the wire for `range` from `from`.
    ///
    /// `done` is the stream's last chunk, which asks for the install — unless this
    /// same chunk restarted the assembly, in which case there is nothing to install:
    /// the directory has just been started over, and what the node has is one chunk of
    /// a stream whose earlier bytes it never saw. That stream is restarted from its
    /// first byte (RAFT.md:203-207) and completes on the next pass.
    ///
    /// A chunk naming a range this node does not host is answered
    /// [`NotHosted`](Landing::NotHosted) before anything is admitted: it takes no slot
    /// and disturbs no assembly. A chunk resending the last chunk of a stream this
    /// assembly already completed is answered [`Installed`](Landing::Installed) and
    /// installs nothing a second time.
    ///
    /// `when` is what tells whether a stream that has no slot, and finds every one taken, gets
    /// the slot of one that stands still (D-238).
    ///
    /// # Panics
    ///
    /// If `range` completes a stream but was never [`host`](Self::host)ed, which the
    /// refusal above makes unreachable on the correct node and which
    /// [`NodeVariant::AdmitsAnUnhostedRange`] is the way to reach. The install
    /// switches exactly the range's spans, and a node that cannot say what a range
    /// holds has lost track of it: it fails here rather than switching an empty span
    /// set the engine refuses (`EmptySpan`, D-068).
    pub fn on_chunk(
        &mut self,
        range: RangeId,
        from: ServerId,
        at: Identity,
        bytes: usize,
        done: bool,
        when: &Moment<'_>,
    ) -> Landing {
        if !self.hosted.contains_key(&range)
            && !self.variants.contains(NodeVariant::AdmitsAnUnhostedRange)
        {
            // Refused before anything is admitted, so a range this node does not host
            // takes no slot from one it does: `range` is a peer's word, and a peer
            // that has not learned the range moved (Q33) would otherwise starve every
            // hosted range on the node under the cap.
            self.meters.unhosted += 1;
            return Landing::NotHosted;
        }
        let key = self.key(range, from);
        if !self.receiving.contains_key(&key) && !self.admit(key, at, when) {
            let ahead = self
                .waiting
                .iter()
                .position(|w| *w == key)
                .expect("admit queues every key it refuses");
            return Landing::Waiting { ahead };
        }
        let dir = self.staging(key.0, key.1);
        // The variant: the resent last chunk of a stream already installed installs
        // again, from a staging directory the first switch may have consumed.
        let installs_duplicates = self
            .variants
            .contains(NodeVariant::InstallsADuplicateLastChunk);
        let variants = self.variants;
        let assembly = self.receiving.get_mut(&key).expect("admitted");
        assembly.term = Some(at.term);
        let fresh = assembly.at.is_none();
        let restarted =
            !fresh && (assembly.from != Some(from) || !goes_on(assembly.at, Some(at), variants));
        if !restarted && goes_on(assembly.complete, Some(at), variants) && !installs_duplicates {
            // This stream's last chunk again, resent because its answer was lost
            // (RAFT.md:200-202). Nothing is staged and nothing is installed twice;
            // the node answers what it answered the first time.
            self.meters.duplicates += 1;
            return Landing::Installed { at };
        }
        // An assembly abandoned for a chunk that is not its sender's: the count the
        // check reads. On the correct node it never happens, because the key the
        // assembly is under already carries the sender.
        let abandoned = restarted && assembly.from != Some(from);
        // The variant: the chunk that restarts an assembly is kept and the stream
        // completes on it, so the node installs a directory still holding the
        // abandoned stream's files and is never told to start it over
        // (RAFT.md:203-207).
        let completes_a_restart =
            restarted && done && self.variants.contains(NodeVariant::CompleteOnRestart);
        if restarted && !completes_a_restart {
            // The staging directory starts over and keeps nothing, this chunk
            // included: the sender is asked for the stream from its first byte, and
            // the assembly is as it was before any chunk landed. Keeping the chunk
            // would need its offset, which nothing here carries.
            assembly.start_over();
        } else {
            assembly.staged = if restarted {
                bytes
            } else {
                assembly.staged + bytes
            };
            assembly.from = Some(from);
            assembly.at = Some(at);
            if done {
                // Remembered until the node finishes this assembly, so the resend of
                // a last chunk whose answer was lost is answered, not installed.
                assembly.complete = Some(at);
            }
        }
        let staged = assembly.staged;
        if abandoned {
            self.meters.abandoned += 1;
        }
        if restarted {
            self.meters.restarts += 1;
            if !completes_a_restart {
                return Landing::Restarted { dir, staged };
            }
        }
        if done {
            let mut spans = self.hosted.get(&range).cloned().unwrap_or_else(|| {
                panic!("{range} completed a stream from {from} but is not hosted here")
            });
            if self.variants.contains(NodeVariant::InstallWrongRangesSpans) {
                // The variant: the install carries the node's first hosted range's
                // spans instead of the completed range's, which on a node whose ranges
                // are a `BTreeMap` is its lowest range id. `Engine::install_spans`
                // removes every key of the spans it is given (D-068), so a switch that
                // replaced this copy would delete r1's Raft state and user keys while r1
                // is running. The correct switch does not read it (`Install::spans`).
                spans = self.hosted.values().next().cloned().expect("hosted");
            }
            self.meters.installs += 1;
            *self.installed.entry(self.engine_dir.clone()).or_default() += 1;
            return Landing::Complete(Box::new(Install {
                range,
                from,
                at,
                source: dir,
                spans,
                // D-066: the switch is made only with the range's repair carried in
                // it. The variant makes it as the stream's last chunk arrives.
                repair_in_switch: !self.variants.contains(NodeVariant::InstallWithoutRepair),
                // A live install ends no incarnation and reopens no engine.
                reopens_engine: false,
                // `RaftAdopted` is the fresh directory's, never an install's.
                adopted: self.variants.contains(NodeVariant::AdoptedOnRangeInstall),
            }));
        }
        Landing::Staged { dir, staged }
    }

    /// Whether the next chunk of (range, `from`) begins an assembly: this task has staged
    /// nothing of the stream. What lies in [`staging`](Self::staging) then is of a stream that
    /// the task no longer holds, and nobody can say of which: a restart of the node forgets the
    /// streams and leaves their files. So the node empties the directory before it stages the
    /// chunk, unless it knows that nothing lies there.
    // D-226: an assembly begins with an empty directory.
    #[must_use]
    pub fn begins(&self, range: RangeId, from: ServerId) -> bool {
        self.receiving
            .get(&self.key(range, from))
            .is_none_or(|assembly| assembly.at.is_none())
    }

    /// Puts the assembly of (range, `from`) back to where no chunk has landed, in the slot
    /// that it has: the chunk that was to begin it, or its stream's last one, was not staged.
    // D-226: an assembly begins with an empty directory.
    // D-238: and a stream whose last chunk could not be written is not complete (#393).
    pub(crate) fn not_begun(&mut self, range: RangeId, from: ServerId) {
        let key = self.key(range, from);
        if let Some(assembly) = self.receiving.get_mut(&key) {
            assembly.start_over();
        }
    }

    /// Whether the complete stream of (range, `from`) waits for the range's replica here to apply a
    /// split of its own log. For as long as it does its slot is like any other whose stream gets no
    /// further.
    // D-262
    pub(crate) fn split_first(&mut self, range: RangeId, from: ServerId, waits: bool) {
        let key = self.key(range, from);
        if let Some(assembly) = self.receiving.get_mut(&key) {
            assembly.split_first = waits;
        }
    }

    /// Notes that the assembly of (range, `from`) holds `held` bytes of its snapshot at `now`,
    /// once its chunk is written.
    ///
    /// Its stream gets further when that is more than its slot has ever held of the snapshot. A
    /// chunk that repeats what is there is no step on, and neither is the first one of a stream:
    /// a sender sends it without having heard anything. One whose address does not lead back
    /// hears no answer, gives its stream up and begins it again for as long as it leads, and may
    /// have a newer snapshot each time.
    // D-238: a slot whose stream stands still goes to one that asks.
    pub fn holds(&mut self, range: RangeId, from: ServerId, held: u64, now: Instant) {
        let key = self.key(range, from);
        let Some(assembly) = self.receiving.get_mut(&key) else {
            return;
        };
        if !goes_on(assembly.of, assembly.at, self.variants) {
            assembly.of = assembly.at;
            assembly.furthest = held;
        } else if held > assembly.furthest {
            assembly.furthest = held;
            assembly.further_at = Some(now);
        }
    }

    /// Takes the time that the node's task spent on an install off every slot's: no stream could
    /// get further meanwhile, since the task takes in nothing else.
    // D-238: a slot whose stream stands still goes to one that asks.
    pub fn held_up(&mut self, spent: Duration) {
        for assembly in self.receiving.values_mut() {
            assembly.further_at = assembly.further_at.map(|at| at + spent);
        }
    }

    /// The stream whose slot went to another one, if that has happened since this was last
    /// asked: what the task traces.
    // D-238: a slot whose stream stands still goes to one that asks.
    pub fn passed_on(&mut self) -> Option<(RangeId, ServerId)> {
        self.passed_on.take()
    }

    /// Ends the assembly for this (range, sender) — its install switched, or its
    /// stream gave up — and frees its slot under the receive cap.
    ///
    /// It also forgets the identity this (range, sender) last completed, so the node
    /// must not finish a completed assembly until it has answered the sender: a last
    /// chunk resent before the answer is [`Landing::Installed`], one resent after the
    /// assembly is finished is a stream of its own again (RAFT.md:200-202, 218-220).
    ///
    /// Returns the (range, sender) at the head of the queue, as a hint for the node's
    /// trace: the slot is *not* reserved for it. A waiter is admitted when its own
    /// next chunk arrives ([`on_chunk`](Self::on_chunk)), because a reservation would
    /// be held for a sender that may never send again — a waiter's leader can change
    /// while it waits. That is [`NodeVariant::SlotReservedForWaiter`].
    // PROPOSED(D-075): a freed slot is granted to the first waiter that asks for it,
    // not reserved for the head of the queue, so a departed sender costs nothing.
    pub fn finish(&mut self, range: RangeId, from: ServerId) -> Option<(RangeId, ServerId)> {
        let key = self.key(range, from);
        if self.receiving.remove(&key).is_none() {
            self.waiting.retain(|w| *w != key);
            return None;
        }
        if self.variants.contains(NodeVariant::SlotReservedForWaiter) {
            // The variant: the freed slot is reserved for the head of the queue, held
            // by that (range, sender) until it finishes — which a sender replaced as
            // leader never does, so the node's slots fill with reservations for
            // senders that are gone and it re-seeds nothing more.
            let next = self.waiting.pop_front()?;
            self.receiving.insert(next, Assembly::default());
            return Some(next);
        }
        self.waiting.front().copied()
    }

    /// The node taking a fresh directory as its store after a whole-node refusal: the
    /// one `RaftAdopted` on the node (D-066, Q15).
    ///
    /// The assemblies, the waiters and the streams being sent are dropped with the
    /// refused store: they named directories under it, and a stream that was feeding
    /// this node starts again against the fresh one.
    ///
    /// # Panics
    ///
    /// If a range has already installed into the directory being adopted. The event is
    /// traced when the fresh engine is opened and *before* any range installs into it,
    /// so a directory that has taken an install is not the one this event describes.
    // PROPOSED(D-075): adopting a fresh directory drops what the refused one was
    // assembling and sending, rather than carrying it across the switch.
    pub fn adopt_fresh(&mut self, dir: impl Into<PathBuf>) -> Adopted {
        let dir = dir.into();
        let ranges_installed = self.installed.get(&dir).copied().unwrap_or_default();
        assert_eq!(
            ranges_installed,
            0,
            "{} has taken {ranges_installed} install(s): a fresh directory is adopted \
             before any range installs into it",
            dir.display()
        );
        self.meters.adoptions += 1;
        self.engine_dir = dir;
        self.receiving.clear();
        self.waiting.clear();
        self.sending.clear();
        Adopted {
            dir: self.engine_dir.clone(),
            ranges_installed,
        }
    }

    /// The key an arriving chunk is assembled under.
    fn key(&self, range: RangeId, from: ServerId) -> (RangeId, ServerId) {
        if self.variants.contains(NodeVariant::OneAssemblyPerNode) {
            // The variant: one assembly for the whole node, as the one-group snapshot
            // task holds one stream (snapshot.rs:1018-1027; node.rs:1430). Every range
            // and every sender share it, so each chunk abandons the last one's work.
            return (RangeId(0), ServerId(0));
        }
        (range, from)
    }

    /// Admits a (range, sender) under the cap, or queues it. `true` when it now has an
    /// assembly.
    ///
    /// A free slot goes to whichever (range, sender) asks for it — a waiter's next
    /// chunk, or an arrival's first — and the key it admits leaves the queue. Asking is
    /// the only evidence that a waiter is still there: the one at the head of the queue
    /// may be a leader that was replaced while it waited, and a slot held for that one
    /// would never be used again. The queue keeps the order the waiters asked in, which
    /// is what `ahead` reports and what [`finish`](Self::finish) hints at, but it is an
    /// order among streams that are still asking, not a reservation.
    ///
    /// Where every slot is taken, two kinds of them are given up to the stream that asks:
    /// that of a leader which the asker's own range has superseded, and after it that of a
    /// stream which has stood still for too long ([`stands_still`](Self::stands_still)).
    fn admit(&mut self, key: (RangeId, ServerId), at: Identity, when: &Moment<'_>) -> bool {
        if self.receiving.len() < self.cap {
            self.waiting.retain(|w| *w != key);
            self.receiving.insert(key, Assembly::given(when.now));
            return true;
        }
        // The one supersession this module can prove on its own: a chunk of *this*
        // range at a term above the one an assembly of this range holds is that
        // range's own Raft saying the assembly's sender no longer leads it, and a
        // stream from a superseded leader can never be installed — the receiver's raft
        // refuses an `InstallSnapshot` below its term. The stale assembly gives up its
        // slot rather than holding it until a `finish` that may never come.
        // A sender superseded on *another* range is not something a chunk proves. If it
        // is gone its stream stands still, and that is what gives up its slot (D-238).
        // PROPOSED(D-075): a full cap displaces an assembly of the same range at a
        // lower term.
        let stale = if self
            .variants
            .contains(NodeVariant::AssemblyHeldForDepartedSender)
        {
            None
        } else {
            self.superseded(key, at)
        };
        if let Some(stale) = stale {
            self.receiving.remove(&stale);
            self.waiting.retain(|w| *w != key);
            self.receiving.insert(key, Assembly::given(when.now));
            self.meters.displaced += 1;
            return true;
        }
        // D-238: a slot whose stream stands still goes to one that asks.
        if let Some(still) = self.stands_still(when) {
            self.receiving.remove(&still);
            self.waiting.retain(|w| *w != key);
            self.receiving.insert(key, Assembly::given(when.now));
            self.meters.passed_on += 1;
            self.passed_on = Some(still);
            return true;
        }
        if !self.waiting.contains(&key) {
            self.waiting.push_back(key);
        }
        false
    }

    /// Of the slots whose stream has got no further for longer than it may, the one that has
    /// stood still longest.
    ///
    /// It tells nothing of whether chunks come: a stream can be heard all the time and stand
    /// still ([`holds`](Self::holds)). Two kinds of slot are kept however long ago their stream
    /// got further. A stream that is complete has nothing more to send, and its install waits
    /// for the range or is being made. Where it waits for a split instead, nobody can say for how
    /// long, and its slot is not kept (D-262). And a chunk that waits in the node's own queue may
    /// be a step on, which the node was too busy to take.
    // D-238: a slot whose stream stands still goes to one that asks.
    fn stands_still(&self, when: &Moment<'_>) -> Option<(RangeId, ServerId)> {
        if self.variants.contains(NodeVariant::StuckSlotIsKept) {
            return None;
        }
        self.receiving
            .iter()
            .filter(|(_, assembly)| assembly.complete.is_none() || assembly.split_first)
            .filter_map(|(key, assembly)| Some((assembly.further_at?, *key)))
            .filter(|&(since, (range, from))| {
                when.now.duration_since(since) > when.patience && !(when.waits)(range, from)
            })
            .min()
            .map(|(_, key)| key)
    }

    /// The assembly of `key`'s range whose identity a chunk at `at` supersedes: one
    /// held by another sender at a strictly lower term. `None` when there is no such
    /// assembly, which is every case where the cap is doing its job.
    ///
    /// An assembly that started over has nothing staged and holds its slot all the same, so
    /// the term is the slot's. The node of before asked what was staged: such a slot gave way
    /// to nobody, and a leader that was gone held it for good.
    // D-226: a slot remembers the term of its leader.
    fn superseded(&self, key: (RangeId, ServerId), at: Identity) -> Option<(RangeId, ServerId)> {
        let as_before = self.variants.contains(NodeVariant::StreamOfNoTake);
        self.receiving
            .iter()
            .find(|((range, from), assembly)| {
                let term = if as_before {
                    assembly.at.map(|staged| staged.term)
                } else {
                    assembly.term
                };
                *range == key.0 && *from != key.1 && term.is_some_and(|held| held < at.term)
            })
            .map(|(held, _)| *held)
    }
}

/// Whether `at` is of the stream that `held` is of. A stream goes on in a later office of its
/// sender, and before D-270 it did not.
// D-270: a stream outlives the office that opened it.
fn goes_on(held: Option<Identity>, at: Option<Identity>, variants: NodeVariants) -> bool {
    match (held, at) {
        (Some(held), Some(at)) if !variants.contains(NodeVariant::StreamOfOneOffice) => {
            held.names(&at)
        }
        _ => held == at,
    }
}

impl fmt::Debug for Snapshots {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshots")
            .field("engine_dir", &self.engine_dir)
            .field("cap", &self.cap)
            .field("variants", &self.variants)
            .field("sending", &self.sending.len())
            .field("receiving", &self.receiving.len())
            .field("waiting", &self.waiting.len())
            .finish()
    }
}

/// One moment for tests that are not about time: no slot is old in it.
// D-238
#[cfg(test)]
pub(crate) const ONCE: Moment<'static> = Moment {
    now: Instant::from_nanos(0),
    patience: Duration::ZERO,
    waits: &|_, _| false,
};

#[cfg(test)]
mod tests {
    use ananke_env::MAX_FRAME_LEN;
    use std::path::Path;

    use super::*;

    const R1: RangeId = RangeId(1);
    const R2: RangeId = RangeId(2);
    const S1: ServerId = ServerId(1);
    const S2: ServerId = ServerId(2);
    const S3: ServerId = ServerId(3);

    const AT: Identity = Identity {
        term: 4,
        last_index: 9,
        last_term: 3,
        take: 0,
    };
    const LATER: Identity = Identity {
        term: 5,
        last_index: 12,
        last_term: 5,
        take: 0,
    };

    /// The node these checks run on: not one of the peers it streams to or from, so a
    /// name built from the node's own id is never a follower's by accident.
    const ME: ServerId = ServerId(9);

    fn task(variants: NodeVariants) -> Snapshots {
        let mut task = Snapshots::new("/n1", ME, 4, variants);
        for range in [R1, R2] {
            task.host(range, spans(range));
        }
        task
    }

    /// A range's two intervals: its Raft state under tenant 0, its user keys under
    /// tenant 2 (D-066).
    fn spans(range: RangeId) -> Vec<KeyRange<Bytes>> {
        let raft = |g: u64| Bytes::copy_from_slice(&[0u64.to_be_bytes(), g.to_be_bytes()].concat());
        let user = |g: u64| Bytes::copy_from_slice(&[2u64.to_be_bytes(), g.to_be_bytes()].concat());
        let g = range.get();
        vec![raft(g)..raft(g + 1), user(g)..user(g + 1)]
    }

    fn correct() -> Snapshots {
        task(NodeVariants::correct())
    }

    fn buggy(variant: NodeVariant) -> Snapshots {
        task(NodeVariants::correct().with(variant))
    }

    /// The receiver's side of one whole stream.
    fn receive(task: &mut Snapshots, range: RangeId, from: ServerId, at: Identity) -> Landing {
        task.on_chunk(range, from, at, 1_024, false, &ONCE)
    }

    #[test]
    fn a_version_directorys_name_carries_its_range_and_parses_back() {
        assert_eq!(version_name(R1, 9, 2), "snap-r1-9-2");
        assert_eq!(parse_version("snap-r1-9-2"), Some((R1, 9, 2)));
        assert_eq!(staging_name(R2, S3), "staging-r2-s3");
        assert!(stages(&staging_name(R2, S3), R2) && stages("staging-r2", R2));
        assert!(!stages("staging-r21-s3", R2) && !stages("staging-r1-s2", R2));
        // The one-group layout belongs to no range, so no range's sweep proposes it.
        assert_eq!(parse_version("snap-9-2"), None);
        assert_eq!(parse_version("snap-9"), None);
        assert_eq!(parse_version("staging-r1-s2"), None);
    }

    #[test]
    fn two_ranges_takes_at_one_index_do_not_collide() {
        let correct = correct();
        assert_ne!(correct.version(R1, 9, 0), correct.version(R2, 9, 0));

        let buggy = buggy(NodeVariant::VersionDirWithoutRange);
        assert_eq!(
            buggy.version(R1, 9, 0),
            buggy.version(R2, 9, 0),
            "the variant is meant to name a version by index and take alone"
        );
    }

    #[test]
    fn a_ranges_sweep_leaves_every_other_ranges_versions() {
        // Two takes at index 11, which D-043 makes two directories: the record pins
        // take 1, and a stream that opened take 0 has ended. The take is half the pin —
        // a sweep that read the index alone would delete the take a stream is reading.
        let names: Vec<String> = [
            version_name(R1, 9, 0),  // R1's, unpinned: debris R1 sweeps
            version_name(R1, 11, 0), // R1's other take at the pinned index: debris too
            version_name(R1, 11, 1), // R1's, pinned: kept
            version_name(R2, 9, 0),  // R2's, and R2's record is not R1's
            version_name(R2, 11, 1),
            "staging-r2-s1".to_owned(),
        ]
        .into_iter()
        .collect();
        let keep: BTreeSet<(Index, u64)> = [(11, 1)].into_iter().collect();

        let swept = correct().sweep(&names, R1, &keep);
        assert_eq!(
            swept,
            vec![version_name(R1, 9, 0), version_name(R1, 11, 0)],
            "the take the record does not name is debris at the pinned index too"
        );
        assert!(
            !swept.contains(&version_name(R1, 11, 1)),
            "the pinned take is kept: {swept:?}"
        );

        let swept = buggy(NodeVariant::SweepAcrossRanges).sweep(&names, R1, &keep);
        assert!(
            swept.contains(&version_name(R2, 11, 1)),
            "the variant is meant to sweep other ranges' versions: {swept:?}"
        );
    }

    #[test]
    fn two_ranges_assemble_into_directories_of_their_own() {
        let mut correct = correct();
        let one = receive(&mut correct, R1, S2, AT);
        let two = receive(&mut correct, R2, S2, AT);
        let (Landing::Staged { dir: first, .. }, Landing::Staged { dir: second, .. }) =
            (&one, &two)
        else {
            panic!("both chunks stage: {one:?}, {two:?}");
        };
        assert_ne!(first, second);
        assert_eq!(correct.meters().receiving, 2);
        assert_eq!(correct.meters().abandoned, 0);

        let mut buggy = buggy(NodeVariant::SharedStagingDir);
        let one = receive(&mut buggy, R1, S2, AT);
        let two = receive(&mut buggy, R2, S2, AT);
        let (Landing::Staged { dir: first, .. }, Landing::Staged { dir: second, .. }) =
            (&one, &two)
        else {
            panic!("both chunks stage: {one:?}, {two:?}");
        };
        assert_eq!(
            first, second,
            "the variant is meant to stage both ranges in one directory"
        );
    }

    #[test]
    fn a_chunk_of_another_stream_never_abandons_an_assembly() {
        // Two senders of one range and a third of another, interleaved: on the correct
        // node each keeps its own assembly and its own staged bytes.
        let mut correct = correct();
        for from in [S1, S2] {
            receive(&mut correct, R1, from, AT);
        }
        receive(&mut correct, R2, S1, AT);
        let again = correct.on_chunk(R1, S1, AT, 512, false, &ONCE);
        assert!(
            matches!(again, Landing::Staged { staged: 1_536, .. }),
            "S1's assembly kept its bytes: {again:?}"
        );
        assert_eq!(correct.meters().abandoned, 0);
        assert_eq!(correct.meters().receiving, 3);

        let mut buggy = buggy(NodeVariant::OneAssemblyPerNode);
        for from in [S1, S2] {
            receive(&mut buggy, R1, from, AT);
        }
        receive(&mut buggy, R2, S1, AT);
        assert_eq!(
            buggy.meters().receiving,
            1,
            "the variant is meant to keep one assembly for the whole node"
        );
        assert!(
            buggy.meters().abandoned > 0,
            "the variant is meant to abandon an assembly for a chunk that is not its own"
        );
    }

    #[test]
    fn a_senders_own_restart_starts_its_directory_over_and_no_others() {
        let mut task = correct();
        receive(&mut task, R1, S1, AT);
        receive(&mut task, R2, S1, AT);
        let landing = task.on_chunk(R1, S1, LATER, 64, false, &ONCE);
        let Landing::Restarted { dir, staged } = &landing else {
            panic!("a new identity restarts the assembly: {landing:?}");
        };
        assert_eq!(dir, &task.staging(R1, S1));
        assert_eq!(
            *staged, 0,
            "the directory starts over: the restarting chunk is not kept either, \
             because nothing here carries its offset"
        );
        // And the sender's next chunk is the new stream's first byte: the count the
        // receiver acknowledges starts from this chunk, not from the old stream's.
        let landing = task.on_chunk(R1, S1, LATER, 64, false, &ONCE);
        assert_eq!(
            landing,
            Landing::Staged {
                dir: task.staging(R1, S1),
                staged: 64
            },
            "the new stream's bytes are its own: {landing:?}"
        );
        // R2's assembly is untouched: its next chunk adds to what it had.
        let landing = task.on_chunk(R2, S1, AT, 8, false, &ONCE);
        assert!(
            matches!(landing, Landing::Staged { staged: 1_032, .. }),
            "R2 kept its bytes: {landing:?}"
        );
        assert_eq!(task.meters().abandoned, 0);
        assert_eq!(task.meters().restarts, 1);
    }

    #[test]
    fn a_restarted_stream_is_never_installed() {
        // The ordinary small range: a new leader's whole snapshot is one chunk, so the
        // chunk that restarts the assembly is also the stream's last. The directory has
        // just been started over and holds the abandoned stream's files until the node
        // is told so; completing here would install one snapshot's files labelled as
        // another's (RAFT.md:203-207).
        let mut task = correct();
        receive(&mut task, R1, S2, AT);
        let landing = task.on_chunk(R1, S2, LATER, 16, true, &ONCE);
        assert_eq!(
            landing,
            Landing::Restarted {
                dir: task.staging(R1, S2),
                staged: 0
            },
            "a restart is answered with a restart, whatever the chunk's `done` says"
        );
        assert_eq!(task.meters().installs, 0);
        // The sender restarts from its first byte, and that stream completes.
        let landing = task.on_chunk(R1, S2, LATER, 16, true, &ONCE);
        let Landing::Complete(install) = landing else {
            panic!("the restarted stream completes on its own bytes: {landing:?}");
        };
        assert_eq!(install.at, LATER);
        assert_eq!(task.meters().installs, 1);

        let mut buggy = buggy(NodeVariant::CompleteOnRestart);
        receive(&mut buggy, R1, S2, AT);
        let landing = buggy.on_chunk(R1, S2, LATER, 16, true, &ONCE);
        let Landing::Complete(install) = landing else {
            panic!("the variant is meant to install the chunk that restarted it: {landing:?}");
        };
        assert_eq!(
            install.at, LATER,
            "the variant installs {LATER}'s label over {AT}'s staged files"
        );
    }

    #[test]
    fn the_receive_cap_holds_and_a_freed_slot_admits_the_first_waiter() {
        // The re-seed shape's: four ranges, two slots (SHARD.md §12).
        let mut task = Snapshots::new("/n1", ME, 2, NodeVariants::correct());
        for range in [RangeId(1), RangeId(2), RangeId(3), RangeId(4)] {
            task.host(range, spans(range));
        }
        for range in [RangeId(1), RangeId(2)] {
            assert!(matches!(
                task.on_chunk(range, S1, AT, 16, false, &ONCE),
                Landing::Staged { .. }
            ));
        }
        for (range, ahead) in [(RangeId(3), 0), (RangeId(4), 1)] {
            let landing = task.on_chunk(range, S1, AT, 16, false, &ONCE);
            assert_eq!(
                landing,
                Landing::Waiting { ahead },
                "{range} is over the cap and waits"
            );
        }
        assert_eq!(task.meters().receiving, 2);
        assert_eq!(task.meters().waiting, 2);
        // A refused sender that asks again is one waiter, not two: the queue holds a
        // (range, sender) once, and its place in it does not move.
        assert_eq!(
            task.on_chunk(RangeId(3), S1, AT, 16, false, &ONCE),
            Landing::Waiting { ahead: 0 }
        );
        assert_eq!(task.meters().waiting, 2, "a resend queues nothing new");
        // A waiter the node gives up on leaves the queue. `finish` on a (range, sender)
        // holding no assembly frees no slot and hints at nothing, but the queue falls
        // with it — otherwise a stream that stopped inflates `ahead` for every waiter
        // behind it, for ever.
        assert_eq!(
            task.finish(RangeId(4), S1),
            None,
            "a waiter holds no slot to free"
        );
        assert_eq!(task.meters().waiting, 1);
        assert_eq!(
            task.on_chunk(RangeId(4), S1, AT, 16, false, &ONCE),
            Landing::Waiting { ahead: 1 },
            "and when it asks again it queues behind the one still asking"
        );
        assert_eq!(task.meters().waiting, 2);
        // Nothing the waiters sent disturbed the two that were admitted.
        assert!(matches!(
            task.on_chunk(RangeId(1), S1, AT, 16, false, &ONCE),
            Landing::Staged { staged: 32, .. }
        ));
        // A slot frees. It is not reserved: the head of the queue is named as a hint,
        // and takes the slot when its own next chunk arrives.
        assert_eq!(task.finish(RangeId(1), S1), Some((RangeId(3), S1)));
        assert_eq!(
            task.meters().receiving,
            1,
            "the freed slot is free, not reserved"
        );
        assert!(matches!(
            task.on_chunk(RangeId(3), S1, AT, 16, false, &ONCE),
            Landing::Staged { .. }
        ));
        assert_eq!(task.meters().waiting, 1);
        assert_eq!(task.finish(RangeId(2), S1), Some((RangeId(4), S1)));
        assert!(matches!(
            task.on_chunk(RangeId(4), S1, AT, 16, false, &ONCE),
            Landing::Staged { .. }
        ));
        assert_eq!(task.meters().waiting, 0);
        assert_eq!(task.meters().receiving, 2);
    }

    #[test]
    fn a_freed_slot_goes_to_a_stream_still_asking_for_it() {
        // §12's shape again — four ranges, two slots — with the thing this task exists
        // to survive: a leader changes while its range waits. The waiter that asked
        // first is S1's, and S1 is gone, which no time has passed to show. The slot
        // must go to the new leader's stream that is asking for it now, or the node
        // re-seeds nothing more (SHARD.md:571-578).
        let mut task = Snapshots::new("/n1", ME, 2, NodeVariants::correct());
        for range in [RangeId(1), RangeId(2), RangeId(3), RangeId(4)] {
            task.host(range, spans(range));
        }
        for range in [RangeId(1), RangeId(2)] {
            task.on_chunk(range, S1, AT, 16, false, &ONCE);
        }
        for range in [RangeId(3), RangeId(4)] {
            task.on_chunk(range, S1, AT, 16, false, &ONCE);
        }
        assert_eq!(task.meters().waiting, 2);
        // S1 is replaced as the leader of r1 and r2, and both of its streams end here. What
        // the module can prove for itself, a higher term on the *same* range, is
        // `an_assembly_whose_leader_its_range_superseded_gives_up_its_slot`. Its two
        // waiters never send again.
        task.finish(RangeId(1), S1);
        task.finish(RangeId(2), S1);
        assert_eq!(task.meters().receiving, 0);
        let landing = task.on_chunk(RangeId(3), S2, AT, 16, false, &ONCE);
        assert!(
            matches!(landing, Landing::Staged { .. }),
            "R3's new leader takes a free slot: {landing:?}"
        );
        let landing = task.on_chunk(RangeId(4), S2, AT, 16, false, &ONCE);
        assert!(
            matches!(landing, Landing::Staged { .. }),
            "and R4's: {landing:?}"
        );
        assert_eq!(task.meters().receiving, 2);

        // The variant: the freed slot is reserved for the head of the queue, which is
        // a stream of the departed leader's. Both slots are held by senders that will
        // never send again and the node wedges.
        let mut buggy = Snapshots::new(
            "/n1",
            ME,
            2,
            NodeVariants::correct().with(NodeVariant::SlotReservedForWaiter),
        );
        for range in [RangeId(1), RangeId(2), RangeId(3), RangeId(4)] {
            buggy.host(range, spans(range));
        }
        for range in [RangeId(1), RangeId(2), RangeId(3), RangeId(4)] {
            buggy.on_chunk(range, S1, AT, 16, false, &ONCE);
        }
        buggy.finish(RangeId(1), S1);
        buggy.finish(RangeId(2), S1);
        assert_eq!(
            buggy.meters().receiving,
            2,
            "the variant is meant to reserve the freed slots for the waiters"
        );
        assert!(
            matches!(
                buggy.on_chunk(RangeId(3), S2, AT, 16, false, &ONCE),
                Landing::Waiting { .. }
            ),
            "the variant is meant to refuse the new leader for ever"
        );
    }

    #[test]
    fn a_leader_feeds_every_designated_follower_at_once() {
        let mut correct = correct();
        for to in [S1, S2, S3] {
            assert!(matches!(
                correct.stream(R1, to, AT),
                Started::Streaming { .. }
            ));
        }
        // And another range's followers beside them: no per-node cap on sends (Q14).
        assert!(matches!(
            correct.stream(R2, S1, AT),
            Started::Streaming { .. }
        ));
        assert_eq!(correct.meters().sending, 4);
        assert!(correct.is_streaming(R1, S3, AT));
        // And it is only running where one is: not at another identity, not to a
        // follower nothing was started to, and not after the stream ends.
        assert!(!correct.is_streaming(R1, S3, LATER), "another identity");
        // D-226: a stream stays with the take it opened, and a newer take of its snapshot is
        // no reason for a second stream beside it.
        let anew = Identity { take: 1, ..AT };
        assert!(
            correct.is_streaming(R1, S3, anew),
            "the snapshot taken anew"
        );
        assert!(!correct.is_streaming(R2, S3, AT), "no stream to R2's S3");
        correct.sent(R1, S3);
        assert!(!correct.is_streaming(R1, S3, AT), "the stream ended");
        assert_eq!(correct.meters().sending, 3);

        let mut buggy = buggy(NodeVariant::CapStreamsSent);
        assert!(matches!(
            buggy.stream(R1, S1, AT),
            Started::Streaming { .. }
        ));
        assert_eq!(
            buggy.stream(R1, S2, AT),
            Started::Waiting,
            "the variant is meant to cap streams sent"
        );
    }

    #[test]
    fn a_chunk_travels_in_a_frame_of_its_own() {
        let mut correct = correct();
        correct.stream(R1, S2, AT);
        // Three sizes, so "one frame per chunk" is read off the frames and not off a
        // single size: a byte, a chunk of the size §4 streams in, and the largest
        // chunk that fits a frame at all.
        let sizes = [1, 256 * 1024, MAX_FRAME_LEN - encoded_len(0)];
        for (n, size) in sizes.iter().enumerate() {
            let chunk = vec![7u8; *size];
            let route = correct
                .route(R1, S2, &chunk, MAX_FRAME_LEN)
                .expect("a chunk that fits a frame");
            let Route::OwnFrame(frame) = route else {
                panic!("a chunk goes in a frame of its own: {route:?}");
            };
            // The framing alone: the chunk's bytes are a snapshot file's, not a message
            // the codec reads, so `slices` is the right reader here.
            let carried = crate::frame::slices(&frame).expect("a frame");
            assert_eq!(carried.len(), 1, "one message, which is the chunk");
            assert_eq!(carried[0].0, R1);
            assert_eq!(&carried[0].1[..], &chunk[..]);
            let meters = correct.meters();
            assert_eq!((meters.chunks, meters.frames), (n + 1, n + 1));
        }

        let mut buggy = buggy(NodeVariant::ChunksInBatchFrames);
        buggy.stream(R1, S2, AT);
        let chunk = vec![7u8; 256 * 1024];
        assert_eq!(
            buggy
                .route(R1, S2, &chunk, MAX_FRAME_LEN)
                .expect("under the cap"),
            Route::Outbox,
            "the variant is meant to put chunks through the per-peer outbox"
        );
        assert_eq!(buggy.meters().frames, 0);
    }

    #[test]
    fn a_chunk_too_large_for_a_frame_is_refused_and_not_split() {
        let mut task = correct();
        task.stream(R1, S2, AT);
        let chunk = vec![7u8; MAX_FRAME_LEN];
        let refused = task
            .route(R1, S2, &chunk, MAX_FRAME_LEN)
            .expect_err("over a frame");
        assert_eq!(refused.range, R1);
        assert_eq!(refused.to, S2);
        assert_eq!(refused.len, MAX_FRAME_LEN);
        // And the first byte over the limit, not only a chunk far over it: the guard is
        // `encoded_len(chunk) > MAX_FRAME_LEN`, and one that forgot `HEADER_LEN` would
        // hand this chunk to `Builder::push`, whose own `fits` assertion panics on it.
        let over = MAX_FRAME_LEN - encoded_len(0) + 1;
        let refused = task
            .route(R1, S2, &vec![7u8; over], MAX_FRAME_LEN)
            .expect_err("one byte over what fits a frame");
        assert_eq!(refused.len, over);
        assert_eq!(task.meters().frames, 0);
        assert_eq!(task.meters().chunks, 0, "a refused chunk is not counted");
    }

    #[test]
    #[should_panic(expected = "carries no bytes")]
    fn a_chunk_of_no_bytes_is_not_routed_and_is_not_an_oversized_one() {
        // `Builder::push` refuses an empty message (frame.rs:134-137); reporting it as
        // an oversized chunk of length 0 would name the wrong thing entirely.
        let mut task = correct();
        task.stream(R1, S2, AT);
        let _ = task.route(R1, S2, &[], MAX_FRAME_LEN);
    }

    #[test]
    #[should_panic(expected = "which no stream is running to")]
    fn a_chunk_is_not_routed_to_a_follower_no_stream_is_running_to() {
        // The two halves of the send path are one path: a chunk is a chunk *of* a
        // stream, and a frame built for a follower nothing is being streamed to is the
        // two halves having come apart.
        let mut task = correct();
        let _ = task.route(R1, S2, &[7u8; 64], MAX_FRAME_LEN);
    }

    #[test]
    fn the_name_a_leader_records_is_the_name_its_followers_stage_under() {
        // The send half records the directory the *receiver* assembles into, and the
        // receiver keys it by the sender — this node. A leader streaming one range to
        // three followers records one name, and each follower stages under it.
        let mut leader = correct();
        let mut recorded = Vec::new();
        for to in [S1, S2, S3] {
            let Started::Streaming { staging } = leader.stream(R1, to, AT) else {
                panic!("no cap on sends");
            };
            recorded.push(staging);
        }
        assert_eq!(recorded, vec![staging_name(R1, ME); 3]);
        assert_eq!(leader.staging_sent(R1), recorded[0]);

        // The follower's side of the same stream: a node receiving from ME.
        let mut follower = Snapshots::new("/n2", S2, 4, NodeVariants::correct());
        follower.host(R1, spans(R1));
        let Landing::Staged { dir, .. } = follower.on_chunk(R1, ME, AT, 16, false, &ONCE) else {
            panic!("the chunk stages");
        };
        assert_eq!(
            dir,
            Path::new("/n2").join(&recorded[1]),
            "the name the leader recorded is the directory the follower staged in"
        );
    }

    #[test]
    fn an_install_is_a_live_install_of_the_ranges_spans_with_its_repair() {
        let mut task = correct();
        receive(&mut task, R1, S2, AT);
        let landing = task.on_chunk(R1, S2, AT, 16, true, &ONCE);
        let Landing::Complete(install) = landing else {
            panic!("the last chunk completes the stream: {landing:?}");
        };
        assert_eq!(install.range, R1);
        assert_eq!(install.from, S2);
        assert_eq!(
            install.at, AT,
            "the install names the snapshot that was installed"
        );
        assert_eq!(install.source, task.staging(R1, S2));
        assert_eq!(
            install.spans,
            spans(R1),
            "the range's two intervals (D-066)"
        );
        assert!(install.spans.windows(2).all(|w| w[0].end <= w[1].start));
        assert!(
            install.repair_in_switch,
            "the repair is carried in the switch"
        );
        assert!(!install.reopens_engine, "a live install reopens no engine");
        assert!(!install.adopted, "an install is never a RaftAdopted");
        assert_eq!(task.meters().adoptions, 0);

        // A *second* range's install carries that range's spans. `hosted` is a
        // `BTreeMap`, so "the first hosted range" is R1 here: an install of R2 that
        // carried R1's spans would have `Engine::install_spans` remove every key of R1
        // — its Raft state under tenant 0 and its user keys under tenant 2 — and put
        // R2's staged tables there, in one switch, while R1 is running (D-068).
        receive(&mut task, R2, S2, AT);
        let landing = task.on_chunk(R2, S2, AT, 16, true, &ONCE);
        let Landing::Complete(second) = landing else {
            panic!("R2's stream completes: {landing:?}");
        };
        assert_eq!(second.range, R2);
        assert_eq!(second.spans, spans(R2), "the completed range's spans");
        assert_ne!(
            second.spans,
            spans(R1),
            "not the node's first hosted range's"
        );
        assert_eq!(second.source, task.staging(R2, S2));

        let mut wrong = buggy(NodeVariant::InstallWrongRangesSpans);
        receive(&mut wrong, R2, S2, AT);
        let Landing::Complete(install) = wrong.on_chunk(R2, S2, AT, 16, true, &ONCE) else {
            panic!("the stream completes");
        };
        assert_eq!(
            install.range, R2,
            "the variant names the range that completed"
        );
        assert_eq!(
            install.spans,
            spans(R1),
            "the variant is meant to carry the first hosted range's spans"
        );

        let mut buggy = buggy(NodeVariant::InstallWithoutRepair);
        receive(&mut buggy, R1, S2, AT);
        let Landing::Complete(install) = buggy.on_chunk(R1, S2, AT, 16, true, &ONCE) else {
            panic!("the stream completes");
        };
        assert!(
            !install.repair_in_switch,
            "the variant is meant to switch without the repair"
        );
    }

    #[test]
    fn only_a_fresh_directory_after_a_refusal_is_adopted() {
        // A cap of one, so the queue is not empty when the adoption drops it: a waiter
        // names a directory under the refused store exactly as an assembly does, and an
        // adoption asserted on an empty queue asserts nothing about it.
        let mut task = Snapshots::new("/n1", ME, 1, NodeVariants::correct());
        for range in [R1, R2] {
            task.host(range, spans(range));
        }
        // Every range's install on the node traces no adoption.
        for range in [R1, R2] {
            receive(&mut task, range, S2, AT);
            let Landing::Complete(install) = task.on_chunk(range, S2, AT, 16, true, &ONCE) else {
                panic!("the stream completes");
            };
            assert!(!install.adopted);
            task.finish(range, S2);
        }
        assert_eq!(task.meters().adoptions, 0);
        assert_eq!(
            task.meters().installs,
            2,
            "two ranges installed, not adopted"
        );
        // An assembly is open, a stream is waiting for its slot and a stream is being
        // sent: all three name directories under the refused store, and the adoption
        // drops them.
        receive(&mut task, R1, S3, AT);
        assert_eq!(
            task.on_chunk(R2, S3, AT, 16, false, &ONCE),
            Landing::Waiting { ahead: 0 },
            "the cap of one puts R2's stream in the queue"
        );
        task.stream(R2, S1, AT);
        let meters = task.meters();
        assert_eq!(
            (meters.receiving, meters.waiting, meters.sending),
            (1, 1, 1),
            "one of each before the adoption"
        );
        // The one thing that traces an adoption: the node taking a fresh directory
        // (Q15). Nothing has installed into *that* directory, which is what the figure
        // says and what the assertion checks.
        let adopted = task.adopt_fresh("/n1-fresh");
        assert_eq!(adopted.dir, Path::new("/n1-fresh"));
        assert_eq!(adopted.ranges_installed, 0);
        assert_eq!(task.meters().adoptions, 1);
        assert_eq!(task.staging(R1, S2), Path::new("/n1-fresh/staging-r1-s2"));
        let meters = task.meters();
        assert_eq!(
            (meters.receiving, meters.waiting, meters.sending),
            (0, 0, 0),
            "what the refused store was assembling and sending goes with it"
        );

        let mut buggy = buggy(NodeVariant::AdoptedOnRangeInstall);
        receive(&mut buggy, R1, S2, AT);
        let Landing::Complete(install) = buggy.on_chunk(R1, S2, AT, 16, true, &ONCE) else {
            panic!("the stream completes");
        };
        assert!(
            install.adopted,
            "the variant is meant to adopt on a replica's install"
        );
    }

    #[test]
    #[should_panic(expected = "a fresh directory is adopted before any range installs")]
    fn a_directory_a_range_installed_into_is_not_adopted_as_fresh() {
        // The fresh directory's whole point is that the event describes it before any
        // range is in it. A node that adopted a directory it had already installed
        // into — its own refused store, under a name that collided — would trace a
        // `RaftAdopted` for a store that is not fresh, and the figure it carries would
        // be false.
        let mut task = correct();
        receive(&mut task, R1, S2, AT);
        let Landing::Complete(_) = task.on_chunk(R1, S2, AT, 16, true, &ONCE) else {
            panic!("the stream completes");
        };
        task.finish(R1, S2);
        task.adopt_fresh("/n1");
    }

    #[test]
    fn two_senders_of_one_range_assemble_into_directories_of_their_own() {
        // The decision this slice argues at most length (D-075, proposed 1): one range,
        // two senders — a leader and the stale leader it replaced — each hold an
        // assembly, so the staging name carries the sender as well as the range. Keyed
        // by range alone the two write over each other's files, which is what
        // §11 raft 14 asks not to happen, one level down from two ranges doing it.
        let mut correct = correct();
        let one = receive(&mut correct, R1, S1, AT);
        let two = receive(&mut correct, R1, S2, LATER);
        let (Landing::Staged { dir: first, .. }, Landing::Staged { dir: second, .. }) =
            (&one, &two)
        else {
            panic!("both chunks stage: {one:?}, {two:?}");
        };
        assert_ne!(first, second, "one directory each");
        assert_eq!(first, &Path::new("/n1").join(staging_name(R1, S1)));
        assert_eq!(second, &Path::new("/n1").join(staging_name(R1, S2)));
        // And the bytes are each stream's own, not one count over both.
        let landing = correct.on_chunk(R1, S1, AT, 8, false, &ONCE);
        assert!(
            matches!(landing, Landing::Staged { staged: 1_032, .. }),
            "S1's stream counts its own bytes: {landing:?}"
        );
        assert_eq!(
            correct.meters().receiving,
            2,
            "two senders of one range are two assemblies, and so two slots under the \
             cap: the arithmetic open choice 2's recommendation rests on"
        );
        assert_eq!(correct.meters().abandoned, 0);

        let mut buggy = buggy(NodeVariant::StagingByRangeAlone);
        let one = receive(&mut buggy, R1, S1, AT);
        let two = receive(&mut buggy, R1, S2, LATER);
        let (Landing::Staged { dir: first, .. }, Landing::Staged { dir: second, .. }) =
            (&one, &two)
        else {
            panic!("both chunks stage: {one:?}, {two:?}");
        };
        assert_eq!(
            first, second,
            "the variant is meant to stage both senders of a range in one directory"
        );
    }

    #[test]
    fn a_chunk_of_a_range_the_node_does_not_host_is_refused_and_takes_no_slot() {
        // `range` and `from` come off a peer's `InstallSnapshot`. A leader that has not
        // learned the rebalancer moved the range off this node (Q33) streams to the old
        // replica, and a garbled range id says the same thing: the node refuses the
        // chunk, as it refuses one over the cap. It does not fail on a peer's word
        // (frame.rs:134-137), and it does not let that word hold a slot.
        let mut task = Snapshots::new("/n1", ME, 2, NodeVariants::correct());
        task.host(R1, spans(R1));
        let unhosted = RangeId(7);
        assert_eq!(
            task.on_chunk(unhosted, S2, AT, 16, false, &ONCE),
            Landing::NotHosted
        );
        // Its last chunk is refused the same way: the node cannot say what spans the
        // switch would take, so there is nothing to install.
        assert_eq!(
            task.on_chunk(unhosted, S2, AT, 16, true, &ONCE),
            Landing::NotHosted
        );
        let meters = task.meters();
        assert_eq!(
            (meters.receiving, meters.waiting, meters.installs),
            (0, 0, 0),
            "nothing admitted, nothing queued, nothing installed"
        );
        assert_eq!(meters.unhosted, 2);
        // The range the node does host is admitted, both slots still free to it.
        assert!(matches!(
            task.on_chunk(R1, S2, AT, 16, false, &ONCE),
            Landing::Staged { .. }
        ));

        // The variant: the unhosted ranges are taken in, and with the cap at two they
        // starve the one range this node actually hosts.
        let mut buggy = Snapshots::new(
            "/n1",
            ME,
            2,
            NodeVariants::correct().with(NodeVariant::AdmitsAnUnhostedRange),
        );
        buggy.host(R1, spans(R1));
        for range in [RangeId(7), RangeId(8)] {
            assert!(
                matches!(
                    buggy.on_chunk(range, S2, AT, 16, false, &ONCE),
                    Landing::Staged { .. }
                ),
                "the variant is meant to admit a range the node does not host"
            );
        }
        assert_eq!(
            buggy.on_chunk(R1, S2, AT, 16, false, &ONCE),
            Landing::Waiting { ahead: 0 },
            "the variant is meant to starve the node's own range"
        );
    }

    #[test]
    #[should_panic(expected = "but is not hosted here")]
    fn a_range_the_task_does_not_host_is_never_streamed() {
        // The send half. The range a leader streams is the node's own claim, not a
        // peer's: a node streaming a range it cannot say the spans of has lost track of
        // it, and fails where it lost track.
        let mut task = correct();
        task.stream(RangeId(7), S2, AT);
    }

    #[test]
    #[should_panic(expected = "completed a stream from")]
    fn an_admitted_unhosted_range_still_installs_nothing() {
        // The invariant behind the refusal: even with the refusal removed, an install
        // is never made for a range whose spans the node cannot name. This is the
        // variant's own end, and the reason the assertion stays.
        let mut buggy = Snapshots::new(
            "/n1",
            ME,
            2,
            NodeVariants::correct().with(NodeVariant::AdmitsAnUnhostedRange),
        );
        buggy.host(R1, spans(R1));
        buggy.on_chunk(RangeId(7), S2, AT, 16, true, &ONCE);
    }

    #[test]
    fn an_assembly_whose_leader_its_range_superseded_gives_up_its_slot() {
        // §12's shape again: four ranges, two slots, S1 holding both assemblies. S1 is
        // replaced as r1's leader, and r1's new leader's chunk names a higher term —
        // r1's own Raft saying S1 no longer leads it, which is the one supersession a
        // chunk proves. The stale assembly can never be installed by anyone, so it
        // gives up its slot rather than holding it until a `finish` that never comes.
        let mut task = Snapshots::new("/n1", ME, 2, NodeVariants::correct());
        for range in [RangeId(1), RangeId(2), RangeId(3), RangeId(4)] {
            task.host(range, spans(range));
        }
        for range in [RangeId(1), RangeId(2)] {
            task.on_chunk(range, S1, AT, 16, false, &ONCE);
        }
        assert_eq!(task.meters().receiving, 2);
        let landing = task.on_chunk(RangeId(1), S2, LATER, 16, false, &ONCE);
        assert!(
            matches!(landing, Landing::Staged { staged: 16, .. }),
            "r1's new leader takes the slot its superseded leader held: {landing:?}"
        );
        let meters = task.meters();
        assert_eq!(
            (meters.receiving, meters.waiting, meters.displaced),
            (2, 0, 1),
            "one assembly displaced, none queued, the cap still two"
        );
        // Only that range's. A chunk of r1 is no evidence about who leads r2, whose
        // Raft is its own: r2's assembly keeps its slot and its bytes. If r2's leader is gone
        // too, its stream stands still, and the slot goes to one that asks (D-238).
        assert!(matches!(
            task.on_chunk(RangeId(2), S1, AT, 16, false, &ONCE),
            Landing::Staged { staged: 32, .. }
        ));
        // The superseded sender's own next chunk asks for a slot like anyone else's:
        // it waits, and does not displace its way back in.
        assert_eq!(
            task.on_chunk(RangeId(1), S1, AT, 16, false, &ONCE),
            Landing::Waiting { ahead: 0 }
        );
        // A range with no assembly of its own displaces nothing, whatever its term.
        assert_eq!(
            task.on_chunk(RangeId(3), S2, LATER, 16, false, &ONCE),
            Landing::Waiting { ahead: 1 }
        );
        assert_eq!(task.meters().displaced, 1);

        // The variant: the stale assembly is held until it finishes, which a leader
        // that has been replaced never does, and r1's new leader waits for ever.
        let mut buggy = Snapshots::new(
            "/n1",
            ME,
            2,
            NodeVariants::correct().with(NodeVariant::AssemblyHeldForDepartedSender),
        );
        for range in [RangeId(1), RangeId(2), RangeId(3), RangeId(4)] {
            buggy.host(range, spans(range));
        }
        for range in [RangeId(1), RangeId(2)] {
            buggy.on_chunk(range, S1, AT, 16, false, &ONCE);
        }
        assert!(
            matches!(
                buggy.on_chunk(RangeId(1), S2, LATER, 16, false, &ONCE),
                Landing::Waiting { .. }
            ),
            "the variant is meant to hold the superseded assembly's slot"
        );
        assert_eq!(buggy.meters().displaced, 0);
    }

    /// A stream goes on in the assembly that it has when its sender leads again: the bytes of both
    /// offices are of one snapshot, a late chunk of the earlier office costs nothing, and the
    /// install is of the term of the last chunk. The last chunk again, in a later office still, is
    /// answered as installed. The sender's next take is another stream, in whatever term.
    ///
    /// The node before took the next office's stream for another one, and emptied the directory.
    // D-270: a stream outlives the office that opened it.
    #[test]
    fn a_chunk_of_its_senders_next_office_goes_on_in_the_same_assembly() {
        let at = |term| Identity { term, ..AT };
        let staged = |landing: Landing| match landing {
            Landing::Staged { staged, .. } => staged,
            other => panic!("{other:?}"),
        };
        let mut task = correct();
        assert_eq!(staged(receive(&mut task, R1, S1, at(4))), 1_024);
        assert_eq!(staged(receive(&mut task, R1, S1, at(6))), 2_048);
        assert_eq!(staged(receive(&mut task, R1, S1, at(4))), 3_072);
        assert!(!task.begins(R1, S1));
        let last = task.on_chunk(R1, S1, at(7), 16, true, &ONCE);
        assert!(
            matches!(&last, Landing::Complete(install) if install.at == at(7)),
            "{last:?}"
        );
        let again = task.on_chunk(R1, S1, at(9), 16, true, &ONCE);
        assert_eq!(again, Landing::Installed { at: at(9) });
        let anew = Identity { take: 1, ..at(9) };
        let next = receive(&mut task, R1, S1, anew);
        assert!(matches!(next, Landing::Restarted { .. }), "{next:?}");

        let mut before = buggy(NodeVariant::StreamOfOneOffice);
        assert_eq!(staged(receive(&mut before, R1, S1, at(4))), 1_024);
        let next = receive(&mut before, R1, S1, at(6));
        assert!(matches!(next, Landing::Restarted { .. }), "{next:?}");
    }

    /// A stream that goes on in a later office of its sender has got further, so its slot is not
    /// one that stands still.
    // D-270: a stream outlives the office that opened it.
    #[test]
    fn a_stream_gets_further_over_two_offices_of_its_sender() {
        let mut task = both_slots_taken(NodeVariants::correct());
        for range in [RangeId(1), RangeId(2)] {
            task.holds(range, S1, 16, after(10).now);
            let next = Identity { term: 6, ..AT };
            let landing = task.on_chunk(range, S1, next, 16, false, &after(400));
            assert!(matches!(landing, Landing::Staged { .. }), "{landing:?}");
            task.holds(range, S1, 32, after(400).now);
        }
        assert_eq!(asks(&mut task, 3, &after(800)), (false, None));
        assert_eq!(asks(&mut task, 3, &after(901)), (true, Some(RangeId(1))));
    }

    /// A slot has the term of the last chunk that came for it, also where nothing of that chunk
    /// is staged. So a leader that leads again keeps its slot against a late chunk of the leader
    /// between its two terms, and gives it to the next one.
    // D-226: a slot remembers the term of its leader.
    #[test]
    fn a_slot_has_the_term_of_the_last_chunk_that_came_for_it() {
        let at = |term| Identity { term, ..AT };
        let mut task = Snapshots::new("/n1", ME, 1, NodeVariants::correct());
        task.host(R1, spans(R1));
        task.on_chunk(R1, S1, at(4), 16, false, &ONCE);
        let anew = Identity { take: 1, ..at(6) };
        let again = task.on_chunk(R1, S1, anew, 16, false, &ONCE);
        assert!(matches!(again, Landing::Restarted { .. }), "{again:?}");
        let late = task.on_chunk(R1, S2, at(5), 16, false, &ONCE);
        assert_eq!(late, Landing::Waiting { ahead: 0 });
        let next = task.on_chunk(R1, S2, at(7), 16, false, &ONCE);
        assert!(matches!(next, Landing::Staged { .. }), "{next:?}");
    }

    #[test]
    fn a_resent_last_chunk_installs_once() {
        // A chunk unanswered for half a minimum election timeout is resent
        // (RAFT.md:200-202), and a last chunk's answer is exactly what can be lost. The
        // resend is answered installed: no second switch, from a staging directory the
        // first switch may already have consumed.
        let mut task = correct();
        receive(&mut task, R1, S2, AT);
        let Landing::Complete(install) = task.on_chunk(R1, S2, AT, 16, true, &ONCE) else {
            panic!("the stream completes");
        };
        assert_eq!(install.at, AT);
        for _ in 0..2 {
            assert_eq!(
                task.on_chunk(R1, S2, AT, 16, true, &ONCE),
                Landing::Installed { at: AT },
                "the resend is answered what the first answer said"
            );
        }
        // And a chunk of the installed stream that is not its last one stages nothing
        // either: that stream is over.
        assert_eq!(
            task.on_chunk(R1, S2, AT, 16, false, &ONCE),
            Landing::Installed { at: AT }
        );
        let meters = task.meters();
        assert_eq!((meters.installs, meters.duplicates), (1, 3));
        // The sender's *next* snapshot is a stream of its own: a new identity starts
        // the directory over and installs when it completes.
        let landing = task.on_chunk(R1, S2, LATER, 16, false, &ONCE);
        assert!(
            matches!(landing, Landing::Restarted { staged: 0, .. }),
            "a new identity starts over: {landing:?}"
        );
        let Landing::Complete(next) = task.on_chunk(R1, S2, LATER, 16, true, &ONCE) else {
            panic!("the new stream completes");
        };
        assert_eq!(next.at, LATER);
        assert_eq!(task.meters().installs, 2);
        // The memory is the assembly's, so it ends with `finish`: which is why the node
        // finishes a completed assembly only once it has answered the sender.
        task.finish(R1, S2);
        assert!(matches!(
            task.on_chunk(R1, S2, LATER, 16, true, &ONCE),
            Landing::Complete(_)
        ));
        assert_eq!(task.meters().installs, 3);

        // The variant: the resend installs again.
        let mut buggy = buggy(NodeVariant::InstallsADuplicateLastChunk);
        receive(&mut buggy, R1, S2, AT);
        let _ = buggy.on_chunk(R1, S2, AT, 16, true, &ONCE);
        assert!(
            matches!(
                buggy.on_chunk(R1, S2, AT, 16, true, &ONCE),
                Landing::Complete(_)
            ),
            "the variant is meant to install the resend a second time"
        );
        assert_eq!(buggy.meters().installs, 2);
        assert_eq!(buggy.meters().duplicates, 0);
    }

    #[test]
    #[should_panic(expected = "spans are not sorted and disjoint")]
    fn overlapping_spans_are_refused_where_the_range_is_hosted() {
        let raft = |g: u64| Bytes::copy_from_slice(&[0u64.to_be_bytes(), g.to_be_bytes()].concat());
        let mut task = correct();
        task.host(RangeId(7), vec![raft(0)..raft(4), raft(2)..raft(6)]);
    }

    #[test]
    #[should_panic(expected = "is hosted with no spans")]
    fn a_range_hosted_with_no_spans_is_refused_where_it_is_hosted() {
        // `EmptySpan` is "the set is empty or any span in it holds no key"
        // (engine.rs:1799; D-068). A range registered before its intervals are known
        // would install nothing and be refused at every switch for ever — the
        // permanent refusal, not a transient one.
        let mut task = correct();
        task.host(RangeId(7), Vec::new());
    }

    #[test]
    #[should_panic(expected = "has an empty span")]
    fn an_empty_span_is_refused_where_the_range_is_hosted() {
        let raft = |g: u64| Bytes::copy_from_slice(&[0u64.to_be_bytes(), g.to_be_bytes()].concat());
        let mut task = correct();
        task.host(RangeId(7), vec![raft(4)..raft(4)]);
    }

    #[test]
    fn every_snapshot_variant_is_caught_by_a_check_here() {
        // The pair rule's bookkeeping: each variant this slice adds is named by the
        // check above that fails under it. A variant with no check would be a bug
        // built and never caught.
        let caught: &[(NodeVariant, &str)] = &[
            (
                NodeVariant::SharedStagingDir,
                "two_ranges_assemble_into_directories_of_their_own",
            ),
            (
                NodeVariant::OneAssemblyPerNode,
                "a_chunk_of_another_stream_never_abandons_an_assembly",
            ),
            (
                NodeVariant::VersionDirWithoutRange,
                "two_ranges_takes_at_one_index_do_not_collide",
            ),
            (
                NodeVariant::SweepAcrossRanges,
                "a_ranges_sweep_leaves_every_other_ranges_versions",
            ),
            (
                NodeVariant::CapStreamsSent,
                "a_leader_feeds_every_designated_follower_at_once",
            ),
            (
                NodeVariant::ChunksInBatchFrames,
                "a_chunk_travels_in_a_frame_of_its_own",
            ),
            (
                NodeVariant::InstallWithoutRepair,
                "an_install_is_a_live_install_of_the_ranges_spans_with_its_repair",
            ),
            (
                NodeVariant::AdoptedOnRangeInstall,
                "only_a_fresh_directory_after_a_refusal_is_adopted",
            ),
            (
                NodeVariant::StagingByRangeAlone,
                "two_senders_of_one_range_assemble_into_directories_of_their_own",
            ),
            (
                NodeVariant::SlotReservedForWaiter,
                "a_freed_slot_goes_to_a_stream_still_asking_for_it",
            ),
            (
                NodeVariant::CompleteOnRestart,
                "a_restarted_stream_is_never_installed",
            ),
            (
                NodeVariant::InstallWrongRangesSpans,
                "an_install_is_a_live_install_of_the_ranges_spans_with_its_repair",
            ),
            (
                NodeVariant::AdmitsAnUnhostedRange,
                "a_chunk_of_a_range_the_node_does_not_host_is_refused_and_takes_no_slot",
            ),
            (
                NodeVariant::AssemblyHeldForDepartedSender,
                "an_assembly_whose_leader_its_range_superseded_gives_up_its_slot",
            ),
            (
                NodeVariant::InstallsADuplicateLastChunk,
                "a_resent_last_chunk_installs_once",
            ),
            (
                NodeVariant::StreamOfOneOffice,
                "a_chunk_of_its_senders_next_office_goes_on_in_the_same_assembly",
            ),
        ];
        for (variant, _) in caught {
            assert!(
                NodeVariant::SNAPSHOT.contains(variant),
                "{variant} is not in the snapshot task's set"
            );
        }
        assert_eq!(caught.len(), NodeVariant::SNAPSHOT.len());
    }

    /// `millis` after the start, where a stream may stand still for 500 ms and be sure of its
    /// slot, and no chunk waits in the node's queue.
    // D-238
    fn after(millis: u64) -> Moment<'static> {
        Moment {
            now: Instant::from_nanos(millis * 1_000_000),
            patience: Duration::from_millis(500),
            waits: &|_, _| false,
        }
    }

    /// Four ranges and two slots, as `variants` says. The streams of ranges 1 and 2 get the slots,
    /// at the start and 10 ms later.
    // D-238
    fn both_slots_taken(variants: NodeVariants) -> Snapshots {
        let mut task = Snapshots::new("/n1", ME, 2, variants);
        for range in 1..=4 {
            task.host(RangeId(range), spans(RangeId(range)));
        }
        for (range, millis) in [(1, 0), (2, 10)] {
            let landing = task.on_chunk(RangeId(range), S1, AT, 16, false, &after(millis));
            assert!(matches!(landing, Landing::Staged { .. }), "{landing:?}");
        }
        task
    }

    /// Whether `range`'s stream has a slot once it has asked for one at `when`, and which stream
    /// lost its own by that.
    // D-238
    fn asks(task: &mut Snapshots, range: u64, when: &Moment<'_>) -> (bool, Option<RangeId>) {
        let landing = task.on_chunk(RangeId(range), S2, AT, 16, false, when);
        let has = !matches!(landing, Landing::Waiting { .. });
        assert_eq!(task.meters().receiving, 2, "as many slots as the cap has");
        (has, task.passed_on().map(|(range, _)| range))
    }

    /// Every slot is taken by a stream that stands still. The next stream that asks gets the
    /// one of these that has stood still longest, and not before that is longer than it may.
    /// The node before gives none away, however long it lasts.
    // D-238: a slot whose stream stands still goes to one that asks.
    #[test]
    fn a_slot_goes_from_the_stream_that_has_stood_still_longest_to_one_that_asks() {
        let mut task = both_slots_taken(NodeVariants::correct());
        assert_eq!(asks(&mut task, 3, &after(500)), (false, None));
        assert_eq!(asks(&mut task, 3, &after(501)), (true, Some(RangeId(1))));
        // The other one has stood still for 500 ms at 510.
        assert_eq!(asks(&mut task, 4, &after(510)), (false, None));
        assert_eq!(asks(&mut task, 4, &after(511)), (true, Some(RangeId(2))));
        assert_eq!((task.meters().passed_on, task.meters().waiting), (2, 0));

        // Both have stood still for too long: the older one goes, whichever range it is of.
        for (first_gets_further, oldest) in [(false, 1), (true, 2)] {
            let mut task = both_slots_taken(NodeVariants::correct());
            if first_gets_further {
                for (held, millis) in [(100, 15), (200, 20)] {
                    task.holds(RangeId(1), S1, held, after(millis).now);
                }
            }
            let lost = Some(RangeId(oldest));
            assert_eq!(asks(&mut task, 3, &after(600)), (true, lost));
        }

        let mut kept = both_slots_taken(NodeVariants::of(&[NodeVariant::StuckSlotIsKept]));
        for millis in [501, 3_600_000] {
            assert_eq!(asks(&mut kept, 3, &after(millis)), (false, None));
        }
    }

    /// A slot that the range's own Raft has superseded goes first, however short a time its
    /// stream has stood still, and a free one before any that is taken.
    // D-238: a slot whose stream stands still goes to one that asks.
    #[test]
    fn a_superseded_leaders_slot_goes_before_one_whose_stream_stands_still() {
        let mut task = both_slots_taken(NodeVariants::correct());
        let landing = task.on_chunk(RangeId(2), S2, LATER, 16, false, &after(600));
        assert!(matches!(landing, Landing::Staged { .. }), "{landing:?}");
        let meters = task.meters();
        assert_eq!((meters.displaced, meters.passed_on), (1, 0));
        // The next leader's time runs from when it got the slot.
        assert_eq!(asks(&mut task, 3, &after(1_100)), (true, Some(RangeId(1))));
        assert_eq!(asks(&mut task, 4, &after(1_100)), (false, None));
        assert_eq!(asks(&mut task, 4, &after(1_101)), (true, Some(RangeId(2))));

        let mut task = both_slots_taken(NodeVariants::correct());
        task.finish(RangeId(2), S1);
        assert_eq!(asks(&mut task, 3, &after(600)), (true, None));
    }

    /// A stream that is complete keeps its slot for as long as its install takes. If its last
    /// chunk could not be written it is not complete, and its slot is as any other. The way that
    /// it goes again then is no step on.
    // D-238: a slot whose stream stands still goes to one that asks.
    #[test]
    fn a_stream_whose_install_waits_keeps_its_slot() {
        let mut task = both_slots_taken(NodeVariants::correct());
        for (held, millis) in [(100, 11), (200, 12)] {
            task.holds(RangeId(2), S1, held, after(millis).now);
        }
        for range in [1, 2] {
            let landing = task.on_chunk(RangeId(range), S1, AT, 16, true, &after(20));
            assert!(matches!(landing, Landing::Complete(_)), "{landing:?}");
        }
        assert_eq!(asks(&mut task, 3, &after(3_600_000)), (false, None));
        task.not_begun(RangeId(2), S1);
        for (held, millis) in [(100, 400), (200, 450)] {
            task.on_chunk(RangeId(2), S1, AT, 16, false, &after(millis));
            task.holds(RangeId(2), S1, held, after(millis).now);
        }
        assert_eq!(asks(&mut task, 3, &after(512)), (false, None));
        assert_eq!(asks(&mut task, 3, &after(513)), (true, Some(RangeId(2))));
    }

    /// A complete stream that waits for a split of its range keeps its slot no longer than another
    /// whose stream gets no further. While its install waits for the range alone, it keeps it.
    // D-262
    #[test]
    fn a_stream_that_waits_for_a_split_keeps_its_slot_no_longer_than_another() {
        let mut task = both_slots_taken(NodeVariants::correct());
        for range in [1, 2] {
            let landing = task.on_chunk(RangeId(range), S1, AT, 16, true, &after(20));
            assert!(matches!(landing, Landing::Complete(_)), "{landing:?}");
        }
        task.split_first(RangeId(2), S1, true);
        assert_eq!(asks(&mut task, 3, &after(510)), (false, None));
        task.split_first(RangeId(2), S1, false);
        assert_eq!(asks(&mut task, 3, &after(3_600_000)), (false, None));
        task.split_first(RangeId(2), S1, true);
        assert_eq!(asks(&mut task, 3, &after(511)), (true, Some(RangeId(2))));
    }

    /// A chunk that waits in the node's own queue keeps the slot of its stream, and no other.
    // D-238: a slot whose stream stands still goes to one that asks.
    #[test]
    fn a_stream_whose_chunk_waits_in_the_nodes_queue_keeps_its_slot() {
        let mut task = both_slots_taken(NodeVariants::correct());
        let of_the_first = |range, from| (range, from) == (RangeId(1), S1);
        let of_all = |_, _| true;
        let mut when = after(600);
        when.waits = &of_all;
        assert_eq!(asks(&mut task, 3, &when), (false, None));
        when.waits = &of_the_first;
        assert_eq!(asks(&mut task, 3, &when), (true, Some(RangeId(2))));
    }

    /// When a stream gets further, and when it only seems to. Each case is what comes for the
    /// first slot after its first chunk: the time, the snapshot's index, and how many bytes the
    /// assembly holds then. The slot is asked for at 700 ms.
    // D-238: a slot whose stream stands still goes to one that asks.
    #[test]
    fn a_stream_gets_further_when_its_slot_holds_more_of_a_snapshot_than_ever() {
        let first = 100;
        for (what, chunks, stays) in [
            ("nothing more", vec![], false),
            ("more", vec![(300, 9, 200)], true),
            (
                "the same again",
                vec![(300, 9, first), (600, 9, first)],
                false,
            ),
            (
                "more, long ago, and then the same way again",
                vec![(100, 9, 200), (300, 9, first), (600, 9, 200)],
                false,
            ),
            (
                "the same way again, and further",
                vec![(100, 9, 200), (300, 9, first), (600, 9, 201)],
                true,
            ),
            (
                "only the first chunk of a newer snapshot, and a larger one each time",
                vec![(200, 10, 300), (400, 11, 500), (600, 12, 700)],
                false,
            ),
            (
                "a newer snapshot, and more of it",
                vec![(200, 10, 40), (300, 10, 50)],
                true,
            ),
        ] {
            let mut task = both_slots_taken(NodeVariants::correct());
            task.holds(RangeId(1), S1, first, after(0).now);
            let mut index = AT.last_index;
            for (millis, last_index, held) in chunks {
                let (at, when) = (Identity { last_index, ..AT }, after(millis));
                if last_index != index {
                    let landing = task.on_chunk(RangeId(1), S1, at, 16, false, &when);
                    assert!(matches!(landing, Landing::Restarted { .. }), "{landing:?}");
                    index = last_index;
                }
                let landing = task.on_chunk(RangeId(1), S1, at, 16, false, &when);
                assert!(matches!(landing, Landing::Staged { .. }), "{landing:?}");
                task.holds(RangeId(1), S1, held, when.now);
            }
            // The other slot's stream is complete, so it is this one or none.
            let last = task.on_chunk(RangeId(2), S1, AT, 16, true, &after(650));
            assert!(matches!(last, Landing::Complete(_)), "{last:?}");
            let passed = (!stays).then_some(RangeId(1));
            assert_eq!(asks(&mut task, 3, &after(700)), (!stays, passed), "{what}");
        }
    }

    /// The time that the task spends on an install counts against no stream.
    // D-238: a slot whose stream stands still goes to one that asks.
    #[test]
    fn the_time_of_an_install_counts_against_no_stream() {
        let mut task = both_slots_taken(NodeVariants::correct());
        task.held_up(Duration::from_secs(1));
        assert_eq!(asks(&mut task, 3, &after(1_500)), (false, None));
        assert_eq!(asks(&mut task, 3, &after(1_501)), (true, Some(RangeId(1))));
    }

    /// A range that leaves the node takes everything along that this task kept of it: its slots,
    /// its place in the queue and the streams sent. Another range's stay.
    // D-238: no test held the slots before (#395).
    #[test]
    fn a_range_that_leaves_the_node_gives_its_slots_back() {
        let mut task = Snapshots::new("/n1", ME, 2, NodeVariants::correct());
        for range in 1..=4 {
            task.host(RangeId(range), spans(RangeId(range)));
        }
        let ask = |task: &mut Snapshots, range, from| {
            let landing = task.on_chunk(RangeId(range), from, AT, 16, false, &ONCE);
            matches!(landing, Landing::Staged { .. })
        };
        // The first range has both slots, and waits for a third; so does the second range.
        assert_eq!([S1, S2].map(|from| ask(&mut task, 1, from)), [true; 2]);
        assert!(!ask(&mut task, 1, S3) && !ask(&mut task, 2, S1));
        task.stream(RangeId(1), S3, AT);
        task.stream(RangeId(2), S3, AT);
        task.forget(RangeId(1));
        let meters = task.meters();
        assert_eq!(
            (meters.receiving, meters.waiting, meters.sending),
            (0, 1, 1),
            "{meters:?}"
        );
        assert_eq!([3, 4].map(|range| ask(&mut task, range, S1)), [true; 2]);
        let gone = task.on_chunk(RangeId(1), S1, AT, 16, false, &ONCE);
        assert_eq!(gone, Landing::NotHosted);
        // A range that has none gives none back.
        task.forget(RangeId(2));
        assert_eq!(task.meters().receiving, 2);
    }
}
