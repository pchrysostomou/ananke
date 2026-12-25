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
//!   reserved for one, because nothing here has a clock and the waiter whose turn it
//!   is may be a leader that has since been replaced. The re-seed shape caps two of a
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

use ananke_env::{Environment, FileSystem, MAX_FRAME_LEN};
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

/// What a chunk names its stream by: the leader's term and the snapshot's last index
/// and term, as [`ananke_raft::message::Message::InstallSnapshot`] carries them.
///
/// The sender is not part of it, because the assembly is already keyed by sender: a
/// chunk whose identity differs from the one its (range, sender) assembly holds is
/// that sender starting over, and starts the staging directory over with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Identity {
    /// The sending leader's term.
    pub term: Term,
    /// The snapshot's last index.
    pub last_index: Index,
    /// That entry's term.
    pub last_term: Term,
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
        /// The staging directory, started over and holding nothing.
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
    /// D-132). `InstallReplacesHostedSpan` and `InstallReplacesCopiedSpan` read it.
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
    /// Last chunks that arrived again at the identity their assembly had already
    /// completed, answered installed and installed no second time.
    pub duplicates: usize,
    /// `RaftAdopted` events. One per fresh directory, none per install.
    pub adoptions: usize,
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
    staged: usize,
    /// The identity this assembly has already completed an install for, until the
    /// node [`finish`](Snapshots::finish)es it. A last chunk whose answer was lost is
    /// resent (RAFT.md:200-202), and the resend must not install a second time.
    complete: Option<Identity>,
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

    /// Whether a stream to this (range, follower) is running, at this identity.
    #[must_use]
    pub fn is_streaming(&self, range: RangeId, to: ServerId, at: Identity) -> bool {
        self.sending.get(&(range, to)).is_some_and(|s| s.at == at)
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
    ) -> Result<Route, Oversized> {
        assert!(
            self.sending.contains_key(&(range, to)),
            "a chunk of {range} routed to {to}, which no stream is running to"
        );
        assert!(
            !chunk.is_empty(),
            "a chunk of {range} for {to} carries no bytes"
        );
        if encoded_len(chunk.len()) > MAX_FRAME_LEN {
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
        let mut builder = Builder::new(MAX_FRAME_LEN);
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
        if !self.receiving.contains_key(&key) && !self.admit(key, at) {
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
        let assembly = self.receiving.get_mut(&key).expect("admitted");
        let fresh = assembly.at.is_none();
        let restarted = !fresh && (assembly.from != Some(from) || assembly.at != Some(at));
        if !restarted && assembly.complete == Some(at) && !installs_duplicates {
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
            *assembly = Assembly::default();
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
    /// while it waits, and nothing here has a clock to reclaim what it left behind.
    /// That is [`NodeVariant::SlotReservedForWaiter`].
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
    /// chunk, or an arrival's first — and the key it admits leaves the queue. Nothing
    /// here has a clock, so asking is the only evidence a stream is still there: the
    /// waiter at the head of the queue may be a leader that was replaced while it
    /// waited, and a slot held for that one would never be used again. The queue keeps
    /// the order the waiters asked in, which is what `ahead` reports and what
    /// [`finish`](Self::finish) hints at, but it is an order among streams that are
    /// still asking, not a reservation.
    fn admit(&mut self, key: (RangeId, ServerId), at: Identity) -> bool {
        if self.receiving.len() < self.cap {
            self.waiting.retain(|w| *w != key);
            self.receiving.insert(key, Assembly::default());
            return true;
        }
        // The one supersession this module can prove on its own: a chunk of *this*
        // range at a term above the one an assembly of this range holds is that
        // range's own Raft saying the assembly's sender no longer leads it, and a
        // stream from a superseded leader can never be installed — the receiver's raft
        // refuses an `InstallSnapshot` below its term. The stale assembly gives up its
        // slot rather than holding it until a `finish` that may never come.
        // A sender superseded on *another* range is not something a chunk proves, and
        // the node ends that assembly itself when it learns of the leader change
        // (RAFT.md:222-225).
        // PROPOSED(D-075): a full cap displaces an assembly of the same range at a
        // lower term, and nothing else.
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
            self.receiving.insert(key, Assembly::default());
            self.meters.displaced += 1;
            return true;
        }
        if !self.waiting.contains(&key) {
            self.waiting.push_back(key);
        }
        false
    }

    /// The assembly of `key`'s range whose identity a chunk at `at` supersedes: one
    /// held by another sender at a strictly lower term. `None` when there is no such
    /// assembly, which is every case where the cap is doing its job.
    fn superseded(&self, key: (RangeId, ServerId), at: Identity) -> Option<(RangeId, ServerId)> {
        self.receiving
            .iter()
            .find(|((range, from), assembly)| {
                *range == key.0
                    && *from != key.1
                    && assembly.at.is_some_and(|held| held.term < at.term)
            })
            .map(|(held, _)| *held)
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

