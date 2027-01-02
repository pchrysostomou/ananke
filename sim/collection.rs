//! `sim/collection.rs` (SHARD.md §7, §8, §10; Q27; D-166): directed runs of the collector, on
//! four nodes, nodes 1 to 3 the bootstrap nodes and node 4 a node that joins and holds nothing.
//!
//! A replica that has heard no leader of its range for ten maximum election timeouts asks the
//! range's leader for its descriptor, and deletes itself on proof that the range dropped it.
//! While the range adds a node, its leader's own descriptor still leaves that node out, so the
//! answer that proves one node removed would prove as much to one being added. The leader
//! refuses a node that its configuration in force names or its change in flight does, and a
//! change takes back the reads it finds waiting. Each run here is one schedule in which that
//! refusal, or something check 14 reads, is what stands between a replica and its deletion, or
//! one in which a replica is rightly collected and has to be.
//!
//! X is the first user range, `[k0, k2)`. One node leads X and another every other range, the
//! meta range among them, so that a cut between X's leader and the node it is asked about
//! leaves the node its way to the meta range. Which node is which is drawn. The operator writes
//! to X, changes its voters with a raw `Change`, or moves a replica with the move driver, and
//! the driver acts on what the trace says, within [`SLICE`] of the record and before anything
//! sent with it arrives. The network loses nothing but what the driver cuts, so every fault of
//! a run is the schedule's.
//!
//! **A replica its range dropped** ([`Shape::Dropped`]). X's leader drives the change that drops
//! it, and applies it, restarts after it applied it, or crashes as it commits; or a follower
//! goes on being fed past the change that dropped it. Nobody sends such a replica anything
//! more, and each is collected: on an answer equal to the descriptor it applied, or on a later
//! one where its own still names it.
//!
//! **The blocked leader** ([`Shape::Blocked`]). `n`, dropped from X, is added back while the
//! link from X's leader to it is cut, so nothing tells `n` that it is being added and it asks.
//! Its read arrives, and the answer cannot. First the cut falls on the catch-up round, then on
//! the joint entry: the leader refuses it `InChange` and then `Named`.
//!
//! The leader gives the change up when `n` has been silent for as long as `n` waits before it
//! asks (D-245). So `n` has heard nobody for half of that time when the change is accepted, and
//! its read comes while the leader still waits. The runs below in which a read has to find a
//! change open are built to the same end, and each test measures how much longer the leader
//! would have waited ([`Report::left_to_the_change`]).
//!
//! **A replayed removal** ([`Shape::Replayed`], R1). `n` was dropped from X and collected its
//! replica. It is added back while its leader still holds the checkpoint of before the removal.
//! A node that asks no mark (`ReturnsBelowRemoval`) is built from it and replays the entries
//! that removed it. The correct node refuses it, and is built from the checkpoint its leader
//! takes next (D-211). Either way `n`'s own descriptor leaves it out, as its leader's does. The
//! leader does not hear that it caught up, gives the change up, and takes it on again as the
//! operator asks once more (D-245). `n` has heard nobody for half of its time by then. The cut
//! heals as its next read leaves for the leader. An answer by the lease races the leader's next
//! append. A leader that waits for a round sends such an append first (D-211).
//!
//! **A learner restarted behind its log** ([`Shape::Restarted`], #312's review). Node 4 is fed
//! a checkpoint that lies below two changes, neither of which names it. It appends and
//! acknowledges the joint entry that adds it, and that entry commits on its word. It has
//! applied the first of the two changes and not the second when it crashes, so its replica
//! comes back at an earlier generation than its leader's, with a commit index below what it
//! applied. Its links from the leader stay cut until its read leaves for the leader, and heal
//! then, with the same race.
//!
//! **A leader an install took past the change** ([`Shape::Installed`], CE1). `f` holds the
//! joint entry that drops node 4 and is cut off. It comes back to a leader that compacted past
//! the end of the change, so a checkpoint takes it there and no entry of its log ever does.
//! Then it leads X and answers node 4, which it does not name. Check 14 reads what `f`'s
//! install stated: read off `f`'s log alone, the joint entry would still be in force there.
//!
//! **An abandoned move** ([`Shape::Abandoned`], #309). The move driver moves a replica of X to
//! node 4. In three of the runs X's leader loses its office before the change commits. With the
//! joint entry on the old leader and on node 4 alone, or with none appended and the old leader
//! back in office, nothing in X names node 4 any more, and it collects what it was given on an
//! answer equal to its own descriptor. With the joint entry on the next leader the change lives
//! on, and node 4 is refused. In the other two X's leader keeps its office and never hears that
//! node 4 caught up: the driver gives the move up, the change outlives it, and node 4 is
//! refused. An old answer of node 4 comes late, so the leader waits for longer than node 4 does
//! before it asks. In the first of the two the leader hears node 4 again and the change ends. In
//! the second it does not: it gives the change up, answers node 4's next read, and node 4
//! collects (#316, D-245).
//!
//! **A change that finds a read waiting** ([`Shape::Voided`]). `n`, dropped from X, asks while
//! X's leader has more committed than applied, so the read waits for its state. The change
//! that adds `n` back takes the read away.
//!
//! **A right half and its own change** ([`Shape::SplitBorn`]). X splits, `n` is a voter of
//! both halves, and the right half's own change drops it: `n` leads the right half and applies
//! its own removal, or it was cut off before the split and creates the right half after the
//! range dropped it. Either way it collects the right half and keeps X, and a restart gives it
//! X back and not the right half.
//!
//! **A crash inside the switch of a collection** ([`Shape::InTheSwitch`], D-167). `n` collects a
//! right half as in [`Shape::SplitBorn`], and crashes when the deletion has given `CURRENT` its
//! new name and has not synced the directory. The crash keeps the new name or loses it. Where it
//! keeps it the replica is gone, and no record of the trace says so: the switch and the removal
//! are traced after the sync. What tells of the removal is the mark, which `n` states when it
//! starts again (D-211). Where it loses it `n` still holds the replica, and collects it then.
//!
//! **A request after a collection** ([`Shape::Unheld`], D-195). Requests go to `n` one after
//! another, from before its collector asks until after it has deleted the replica, and then the
//! sweeps' client is sent there. What comes after the deletion gets the refusal of a node with
//! no replica, and the client goes on to another server.
//!
//! **A success of the replica that is gone** ([`Shape::HeldSuccess`]). `n`'s acknowledgement of
//! the entry that dropped it is lost, `n` collects its replica and is added back by the same
//! leader in the same term, and then the acknowledgement arrives: the driver sends its bytes
//! again. It lies below the no-op the change waits for (D-196), so it ends no round, and the
//! re-add window sees it.
//!
//! **A range that comes back** ([`Shape::Back`], #346). `n` deleted its replica of X, and is given
//! another one: by the operator, by a stream that arrives late, or by a split that its log brings
//! again. It takes none from before its removal, and what it kept of the old replica goes on in
//! the new one. That holds after the return too, since it can leave X once more. [`Back`] has the
//! schedules, among them the one in which a leader whose clock all but stands still may not tell a
//! voter that it is out (D-211).
//!
//! **An old replica in the way of a new one** ([`Shape::InTheWay`], D-255). X splits while `n` is
//! cut off, and moves off it. At the heal `n` still holds X as it was before the split, so it
//! refuses the right half, which its leader streams to it. It asks at once whether X dropped it,
//! deletes the old replica on the answer and takes the right half. Where the right half's other
//! follower is down, the right half commits nothing until then. In two of the four arms the first
//! answer to `n` after the heal is lost, and `n` asks again. In [`Shape::PromiseInTheWay`] the right
//! half's leader crashes once `n` has refused its stream. `n` votes for the next one while it has no
//! replica yet, and the replica that it gets has to stand by that vote.
// D-166

use std::collections::{BTreeMap, BTreeSet};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::moirae::Export;
use ananke_env::sim::{RunHeader, Sim, SimConfig, TraceRecord};
use ananke_env::{
    ClientOp, Clock, CollectionRefusal, DirEntryOp, Either, Environment, Instant, MessageId,
    Network, NodeId, RangeCause, RangeRemovedCause, RebalancePhase, Socket, StartOver, TraceEvent,
    race,
};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::core::{RaftConfig, SILENT_TIMEOUTS, Variant, Variants};
use ananke_raft::invariants::{self, IncomingJudged};
use ananke_raft::message::Message;
use ananke_shard::client::{Cache, CollectionRead, RangedRequest, RangedResponse, is_ranged};
use ananke_shard::descriptor::{FIRST_GENERATION, RangeDescriptor};
use ananke_shard::invariants::Fold;
use ananke_shard::movement::{MoveDriver, MoveStart};
use ananke_shard::range::RangeId;
use ananke_shard::range_variant::{RangeVariant, RangeVariants};
use bytes::Bytes;

use crate::raft::{self, ClientStats, Judged, admin_addr, election_max, server_addr, spread_addr};
use crate::ranges::{FIRST_RANGE, HOSTED, META_RANGE, ROOT_RANGE};
use crate::split;

mod back;
mod in_the_way;
pub use back::Back;
pub use in_the_way::BeforeTheReplica;

/// The nodes: three bootstrap nodes and one that joins.
pub const NODES: u64 = split::NODES;
/// The bootstrap nodes, `1..=BOOTSTRAP`: X's voters at the start.
pub const BOOTSTRAP: u64 = split::BOOTSTRAP;
/// The node that joins.
pub const JOINER: u64 = NODES;
/// X, the range whose replica is at stake: the first user range, `[k0, k2)`.
pub const X: u64 = FIRST_RANGE;
/// How long a replica hears no leader of its range before its collector asks: ten maximum
/// election timeouts (SHARD.md §7).
#[must_use]
pub fn silence() -> Duration {
    election_max() * 10
}

/// The least time from `word`, the step in which `leader` had its last word of a server, to the
/// step in which it may give up the change that was to add it: [`silence`], counted in the leader's
/// ticks. The first of them can fall due right after the word, so it is one tick less. A loop that
/// was busy as the word came takes it late, and a tick that fell due meanwhile can come after it.
/// That costs one tick more. The loop was idle if the word was stepped at the time of a delivery.
///
/// Both steps are read from [`TraceRecord::decided`]. The record of an acceptance is written once
/// the change's no-op is on disk, some milliseconds after the leader began to count (D-047).
// D-245
#[must_use]
pub fn least_silence(records: &[TraceRecord], leader: Option<NodeId>, word: Instant) -> Duration {
    let idle = records.iter().any(|record| {
        record.at == word
            && record.node == leader
            && matches!(record.event, TraceEvent::MessageDelivered { .. })
    });
    silence() - raft::TICK * if idle { 1 } else { 2 }
}

/// The key the operator writes in X, and in X's left half once it split.
const KEY: &str = "k0-operator";
/// The key X splits at in [`Shape::SplitBorn`], and the operator's key past it.
const SPLIT_KEY: &str = "k1";
const RIGHT_KEY: &str = "k1-operator";
/// The key the sweeps' client writes and reads in [`Shape::Unheld`].
const CLIENT_KEY: &str = "k0";
/// The operator's client id, and the prober's of [`Shape::Unheld`].
const OPERATOR: u64 = 90;
/// The client id of the requests [`Shape::Unheld`] sends `n` while its collection runs.
pub const PROBER: u64 = 91;
/// The sweeps' client in [`Shape::Unheld`].
const CLIENT: u64 = 1;
/// The id that client's first process sends under.
pub const CLIENT_PROCESS: u64 = CLIENT << 32;

/// What the driver runs before it looks at the trace again. It is under the network's least
/// delay, so what the driver does on a record comes before anything sent with that record
/// arrives.
pub const SLICE: Duration = Duration::from_micros(250);
/// How long one step may take before the run is given up as not built.
const STEP: Duration = Duration::from_secs(3);
/// Longer than the network holds any frame: what was on its way has arrived or been lost.
const IN_FLIGHT: Duration = Duration::from_millis(12);
/// How long the operator waits for the answers to what one socket sent.
const ANSWER_WAIT: Duration = Duration::from_millis(500);

/// The snapshot threshold of the runs that need a checkpoint of X, and the entries it leaves
/// for what follows the checkpoint without another.
const THRESHOLD: u64 = 16;
/// The snapshot threshold of the runs that need no checkpoint: no leader takes one of its own
/// accord.
const NO_CHECKPOINT: u64 = 1 << 20;
/// The puts between the two changes in [`Shape::Restarted`]: node 4 applies one entry at a
/// time, each with a synced write, so it is still between the two when the joint entry that
/// adds it commits.
const LAG: usize = 48;
/// The threshold there: the checkpoint is followed by both changes, the lag between them, the
/// large put and the change that adds node 4.
const LAG_THRESHOLD: u64 = LAG as u64 + 16;
/// The value of the large put there, past which [`split::FRAME_LIMIT`] stops a follower.
const LARGE: usize = 2 * split::FRAME_LIMIT;
/// The puts X's leader has yet to apply when `n`'s read reaches it in [`Shape::Voided`], and
/// how long before the read is due they are sent.
const BACKLOG: usize = 96;
const BACKLOG_LEAD: Duration = Duration::from_millis(25);
/// How often a node is added back and dropped again in [`Shape::HeldSuccess`] before the run is
/// given up as not built.
const AGAIN: u64 = 8;
/// How long the operator waits for what it asked a leader for before it asks again.
const ASK_AGAIN: Duration = Duration::from_millis(250);
/// How long the prober asks `n` in [`Shape::Unheld`], how often, and how long before `n`'s
/// collector is due to read it starts: past two reads there and back and the deletion.
const PROBE: Duration = Duration::from_millis(100);
const PROBE_EVERY: Duration = Duration::from_micros(500);
const PROBE_LEAD: Duration = Duration::from_millis(10);
/// How long the sweeps' client has there: past its longest deadline.
const CLIENT_RUN: Duration = Duration::from_millis(800);

/// Which replica X drops in [`Shape::Dropped`], and what it had applied of that.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dropped {
    /// X's leader, which applies the change it drove.
    Leader,
    /// X's leader, which crashes after it applied the change and restarts.
    LeaderRestarted,
    /// X's leader, which crashes as the change commits and restarts: its apply is durable or
    /// it is not.
    LeaderUnapplied,
    /// A follower, which the puts under way when the change ends go on feeding.
    FedPast,
}

/// What becomes of a move's change in [`Shape::Abandoned`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Abandoned {
    /// The joint entry is on the old leader and on node 4 and on no other when the leader
    /// loses its office. Another node leads X, without it.
    NewLeader,
    /// The joint entry is on the next leader too, which takes the change on.
    JointSurvives,
    /// The old leader loses its office during node 4's round, before it appends the joint
    /// entry, and is elected again.
    OldLeaderAgain,
    /// The leader keeps its office and does not hear node 4, so node 4's round goes on after
    /// the driver gave the move up.
    SameLeader,
    /// The same, and the leader does not hear node 4 again: it gives the change up as well.
    // D-245: a change whose new server is silent is given up.
    SilentNode,
}

/// How `n` comes to hold a right half its range dropped it from in [`Shape::SplitBorn`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitBorn {
    /// `n` leads the right half and drives the change that drops it.
    LedOut,
    /// `n` was cut off before the split, and creates the right half once the range has
    /// dropped it.
    CreatedLate,
}

/// Which schedule a run is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// A replica its range dropped.
    Dropped(Dropped),
    /// The blocked leader.
    Blocked,
    /// A replayed removal (R1). A node that asks no mark replays it, and the correct node comes
    /// back past it (D-211).
    Replayed,
    /// A learner restarted behind its log (#312's review).
    Restarted,
    /// A leader an install took past the change that dropped its asker (CE1).
    Installed,
    /// A move whose leader loses its office, or does not hear the node it is for (#309).
    Abandoned(Abandoned),
    /// A change that finds a collector's read waiting.
    Voided,
    /// A right half and its own change.
    SplitBorn(SplitBorn),
    /// The same, and `n` crashes inside the switch that deletes the right half.
    // D-167
    InTheSwitch(SplitBorn),
    /// A request after a collection (D-195).
    Unheld,
    /// A success of the replica that is gone.
    HeldSuccess,
    /// A range that comes back to a node that left it (#346).
    // D-211
    Back(Back),
    /// An old replica that stands in the way of a new one.
    // D-255
    InTheWay {
        /// The new range's leader commits nothing without its replica there: its other follower
        /// is down.
        needed: bool,
        /// The first answer to the node's question is lost.
        lost: bool,
    },
    /// The same, and the new range's leader crashes once the node has refused its stream: the next
    /// leader needs the node's vote.
    // D-255
    PromiseInTheWay,
}

impl Shape {
    /// Every shape.
    pub const ALL: [Self; 35] = [
        Shape::InTheWay {
            needed: false,
            lost: false,
        },
        Shape::InTheWay {
            needed: false,
            lost: true,
        },
        Shape::InTheWay {
            needed: true,
            lost: false,
        },
        Shape::InTheWay {
            needed: true,
            lost: true,
        },
        Shape::PromiseInTheWay,
        Shape::Dropped(Dropped::Leader),
        Shape::Dropped(Dropped::LeaderRestarted),
        Shape::Dropped(Dropped::LeaderUnapplied),
        Shape::Dropped(Dropped::FedPast),
        Shape::Blocked,
        Shape::Replayed,
        Shape::Restarted,
        Shape::Installed,
        Shape::Abandoned(Abandoned::NewLeader),
        Shape::Abandoned(Abandoned::JointSurvives),
        Shape::Abandoned(Abandoned::OldLeaderAgain),
        Shape::Abandoned(Abandoned::SameLeader),
        Shape::Abandoned(Abandoned::SilentNode),
        Shape::Voided,
        Shape::SplitBorn(SplitBorn::LedOut),
        Shape::SplitBorn(SplitBorn::CreatedLate),
        Shape::InTheSwitch(SplitBorn::LedOut),
        Shape::InTheSwitch(SplitBorn::CreatedLate),
        Shape::Unheld,
        Shape::HeldSuccess,
        Shape::Back(Back::TakenInTheMove),
        Shape::Back(Back::TakenBefore),
        Shape::Back(Back::LateStream),
        Shape::Back(Back::LateAppend),
        Shape::Back(Back::Restarted),
        Shape::Back(Back::StoreLost),
        Shape::Back(Back::Twice),
        Shape::Back(Back::SplitAgain),
        Shape::Back(Back::LaterTerm),
        Shape::Back(Back::SlowLeader),
    ];

    /// The shape's name: its stream of draws, and its failing seeds' traces.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Shape::Dropped(Dropped::Leader) => "collection-dropped-leader",
            Shape::Dropped(Dropped::LeaderRestarted) => "collection-dropped-restarted",
            Shape::Dropped(Dropped::LeaderUnapplied) => "collection-dropped-unapplied",
            Shape::Dropped(Dropped::FedPast) => "collection-dropped-fed-past",
            Shape::Blocked => "collection-blocked",
            Shape::Replayed => "collection-replayed",
            Shape::Restarted => "collection-restarted",
            Shape::Installed => "collection-installed",
            Shape::Abandoned(Abandoned::NewLeader) => "collection-new-leader",
            Shape::Abandoned(Abandoned::JointSurvives) => "collection-joint-survives",
            Shape::Abandoned(Abandoned::OldLeaderAgain) => "collection-old-leader-again",
            Shape::Abandoned(Abandoned::SameLeader) => "collection-same-leader",
            Shape::Abandoned(Abandoned::SilentNode) => "collection-silent-node",
            Shape::Voided => "collection-voided",
            Shape::SplitBorn(SplitBorn::LedOut) => "collection-led-out",
            Shape::SplitBorn(SplitBorn::CreatedLate) => "collection-created-late",
            Shape::InTheSwitch(SplitBorn::LedOut) => "collection-led-out-in-the-switch",
            Shape::InTheSwitch(SplitBorn::CreatedLate) => "collection-created-late-in-the-switch",
            Shape::Unheld => "collection-unheld",
            Shape::HeldSuccess => "collection-held-success",
            Shape::Back(how) => how.name(),
            Shape::InTheWay { needed, lost } => match (needed, lost) {
                (false, false) => "collection-in-the-way",
                (false, true) => "collection-in-the-way-lost",
                (true, false) => "collection-in-the-way-needed",
                (true, true) => "collection-in-the-way-needed-lost",
            },
            Shape::PromiseInTheWay => "collection-in-the-way-promise",
        }
    }

    fn threshold(self) -> u64 {
        match self {
            Shape::Replayed | Shape::Installed => THRESHOLD,
            Shape::Restarted => LAG_THRESHOLD,
            Shape::Back(how) => how.threshold(),
            _ => NO_CHECKPOINT,
        }
    }

    /// Whether the asker loses its store in this shape. Elsewhere a node that refuses its store
    /// fails the run.
    fn loses_the_store(self) -> bool {
        matches!(self, Shape::Back(how) if how.loses_the_store())
    }
}

/// A point of the schedule the driver reached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Mark {
    /// The asker's replica was collected before the schedule began, so it could be added back.
    Retired,
    /// X's leader accepted the change that adds the asker.
    Added,
    /// The asker refused its leader's checkpoint, which is from before its removal.
    // D-211
    Refused,
    /// The asker's replica was created from its leader's checkpoint.
    Created,
    /// The joint entry that adds the asker is on the leader.
    Joint,
    /// That joint entry committed.
    JointCommitted,
    /// The asker crashed, and came back.
    Restarted,
    /// The asker's read of X's descriptor left for X's leader.
    Asked,
    /// The leader an install took past the change took office.
    Leads,
    /// X's leader gave the change up that adds the asker, and accepted it again.
    // D-245: a change whose new server is silent is given up.
    AddedAgain,
    /// The operator's driver gave its move up.
    GivenUp,
    /// X's leader gave the change up that adds the asker.
    // D-245: a change whose new server is silent is given up.
    ChangeGivenUp,
    /// The operator asked for the move again.
    Retried,
    /// The bytes of the lost success were sent again.
    Released,
    /// The asker and the voter that knows nothing of its removal hear nobody but each other.
    // D-211
    Cut,
    /// The network is whole again.
    Healed,
    /// The asker applied the split of X again.
    SplitAgain,
    /// The asker lost its store as a voter of X with a mark beside it, and came back.
    // D-211
    Lost,
}

/// One node's replica of a range, as its last statement of its descriptor has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Held {
    /// The descriptor's generation.
    pub generation: u64,
    /// Its voters.
    pub voters: Vec<u64>,
}

/// What a leader made of one read of the asker's collector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ruling {
    /// The record.
    pub at: usize,
    /// The leader.
    pub server: u64,
    /// The descriptor it answered, or the cause it refused for.
    pub ruled: Result<Held, CollectionRefusal>,
}

/// One collection of the asker's replica.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Collection {
    /// The record.
    pub at: usize,
    /// The generation of the replica's own descriptor.
    pub generation: u64,
    /// The collected store's incarnation.
    pub incarnation: u64,
}

/// What one run built and traced.
#[derive(Clone, Debug)]
pub struct Report {
    /// The shape.
    pub shape: Shape,
    /// The seed.
    pub seed: u64,
    /// The range layer's variants the nodes ran.
    pub range_variants: RangeVariants,
    /// The cores' variants the nodes ran.
    // D-245
    pub core_variants: Variants,
    /// The run's trace.
    pub records: Vec<TraceRecord>,
    /// What the moirae export needs besides the records (D-052).
    pub run: RunHeader,
    /// The range whose replica is at stake: X, or the right half.
    pub range: u64,
    /// The leader that is asked.
    pub leader: u64,
    /// The node that asks.
    pub asker: u64,
    /// The points of the schedule the driver reached, each with the record it acted on.
    pub marks: BTreeMap<Mark, usize>,
    /// How the operator's moves ended, in order, in [`Shape::Abandoned`].
    pub moves: Vec<Moved>,
    /// The value X's key held when it was read back through the asker, and the one last
    /// written, in [`Shape::Abandoned`].
    pub read_back: Option<(Option<Bytes>, Bytes)>,
    /// What the prober's requests were answered, by their number, in [`Shape::Unheld`].
    pub probes: BTreeMap<u64, Reply>,
    /// How many requests the prober sent.
    pub probes_sent: usize,
    /// The sweeps' client's counts, in [`Shape::Unheld`].
    pub client: ClientStats,
    /// Which step the driver could not take, if one.
    pub unbuilt: Option<String>,
}

/// How a move ended, as its driver observed it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Moved {
    /// The driver saw it done, or gave it up.
    Ended(RebalancePhase),
    /// The driver found the source, the destination or the descriptor ineligible.
    Ineligible,
    /// The destination still held a replica.
    // D-234
    Occupied,
    /// The range's leader had another descriptor.
    // D-234
    Changed,
    /// The driver could not reach what it had to read.
    Unavailable,
}

/// The node of a record, as a server id: a scenario's node ids are its server ids.
fn node_of(record: &TraceRecord) -> Option<u64> {
    record.node.map(|node| u64::from(node.get()))
}

/// The configuration of X that `record` states for `server`: its index, its two sides, the
/// second empty where it is plain.
fn config_of(record: &TraceRecord, server: u64) -> Option<(u64, &[u64], &[u64])> {
    match &record.event {
        TraceEvent::RaftConfig {
            server: on,
            range: X,
            index,
            old,
            new,
            ..
        } if *on == server => Some((*index, old, new)),
        _ => None,
    }
}

/// The key the operator writes in `range`: X, its left half once it split, or its right one.
fn key_of(range: u64) -> Bytes {
    Bytes::from_static(if range == X { KEY } else { RIGHT_KEY }.as_bytes())
}

/// The payload `record` sends from server `from` to server `to`, and its messages about X.
fn sent_of_x(record: &TraceRecord, from: u64, to: u64) -> Option<(&Bytes, Vec<Message>)> {
    let TraceEvent::MessageSent {
        from: by,
        to: at,
        payload,
        ..
    } = &record.event
    else {
        return None;
    };
    if *by != server_addr(from) || *at != server_addr(to) || is_ranged(payload.bytes()) {
        return None;
    }
    let messages = raft::messages_of(payload)
        .into_iter()
        .filter_map(|(range, message)| (range == X).then_some(message))
        .collect();
    Some((payload.bytes(), messages))
}

/// What `record` says a leader made of a read of `asker`'s collector for `range`.
fn ruling(
    record: &TraceRecord,
    range: u64,
    asker: u64,
) -> Option<(u64, Result<Held, CollectionRefusal>)> {
    match &record.event {
        TraceEvent::RangeCollectionAnswered {
            server,
            range: of,
            asker: by,
            generation,
            voters,
            ..
        } if *of == range && *by == asker => Some((
            *server,
            Ok(Held {
                generation: generation.unwrap_or_default(),
                voters: voters.clone(),
            }),
        )),
        TraceEvent::RangeCollectionRefused {
            server,
            range: of,
            asker: by,
            cause,
        } if *of == range && *by == asker => Some((*server, Err(*cause))),
        _ => None,
    }
}

impl Report {
    /// The trace as moirae JSONL, written when it is asked for (D-052).
    ///
    /// # Panics
    ///
    /// If the trace does not export to moirae v2.
    #[must_use]
    pub fn jsonl(&self) -> String {
        self.run
            .to_moirae(&self.records, &Export::new(&ananke_shard::frame::studio))
            .expect("the collection trace exports to moirae v2")
    }

    /// Whether the driver built the schedule.
    ///
    /// # Errors
    ///
    /// The step it could not take, with the seed.
    pub fn built(&self) -> Result<(), String> {
        match &self.unbuilt {
            Some(why) => Err(format!(
                "seed {}: {} was not built: {why}",
                self.seed,
                self.shape.name()
            )),
            None => Ok(()),
        }
    }

    /// The record the driver acted on at `mark`.
    ///
    /// # Panics
    ///
    /// If the run never reached it, which [`Report::built`] says first.
    #[must_use]
    pub fn at(&self, mark: Mark) -> usize {
        *self
            .marks
            .get(&mark)
            .unwrap_or_else(|| panic!("seed {}: the run reached no {mark:?}", self.seed))
    }

    /// What leaders made of the asker's reads from record `from` on, in order.
    #[must_use]
    pub fn rulings(&self, from: usize) -> Vec<Ruling> {
        self.records
            .iter()
            .enumerate()
            .skip(from)
            .filter_map(|(at, record)| {
                let (server, ruled) = ruling(record, self.range, self.asker)?;
                Some(Ruling { at, server, ruled })
            })
            .collect()
    }

    /// How much longer the leader that made `ruling` would have waited for the asker before it
    /// gave its change up: [`SILENT_TIMEOUTS`] maximum election timeouts after it first accepted
    /// the change, or after the last answer to an append that it had of the asker since. `None` if
    /// no change that adds the asker waited there for its joint entry.
    ///
    /// A word of a stream counts for the leader too and is not counted here, so the leader waits
    /// for this long at the least.
    // D-245: a change whose new server is silent is given up.
    #[must_use]
    pub fn left_to_the_change(&self, ruling: &Ruling) -> Option<Duration> {
        let (range, leader, asker) = (self.range, ruling.server, self.asker);
        let mut answers: BTreeSet<MessageId> = BTreeSet::new();
        let mut heard = None;
        for record in &self.records[..ruling.at] {
            match &record.event {
                TraceEvent::RaftChangeAccepted {
                    range: of, voters, ..
                } if *of == range && node_of(record) == Some(leader) && voters.contains(&asker) => {
                    heard = heard.or(Some(record.decided));
                }
                TraceEvent::RaftChangeGivenUp { range: of, .. }
                    if *of == range && node_of(record) == Some(leader) =>
                {
                    heard = None;
                }
                TraceEvent::RaftConfig {
                    server, range: of, ..
                }
                | TraceEvent::RaftTerm {
                    server, range: of, ..
                } if *of == range && *server == leader => heard = None,
                TraceEvent::MessageSent { id, .. } => {
                    let answers_x =
                        sent_of_x(record, asker, leader).is_some_and(|(_, messages)| {
                            messages.iter().any(|message| {
                                matches!(message, Message::AppendEntriesResponse { .. })
                            })
                        });
                    if answers_x {
                        answers.insert(*id);
                    }
                }
                TraceEvent::MessageDelivered { id, .. } if answers.contains(id) => {
                    heard = heard.map(|_| record.at);
                }
                _ => {}
            }
        }
        let wait = election_max() * u32::try_from(SILENT_TIMEOUTS).expect("small");
        (heard? + wait).checked_duration_since(self.records[ruling.at].at)
    }

    /// The asker's collections of its replica from record `from` on, in order.
    #[must_use]
    pub fn collections(&self, from: usize) -> Vec<Collection> {
        self.records
            .iter()
            .enumerate()
            .skip(from)
            .filter(|(_, record)| node_of(record) == Some(self.asker))
            .filter_map(|(at, record)| match record.event {
                TraceEvent::RangeRemoved {
                    range,
                    generation,
                    incarnation,
                    cause: RangeRemovedCause::Collected,
                    ..
                } if range == self.range => Some(Collection {
                    at,
                    generation,
                    incarnation,
                }),
                _ => None,
            })
            .collect()
    }

    /// The generation the asker was answered before `collection`, the proof it acted on.
    #[must_use]
    pub fn proof_of(&self, collection: &Collection) -> Option<u64> {
        self.rulings(0)
            .into_iter()
            .filter(|ruling| ruling.at < collection.at)
            .filter_map(|ruling| ruling.ruled.ok())
            .map(|held| held.generation)
            .next_back()
    }

    /// How long after the change that dropped the asker committed `collection` was, where the
    /// trace holds that change: the latency SHARD.md §7 leaves to the replica's silence.
    #[must_use]
    pub fn latency_of(&self, collection: &Collection) -> Option<Duration> {
        let mut dropped = None;
        let mut leaders: BTreeMap<u64, u64> = BTreeMap::new();
        for record in &self.records[..collection.at] {
            match &record.event {
                TraceEvent::RaftConfig {
                    server,
                    range,
                    index,
                    old,
                    joint: false,
                    ..
                } if *range == self.range && !old.contains(&self.asker) => {
                    leaders.insert(*server, *index);
                }
                TraceEvent::RaftCommit {
                    server,
                    range,
                    index,
                    ..
                } if *range == self.range
                    && dropped.is_none()
                    && leaders.get(server).is_some_and(|end| end <= index) =>
                {
                    dropped = Some(record.at);
                }
                _ => {}
            }
        }
        Some(self.records[collection.at].at.duration_since(dropped?))
    }

    /// The asker's replica as it last stated it before record `at`.
    #[must_use]
    pub fn held_before(&self, at: usize) -> Option<Held> {
        let mut held = None;
        for record in self.records[..at]
            .iter()
            .filter(|record| node_of(record) == Some(self.asker))
        {
            match &record.event {
                TraceEvent::RangeCreated {
                    range,
                    generation,
                    voters,
                    ..
                }
                | TraceEvent::RangeDescriptor {
                    range,
                    generation,
                    voters,
                    ..
                } if *range == self.range => {
                    held = Some(Held {
                        generation: *generation,
                        voters: voters.clone(),
                    });
                }
                TraceEvent::RangeRemoved { range, .. } if *range == self.range => held = None,
                _ => {}
            }
        }
        held
    }

    /// Whether the crash of [`Shape::InTheSwitch`] kept the new name of `CURRENT`, and the
    /// deletion of the asker's replica with it. The trace says that the name was lost
    /// (`DirectoryEntryLost`). It does not say that it was kept: the replica is gone then, and
    /// the switch is in no record.
    ///
    /// # Errors
    ///
    /// The crash was not inside the switch.
    // D-167
    pub fn kept_in_the_switch(&self) -> Result<bool, String> {
        let events: Vec<&TraceEvent> = self.records[..=self.at(Mark::Restarted)]
            .iter()
            .filter(|record| node_of(record) == Some(self.asker))
            .map(|record| &record.event)
            .collect();
        let crash = events
            .iter()
            .position(|event| matches!(event, TraceEvent::NodeCrashed { .. }))
            .ok_or("the asker did not crash")?;
        let deleting = events[..crash].iter().rev().find_map(|event| match event {
            TraceEvent::SpanInstalled {
                manifest,
                added,
                repair: None,
                ..
            } if added.is_empty() => Some(*manifest),
            _ => None,
        });
        let switching = events[..crash].iter().rev().find_map(|event| match event {
            TraceEvent::ManifestWritten { number, .. } => Some(Some(*number)),
            TraceEvent::CurrentSwitched { .. } => Some(None),
            _ => None,
        });
        if deleting.is_none() || switching != Some(deleting) {
            return Err(format!(
                "manifest {deleting:?} deletes the asker's replica, and the asker crashed in the \
                 switch to {switching:?}"
            ));
        }
        let lost = events[..crash].iter().any(|event| {
            matches!(event, TraceEvent::DirectoryEntryLost { entry, op: DirEntryOp::Rename, .. }
                if entry.ends_with("CURRENT"))
        });
        let held = events[crash..].iter().any(|event| {
            matches!(event, TraceEvent::RangesRestated { ranges, .. }
                if ranges.contains(&self.range))
        });
        match (lost, held) {
            (true, true) => Ok(false),
            (false, false) => Ok(true),
            (true, false) => Err("CURRENT has its old name, and the replica is gone".to_owned()),
            (false, true) => Err("the crash came before CURRENT had its new name".to_owned()),
        }
    }

    /// Check 23's verdict on what the nodes kept of the replicas that they deleted, and on what
    /// they made after that.
    ///
    /// # Errors
    ///
    /// The first violation.
    // D-211
    pub fn returned(&self) -> Result<(), String> {
        ananke_shard::invariants::folded(&self.records).verdict_of(Fold::ReturnAfterRemoval)
    }

    /// Raft's checks under membership changes, and that no store was told twice that its loss is
    /// settled (D-212). It returns how often check 13 had an incoming voter to judge.
    ///
    /// # Errors
    ///
    /// The first violation.
    // D-216: the count.
    pub fn raft_checks(&self) -> Result<IncomingJudged, String> {
        let judged = self.raft_checks_before(self.records.len())?;
        invariants::settled_once(crate::traced(&self.records)).map(|()| judged)
    }

    /// Raft's checks under membership changes, of the records before record `end`, and how often
    /// check 13 had an incoming voter to judge there.
    ///
    /// # Errors
    ///
    /// The first violation.
    // D-211
    // D-216: the count.
    pub fn raft_checks_before(&self, end: usize) -> Result<IncomingJudged, String> {
        let checker = invariants::Checker::for_membership(
            BOOTSTRAP as usize,
            RaftConfig::default().election_ticks.0,
        );
        let checker = crate::answers::judged(checker, &self.records[..end]);
        checker.verdict().map(|()| checker.incoming_judged())
    }

    /// The first of `servers` to lead the range between the marks [`Mark::Cut`] and
    /// [`Mark::Healed`], by its record.
    // D-211
    #[must_use]
    pub fn led_apart(&self, servers: impl Fn(u64) -> bool) -> Option<usize> {
        let healed = self.marks.get(&Mark::Healed).copied();
        let mut apart = self.at(Mark::Cut)..healed.unwrap_or(self.records.len());
        apart.find(|&at| {
            matches!(self.records[at].event, TraceEvent::RaftLeader { server, range, .. }
                if range == self.range && servers(server))
        })
    }

    /// The first of the asker and the third voter of before the change to lead the range while
    /// they were alone, by its record. X's leader and node 4 are on the other side.
    // D-211
    #[must_use]
    pub fn led_alone(&self) -> Option<usize> {
        self.led_apart(|server| ![self.leader, JOINER].contains(&server))
    }

    /// Check 14's verdict on what leaders answered and on what a collection rests on.
    ///
    /// # Errors
    ///
    /// The first violation.
    pub fn removal_proof(&self) -> Result<(), String> {
        ananke_shard::invariants::folded(&self.records).verdict_of(Fold::RemovalProof)
    }

    /// The run's verdict: Raft's checks under membership changes, the range layer's folds with
    /// check 14 and the re-add window among them, the payload's shape and the first rises of
    /// a match, no node stopped or lost its store, and no vote after a loss where the shape has
    /// one (D-212). [`Shape::Abandoned`] moves a replica, so it asks check 15 too (D-168). The
    /// other shapes take voters off X on purpose. It returns how often check 13 had an incoming
    /// voter to judge.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    // D-216: the count.
    pub fn check(&self) -> Result<IncomingJudged, String> {
        self.checked_by(match self.shape {
            Shape::Abandoned(_) => ananke_shard::invariants::all_for_moves,
            _ => ananke_shard::invariants::all,
        })
    }

    /// [`Report::check`] with the re-add window's verdict left out: [`Shape::HeldSuccess`]
    /// makes the use that window names, and asks for its violation by itself.
    ///
    /// # Errors
    ///
    /// The first violation of any other check, with the seed.
    pub fn check_beside_the_readd_window(&self) -> Result<IncomingJudged, String> {
        self.checked_by(|records| {
            // D-224: every end that waits is asked, and not check 16's alone.
            ananke_shard::invariants::folded(records).ended_beside_the_readd_window()
        })
    }

    /// The timer check and the majority rule, asked of this run ([`Judged`]), and what the two
    /// had to judge. A node whose store the schedule lost may be left with no vote.
    ///
    /// # Errors
    ///
    /// The first violation, with the seed.
    pub fn judged(&self) -> Result<Judged, String> {
        let lost = self.shape.loses_the_store().then_some(self.asker);
        raft::Report::over_the_trace(self.seed, self.run.clone(), self.records.clone())
            .judged(&lost.into_iter().collect())
    }

    fn checked_by(
        &self,
        ranges: fn(&[TraceRecord]) -> Result<(), String>,
    ) -> Result<IncomingJudged, String> {
        let seed = self.seed;
        let fail = |what: String| Err(format!("seed {seed}: {what}"));
        for record in &self.records {
            // D-295
            if let Some((server, reason)) = crate::reads::failed(&record.event) {
                return fail(format!("server {server} failed: {reason}"));
            }
            match &record.event {
                TraceEvent::RaftRefused { server, reason }
                    if *server != self.asker || !self.shape.loses_the_store() =>
                {
                    return fail(format!("server {server} refused its store: {reason}"));
                }
                _ => {}
            }
        }
        let judged = match self.raft_checks() {
            Ok(judged) => judged,
            Err(violation) => return fail(violation),
        };
        if let Err(violation) = ranges(&self.records) {
            return fail(violation);
        }
        if let Err(violation) =
            raft::payload_is_well_formed(&self.records, &raft::Cluster::Node.hosted())
        {
            return fail(violation);
        }
        if let Err(violation) = raft::match_starts_are_first_rises(&self.records) {
            return fail(violation);
        }
        // D-212: last, as every scenario asks it.
        match invariants::no_vote_after_a_loss(crate::traced(&self.records)) {
            Ok(()) => Ok(judged),
            Err(violation) => fail(violation),
        }
    }
}

/// How often the nodes of a run left a range, and how often they came back to it. The drawn
/// sweeps print it at every tier and assert nothing of it.
// D-211
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Returns {
    /// The replicas that their nodes removed.
    pub removed: usize,
    /// The replicas made on a node that had removed one of the same range before.
    pub back: usize,
    /// The streams that a node refused because they are from before its removal.
    pub outdated: usize,
}

impl Returns {
    /// What the trace says of it.
    #[must_use]
    pub fn of(records: &[TraceRecord]) -> Self {
        let mut found = Self::default();
        let mut left: BTreeSet<(u64, u64)> = BTreeSet::new();
        for record in records {
            let Some(node) = node_of(record) else {
                continue;
            };
            match &record.event {
                TraceEvent::RangeRemoved { range, .. } => {
                    left.insert((node, *range));
                    found.removed += 1;
                }
                TraceEvent::RangeCreated { range, .. } => {
                    found.back += usize::from(left.contains(&(node, *range)));
                }
                TraceEvent::RaftSnapshotStartOver {
                    reason: StartOver::Outdated,
                    ..
                } => found.outdated += 1,
                _ => {}
            }
        }
        found
    }

    /// Adds another run's.
    pub fn add(&mut self, other: Self) {
        let Self {
            removed,
            back,
            outdated,
        } = other;
        self.removed += removed;
        self.back += back;
        self.outdated += outdated;
    }
}

impl std::fmt::Display for Returns {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} replicas removed by their nodes, {} made on a node that had removed one of the \
             range before, {} streams refused as from before a removal",
            self.removed, self.back, self.outdated
        )
    }
}

/// The simulator: the sweeps' delays, on the network and at the disk, and nothing dropped,
/// duplicated or rotted. Every fault of a run is the driver's.
#[must_use]
pub fn config(seed: u64) -> SimConfig {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.0;
    config.net.p_duplicate = 0.0;
    config.net.delay_min = Duration::from_millis(1);
    config.net.delay_max = Duration::from_millis(10);
    config.fs.p_durable = 1.0;
    config.fs.p_bitrot = 0.0;
    config.fs.latency_min = Duration::from_micros(100);
    config.fs.latency_max = Duration::from_millis(2);
    config.run_length_hint =
        SimConfig::run_length_hint_for(u32::try_from(NODES + 1).expect("small"), silence() * 3);
    config
}

/// The answers to what the operator or the prober sent, by the request's number.
type Replies = Arc<Mutex<BTreeMap<u64, Reply>>>;

/// How a move the operator started ended, once it did.
type Ending = Arc<Mutex<Option<Moved>>>;

fn lock<T>(what: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    what.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Sends `requests` from `at` to server `to`, one every `every`, and takes the answers until
/// each has one or `wait` is over since the last was sent.
async fn converse<E: Environment>(
    env: E,
    at: std::net::SocketAddr,
    to: u64,
    requests: Vec<RangedRequest>,
    (every, wait): (Duration, Duration),
    replies: Replies,
) {
    let Ok(sock) = env.net().bind(at).await else {
        return;
    };
    let mut waiting = requests.len();
    let mut requests = requests.into_iter().peekable();
    let mut next = env.clock().now();
    loop {
        while requests.peek().is_some() && env.clock().now() >= next {
            let Some(request) = requests.next() else {
                break;
            };
            if sock.send(server_addr(to), request.encode()).await.is_err() {
                return;
            }
            next += every;
        }
        let until = if requests.peek().is_some() {
            next
        } else {
            next + wait
        };
        let recv = pin!(sock.recv());
        let timer = pin!(env.clock().sleep_until(until));
        match race(&env, recv, timer).await {
            Either::Left(Ok((_, bytes))) => {
                if let Ok(answer) = RangedResponse::decode(bytes) {
                    lock(&replies).insert(answer.response.seq, answer.response.reply);
                    waiting = waiting.saturating_sub(1);
                    if waiting == 0 {
                        return;
                    }
                }
            }
            Either::Left(Err(_)) => return,
            Either::Right(()) => {
                if requests.peek().is_none() {
                    return;
                }
            }
        }
    }
}

/// Sends `frames` to server `to` from the `n`th address of its own, in their order: frames the
/// network held. Each arrives before the next is sent.
async fn release<E: Environment>(env: E, n: u64, to: u64, frames: Vec<Bytes>) {
    let Ok(sock) = env.net().bind(spread_addr(n)).await else {
        return;
    };
    for (at, bytes) in frames.into_iter().enumerate() {
        if at > 0 {
            env.clock().sleep(IN_FLIGHT).await;
        }
        let _ = sock.send(server_addr(to), bytes).await;
    }
}

/// The operator's move of a replica of X from node `from` to node `to`, driven to its end by
/// the move driver on a socket of its own, `n`.
async fn move_replica<E: Environment>(
    env: E,
    n: u64,
    initial: RangeDescriptor,
    (from, to): (u64, u64),
    patience: Duration,
    ending: Ending,
) {
    let roots = (1..=BOOTSTRAP)
        .map(|id| (ServerId(id), server_addr(id)))
        .collect();
    let Ok(mut driver) = MoveDriver::bind(
        env.clone(),
        admin_addr(n),
        800 + n,
        roots,
        Duration::from_millis(100),
    )
    .await
    else {
        return;
    };
    let started = driver
        .begin(&initial, ServerId(from), ServerId(to), patience)
        .await;
    let mut attempt = match started {
        Ok(MoveStart::Started(attempt)) => attempt,
        Ok(MoveStart::Ineligible) => {
            *lock(&ending) = Some(Moved::Ineligible);
            return;
        }
        Ok(MoveStart::Occupied) => {
            *lock(&ending) = Some(Moved::Occupied);
            return;
        }
        Ok(MoveStart::Changed) => {
            *lock(&ending) = Some(Moved::Changed);
            return;
        }
        Ok(MoveStart::Unavailable) | Err(_) => {
            *lock(&ending) = Some(Moved::Unavailable);
            return;
        }
    };
    loop {
        match driver.poll(&mut attempt).await {
            Ok(RebalancePhase::Began) => env.clock().sleep(Duration::from_millis(40)).await,
            Ok(phase) => {
                *lock(&ending) = Some(Moved::Ended(phase));
                return;
            }
            Err(_) => return,
        }
    }
}

/// What the records say so far of who leads, who holds what, and how far each replica applied.
#[derive(Default)]
struct Seen {
    /// Each range's latest leader: its term, and the server.
    leaders: BTreeMap<u64, (u64, u64)>,
    /// Each replica, by (server, range), as it last stated its descriptor.
    held: BTreeMap<(u64, u64), Held>,
    /// The term and index each replica last committed at, by (server, range).
    committed: BTreeMap<(u64, u64), (u64, u64)>,
    /// The last index each replica applied, by (server, range).
    applied: BTreeMap<(u64, u64), u64>,
    /// The term and the role each replica stated last, by (server, range).
    // D-211
    stands: BTreeMap<(u64, u64), (u64, &'static str)>,
}

impl Seen {
    fn push(&mut self, record: &TraceRecord) {
        match &record.event {
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                self.stands.insert((*server, *range), (*term, *role));
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                let latest = self.leaders.entry(*range).or_default();
                *latest = (*latest).max((*term, *server));
            }
            TraceEvent::RaftCommit {
                server,
                range,
                term,
                index,
            } => {
                self.committed.insert((*server, *range), (*term, *index));
            }
            TraceEvent::RaftApply {
                server,
                range,
                index,
                ..
            }
            | TraceEvent::RaftSnapshot {
                server,
                range,
                last_index: index,
                taken: false,
                ..
            } => {
                let applied = self.applied.entry((*server, *range)).or_default();
                *applied = (*applied).max(*index);
            }
            TraceEvent::RangeCreated {
                range,
                generation,
                voters,
                ..
            }
            | TraceEvent::RangeDescriptor {
                range,
                generation,
                voters,
                ..
            } => {
                if let Some(server) = node_of(record) {
                    self.held.insert(
                        (server, *range),
                        Held {
                            generation: *generation,
                            voters: voters.clone(),
                        },
                    );
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = node_of(record) {
                    self.held.remove(&(server, *range));
                    self.applied.remove(&(server, *range));
                }
            }
            _ => {}
        }
    }
}

/// The cluster under the driver, and the report it fills.
struct Bench {
    sim: Sim,
    nodes: Vec<NodeId>,
    operator: NodeId,
    seen: Seen,
    draw: moirae_sched::Pcg32,
    /// The sockets the operator has opened, and the last number it used.
    sockets: u64,
    seq: u64,
    report: Report,
}

/// Runs `shape` for `seed` under `range_variants`.
#[must_use]
pub fn run(seed: u64, shape: Shape, range_variants: RangeVariants) -> Report {
    run_on(seed, shape, range_variants, Variants::default())
}

/// [`run`] on cores with `core_variants`.
// D-245
#[must_use]
pub fn run_on(
    seed: u64,
    shape: Shape,
    range_variants: RangeVariants,
    core_variants: Variants,
) -> Report {
    let mut bench = Bench::new(seed, shape, (range_variants, core_variants));
    let driven = match shape {
        Shape::Dropped(how) => bench.dropped(how),
        Shape::Blocked => bench.blocked(),
        Shape::Replayed => bench.replayed(),
        Shape::Restarted => bench.restarted(),
        Shape::Installed => bench.installed(),
        Shape::Abandoned(how) => bench.abandoned(how),
        Shape::Voided => bench.voided(),
        Shape::SplitBorn(how) => bench.split_born(how),
        Shape::InTheSwitch(how) => bench.in_the_switch(how),
        Shape::Unheld => bench.unheld(),
        Shape::HeldSuccess => bench.held_success(),
        Shape::Back(how) => bench.back(how),
        Shape::InTheWay { needed, lost } => bench.in_the_way(needed, lost),
        Shape::PromiseInTheWay => bench.promise_in_the_way(),
    };
    bench.pump();
    bench.report.unbuilt = driven.err();
    // The header says whose each address is, so it is taken once the last one is bound.
    bench.report.run = bench.sim.run_header();
    bench.report
}

/// The fixture: the cluster, the operator and what the driver waits for.
impl Bench {
    fn new(
        seed: u64,
        shape: Shape,
        (range_variants, mut core_variants): (RangeVariants, Variants),
    ) -> Self {
        if shape == Shape::Back(Back::SlowLeader) {
            core_variants = Variant::LeaseTrustsTheClock.into();
        }
        let mut sim = Sim::with_panic_decoder(config(seed), &ananke_shard::frame::studio);
        let nodes: Vec<NodeId> = (1..=NODES)
            .map(|id| match shape {
                Shape::Back(Back::SlowLeader) if id == back::SLOW => {
                    sim.add_node_with_clock(0, back::SLOW_DRIFT)
                }
                _ => sim.add_node(),
            })
            .collect();
        let operator = sim.add_node();
        let run = sim.run_header();
        let bench = Self {
            sim,
            nodes,
            operator,
            seen: Seen::default(),
            draw: moirae_sched::stream(seed, shape.name()),
            sockets: 0,
            seq: 0,
            report: Report {
                shape,
                seed,
                range_variants,
                core_variants,
                records: Vec::new(),
                run,
                range: X,
                leader: 0,
                asker: 0,
                marks: BTreeMap::new(),
                moves: Vec::new(),
                read_back: None,
                probes: BTreeMap::new(),
                probes_sent: 0,
                client: ClientStats::default(),
                unbuilt: None,
            },
        };
        for id in 1..=NODES {
            bench.start(id);
        }
        bench
    }

    fn node(&self, id: u64) -> NodeId {
        self.nodes[usize::try_from(id).expect("small") - 1]
    }

    fn start(&self, id: u64) {
        self.start_after(id, false);
    }

    /// Starts node `id`, whose store is marked lost first where `lost` says so.
    fn start_after(&self, id: u64, lost: bool) {
        let mut config =
            split::server_config_of(id, self.report.range_variants, split::Shape::Vote);
        config.raft.snapshot_threshold = self.report.shape.threshold();
        config.raft.variants = self.report.core_variants;
        let env = self.sim.env(self.node(id));
        let inner = env.clone();
        env.spawn("node", async move {
            if lost {
                let dir = &config.engine.dir;
                ananke_raft::store::mark_store_lost(&inner, dir, "lost")
                    .await
                    .expect("the store's directory is there");
            }
            let _ = ananke_shard::server::run(inner, config).await;
        });
    }

    /// Takes what was traced since the last look.
    fn pump(&mut self) {
        let fresh = self.sim.trace_from(self.report.records.len());
        for record in &fresh {
            self.seen.push(record);
        }
        self.report.records.extend(fresh);
    }

    fn run_for(&mut self, duration: Duration) {
        self.sim.run_for(duration);
        self.pump();
    }

    /// The next record to come.
    fn now(&mut self) -> usize {
        self.pump();
        self.report.records.len()
    }

    fn mark(&mut self, mark: Mark, at: usize) {
        self.report.marks.insert(mark, at);
    }

    /// Runs until a record at or after `from` gives something, and returns the record's index
    /// and what it gave.
    fn until<T>(
        &mut self,
        from: usize,
        budget: Duration,
        what: &str,
        mut found: impl FnMut(&TraceRecord) -> Option<T>,
    ) -> Result<(usize, T), String> {
        let deadline = self.sim.now() + budget;
        let mut next = from;
        loop {
            self.pump();
            while next < self.report.records.len() {
                if let Some(hit) = found(&self.report.records[next]) {
                    return Ok((next, hit));
                }
                next += 1;
            }
            if self.sim.now() >= deadline {
                return Err(format!("{what}: not within {budget:?}"));
            }
            self.sim.run_for(SLICE);
        }
    }

    /// Runs until what the records say satisfies `holds`.
    fn until_seen(
        &mut self,
        budget: Duration,
        what: &str,
        mut holds: impl FnMut(&Seen) -> bool,
    ) -> Result<(), String> {
        let deadline = self.sim.now() + budget;
        loop {
            self.pump();
            if holds(&self.seen) {
                return Ok(());
            }
            if self.sim.now() >= deadline {
                return Err(format!("{what}: not within {budget:?}"));
            }
            self.sim.run_for(SLICE);
        }
    }

    /// The bootstrap nodes in a drawn order.
    fn bootstrap_drawn(&mut self) -> [u64; 3] {
        let mut left: Vec<u64> = (1..=BOOTSTRAP).collect();
        let mut take = || {
            let at = self.draw.below(left.len() as u64);
            left.remove(usize::try_from(at).expect("small"))
        };
        [take(), take(), take()]
    }

    /// Whom the shape asks, and who asks.
    fn cast(&mut self, leader: u64, asker: u64) {
        self.report.leader = leader;
        self.report.asker = asker;
    }

    /// Cuts every link between `a` and `b`, both ways.
    fn part(&mut self, a: u64, b: &[u64]) {
        for &b in b {
            self.sim.block(self.node(a), self.node(b));
            self.sim.block(self.node(b), self.node(a));
        }
    }

    fn block(&mut self, from: u64, to: u64) {
        self.sim.block(self.node(from), self.node(to));
    }

    /// Sends `commands` for `range` to server `to` from a socket of the operator's: the first
    /// one's number, and where the answers go.
    fn ask(&mut self, range: u64, to: u64, commands: Vec<Command>) -> (u64, Replies) {
        self.sockets += 1;
        let first = self.seq + 1;
        let requests: Vec<RangedRequest> = commands
            .into_iter()
            .map(|command| {
                self.seq += 1;
                RangedRequest {
                    range: RangeId(range),
                    generation: FIRST_GENERATION,
                    request: Request {
                        client: OPERATOR,
                        seq: self.seq,
                        command,
                    },
                }
            })
            .collect();
        let replies = Replies::default();
        let env = self.sim.env(self.operator);
        env.clone().spawn(
            "operator",
            converse(
                env,
                admin_addr(self.sockets),
                to,
                requests,
                (Duration::ZERO, ANSWER_WAIT),
                replies.clone(),
            ),
        );
        (first, replies)
    }

    /// Asks `range`'s leader for `command` until a record from now on gives something, and returns
    /// the record's index and what it gave. A leader that has lost its office, or cannot take
    /// the command yet, refuses it, so the operator asks whoever leads by then again.
    fn until_asked<T>(
        &mut self,
        range: u64,
        command: &Command,
        what: &str,
        mut found: impl FnMut(&TraceRecord) -> Option<T>,
    ) -> Result<(usize, T), String> {
        let from = self.now();
        let deadline = self.sim.now() + STEP;
        loop {
            let leader = self.leader_of(range)?;
            let _ = self.ask(range, leader, vec![command.clone()]);
            match self.until(from, ASK_AGAIN, what, &mut found) {
                Err(_) if self.sim.now() < deadline => {}
                hit => return hit,
            }
        }
    }

    /// The value server `to` answers `command` with as `range`'s leader, asked for until it
    /// gives one.
    fn read(&mut self, range: u64, to: u64, command: &Command) -> Result<Option<Bytes>, String> {
        let what = format!("node {to}'s answer to {command:?}");
        let deadline = self.sim.now() + STEP;
        loop {
            self.lead(range, to)?;
            let (seq, replies) = self.ask(range, to, vec![command.clone()]);
            let answered = self.until_seen(ASK_AGAIN, &what, |_| lock(&replies).contains_key(&seq));
            let reply = lock(&replies).get(&seq).cloned();
            match reply {
                Some(Reply::Outcome(Outcome::Value(value))) => return Ok(value),
                _ if self.sim.now() < deadline => {}
                reply => return Err(format!("{what} was {reply:?}: {answered:?}")),
            }
        }
    }

    fn leader_of(&self, range: u64) -> Result<u64, String> {
        self.seen
            .leaders
            .get(&range)
            .map(|(_, server)| *server)
            .ok_or_else(|| format!("range {range} has no leader"))
    }

    /// `server` leads `range` with everything it committed there applied, an entry of its own
    /// term included: a leader takes a change only then.
    fn settled(seen: &Seen, server: u64, range: u64) -> bool {
        let at = (server, range);
        seen.leaders.get(&range).is_some_and(|&(term, leader)| {
            leader == server
                && seen.committed.get(&at).is_some_and(|&(of, index)| {
                    of == term
                        && seen
                            .applied
                            .get(&at)
                            .is_some_and(|&applied| applied >= index)
                })
        })
    }

    /// Hands `range`'s leadership to `to`, unless it has it.
    fn lead(&mut self, range: u64, to: u64) -> Result<(), String> {
        self.leads(&[(range, to)])
    }

    /// Hands the leadership of each range of `wanted` to the server beside it. Whoever leads by
    /// then is asked again until all have it: a leader that its own change drops loses the
    /// office on the way. One request a range at a time: a second would have the new leader
    /// campaign again.
    fn leads(&mut self, wanted: &[(u64, u64)]) -> Result<(), String> {
        let what = format!("the ranges and their leaders are {wanted:?}");
        let deadline = self.sim.now() + STEP;
        loop {
            for &(range, to) in wanted {
                let from = self.leader_of(range)?;
                if from != to {
                    let _ = self.ask(range, from, vec![Command::Transfer { to }]);
                }
            }
            let led = self.until_seen(ASK_AGAIN, &what, |seen| {
                wanted
                    .iter()
                    .all(|&(range, to)| Self::settled(seen, to, range))
            });
            match led {
                Err(_) if self.sim.now() < deadline => {}
                led => return led,
            }
        }
    }

    /// Every range elects, and then `leader` leads X and `other` every other range, the meta
    /// range among them: a cut between X's leader and a third node cuts it from nothing else.
    fn place(&mut self, leader: u64, other: u64) -> Result<(), String> {
        let ranges = ROOT_RANGE..ROOT_RANGE + HOSTED;
        self.until_seen(STEP, "a leader for every range", |seen| {
            ranges.clone().all(|range| {
                seen.leaders
                    .get(&range)
                    .is_some_and(|&(_, server)| Self::settled(seen, server, range))
            })
        })?;
        let wanted: Vec<(u64, u64)> = ranges
            .clone()
            .map(|range| (range, if range == X { leader } else { other }))
            .collect();
        self.leads(&wanted)
    }

    /// Asks `range`'s leader for `voters` until it takes the change on: the record at which it
    /// did.
    fn change(&mut self, range: u64, voters: &[u64]) -> Result<usize, String> {
        let mut wanted = voters.to_vec();
        wanted.sort_unstable();
        let what = format!("a leader of range {range} accepts {wanted:?}");
        let voters = wanted.clone();
        self.until_asked(
            range,
            &Command::Change { voters },
            &what,
            |record| match &record.event {
                TraceEvent::RaftChangeAccepted {
                    range: of, voters, ..
                } if *of == range && *voters == wanted => Some(()),
                _ => None,
            },
        )
        .map(|(at, ())| at)
    }

    /// Each of `servers` states `range` at `generation`.
    fn reaches(&mut self, servers: &[u64], range: u64, generation: u64) -> Result<(), String> {
        let what = format!("range {range} at generation {generation} on {servers:?}");
        self.until_seen(STEP, &what, |seen| {
            servers.iter().all(|server| {
                seen.held
                    .get(&(*server, range))
                    .is_some_and(|held| held.generation == generation)
            })
        })
    }

    /// Asks X's leader for `count` puts at once, each of `bytes` or a few, and waits until it
    /// proposed them all: the last one's index. A leader that has just lost its office proposes
    /// none of them, and whoever leads by then is asked.
    fn puts(&mut self, count: usize, bytes: usize) -> Result<u64, String> {
        let what = format!("X's leader proposes {count} puts");
        let deadline = self.sim.now() + STEP;
        loop {
            let leader = self.leader_of(X)?;
            self.lead(X, leader)?;
            let from = self.now();
            let commands = (0..count)
                .map(|i| {
                    let mut value = format!("v{}", self.seq + 1 + i as u64).into_bytes();
                    value.resize(value.len().max(bytes), b'.');
                    Command::Put {
                        key: key_of(X),
                        value: Bytes::from(value),
                    }
                })
                .collect();
            let (first, _) = self.ask(X, leader, commands);
            let numbers = first..first + count as u64;
            let proposed = |record: &TraceRecord| match record.event {
                TraceEvent::RaftProposed {
                    range: X,
                    client: OPERATOR,
                    seq,
                    index,
                    ..
                } if numbers.contains(&seq) => Some(index),
                _ => None,
            };
            if self.until(from, ASK_AGAIN, &what, proposed).is_err() && self.sim.now() < deadline {
                continue;
            }
            let (mut missing, mut last) = (count, 0);
            self.until(from, STEP, &what, |record| {
                last = last.max(proposed(record)?);
                missing -= 1;
                (missing == 0).then_some(())
            })?;
            return Ok(last);
        }
    }

    fn applied(&self, server: u64, range: u64) -> u64 {
        self.seen
            .applied
            .get(&(server, range))
            .copied()
            .unwrap_or(0)
    }

    /// Writes to X until its leader has a checkpoint and has compacted its log to it. The
    /// checkpoint's last index is at or past the threshold, so as many entries again bring no
    /// other.
    fn checkpoint(&mut self, leader: u64) -> Result<u64, String> {
        let from = self.now();
        let threshold = self.report.shape.threshold();
        let more = threshold.saturating_sub(self.applied(leader, X));
        if more > 0 {
            let index = self.puts(usize::try_from(more).expect("small"), 0)?;
            self.until_seen(STEP, "the leader applies the puts", |seen| {
                seen.applied
                    .get(&(leader, X))
                    .is_some_and(|&applied| applied >= index)
            })?;
        }
        self.puts(1, 0)?;
        let (_, last) = self.until(from, STEP, "a checkpoint of X", |record| {
            match record.event {
                TraceEvent::RaftSnapshot {
                    server,
                    range: X,
                    last_index,
                    taken: true,
                    ..
                } if server == leader => Some(last_index),
                _ => None,
            }
        })?;
        self.compacted(from, leader, last)?;
        Ok(last)
    }

    fn compacted(&mut self, from: usize, leader: u64, past: u64) -> Result<(), String> {
        self.until(
            from,
            STEP,
            &format!("node {leader} compacts X through {past}"),
            |record| match record.event {
                TraceEvent::RaftCompacted {
                    server,
                    range: X,
                    through,
                } if server == leader && through >= past => Some(()),
                _ => None,
            },
        )
        .map(|_| ())
    }

    /// The record at which `server` states a joint configuration of X that names `node`, and
    /// the entry's index.
    fn joint(&mut self, from: usize, server: u64, node: u64) -> Result<(usize, u64), String> {
        let what = format!("node {server} holds a joint entry that names node {node}");
        self.until(from, STEP, &what, |record| {
            let (index, old, new) = config_of(record, server)?;
            (!new.is_empty() && (old.contains(&node) || new.contains(&node))).then_some(index)
        })
    }

    /// The record at which `server` states a plain configuration of X that leaves `node` out,
    /// and the entry's index.
    fn plain(&mut self, from: usize, server: u64, node: u64) -> Result<(usize, u64), String> {
        let what = format!("node {server} holds the end of the change that drops node {node}");
        self.until(from, STEP, &what, |record| {
            let (index, old, new) = config_of(record, server)?;
            (new.is_empty() && !old.contains(&node)).then_some(index)
        })
    }

    /// The record at which `server` commits X through `index`.
    fn commits(&mut self, from: usize, server: u64, index: u64) -> Result<usize, String> {
        let what = format!("node {server} commits X's entry {index}");
        self.until(from, STEP, &what, |record| match record.event {
            TraceEvent::RaftCommit {
                server: on,
                range: X,
                index: through,
                ..
            } if on == server && through >= index => Some(()),
            _ => None,
        })
        .map(|(at, ())| at)
    }

    /// The record at which `node` makes its replica of the range from a checkpoint, which has to
    /// be the one at `checkpoint` where the shape names one.
    fn created(
        &mut self,
        from: usize,
        node: u64,
        checkpoint: Option<u64>,
    ) -> Result<usize, String> {
        let of = self.report.range;
        let what = format!("node {node} makes its replica of range {of} from a checkpoint");
        let (at, floor) = self.until(from, STEP, &what, |record| match record.event {
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Snapshot,
                floor_index,
                ..
            } if range == of && node_of(record) == Some(node) => Some(floor_index),
            _ => None,
        })?;
        match checkpoint {
            Some(wanted) if wanted != floor => Err(format!(
                "node {node} was fed a checkpoint at {floor}, and not the one at {wanted}"
            )),
            _ => Ok(at),
        }
    }

    /// The record at which `node` refuses a checkpoint of X that is from before its removal.
    // D-211
    fn outdated(&mut self, from: usize, node: u64) -> Result<usize, String> {
        let what = format!("node {node} refuses a checkpoint of X from before its removal");
        self.until(from, STEP, &what, |record| match record.event {
            TraceEvent::RaftSnapshotStartOver {
                server,
                range: X,
                reason: StartOver::Outdated,
                ..
            } if server == node => Some(()),
            _ => None,
        })
        .map(|(at, ())| at)
    }

    /// Node `n` crashes and comes back with X: the record at which it restates it.
    fn reboot(&mut self, n: u64) -> Result<usize, String> {
        let from = self.now();
        self.sim.crash(self.node(n));
        self.sim.restart(self.node(n));
        self.start(n);
        let what = format!("node {n} restates X");
        self.until(from, STEP, &what, |record| match &record.event {
            TraceEvent::RangesRestated { ranges, .. }
                if node_of(record) == Some(n) && ranges.contains(&X) =>
            {
                Some(())
            }
            _ => None,
        })
        .map(|(at, ())| at)
    }

    /// The asker's next read of the range's descriptor, as it leaves for the leader.
    fn asks(&mut self, from: usize, leader: u64) -> Result<usize, String> {
        let (range, asker) = (self.report.range, self.report.asker);
        let what = format!("node {asker} asks node {leader} for range {range}'s descriptor");
        self.until(from, silence() * 2 + STEP, &what, |record| {
            let TraceEvent::MessageSent {
                from, to, payload, ..
            } = &record.event
            else {
                return None;
            };
            (*from == server_addr(asker)
                && *to == server_addr(leader)
                && is_ranged(payload.bytes())
                && CollectionRead::decode(payload.bytes().clone()).is_ok_and(|read| {
                    read.range == RangeId(range) && read.request.command == Command::DescribeRange
                }))
            .then_some(())
        })
        .map(|(at, ())| at)
    }

    /// What a leader makes of the asker's next read to reach one.
    fn ruled(&mut self, from: usize) -> Result<usize, String> {
        let (range, asker) = (self.report.range, self.report.asker);
        let what = format!("a leader rules on node {asker}'s read of range {range}");
        self.until(from, silence() * 2 + STEP, &what, |record| {
            ruling(record, range, asker).map(|_| ())
        })
        .map(|(at, ())| at)
    }

    /// The asker collects its replica.
    fn collects(&mut self, from: usize) -> Result<usize, String> {
        let (range, asker) = (self.report.range, self.report.asker);
        let what = format!("node {asker} collects range {range}");
        self.until(from, silence() * 2 + STEP, &what, |record| {
            (node_of(record) == Some(asker)
                && matches!(record.event, TraceEvent::RangeRemoved {
                    range: of, cause: RangeRemovedCause::Collected, ..
                } if of == range))
            .then_some(())
        })
        .map(|(at, ())| at)
    }

    /// The network whole, X at `generation` on each of `voters`, and a put applied on each of
    /// them: the range serves, and each replica is one of it.
    fn serves(&mut self, voters: &[u64], generation: u64) -> Result<Bytes, String> {
        self.sim.heal();
        self.reaches(voters, X, generation)?;
        self.writes(X, voters)
    }

    /// A put to `range`, applied on each of `voters`.
    fn writes(&mut self, range: u64, voters: &[u64]) -> Result<Bytes, String> {
        let leader = self.leader_of(range)?;
        self.lead(range, leader)?;
        let first = self.seq + 1;
        let value = Bytes::from(format!("w{first}"));
        let put = Command::Put {
            key: key_of(range),
            value: value.clone(),
        };
        let what = format!("a leader of range {range} proposes a put");
        let (_, index) = self.until_asked(range, &put, &what, |record| match record.event {
            TraceEvent::RaftProposed {
                range: of,
                client: OPERATOR,
                seq,
                index,
                ..
            } if of == range && seq >= first => Some(index),
            _ => None,
        })?;
        let what = format!("range {range}'s entry {index} applied on {voters:?}");
        self.until_seen(STEP, &what, |seen| {
            voters.iter().all(|server| {
                seen.applied
                    .get(&(*server, range))
                    .is_some_and(|&applied| applied >= index)
            })
        })?;
        Ok(value)
    }

    /// X's descriptor as the meta range has it.
    fn located(&mut self) -> Result<RangeDescriptor, String> {
        let meta = self.leader_of(META_RANGE)?;
        let key = key_of(X);
        let found = self.read(META_RANGE, meta, &Command::Lookup { key })?;
        found
            .and_then(|bytes| RangeDescriptor::decode(bytes).ok())
            .ok_or_else(|| "the meta range holds no descriptor of X".to_owned())
    }

    /// Starts the operator's move of a replica of X from node `from` to node 4, which it gives
    /// up after `patience`.
    fn moves(&mut self, from: u64, patience: Duration) -> Result<Ending, String> {
        let initial = self.located()?;
        self.sockets += 1;
        let ending = Ending::default();
        let env = self.sim.env(self.operator);
        env.clone().spawn(
            "operator move",
            move_replica(
                env,
                self.sockets,
                initial,
                (from, JOINER),
                patience,
                ending.clone(),
            ),
        );
        Ok(ending)
    }

    /// Runs until the move `ending` is for has ended, and takes down how.
    fn moved(&mut self, ending: &Ending) -> Result<Moved, String> {
        self.until_seen(silence() + STEP, "the move ends", |_| {
            lock(ending).is_some()
        })?;
        let moved = lock(ending).expect("it ended");
        self.report.moves.push(moved);
        Ok(moved)
    }
}

/// The schedules.
impl Bench {
    /// See [`Shape::Dropped`].
    fn dropped(&mut self, how: Dropped) -> Result<(), String> {
        let [l, m, o] = self.bootstrap_drawn();
        let fed = how == Dropped::FedPast;
        let (leader, n, kept) = if fed { (l, o, [l, m]) } else { (m, l, [m, o]) };
        self.cast(leader, n);
        self.place(l, m)?;
        self.writes(X, &[l, m, o])?;
        let dropped = self.change(X, &kept)?;
        match how {
            Dropped::Leader => self.reaches(&[n], X, 2)?,
            Dropped::LeaderRestarted => {
                self.reaches(&[n], X, 2)?;
                self.reboot(n)?;
            }
            Dropped::LeaderUnapplied => {
                let (_, end) = self.plain(dropped, l, n)?;
                self.commits(dropped, l, end)?;
                self.reboot(n)?;
            }
            Dropped::FedPast => {
                // Every answer of n's to one of these brings it what follows, though it is a
                // member no longer, and with that the commit of the change that dropped it.
                self.puts(BACKLOG, 0)?;
                self.reaches(&[n], X, 2)?;
            }
        }
        self.lead(X, leader)?;
        self.collects(dropped)?;
        self.writes(X, &kept)?;
        Ok(())
    }

    /// See [`Shape::Blocked`].
    fn blocked(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        self.change(X, &[l, m])?;
        self.reaches(&[l], X, 2)?;
        // n has waited half of its time when the change that adds it back is accepted, so it asks
        // while the leader still waits for it (D-245).
        self.nearly_silent(n, silence() / 2)?;
        // Nothing X's leader says reaches n: the change that adds it back waits on a learner
        // that hears nothing of it.
        self.block(l, n);
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        let round = self.ruled(added)?;
        // n catches up, and the cut falls again as the leader appends the joint entry.
        self.sim.heal();
        let (joint, _) = self.joint(round, l, n)?;
        self.block(l, n);
        self.mark(Mark::Joint, joint);
        self.ruled(joint)?;
        self.serves(&[l, m, n], 3)?;
        Ok(())
    }

    /// See [`Shape::Replayed`].
    fn replayed(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        // The checkpoint n will be fed first: of before the change that drops it.
        let checkpoint = self.checkpoint(l)?;
        let dropped = self.change(X, &[l, m])?;
        let (_, end) = self.plain(dropped, l, n)?;
        let retired = self.collects(dropped)?;
        self.mark(Mark::Retired, retired);
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        let created = self.returns(added, n, Some(checkpoint))?;
        if self.asks_no_mark() {
            // The leader sends n the log past the checkpoint, the change that dropped it
            // included.
            self.until(
                created,
                STEP,
                "the leader sends n the entries that dropped it",
                |record| {
                    let (_, messages) = sent_of_x(record, l, n)?;
                    messages
                        .iter()
                        .any(|message| {
                            matches!(message, Message::AppendEntries { entries, .. }
                                if entries.last().is_some_and(|last| last.index >= end))
                        })
                        .then_some(())
                },
            )?;
        }
        // Otherwise it was made from the leader's next checkpoint, which is of after that change.
        // What n says from here on is lost, so its round does not end.
        self.block(n, l);
        self.reaches(&[n], X, 2)?;
        // It hears its leader for half of the time that the leader waits for it. So when the
        // leader has given the change up and has taken it on again, n asks after another half
        // (D-245).
        self.run_for(silence() / 2);
        self.block(l, n);
        self.gives_up(added)?;
        let again = self.change(X, &[l, m, n])?;
        self.mark(Mark::AddedAgain, again);
        self.run_for(IN_FLIGHT);
        // n's words pass again. It has none for the leader until its collector's.
        self.sim.heal();
        self.block(l, n);
        let from = self.now();
        self.races(from, l, |_| {})?;
        self.serves(&[l, m, n], 3)?;
        Ok(())
    }

    /// X's leader gives its change up, after record `from`: the record at which it does.
    // D-245: a change whose new server is silent is given up.
    fn gives_up(&mut self, from: usize) -> Result<usize, String> {
        let what = "X's leader gives its change up";
        self.until(from, silence() * 2, what, |record| {
            matches!(record.event, TraceEvent::RaftChangeGivenUp { range: X, .. }).then_some(())
        })
        .map(|(at, ())| at)
    }

    /// The asker's read leaves for `l`, and the cut that kept `l`'s frames from it heals at
    /// that instant but for what `after` cuts again: `l`'s answer races its next append to the
    /// asker. Returns once `l` ruled on the read and what follows of that is over.
    fn races(&mut self, from: usize, l: u64, after: impl FnOnce(&mut Self)) -> Result<(), String> {
        let asked = self.asks(from, l)?;
        self.mark(Mark::Asked, asked);
        self.sim.heal();
        after(self);
        self.ruled(asked)?;
        self.run_for(IN_FLIGHT * 5);
        Ok(())
    }

    /// See [`Shape::Restarted`].
    fn restarted(&mut self) -> Result<(), String> {
        let ([l, m, o], n) = (self.bootstrap_drawn(), JOINER);
        self.cast(l, n);
        self.place(l, m)?;
        // The checkpoint node 4 will be fed, at generation 1, and the two changes above it.
        let checkpoint = self.checkpoint(l)?;
        self.change(X, &[l, m])?;
        self.reaches(&[l], X, 2)?;
        self.puts(LAG, 0)?;
        self.change(X, &[l, m, o])?;
        self.reaches(&[l], X, 3)?;
        // `o` goes on answering the leader and gets no entry from the large put on. So the
        // change that adds node 4 needs node 4's word, once to commit its joint entry and once
        // more to end.
        self.starve(l, o);
        self.puts(1, LARGE)?;
        let added = self.change(X, &[l, m, o, n])?;
        self.mark(Mark::Added, added);
        let created = self.created(added, n, Some(checkpoint))?;
        self.mark(Mark::Created, created);
        let (joint, index) = self.joint(added, n, n)?;
        self.mark(Mark::Joint, joint);
        // Its acknowledgement goes, and nothing more comes: not the end of the change.
        self.block(l, n);
        let committed = self.commits(joint, l, index)?;
        self.mark(Mark::JointCommitted, committed);
        let restarted = self.reboot(n)?;
        self.mark(Mark::Restarted, restarted);
        self.races(restarted, l, |bench| bench.starve(l, o))?;
        self.serves(&[l, m, o, n], 4)?;
        Ok(())
    }

    /// No frame as long as an entry of [`LARGE`] bytes passes from `from` to `to`, and every
    /// heartbeat does.
    fn starve(&mut self, from: u64, to: u64) {
        self.sim
            .limit_frames(self.node(from), self.node(to), split::FRAME_LIMIT);
    }

    /// See [`Shape::Installed`].
    fn installed(&mut self) -> Result<(), String> {
        let ([l, m, f], n) = (self.bootstrap_drawn(), JOINER);
        self.cast(f, n);
        self.place(l, m)?;
        self.change(X, &[l, m, f, n])?;
        self.reaches(&[l, m, f, n], X, 2)?;
        let dropped = self.change(X, &[l, m, f])?;
        let (_, joint) = self.joint(dropped, f, n)?;
        self.part(f, &[l, m, n]);
        self.commits(dropped, l, joint)?;
        // Node 4 hears no more of X, and asks nobody until `f` leads.
        self.part(n, &[l, m]);
        self.reaches(&[l], X, 3)?;
        // The leader compacts past the change without `f`, which it gives up waiting for.
        let from = self.now();
        let past = self.applied(l, X);
        self.puts(usize::try_from(THRESHOLD).expect("small") + 4, 0)?;
        self.compacted(from, l, past)?;
        self.sim.heal();
        self.part(n, &[l, m, f]);
        let what = "an install takes f past the change";
        self.until(from, STEP, what, |record| match record.event {
            TraceEvent::RaftSnapshot {
                server,
                range: X,
                last_index,
                taken: false,
                ..
            } if server == f && last_index >= past => Some(()),
            _ => None,
        })?;
        self.lead(X, f)?;
        let leads = self.now();
        self.mark(Mark::Leads, leads);
        self.sim.heal();
        self.collects(leads)?;
        self.serves(&[l, m, f], 3)?;
        Ok(())
    }

    /// See [`Shape::Abandoned`].
    fn abandoned(&mut self, how: Abandoned) -> Result<(), String> {
        let ([l, m, o], n) = (self.bootstrap_drawn(), JOINER);
        self.cast(l, n);
        // `m` is the leader the change survives on, and is cut from node 4 then.
        self.place(
            l,
            if how == Abandoned::JointSurvives {
                o
            } else {
                m
            },
        )?;
        self.registers(n)?;
        self.puts(4, 0)?;
        let from = self.now();
        // The driver gives the move up before node 4 asks, where the change is to outlive it.
        let outlived = matches!(how, Abandoned::SameLeader | Abandoned::SilentNode);
        let patience = if outlived { silence() / 2 } else { silence() };
        let first = self.moves(o, patience)?;
        let what = "the leader takes the move on";
        let (added, ()) = self.until(from, STEP, what, |record| match &record.event {
            TraceEvent::RaftChangeAccepted {
                range: X, voters, ..
            } if voters.contains(&n) => Some(()),
            _ => None,
        })?;
        self.mark(Mark::Added, added);
        if outlived {
            // The network keeps node 4's first answer, and the leader goes by the next one.
            let what = "node 4 answers its leader";
            self.until(added, STEP, what, |record| {
                let (_, messages) = sent_of_x(record, n, l)?;
                let mut messages = messages.iter();
                messages
                    .any(|message| matches!(message, Message::AppendEntriesResponse { .. }))
                    .then_some(())
            })?;
            // By the next look its last byte is written, and it cannot have arrived yet.
            self.sim.run_for(SLICE);
            if self.sim.hold_frames(self.node(n), self.node(l)) == 0 {
                return Err("node 4's first answer is not under way".to_owned());
            }
        }
        let created = self.created(added, n, None)?;
        self.mark(Mark::Created, created);
        match how {
            Abandoned::NewLeader => self.joint_stays_behind([l, m, o], added)?,
            Abandoned::JointSurvives => {
                self.joint_survives([l, m, o], added)?;
                // Node 4 hears nothing of the next leader, and asks it.
                self.block(m, n);
                let from = self.now();
                self.races(from, m, |_| {})?;
                self.moved(&first)?;
                self.serves(&[l, m, n], 2)?;
                return Ok(());
            }
            Abandoned::OldLeaderAgain => self.old_leader_again([l, m, o], created)?,
            Abandoned::SameLeader | Abandoned::SilentNode => {
                // What node 4 says of the checkpoint it installed is lost, and from then on it
                // hears nothing of the leader, so all it sends is its collector's requests.
                // Those arrive.
                self.part(n, &[l]);
                self.run_for(IN_FLIGHT);
                self.sim.heal();
                self.block(l, n);
                // Its first answer arrives only now. It says nothing of the checkpoint, and the
                // leader waits for half as long again from here (D-245).
                self.run_for(silence() / 2);
                self.sim.release_frames(self.node(n), self.node(l));
                self.moved(&first)?;
                let given_up = self.now();
                self.mark(Mark::GivenUp, given_up);
                self.ruled(given_up)?;
                if how == Abandoned::SameLeader {
                    self.serves(&[l, m, n], 2)?;
                    return Ok(());
                }
                // The way to node 4 stays closed until the leader has given the change up too.
                let dropped = self.gives_up(given_up)?;
                self.mark(Mark::ChangeGivenUp, dropped);
                self.sim.heal();
            }
        }
        // Nothing in X names node 4: it collects, the move is given up, and the operator moves
        // the replica again.
        self.collects(added)?;
        if !outlived {
            self.moved(&first)?;
        }
        let retried = self.now();
        self.mark(Mark::Retried, retried);
        let second = self.moves(o, silence())?;
        self.moved(&second)?;
        let written = self.serves(&[l, m, n], 2)?;
        let held = self.read(X, n, &Command::Get { key: key_of(X) })?;
        self.report.read_back = Some((held, written));
        Ok(())
    }

    /// Registers node `n`, which a move needs (SHARD.md §2, Q8).
    fn registers(&mut self, n: u64) -> Result<(), String> {
        let root = self.leader_of(ROOT_RANGE)?;
        let address = Bytes::from(server_addr(n).to_string());
        let added = self.read(
            ROOT_RANGE,
            root,
            &Command::AddNode {
                node: n,
                address,
                replaces: Some(0),
                store: None,
            },
        )?;
        added
            .map(|_| ())
            .ok_or_else(|| format!("the root did not register node {n}"))
    }

    /// The joint entry reaches node 4 and no other, and a node without it takes the office.
    fn joint_stays_behind(&mut self, [l, m, o]: [u64; 3], added: usize) -> Result<(), String> {
        let (joint, _) = self.joint(added, l, JOINER)?;
        self.mark(Mark::Joint, joint);
        self.block(l, m);
        self.block(l, o);
        // Node 4 holds the joint entry, and could win with it.
        self.part(JOINER, &[m, o]);
        self.joint(added, JOINER, JOINER)?;
        self.until_seen(STEP, "a node without the joint entry leads X", |seen| {
            Self::settled(seen, m, X) || Self::settled(seen, o, X)
        })?;
        self.sim.heal();
        Ok(())
    }

    /// The joint entry reaches `m` too, whose word never gets back, and `m` takes the office.
    fn joint_survives(&mut self, [l, m, o]: [u64; 3], added: usize) -> Result<(), String> {
        let (joint, _) = self.joint(added, l, JOINER)?;
        self.mark(Mark::Joint, joint);
        self.block(m, l);
        self.block(o, l);
        self.block(l, o);
        // Neither the old leader nor node 4, which hold the entry too, can win: the one is
        // heard by nobody, and the other not by `o`.
        self.block(JOINER, o);
        self.joint(added, m, JOINER)?;
        self.joint(added, JOINER, JOINER)?;
        self.block(l, m);
        self.block(l, JOINER);
        let from = self.now();
        self.until(from, STEP, "node m leads X", |record| match record.event {
            TraceEvent::RaftLeader {
                server, range: X, ..
            } if server == m => Some(()),
            _ => None,
        })?;
        self.sim.heal();
        Ok(())
    }

    /// Node 4 has its replica and the leader does not hear it, so the round goes on, and the
    /// leader loses its office with nothing appended and is elected again.
    fn old_leader_again(&mut self, [l, m, o]: [u64; 3], created: usize) -> Result<(), String> {
        self.block(JOINER, l);
        self.block(m, l);
        self.block(o, l);
        let what = "the leader loses its office";
        self.until(created, STEP, what, |record| match record.event {
            TraceEvent::RaftTerm {
                server,
                range: X,
                role: "follower",
                ..
            } if server == l => Some(()),
            _ => None,
        })?;
        self.sim.heal();
        // Somebody leads X in a later term, and hands the office back if it is not `l`.
        let (term, _) = self.seen.leaders.get(&X).copied().unwrap_or_default();
        self.until_seen(STEP, "X has a leader again", |seen| {
            seen.leaders
                .get(&X)
                .is_some_and(|&(of, server)| of > term && Self::settled(seen, server, X))
        })?;
        self.lead(X, l)
    }

    /// See [`Shape::Voided`].
    fn voided(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        self.change(X, &[l, m])?;
        self.reaches(&[l], X, 2)?;
        // The puts reach the leader just before the read does, commit together and apply one
        // at a time. The read waits for the last of them.
        self.nearly_silent(n, BACKLOG_LEAD)?;
        let from = self.now();
        let commands = (0..BACKLOG)
            .map(|i| Command::Put {
                key: key_of(X),
                value: Bytes::from(format!("b{i}")),
            })
            .collect();
        let _ = self.ask(X, l, commands);
        let asked = self.asks(from, l)?;
        self.mark(Mark::Asked, asked);
        let id = match &self.report.records[asked].event {
            TraceEvent::MessageSent { id, .. } => *id,
            _ => return Err("the read's record is no send".to_owned()),
        };
        self.until(asked, STEP, "the read reaches the leader", |record| {
            matches!(record.event, TraceEvent::MessageDelivered { id: of, .. } if of == id)
                .then_some(())
        })?;
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        self.serves(&[l, m, n], 3)?;
        Ok(())
    }

    /// Runs until `lead` before node `n`, which X's leader has stopped talking to, has heard
    /// nothing for as long as its collector waits.
    fn nearly_silent(&mut self, n: u64, lead: Duration) -> Result<(), String> {
        self.run_for(IN_FLIGHT * 3);
        let heard = self
            .last_heard(n)
            .ok_or_else(|| format!("node {n} never heard X's leader"))?;
        let early = (heard + silence())
            .checked_sub(lead)
            .ok_or("the read is due at once")?;
        self.sim.run_until(early);
        Ok(())
    }

    /// When node `n` last had a frame of X that a leader sends: what its collector's clock
    /// runs from.
    fn last_heard(&self, n: u64) -> Option<Instant> {
        let mut leaders: BTreeSet<MessageId> = BTreeSet::new();
        let mut last = None;
        for record in &self.report.records {
            match &record.event {
                TraceEvent::MessageSent { id, .. } => {
                    let a_leaders = (1..=NODES)
                        .filter_map(|from| sent_of_x(record, from, n))
                        .flat_map(|(_, messages)| messages)
                        .any(|message| {
                            matches!(
                                message,
                                Message::AppendEntries { .. }
                                    | Message::InstallSnapshot { .. }
                                    | Message::TimeoutNow { .. }
                            )
                        });
                    if a_leaders {
                        leaders.insert(*id);
                    }
                }
                TraceEvent::MessageDelivered { id, .. } if leaders.contains(id) => {
                    last = Some(record.at);
                }
                _ => {}
            }
        }
        last
    }

    /// See [`Shape::SplitBorn`].
    fn split_born(&mut self, how: SplitBorn) -> Result<(), String> {
        let (from, [l, m, n]) = self.right_half_dropped(how)?;
        self.collects(from)?;
        // `n` is a voter of X still, and applies what X writes.
        self.writes(X, &[l, m, n])?;
        self.writes(self.report.range, &[l, m])?;
        // It restates what it holds, which is X past the split, and the right half it owes no
        // more (check 8).
        let restarted = self.reboot(n)?;
        self.mark(Mark::Restarted, restarted);
        self.writes(X, &[l, m, n])?;
        Ok(())
    }

    /// See [`Shape::InTheSwitch`]. A run of the same seed that nothing cuts says when the switch
    /// of the deletion ends, which is when the removal is traced. This one is the same run up to
    /// its crash, which comes before that by less than the disk's least delay. So the directory's
    /// sync is under way, and the rename before it is done.
    // D-167
    fn in_the_switch(&mut self, how: SplitBorn) -> Result<(), String> {
        let of = &self.report;
        let mut whole = Self::new(of.seed, of.shape, (of.range_variants, of.core_variants));
        let (from, _) = whole.right_half_dropped(how)?;
        let removed = whole.collects(from)?;
        let ends = whole.report.records[removed].at;
        let (_, [l, m, n]) = self.right_half_dropped(how)?;
        let least = config(self.report.seed).fs.latency_min.as_nanos();
        let short = 1 + self.draw.below(u64::try_from(least).expect("small") - 1);
        let crash = ends
            .checked_sub(Duration::from_nanos(short))
            .ok_or("the switch ends as the run starts")?;
        self.sim.run_until(crash);
        let restarted = self.reboot(n)?;
        self.mark(Mark::Restarted, restarted);
        if !self.report.kept_in_the_switch()? {
            self.collects(restarted)?;
        }
        self.writes(X, &[l, m, n])?;
        self.writes(self.report.range, &[l, m])?;
        Ok(())
    }

    /// X splits, and the right half's own change drops `n`: the record it all follows, and the
    /// nodes, `n` last.
    fn right_half_dropped(&mut self, how: SplitBorn) -> Result<(usize, [u64; 3]), String> {
        let [l, m, n] = self.bootstrap_drawn();
        let led = how == SplitBorn::LedOut;
        self.cast(if led { m } else { l }, n);
        self.place(l, m)?;
        self.writes(X, &[l, m, n])?;
        self.leases_ids(l)?;
        if !led {
            self.part(n, &[l, m]);
        }
        let from = self.now();
        let right = self.splits()?;
        self.report.range = right;
        self.until_seen(STEP, "the right half has a leader", |seen| {
            [l, m, n]
                .iter()
                .any(|server| Self::settled(seen, *server, right))
        })?;
        if led {
            // `n` leads the right half, and the change it drives is its own removal.
            self.reaches(&[l, m, n], right, 2)?;
            self.lead(right, n)?;
            self.change(right, &[l, m])?;
            self.reaches(&[n], right, 3)?;
            self.lead(right, m)?;
        } else {
            self.lead(right, l)?;
            self.change(right, &[l, m])?;
            self.reaches(&[l, m], right, 3)?;
            // `n` takes the split from X's log, and makes a replica of a range that has
            // dropped it.
            self.sim.heal();
        }
        Ok((from, [l, m, n]))
    }

    /// X's leader `l` has a block of range ids. It names a right half from its node's block, which
    /// the root grants it. It has one before a cut: asked for from a node that is cut off, none
    /// comes.
    fn leases_ids(&mut self, l: u64) -> Result<(), String> {
        self.until(0, STEP, "a block of range ids for X's leader", |record| {
            matches!(record.event, TraceEvent::RangeIdsLeased { node, .. } if node == l)
                .then_some(())
        })?;
        self.run_for(IN_FLIGHT);
        Ok(())
    }

    /// Splits X at [`SPLIT_KEY`]: the right half.
    fn splits(&mut self) -> Result<u64, String> {
        let key = Bytes::from_static(SPLIT_KEY.as_bytes());
        let split = Command::Split { key, right: 0 };
        self.until_asked(X, &split, "X splits", |record| match record.event {
            TraceEvent::RangeSplit {
                range: X, right, ..
            } => Some(right),
            _ => None,
        })
        .map(|(_, right)| right)
    }

    /// See [`Shape::Unheld`].
    fn unheld(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        self.change(X, &[l, m])?;
        self.reaches(&[l], X, 2)?;
        // A request every half millisecond from before the collector's first read on: they reach
        // `n` before the collection, while it holds the replica, and after it.
        self.nearly_silent(n, PROBE_LEAD)?;
        let from = self.now();
        let probes = Replies::default();
        let count = u64::try_from(PROBE.as_nanos() / PROBE_EVERY.as_nanos()).expect("small");
        let requests: Vec<RangedRequest> = (0..count)
            .map(|seq| RangedRequest {
                range: RangeId(X),
                generation: FIRST_GENERATION,
                request: Request {
                    client: PROBER,
                    seq,
                    command: Command::Put {
                        key: key_of(X),
                        value: Bytes::from(format!("p{seq}")),
                    },
                },
            })
            .collect();
        self.report.probes_sent = requests.len();
        let env = self.sim.env(self.operator);
        env.clone().spawn(
            "prober",
            converse(
                env,
                spread_addr(1),
                n,
                requests,
                (PROBE_EVERY, ANSWER_WAIT),
                probes.clone(),
            ),
        );
        let asked = self.asks(from, l)?;
        self.mark(Mark::Asked, asked);
        let retired = self.collects(asked)?;
        self.mark(Mark::Retired, retired);
        self.run_for(PROBE + IN_FLIGHT * 3);
        self.report.probes.clone_from(&lock(&probes));
        // The sweeps' client, whose cache still names `n` for X.
        let stats = raft::SharedStats::default();
        let mut cache = Cache::seeded(&raft::node_descriptors());
        cache.set_hint(RangeId(X), ServerId(n));
        let key = Bytes::from_static(CLIENT_KEY.as_bytes());
        let script = vec![
            raft::Scripted::op(ClientOp::Put {
                key: key.clone(),
                value: Bytes::from_static(b"v1"),
            }),
            raft::Scripted::op(ClientOp::Get { key }),
        ];
        let env = self.sim.env(self.operator);
        env.clone().spawn(
            "client",
            raft::client_with(
                raft::Cluster::Node,
                env,
                (CLIENT, BOOTSTRAP),
                stats.clone(),
                self.report.range_variants,
                raft::ClientKeys {
                    count: 1,
                    name: |_| Bytes::from_static(CLIENT_KEY.as_bytes()),
                    fallback: crate::ranges::range_of_key,
                },
                cache,
                Some(script),
            ),
        );
        self.run_for(CLIENT_RUN);
        self.report.client = lock(&stats).clone();
        self.serves(&[l, m], 2)?;
        Ok(())
    }

    /// See [`Shape::HeldSuccess`].
    fn held_success(&mut self) -> Result<(), String> {
        let [l, m, n] = self.bootstrap_drawn();
        self.cast(l, n);
        self.place(l, m)?;
        // A leader sends a node nothing of its own accord once it has appended the entry that
        // drops it, and answers what the node says. So n holds that entry where a word of its
        // was on the way at that moment, and where none was it is added back and dropped again.
        let mut generation = 1;
        let (holds, end) = loop {
            let dropped = self.change(X, &[l, m])?;
            generation += 1;
            let what = "n holds the end of the change";
            let held = self.until(dropped, IN_FLIGHT * 8, what, |record| {
                let (index, old, new) = config_of(record, n)?;
                (new.is_empty() && !old.contains(&n)).then_some(index)
            });
            match held {
                Ok(held) => break held,
                Err(why) if generation > 2 * AGAIN => return Err(why),
                Err(_) => {
                    self.change(X, &[l, m, n])?;
                    generation += 1;
                    self.reaches(&[l, m, n], X, generation)?;
                }
            }
        };
        // Its word that it holds it is lost, and the leader, hearing nothing, sends no more.
        self.block(n, l);
        let (_, held) = self.until(holds, STEP, "n acknowledges it", |record| {
            let (payload, messages) = sent_of_x(record, n, l)?;
            messages
                .iter()
                .any(|message| {
                    matches!(message, Message::AppendEntriesResponse {
                        success: true, match_index, ..
                    } if *match_index == end)
                })
                .then(|| payload.clone())
        })?;
        self.run_for(IN_FLIGHT);
        self.sim.heal();
        let retired = self.collects(holds)?;
        self.mark(Mark::Retired, retired);
        let added = self.change(X, &[l, m, n])?;
        self.mark(Mark::Added, added);
        let released = self.now();
        self.mark(Mark::Released, released);
        let env = self.sim.env(self.operator);
        env.clone().spawn("relay", release(env, 1, l, vec![held]));
        self.serves(&[l, m, n], generation + 1)?;
        Ok(())
    }
}
