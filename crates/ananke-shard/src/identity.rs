//! Who a node is (ananke#43): what stands on its disk, and what a start does with it.
//!
//! A node takes an empty engine for a new one. So a node whose disk was lost, or is not mounted,
//! votes as if it had never seen anything, and an acknowledged write can be lost. This module tells
//! the two apart. A disk gets a number once, drawn by the node itself on an operator's word: the
//! number of the *store*. It stands in two places: in the file `NODE` beside the engine
//! ([`mod@file`]), and in the engine's own marker ([`ananke_raft::store::Marker::Whole`]). `NODE` says
//! that the node is a *member* only when the engine is whole, and it says so last. So where it says
//! so and no such engine is there, the engine is lost and never new. Where there is no `NODE`, the
//! node waits for an operator, and founds and votes for nothing.
//!
//! [`mod@step`] decides what a start does, without touching anything, so that a model can try every
//! order of events. [`mod@disk`] looks for it, and does what it says.
//!
//! A server goes by it only where [`ServerConfig::identity`](crate::server::ServerConfig::identity)
//! is set, and nothing sets it yet but tests.
// D-306

pub mod disk;
pub mod file;
pub mod founding;
pub mod step;

pub use disk::{Began, Disk};
pub use file::{NodeFile, Order, Peer, Run, Standing};
pub use founding::{Asked, Here, Packet, To, Told};
pub use step::{Action, Configured, End, Event, Failure, State};

use ananke_raft::store::MarkerVariant;

/// Who a node is, as its server needs it: what [`Action::Run`] says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Identity {
    /// The number of its store, which its engine's marker names.
    pub store: u64,
    /// Whether its engine was built after a loss ([`NodeFile::rebuilt`]).
    // D-309
    pub rebuilt: bool,
}

/// Which rules a node goes by. The first is right. Each of the others leaves one out, for a test
/// that has to notice it.
// D-306
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Variant {
    /// Every rule.
    #[default]
    Correct,
    /// Known-buggy: the store's number stands in a second line of the engine's marker
    /// ([`MarkerVariant::NumberInTheSecondLine`]).
    NumberInTheSecondLine,
    /// Known-buggy: a `NODE` that a later version has written counts as damaged.
    LaterIsDamaged,
    /// Known-buggy: a marker that a later version has written counts as one of a loss.
    LaterIsLost,
    /// Known-buggy: nobody compares the sum in the engine's marker ([`MarkerVariant::SumNotCompared`]).
    MarkerSumNotCompared,
    /// Known-buggy: an engine whose making was cut off before its mark was whole is taken for
    /// somebody else's.
    CutEngineIsForeign,
    /// Known-buggy: a node that joins removes whatever stands where its engine goes.
    RemovesByPath,
    /// Known-buggy: nobody compares the number in the engine's marker with the one in `NODE`.
    EngineNotCompared,
    /// Known-buggy: a node with a blank disk takes itself for new, as before D-306.
    BlankFounds,
    /// Known-buggy: a re-seed that was cut off before its engine was marked counts as an engine
    /// that is gone.
    NoMarkerIsGone,
    /// Known-buggy: only the name of its directory says whether an engine was built after a loss, as
    /// before D-309.
    // D-309
    RebuiltByName,
    /// Known-buggy: the first of the three is a member as soon as it has the list, and asks nobody
    /// whether the others have it.
    // D-309
    MemberBeforeAllHaveTheList,
    /// Known-buggy: one of the others leaves a founding for any other one, also with the list.
    // D-309
    LeavesWithTheList,
    /// Known-buggy: `NODE` says `member` before the engine is there.
    // D-309
    MemberFirst,
    /// Known-buggy: a start that finds the list and no engine makes none, and the founding stops.
    // D-309
    ListAlone,
}

impl Variant {
    /// How this variant reads and writes an engine's marker.
    #[must_use]
    pub fn marker(self) -> MarkerVariant {
        match self {
            Variant::NumberInTheSecondLine => MarkerVariant::NumberInTheSecondLine,
            Variant::LaterIsLost => MarkerVariant::LaterIsLost,
            Variant::MarkerSumNotCompared => MarkerVariant::SumNotCompared,
            _ => MarkerVariant::Correct,
        }
    }
}
