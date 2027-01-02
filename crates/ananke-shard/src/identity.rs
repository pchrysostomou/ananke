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
//! is set. The program sets it for each node (D-310), and most scenarios of the simulator do not.
//!
//! On the wire [`mod@head`] stands in front of each packet and says who sends it and which store it is
//! for, and [`mod@named`] is the socket that writes and checks it. [`run`] starts a server so.
// D-306, D-308

pub mod disk;
pub mod file;
pub mod founding;
pub mod head;
mod keep;
pub mod lists;
pub mod named;
pub mod ordered;
pub mod replacing;
pub mod step;
pub mod wire;

pub use disk::{Began, Disk};
pub use file::{NodeFile, Order, Peer, Run, Standing};
pub use founding::{Asked, Here, Packet, To, Told};
pub use named::Named;
pub use ordered::Replaces;
pub use replacing::Replacing;
pub use step::{Action, Configured, End, Event, Failure, State};
pub use wire::Wire;

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;

use ananke_env::{Either, Environment, race};
use ananke_raft::store::MarkerVariant;
use ananke_raft::types::ServerId;
use ananke_storage::WriteBatch;

use crate::server::{ServerConfig, bind, every_range, initial_state};

/// Who a node is, as its server and its socket need it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    /// What `NODE` says. Its store's number is the one that the engine's marker names.
    pub node: NodeFile,
    /// The three nodes that founded the cluster, in the order of their numbers.
    pub three: [u64; 3],
    /// Where the configuration has each of them.
    pub places: BTreeMap<u64, SocketAddr>,
    /// The address that this node binds.
    pub listen: SocketAddr,
    /// The rules that it goes by.
    pub rules: Variant,
}

impl Identity {
    /// Who the node of `config` is, by its `NODE`.
    ///
    /// # Errors
    ///
    /// `config` does not name three nodes that found the cluster, or no address of one of them.
    pub fn new(config: &ServerConfig, node: NodeFile, rules: Variant) -> io::Result<Self> {
        let mut three: Vec<u64> = config.bootstrap.iter().map(|id| id.0).collect();
        three.sort_unstable();
        let places: BTreeMap<u64, SocketAddr> = config
            .servers
            .iter()
            .filter(|(id, _)| three.contains(&id.0))
            .map(|(id, at)| (id.0, *at))
            .collect();
        let three = <[u64; 3]>::try_from(three)
            .ok()
            .filter(|three| three.iter().all(|id| places.contains_key(id)))
            .ok_or_else(|| {
                let what =
                    "a node that knows who it is needs the addresses of the three that found";
                io::Error::new(io::ErrorKind::InvalidInput, what)
            })?;
        Ok(Self {
            node,
            three,
            places,
            listen: config.listen,
            rules,
        })
    }

    /// The three with their names in place of addresses ([`named::name`]): what range 0 has of them from
    /// its first state on, and what the digest of the configuration covers. So the first state is the
    /// same bytes at each node and at each re-seed, whatever address a file has.
    #[must_use]
    pub fn founders(&self) -> Vec<(ServerId, SocketAddr)> {
        let at = |id: u64| match self.rules {
            Variant::AddressInTheFirstState => self.places[&id],
            _ => named::name(ServerId(id)),
        };
        self.three
            .iter()
            .map(|id| (ServerId(*id), at(*id)))
            .collect()
    }

    /// What the engine of this node begins with: the first state of the cluster that `config` founds where
    /// the node is one of the three, and nothing elsewhere.
    #[must_use]
    pub fn first_state(&self, config: &ServerConfig) -> Option<WriteBatch> {
        let ranges = every_range(config);
        self.three
            .contains(&self.node.node)
            .then(|| initial_state(&config.bootstrap, &self.founders(), &ranges, &ranges).0)
    }
}

/// Runs the server of a node that knows who it is: `config` has the addresses as its file has them, and
/// `node` is what its `NODE` says. Inside the server each node has its name in place of its
/// address, this one too, and its socket is a [`Named`]: `bound` is the one on which the node waited until
/// it was a member ([`Wire`]), and `None` binds the address here.
///
/// Whoever has waited gives the socket on and does not bind a second time. A real listener lives in a task
/// that ends some time after its socket is dropped, so the address can still be taken then, and what comes
/// between the two binds is lost.
///
/// Beside the server runs the one task that writes `NODE` from here on, and it asks the others where they
/// are (`identity::keep`). The node ends with the first of the two that ends, and its socket with it.
///
/// # Errors
///
/// Those of [`crate::server::run`] and of [`Identity::new`], and an [`End`] where `NODE` cannot be written.
// D-308, D-310, D-311
pub async fn run<E: Environment>(
    env: E,
    mut config: ServerConfig,
    node: NodeFile,
    rules: Variant,
    bound: Option<Named<E>>,
) -> io::Result<()> {
    let identity = Identity::new(&config, node, rules)?;
    // D-327: a node beyond the three has a name too, in the records of range 0 as well.
    config.listen = named::name(config.id);
    for (id, at) in &mut config.servers {
        *at = named::name(*id);
    }
    let sock = match bound {
        Some(bound) => {
            bound.becomes(identity.clone());
            bound
        }
        None => {
            let sock = bind(&env, identity.listen).await?;
            Named::node(env.clone(), sock, identity.clone())
        }
    };
    let sock = Arc::new(sock);
    let disk = Disk::new(env.clone(), config.engine.clone(), None, rules);
    let keeps = pin!(keep::keep(&env, &sock, &disk));
    config.identity = Some(identity);
    // D-312: a vote, its answer and the word name the store that they are for.
    config.raft.names_stores = true;
    // D-316: and a store that was built after a loss votes again, once it is told so.
    config.raft.rebuilt_stores_vote = rules != Variant::RebuiltStaysSilent;
    let server = pin!(crate::server::run_at(
        env.clone(),
        config,
        Some(sock.clone())
    ));
    let ended = match race(&env, server, keeps).await {
        Either::Left(ended) => ended,
        Either::Right(why) => Err(io::Error::other(why)),
    };
    sock.ends();
    ended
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
    /// Known-buggy: a store that was built after a loss never votes again, as before D-316.
    // D-316
    RebuiltStaysSilent,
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
    /// Known-buggy: a packet names no store that it is for, and nobody looks. So a yes to a vote counts
    /// for whoever has the address by then.
    // D-308
    NoReceiver,
    /// Known-buggy: what comes from one of the three has its real address as the sender. The server
    /// knows them by their names, so it takes no answer to a lookup.
    RealAddressAsFrom,
    /// Known-buggy: range 0's first state has the addresses that the node's own file has.
    AddressInTheFirstState,
    /// Known-buggy: a node that is no member yet gives a client's request to whoever reads.
    JoiningTakesClients,
    /// Known-buggy: `NODE` keeps the addresses of the founding, as before D-311.
    // D-311
    PlaceNotKept,
    /// Known-buggy: a late packet of an earlier start says where a node is now.
    // D-311
    LatePacketMovesAt,
    /// Known-buggy: a question does not say where the node is that asks, as before D-311.
    // D-311
    AskMovesNothing,
    /// Known-buggy: a node goes on sending to where another one is than it thinks, as before D-311.
    // D-311
    WrongOneStays,
    /// Known-buggy: a node takes the packets of whoever goes by another list, and of a store that is not
    /// on file, as before D-314.
    // D-314
    CountsNotCompared,
    /// Known-buggy: a node goes by a joined list before it is on its disk.
    // D-314
    ListUsedBeforeWritten,
    /// Known-buggy: where two lists are joined, the lower count wins too.
    // D-314
    LowerCountWins,
    /// Known-buggy: a node takes the list out of an answer that no open question asked for.
    // D-314
    ListFromAnyHere,
    /// Known-buggy: any answer ends the asking, also one by another list. Who gave it may not have the
    /// asker's store on file. This node asks nobody for the count of its ranges either: both others would hear it by
    /// those questions, whatever ends the asking, and nobody would see the fault.
    // D-314, D-320
    AnyAnswerEnds,
    /// Known-buggy: a node answers who asks from a new address before that address is on its disk. It asks nobody for
    /// the count of its ranges either, since those questions would hide the fault as with [`Self::AnyAnswerEnds`].
    // D-314, D-320
    AnswersBeforeKept,
    /// Known-buggy: every order that has begun on a disk is taken for a founding, as before D-318.
    // D-318
    ReplaceFounds,
    /// Known-buggy: a node runs on whose number has another store by now, as before D-318.
    // D-318
    OldStoreStays,
    /// Known-buggy: a node takes the list of a member also where another store has that one's place by now.
    // D-319
    ListFromAnyStore,
    /// Known-buggy: a new store has its place once one of the two others has it on its list.
    // D-319
    RunsAfterOneAnswer,
    /// Known-buggy: a new store asks for its place once one of the two others has answered.
    // D-319
    AsksOne,
    /// Known-buggy: the answer of a store counts whose place another one has by now.
    // D-319
    OldStoreAnswers,
    /// Known-buggy: a new store is a member before its engine is marked as lost.
    // D-319
    MemberBeforeLost,
    /// Known-buggy: a new store begins with an engine that is whole and has nothing.
    // D-319
    ReplacedOpensFresh,
    /// Known-buggy: a node takes a new store also where it has other counts for the two others.
    // D-319
    TakeWithoutCompare,
    /// Known-buggy: a node takes a second store under a count that it has given already.
    // D-319
    OneCountTwice,
    /// Known-buggy: a new store is asked for and taken also where a node is not settled.
    // D-319
    UnsettledTakes,
    /// Known-buggy: a node that has the new store already counts for a no while it is not settled.
    // D-319
    UnsettledSaysNo,
    /// Known-buggy: a node says that it has the new store before that is on its disk.
    // D-323
    TakenBeforeWritten,
    /// Known-buggy: a new store asks for its place on without asking whether both are still settled.
    // D-319
    TakesUnasked,
    /// Known-buggy: only before its first write does a new store ask whether somebody hears the old one.
    // D-319
    TakesBesideTheOld,
    /// Known-buggy: a rebuilt node counts its own replicas alone, and asks nobody which ranges it lacks.
    // D-320
    RangeNotComeIsSettled,
    /// Known-buggy: a rebuilt node that does not know in how many ranges it is not settled says 0.
    // D-320
    UnknownIsSettled,
    /// Known-buggy: a rebuilt node answers whoever asks with the number that it has, and not only with one for which it
    /// asked the others after that question.
    // D-320
    NumberAtHandAnswers,
    /// Known-buggy: a node has no line for a node beyond the three, and hears whichever store has answered for it last,
    /// as before D-327.
    // D-327
    BeyondByLastAnswer,
    /// Known-buggy: what a node knows of the others beyond the three never comes to its disk.
    // D-327
    BeyondNotKept,
    /// Known-buggy: an answer of a node beyond the three brings its list of the three as well, and such a node takes that
    /// list from whichever member gives it.
    // D-327
    BeyondSpeaksForTheThree,
    /// Known-buggy: a node beyond the three takes their list from any one of them, also where the two others have refused
    /// what stands there.
    // D-327
    BeyondGoesByOne,
    /// Known-buggy: a node lays every line of its list beside the three counts of a head that asks for a new store's
    /// place, as before D-327.
    // D-327
    AllLinesCompared,
    /// Known-buggy: range 0 compares no store, as before D-330, so it says "done" to each machine that says it is
    /// the node on record.
    // D-330
    StoreNotCompared,
    /// Known-buggy: range 0 puts the store of an `AddNode` in the place of whatever it has on record, also where the
    /// record has changed since the command was made.
    // D-330
    ReplacesIgnored,
    /// A rebuilt node asks nobody which ranges it lacks, and never knows in how many it is not settled. Everything else
    /// goes by the rules. So a test sees what they do without those questions, which both others hear.
    // D-320
    CountAsksNobody,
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

    /// Whether a rebuilt node asks the others which ranges it lacks. By those questions they hear it every two seconds.
    // D-320
    pub(crate) fn asks_for_the_count(self) -> bool {
        let silent = [
            Variant::CountAsksNobody,
            Variant::AnyAnswerEnds,
            Variant::AnswersBeforeKept,
        ];
        !silent.contains(&self)
    }
}
