//! What a node does with what it finds on its disk: [`State::step`], which touches nothing itself.
//!
//! Whoever drives it does the actions of a step in their order, each when the one before has ended,
//! and then says [`Event::Done`]. Where one fails he leaves the rest and says [`Event::Failed`]. A
//! crash can come between any two of them, and the next start goes on from what the disk has then.
//!
//! The first of these that fits a start holds. The numbers are the rows of the design's table.
//!
//! | | Found | Does |
//! |---|---|---|
//! | 1 | no data directory | ends |
//! | 2 | another process has the directory | ends |
//! | 5 | the system gives an error | ends |
//! | 6a | `NODE` or the newest marker is a later version's | ends, and says that the disk is healthy |
//! | 3 | neither `NODE` nor an engine | waits for an order |
//! | 4 | no `NODE`, but an engine | ends |
//! | 6 | `NODE` is damaged | ends |
//! | 8 | `joining restore` or `add` | ends: this version cannot finish it |
//! | 8a | `joining replace` | goes on with it ([`mod@super::ordered`]), but ends where the file names another node or founding, or the engine is not its own |
//! | 7 | `joining init` | ends on an engine that is not its own; else goes on, or only waits where the file names another node or founding |
//! | 9, 10 | a member, but not the file's node, or of another founding | ends |
//! | 11 | a member, and no engine was ever marked there | ends: the engine is gone |
//! | 12 | the newest engine is whole, with another number or none | ends |
//! | 13 | with the right one | runs |
//! | 14 | the newest one lost state, or its re-seed never ended | runs, and the server re-seeds as ever |
//!
//! Row 6a stands before 4 and 6, which tell a person how to give a disk up: nobody is told that of
//! a disk that only needs the newer program. Row 15, another disk that has taken this one's place,
//! comes with the packets, and ends a server that runs ([`mod@super::named`]).
// D-306, D-318, D-323

use std::collections::BTreeMap;
use std::fmt;

use ananke_env::TraceEvent;
use ananke_raft::store::{Marker, joining_mark};

use super::founding::{Asked, Here, Packet, To, Told};
use super::head::{self, Head, Refused};
use super::ordered::Replaces;
use super::replacing::{Replacing, Waits};
use super::{NodeFile, Order, Standing, Variant};
use crate::reseed::FIRST_GENERATION;

/// Who the program's own configuration says that this node is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Configured {
    /// The node's number.
    pub node: u64,
    /// The digest of the cluster's part.
    pub founding: u32,
    /// The nodes that found the cluster. The smallest of them begins ([`mod@super::founding`]).
    // D-309
    pub three: [u64; 3],
}

/// What a look at the data directory found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Found {
    /// There is no such directory.
    NoDirectory,
    /// Another process has it. The program finds that out by its lock, before the look.
    Locked,
    /// The system gave this error.
    Unreadable(String),
    /// It is there.
    There {
        /// What `NODE` says.
        node: NodeSays,
        /// What stands under the engine's name.
        engine: EngineSays,
    },
}

/// What `NODE` says, where the system could read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NodeSays {
    /// There is no such file.
    Missing,
    /// What the file says.
    Read(super::file::Read),
}

/// What stands in the data directory by names that begin with the engine's.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EngineSays {
    /// The directory that the configuration names.
    pub first: Option<EngineDir>,
    /// Whether anything else is there: a later generation, or what the node keeps of a range that
    /// it has left. Only a member has any of it.
    pub others: bool,
    /// The generation of the newest engine, and what its marker says.
    pub newest: Option<(u64, Marker)>,
}

/// The configured engine directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineDir {
    /// Its marker, byte for byte.
    pub marker: Option<Vec<u8>>,
    /// Whether nothing but the format's record is there beside the marker.
    pub bare: bool,
}

/// Whose engine a joining node finds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Own {
    /// None is there.
    None,
    /// Its own, whose making was cut off. It never ran, so it may be removed and made anew.
    Cut,
    /// Its own and whole. No replica was ever made on it, since `member` comes first.
    Whole,
    /// Somebody else's, or nobody can say whose.
    Foreign,
}

impl EngineSays {
    /// Whose engine this is to a node that joins with the store of the number `store`.
    ///
    /// Its own is (a) empty or has the format's record alone, (b) has besides that a mark which is
    /// a beginning of the one that this node writes, (c) has that mark, or (d) is marked whole
    /// with this number.
    #[must_use]
    pub fn own(&self, store: u64, variant: Variant) -> Own {
        let Some(first) = &self.first else {
            return if self.others { Own::Foreign } else { Own::None };
        };
        if variant == Variant::RemovesByPath {
            return Own::Cut;
        }
        if self.others {
            return Own::Foreign;
        }
        let same = |there: u64| there == store || variant == Variant::EngineNotCompared;
        let joining = joining_mark(store);
        let marker = first.marker.as_deref();
        // (b) asks for a bare directory as (a) does. The mark is written there before anything
        // else, and an engine with something in it and half a mark can be one whose own node was
        // marking it as lost.
        let begun = first.bare && marker.is_none_or(|bytes| joining.starts_with(bytes));
        match Marker::of_under(marker, variant.marker()) {
            _ if marker == Some(joining.as_slice()) => Own::Cut,
            Marker::Whole(Some(there)) if same(there) => Own::Whole,
            Marker::Lost(why)
                if variant == Variant::EngineNotCompared && why.starts_with("joining ") =>
            {
                Own::Cut
            }
            _ if begun && variant != Variant::CutEngineIsForeign => Own::Cut,
            _ => Own::Foreign,
        }
    }
}

/// Something that happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The process has begun.
    Start,
    /// The look that a step asked for has ended.
    Found(Found),
    /// Every action of the last step has ended well.
    Done,
    /// One of them has not, and none behind it was begun.
    Failed(Failure),
    /// A minute has gone by.
    Minute,
    /// A second has gone by. The number here and in the next two is a new random one, never 0: a
    /// cluster, a store or a question gets it, if the step needs one.
    // D-309
    Second(u64),
    /// An operator's order.
    // D-309
    Order(Asked, u64),
    /// Another node's packet, and the place that it came from.
    // D-309
    Packet(String, Packet, u64),
    /// The order `replace`.
    // D-323
    Replace(Replaces),
    /// Another node's answer, whole, while a `replace` is under way. The number is as above.
    // D-323
    Answer(Head, head::Here, u64),
    /// Another node's no to a `Take` of this one.
    // D-323
    No(Head, Refused),
}

/// Why an action failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    /// `NODE`, or the engine, is not what this process last saw there. Nothing was touched.
    NotMine,
    /// The disk has no room, with the system's words.
    NoRoom(String),
    /// Another error of the system.
    Disk(String),
}

/// Something to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Record this.
    Say(TraceEvent),
    /// Look at the data directory, and answer with [`Event::Found`] in place of [`Event::Done`].
    Look,
    /// Write this into `NODE`, if the file there is still the one of before.
    Write(NodeFile),
    /// Take the engine out that this store's node began to make, under the same condition.
    RemoveEngine(u64),
    /// Make the engine of this store, up to its whole mark.
    MakeEngine(u64),
    /// Make an engine for this store that has nothing but its format's record and the mark of a loss.
    // D-319
    MarkLost(u64),
    /// Run the server on this store. `None` is a server that founds: only [`Variant::BlankFounds`]
    /// says it.
    Run(Option<u64>),
    /// Send this.
    // D-309
    Send(To, Packet),
    /// Say to who gave the last order what has come of it.
    // D-309
    Tell(Told),
    /// End the process.
    End(End),
}

/// Why a node ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    /// Row 1.
    NoDirectory,
    /// Row 2.
    Locked,
    /// A disk was mounted over the directory, or taken away, while the node was at work there.
    AnotherDisk,
    /// Row 4.
    NoName,
    /// Row 5, and any other error of the system.
    Disk(String),
    /// The disk has no room.
    NoRoom(String),
    /// Row 6.
    Damaged,
    /// Row 6a, with the form.
    Later(u32),
    /// Row 7, where the engine is not the node's own, and row 12.
    AnotherEngine,
    /// Row 8.
    CannotRestore,
    /// Row 8, with another order that a later version has begun here, and the number of the node that it is of.
    // D-318
    CannotFinish(Order, u64),
    /// Row 9, with the number of the node whose directory it is.
    AnotherNode(u64),
    /// Row 10.
    AnotherFounding,
    /// Row 11.
    EngineGone,
    /// Row 15: this node's number has another store, which is the last of so many.
    // D-318
    Replaced(u64),
}

impl std::error::Error for End {}

impl From<Failure> for End {
    fn from(failure: Failure) -> Self {
        match failure {
            Failure::NotMine => End::AnotherDisk,
            Failure::NoRoom(error) => End::NoRoom(error),
            Failure::Disk(error) => End::Disk(error),
        }
    }
}

impl fmt::Display for End {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            End::NoDirectory => write!(f, "there is no data directory: is its disk mounted?"),
            End::Locked => write!(f, "another process has the data directory"),
            End::AnotherDisk => write!(f, "another disk is in the data directory's place now"),
            End::NoName => write!(f, "the engine there has no NODE beside it: whose is it?"),
            End::Disk(error) => write!(f, "the disk cannot be used: {error}"),
            End::NoRoom(error) => write!(f, "the disk has no room: {error}"),
            End::Damaged => write!(f, "NODE is damaged, in both its copies"),
            End::Later(form) => write!(
                f,
                "written by a later version, in form {form}: start that version, the disk is \
                 healthy"
            ),
            End::AnotherEngine => write!(f, "the engine there is not the one of this NODE"),
            End::CannotRestore => write!(f, "this version cannot restore a store"),
            End::CannotFinish(order, _) => {
                write!(f, "this version cannot finish a `{}`", order.as_str())
            }
            End::AnotherNode(node) => write!(f, "this is the data directory of node {node}"),
            End::AnotherFounding => write!(f, "the store belongs to another [cluster]"),
            End::EngineGone => write!(f, "the engine is gone: is its disk mounted?"),
            End::Replaced(count) => {
                write!(
                    f,
                    "another disk has taken the place of this one (count {count})"
                )
            }
        }
    }
}

/// Where a node is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum At {
    /// Nothing is known of the disk yet.
    Starting,
    /// It waits, with a blank directory or while it joins.
    Waiting,
    /// It does what the last step said. `NODE` holds this once that is done, and the engine of this
    /// store is whole then or it is not.
    Doing(NodeFile, bool),
    /// A server runs, or the process ends.
    Left,
}

/// A node before its server runs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub(super) is: Configured,
    pub(super) random: u32,
    pub(super) variant: Variant,
    pub(super) node: Option<NodeFile>,
    pub(super) at: At,
    /// Whether the engine of `node`'s store is whole.
    pub(super) whole: bool,
    /// An order that waits for the others' answers: whom it gives up, and the number of the new store.
    pub(super) order: Option<(Option<u64>, u64)>,
    /// The question that is open. It ends with the next write.
    pub(super) question: Option<u64>,
    /// What the others have answered to it that counts for something.
    pub(super) heard: BTreeMap<u64, Here>,
    /// For how many seconds the first of the three has said nothing of this node's cluster.
    pub(super) silent: u32,
    /// An order `replace` that is under way, and for what it waited when the trace last said so.
    // D-323
    pub(super) replaces: Option<(Replacing, Option<Waits>)>,
}

impl State {
    /// A process that is about to begin. `random` is the number that this start has drawn.
    #[must_use]
    pub fn new(is: Configured, random: u32, variant: Variant) -> Self {
        Self {
            is,
            random,
            variant,
            node: None,
            at: At::Starting,
            whole: false,
            order: None,
            question: None,
            heard: BTreeMap::new(),
            silent: 0,
            replaces: None,
        }
    }

    /// What `NODE` holds as far as this process knows. A new one counts once it is on the disk.
    #[must_use]
    pub fn node(&self) -> Option<&NodeFile> {
        self.node.as_ref()
    }

    /// What is done about `event`.
    pub fn step(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::Start => vec![Action::Look],
            Event::Found(found) if self.at == At::Starting => self.begin(found),
            Event::Found(found) if self.at == At::Waiting => self.again(found),
            Event::Minute if self.at == At::Waiting => vec![Action::Look],
            Event::Done => {
                if let At::Doing(node, whole) = std::mem::replace(&mut self.at, At::Left) {
                    let joins = node.standing != Standing::Member;
                    self.at = if joins { At::Waiting } else { At::Left };
                    self.node = Some(node);
                    self.whole = whole;
                    self.question = None;
                    self.heard.clear();
                    if let Some((steps, _)) = &mut self.replaces {
                        steps.done();
                        // D-324: whoever typed it hears that the store is written before the first `Take`, which
                        // goes out by what both others say from here on.
                        if joins {
                            return vec![Action::Tell(Told::Replaces(true, None))];
                        }
                    } else if joins {
                        return vec![self.waits_for()];
                    }
                }
                Vec::new()
            }
            Event::Failed(failure) => self.end(failure.into()),
            // D-309
            Event::Packet(at, packet, fresh) => self.packet(&at, packet, fresh),
            // D-323
            Event::Second(fresh) if self.at == At::Waiting && self.replaces() => {
                self.order_second(fresh)
            }
            Event::Answer(head, here, fresh) if self.at == At::Waiting => {
                self.order_hears(|steps| steps.hears(&head, &here, fresh))
            }
            Event::No(head, no) if self.at == At::Waiting => self.order_hears(|steps| {
                steps.refused(&head, &no);
                Vec::new()
            }),
            Event::Replace(order) if matches!(self.at, At::Waiting | At::Left) => {
                self.replace(order)
            }
            Event::Second(fresh) if self.at == At::Waiting => self.second(fresh),
            Event::Order(asked, fresh) if matches!(self.at, At::Waiting | At::Left) => {
                self.order(asked, fresh)
            }
            Event::Found(_) | Event::Minute | Event::Second(_) | Event::Order(..) => Vec::new(),
            Event::Replace(_) | Event::Answer(..) | Event::No(..) => Vec::new(),
        }
    }

    /// The look of a start: the rows of the table, in their order.
    fn begin(&mut self, found: Found) -> Vec<Action> {
        let (node, engine) = match found {
            Found::NoDirectory => return self.end(End::NoDirectory),
            Found::Locked => return self.end(End::Locked),
            Found::Unreadable(error) => return self.end(End::Disk(error)),
            Found::There { node, engine } => (node, engine),
        };
        use super::file::Read;
        if let NodeSays::Read(Read::Later(form)) = node {
            return self.end(End::Later(form));
        }
        if let Some((_, Marker::Later(form))) = engine.newest {
            return self.end(End::Later(form));
        }
        match node {
            NodeSays::Missing if engine != EngineSays::default() => self.end(End::NoName),
            NodeSays::Missing if self.variant == Variant::BlankFounds => {
                self.at = At::Left;
                vec![self.says("blank", "runs", None), Action::Run(None)]
            }
            NodeSays::Missing => {
                self.at = At::Waiting;
                vec![self.says("blank", "waits", None), self.waits_for()]
            }
            NodeSays::Read(Read::Whole(node)) => match node.standing {
                Standing::Member => self.member(node, &engine),
                Standing::Joining(order) => self.joining(order, node, &engine),
            },
            NodeSays::Read(Read::Damaged | Read::Later(_)) => self.end(End::Damaged),
        }
    }

    /// Rows 7, 8 and 8a.
    fn joining(&mut self, order: Order, node: NodeFile, engine: &EngineSays) -> Vec<Action> {
        if order == Order::Restore {
            return self.end(End::CannotRestore);
        }
        if order == Order::Replace && self.variant != Variant::ReplaceFounds {
            return self.replace_goes_on(node, engine);
        }
        // D-318: only a founding begins with an engine that has nothing. A node that joins a cluster of members
        // would forget with it what its number has said, and vote.
        if order != Order::Init && self.variant != Variant::ReplaceFounds {
            return self.end(End::CannotFinish(order, node.node));
        }
        let own = engine.own(node.store, self.variant);
        if own == Own::Foreign {
            return self.end(End::AnotherEngine);
        }
        if !self.is_of(&node) {
            // It can only take a new order, and until then it writes nothing.
            self.whole = own == Own::Whole;
            let says = self.says("joining, of another file", "waits", Some(&node));
            self.node = Some(node);
            self.at = At::Waiting;
            return vec![says, self.waits_for()];
        }
        self.node = Some(node.clone());
        let node = node.started(self.random);
        let mut actions = vec![
            self.says("joining", "goes on", Some(&node)),
            Action::Write(node.clone()),
        ];
        if own == Own::Cut {
            actions.push(Action::RemoveEngine(node.store));
        }
        // The first of the three writes the list before it makes its engine.
        let late = own == Own::None && self.list(&node).is_some();
        let pairs = [Variant::MemberFirst, Variant::ListAlone];
        let makes = own == Own::Cut || (late && !pairs.contains(&self.variant));
        if makes {
            actions.push(Action::MakeEngine(node.store));
        }
        self.at = At::Doing(node, makes || own == Own::Whole);
        actions
    }

    /// Rows 9 to 14.
    fn member(&mut self, node: NodeFile, engine: &EngineSays) -> Vec<Action> {
        if node.node != self.is.node {
            return self.end(End::AnotherNode(node.node));
        }
        if node.founding != self.is.founding {
            return self.end(End::AnotherFounding);
        }
        let compared = self.variant != Variant::EngineNotCompared;
        let does = match &engine.newest {
            None | Some((FIRST_GENERATION, Marker::Absent)) => return self.end(End::EngineGone),
            Some((_, Marker::Absent)) if self.variant == Variant::NoMarkerIsGone => {
                return self.end(End::EngineGone);
            }
            Some((_, Marker::Whole(store))) if compared && *store != Some(node.store) => {
                return self.end(End::AnotherEngine);
            }
            Some((_, Marker::Absent | Marker::Lost(_))) => "runs and re-seeds",
            Some(_) => "runs",
        };
        self.node = Some(node.clone());
        let mut node = node.started(self.random);
        // A re-seed builds a generation of its own, and one that this start will see to is known by
        // the mark. So the start that finds either writes it down, and from then on it stays: an
        // engine can stand in the configured directory and be one that was built after a loss. A
        // server that has to re-seed for another reason knows it by itself until the next start.
        // D-309
        let built = does != "runs" || !matches!(engine.newest, Some((FIRST_GENERATION, _)));
        node.rebuilt = built || (node.rebuilt && self.variant != Variant::RebuiltByName);
        let actions = vec![
            self.says("member", does, Some(&node)),
            Action::Write(node.clone()),
            Action::Run(Some(node.store)),
        ];
        self.at = At::Doing(node, true);
        actions
    }

    /// The look of a minute, at a node that waits.
    fn again(&mut self, found: Found) -> Vec<Action> {
        let same = match found {
            Found::Unreadable(error) => return self.end(End::Disk(error)),
            Found::NoDirectory | Found::Locked => false,
            Found::There { node, engine } => match &self.node {
                None => node == NodeSays::Missing && engine == EngineSays::default(),
                Some(mine) => node == NodeSays::Read(super::file::Read::Whole(mine.clone())),
            },
        };
        if !same {
            return self.end(End::AnotherDisk);
        }
        // D-323: for what an order `replace` waits is said as it changes.
        if self.replaces() {
            return Vec::new();
        }
        // A node with a blank directory says so each minute, and every one for whom it waits.
        let blank = self.says("blank", "waits", None);
        let blank = self.node.is_none().then_some(blank);
        blank.into_iter().chain([self.waits_for()]).collect()
    }

    /// For whom a node waits, for the trace. Until something is founded only the first of the three can do
    /// anything, and it needs an order. From then on that one waits for the two others, and they for it.
    // D-310
    fn waits_for(&self) -> Action {
        let first = self.first();
        let founds = first == self.is.node && (self.node.is_some() || self.order.is_some());
        let (one, other) = match self.waits() {
            Told::Waits(one, other) if founds => (one, other),
            _ => (first, 0),
        };
        Action::Say(TraceEvent::NodeWaits {
            node: self.is.node,
            first,
            one,
            other,
            cluster: self.node.as_ref().map_or(0, |node| node.cluster),
        })
    }

    /// The end of the process, for this reason.
    pub(super) fn end(&mut self, why: End) -> Vec<Action> {
        self.at = At::Left;
        let says = self.says(&why.to_string(), "ends", self.node.as_ref());
        vec![says, Action::End(why)]
    }

    /// What a start found, for the trace.
    pub(super) fn says(&self, found: &str, does: &'static str, node: Option<&NodeFile>) -> Action {
        Action::Say(TraceEvent::NodeIs {
            node: self.is.node,
            found: found.to_owned(),
            does,
            store: node.map_or(0, |node| node.store),
            cluster: node.map_or(0, |node| node.cluster),
            run: node.map_or(0, |node| node.run.count),
        })
    }
}

#[cfg(test)]
#[path = "step_tests.rs"]
mod tests;
