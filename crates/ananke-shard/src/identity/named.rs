//! The socket of a node that knows who it is ([`Named`]): each packet names its sender and the store
//! that it is for, and a node is known by a name and not by its address (ananke#43).
//!
//! *Names.* Inside a node each node of the cluster has a name in place of an address: `0.0.0.N:0`, which
//! nobody can bind or reach. The routes, the lookups, the collector and the records of range 0 hold it.
//! [`Named`] turns it into the place where the node is now, at each send, and gives it as the sender of
//! what comes from there. A client alone keeps its real address.
//! A node's place is where the last packet of its store on file came from. Until one has come it
//! is where `NODE` has it, which keeps that place ([`Book::unwritten`]), and the node asks there and at the
//! address of the configuration ([`Book::questions`]). So a wrong address costs packets, and it says nothing
//! about who somebody is.
//!
//! *Beyond the three.* `NODE` has a line for each of these nodes too, and a packet of one counts only from the store
//! on that line. The lines stand behind the list in each `Here` and are joined as the list is, and whoever has none
//! for a number takes what is told of it. A head has the counts of the three alone. Whoever sends to a name whose
//! line or place it does not have asks the three for it ([`Book::questions`]).
//!
//! *The wrong one.* Who hears `Found` from the place of a node asks there, and the answer says who that is.
//! From then on the place is that one's, and the other is where the configuration has it, or nowhere until
//! it is heard ([`TraceEvent::NodeElsewhere`]).
//!
//! *An older copy.* A node says the number of its start, which its disk had first, and a random number that
//! it has drawn. Where one of the others says what cannot follow its last start, the packet is late or that
//! disk is an older copy. The node asks there, and the answer tells the two apart ([`TraceEvent::NodeOlder`]).
//!
//! *What is taken* ([`Book::judge`]), in this order:
//! 0. A packet for another store is dropped. Its sender hears `Found`, once a second at most, if it is
//!    a node of this cluster. One of kind 0 from a node has to name the store that it is for.
//! 1. One without a whole head, or of another cluster, is dropped, and nobody answers it. An `Ask` is
//!    answered whatever cluster it names. A node that is no member yet is given `Here` and `Found` of
//!    any cluster.
//! 2. Of a client a request is taken, under a number that is none of a node's own tasks. One that
//!    names another cluster is refused in words, and so is each one at a node that is no member yet.
//! 5. A node that is no member sends and takes none of kind 0.
//!
//! 3. A server's packet is taken where its sender goes by the same list, count by count, and is the store
//!    that this node has on file for it. A client's names no list.
//! 4. Any other is dropped. Where a count of this node is higher, the sender hears this node's list, and
//!    where one of the sender's is, or its store is not on file, it is asked: once a second at most. The
//!    list of a member that answers is joined by the higher count, and it is in use once it is on the disk.
//!    An answer by the asker's own list ends the asking, and who asks from a new address gets it once that
//!    address is on the disk.
//!
//! *Replaced.* Where one of the two others answers a question, by its store on file, that this node's own number
//! has another store under a higher count, another disk has this node's place, and it ends. The others are
//! every other node on file, for a node beyond the three as well
//! ([`End::Replaced`](super::End::Replaced)).
//!
//! `Take`, `Refused` and `Gone` are dropped yet. The node names what it drops in its log, once a minute for
//! each address and reason ([`TraceEvent::NodeDrops`]).
// D-308, D-311, D-314, D-318, D-327

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU64;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ananke_env::{Clock, Environment, Instant, MAX_FRAME_LEN, Network, Rng, Socket, TraceEvent};
use ananke_raft::apply::{Outcome, SplitRefusal};
use ananke_raft::client::{Reply, Response};
use ananke_raft::queue::Queue;
use ananke_raft::types::ServerId;
use bytes::Bytes;

use super::head::{self, Beyond, HEAD_LEN, Head, Here, Is, Kind, Listed, Read, ask, asked};
use super::ordered::Replaces;
use super::{Identity, NodeFile, Order, Peer, Run, Standing, Told, Variant, lists};
use crate::client::{RANGED_RESPONSE_TAG, RangedRequest, RangedResponse};
use crate::server::lock;

mod taking;

use taking::Taking;

/// How long a node says nothing more of what it drops from one address for one reason.
const SAID: Duration = Duration::from_secs(60);

/// How long it asks at an address that gave it a doubt, where no answer comes. A node holds its answer back until it has
/// written where the question came from, and that takes it a second.
// D-314, ananke#534
const DOUBTED: Duration = Duration::from_secs(10);

/// How long it sends no second `Found`, and no second question, to one address.
const ASKED: Duration = Duration::from_secs(1);

/// How many addresses it keeps for each of the two. A stranger can have any number of them.
const KEPT: usize = 64;

/// The name of node `id` inside every node of its cluster.
#[must_use]
pub fn name(id: ServerId) -> SocketAddr {
    let number = u32::try_from(id.0).unwrap_or(u32::MAX);
    SocketAddr::from((Ipv4Addr::from(number), 0))
}

/// The node that has this name, or `None` for a real address.
#[must_use]
pub fn named(address: SocketAddr) -> Option<u64> {
    match address {
        SocketAddr::V4(v4) if v4.port() == 0 => Some(u64::from(u32::from(*v4.ip()))),
        _ => None,
    }
}

/// Why a node drops a packet. The names are the trace's.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Why {
    /// It has no whole head.
    NoHead,
    /// A later version sent it.
    Later,
    /// It is for another store.
    ForAnother,
    /// It is a node's, of kind 0, and names no store that it is for.
    ForNobody,
    /// It names another cluster.
    AnotherCluster,
    /// It is a client's, and no request of one.
    NoRequest,
    /// It is of kind 0, and this node is no member yet.
    NoMember,
    /// Its kind is one that no version takes yet.
    NotYet,
    /// It goes to a node whose store is not known. That node is asked first.
    StoreUnknown,
    /// It goes to a node whose place is not known: somebody else is where that one was, or it has no line here.
    // D-311, D-327
    PlaceUnknown,
    /// Its sender goes by another list.
    // D-314
    AnotherList,
    /// Its sender's store is not the one on file for its node, or that node is not known.
    // D-314
    NotOnFile,
}

impl Why {
    /// The reason's name in the trace.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Why::NoHead => "no-head",
            Why::Later => "later-version",
            Why::ForAnother => "for-another-store",
            Why::ForNobody => "for-no-store",
            Why::AnotherCluster => "another-cluster",
            Why::NoRequest => "no-request",
            Why::NoMember => "no-member-yet",
            Why::NotYet => "kind-not-taken-yet",
            Why::StoreUnknown => "store-unknown",
            Why::PlaceUnknown => "place-unknown",
            Why::AnotherList => "another-list",
            Why::NotOnFile => "store-not-on-file",
        }
    }
}

/// A packet that a node takes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taken {
    /// The name of its sender, or its address.
    pub from: SocketAddr,
    /// The address that it came from.
    pub at: SocketAddr,
    /// Its head. `None` is a packet of a socket without heads.
    pub head: Option<Head>,
    /// What stands behind the head.
    pub body: Bytes,
}

/// What a node does with a packet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Gives it to whoever reads, as sent from here.
    Take(SocketAddr),
    /// Sends this back to where it came from: the kind, the store that it is for, and the body.
    Answer(Kind, u64, Bytes),
    /// Drops it.
    Drop(Why),
    /// Drops it and tells the sender that it has the wrong node.
    Found,
    /// Drops it by rule 3 and sends these back: the kind, the store that each is for, and the body.
    // D-314
    Lists(Why, Vec<(Kind, u64, Bytes)>),
    /// Has done with it: nothing is left to do or to say.
    Done,
}

/// How many questions who is there a node keeps. Whoever asks repeats its question each second, and few ask at a time.
/// One that is forgotten is a new one when it comes again.
// D-320
const QUESTIONS: usize = 8;

/// What a number of ranges in which a node is not settled rests on, where the others have answered for it.
// D-320
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Rests {
    /// The round in which this node asked for the oldest of these answers.
    pub(crate) round: u64,
    /// Until when the number holds.
    pub(crate) until: Instant,
}

/// What a node knows of itself and of the others, and what it goes by with each packet.
#[derive(Debug)]
pub struct Book {
    /// Who the node is. Its [`NodeFile`] says what is on the disk, and nothing that is not there yet.
    is: Identity,
    /// Where each of the three is, as far as this node knows. One that is not there is sent nothing.
    places: BTreeMap<u64, SocketAddr>,
    /// Where the last packet of each of the others came from, and of which start of it.
    // D-311
    news: BTreeMap<u64, (SocketAddr, Run)>,
    /// The others that this node asks where they are: each at a start, until it has answered by the same list.
    asks: BTreeSet<u64>,
    /// Those that were thought to be where another node has answered, with the place and that one.
    elsewhere: Vec<(u64, SocketAddr, u64)>,
    /// Where a packet came from that says of one of the others what cannot follow its last start
    /// ([`goes_back`]), with that node, and when. This node asks there who that is, until an answer comes.
    // D-311, ananke#534
    doubts: BTreeMap<SocketAddr, (u64, Instant)>,
    /// Those that have answered so and run on an older copy of their disk, for the log, and the start that it
    /// has said of each.
    older: Vec<Older>,
    told: BTreeMap<u64, Run>,
    /// Where the nodes beyond the three are whose lines wait for the write in `joined`, as far as that was told.
    // D-327
    there: BTreeMap<u64, SocketAddr>,
    /// Whether the server has sent to a name without a line or a place since the three were last asked for one.
    // D-327
    wants: bool,
    /// What the three have said of a newer list of theirs, where this node is beyond them.
    // D-327
    given: lists::Given,
    /// When it last heard each of these stores.
    heard: BTreeMap<u64, Instant>,
    said: BTreeMap<(SocketAddr, Why), Instant>,
    found: BTreeMap<(SocketAddr, ()), Instant>,
    /// The questions that wait for an answer, by the address asked, and the number of the next one.
    asked: BTreeMap<SocketAddr, Question>,
    question: u64,
    /// The higher counts that others have told of, with their stores, until `NODE` has them.
    // D-314
    joined: BTreeMap<u64, (u64, u64)>,
    /// The new store that this node takes in the place of a lost one, until `NODE` has it.
    // D-323
    taking: Option<Taking>,
    /// Whether one of them is new, so that the task that writes `NODE` is woken.
    woken: bool,
    /// When it last told whoever goes by an older list of its own.
    lists: BTreeMap<(SocketAddr, ()), Instant>,
    /// Second stores of a node's number, for the log, and those that it has said.
    two_stores: Vec<TwoStores>,
    said_two: BTreeSet<(u64, u64)>,
    /// How many stores this node's number has had by now, where another disk has its place.
    // D-318
    replaced: Option<u64>,
    /// In how many ranges the node is not settled, as its server last said, and `None` while nobody knows. A number that
    /// rests on no answer is one of a node that needs none, and holds for each question.
    // D-320
    unsettled: Option<(u32, Option<Rests>)>,
    /// The last round in which the node asked the others for that number.
    // D-320
    round: u64,
    /// The last questions who is there, each with that round as it first came.
    // D-320
    came: VecDeque<(u64, u64)>,
    /// What the log last said of that number, and when.
    unsettled_line: Option<(Instant, u32)>,
    /// Whether the node has ended ([`Named::ends`]).
    // D-311
    ended: bool,
}

/// A question who is there that waits for its answer. An answer counts for it alone, so whoever gave it was
/// there after this node first asked.
#[derive(Clone, Debug)]
struct Question {
    /// Its number. It is asked again under the same one until it is answered, and the next one has another.
    number: u64,
    /// When it was asked last.
    last: Instant,
    /// The newest start of each node on file that this one knew of when it first asked.
    known: BTreeMap<u64, Run>,
}

/// One of the others has answered, and its start cannot follow the one that was known before it was asked. No
/// start is said to anybody before it is on the disk, so that disk has gone back: it is an older copy.
// D-311
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Older {
    /// The node that has answered.
    pub answers: u64,
    /// Where.
    pub at: SocketAddr,
    /// The number of its start.
    pub start: u64,
    /// That of the newest one that was known.
    pub known: u64,
}

/// Another store has the number of node `of`, and this node keeps to the one that it has on file.
// D-314
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct TwoStores {
    of: u64,
    at: SocketAddr,
    /// The count and the store that were told.
    told: (u64, u64),
    /// Those on file.
    keeps: (u64, u64),
}

/// A count of the list as a head has it.
fn short(count: u64) -> u16 {
    u16::try_from(count).unwrap_or(u16::MAX)
}

/// Whether `run` is an earlier start than `known`, or another one under the same number.
fn goes_back(run: Run, known: Run) -> bool {
    run.count < known.count || (run.count == known.count && run.random != known.random)
}

/// Whether what `last` keeps of `key` is older than `after`, or is not there: then it is now.
fn due<K: Ord>(last: &mut BTreeMap<K, Instant>, key: K, now: Instant, after: Duration) -> bool {
    last.retain(|_, at| now.duration_since(*at) < after);
    if last.contains_key(&key) || last.len() >= KEPT {
        return false;
    }
    last.insert(key, now);
    true
}

/// Where the nodes are at a start: where `NODE` has the others, and the node itself where its file has it.
fn places(is: &Identity) -> BTreeMap<u64, SocketAddr> {
    let (own, mut places) = (is.node.node, is.places.clone());
    places.entry(own).or_insert(is.listen);
    let others = is.node.peers.iter().filter(|(id, _)| **id != own);
    places.extend(others.filter_map(|(id, peer)| Some((*id, peer.at.parse().ok()?))));
    places
}

/// Every other node on file, which a member asks at its start.
// D-327
fn others(is: &Identity) -> BTreeSet<u64> {
    let member = is.node.standing == Standing::Member;
    let on_file = is.node.peers.keys().copied();
    let others = is.three.into_iter().chain(on_file);
    others.filter(|id| member && *id != is.node.node).collect()
}

impl Book {
    /// What the node `is` knows at its start.
    #[must_use]
    pub fn new(is: Identity, question: u64) -> Self {
        Self {
            places: places(&is),
            news: BTreeMap::new(),
            asks: others(&is),
            elsewhere: Vec::new(),
            doubts: BTreeMap::new(),
            older: Vec::new(),
            told: BTreeMap::new(),
            is,
            there: BTreeMap::new(),
            wants: false,
            given: lists::Given::default(),
            heard: BTreeMap::new(),
            said: BTreeMap::new(),
            found: BTreeMap::new(),
            asked: BTreeMap::new(),
            question,
            joined: BTreeMap::new(),
            taking: None,
            woken: false,
            lists: BTreeMap::new(),
            two_stores: Vec::new(),
            said_two: BTreeSet::new(),
            replaced: None,
            unsettled: None,
            round: 0,
            came: VecDeque::new(),
            unsettled_line: None,
            ended: false,
        }
    }

    /// Goes by `is` from here on. Whoever was heard by the store that `is` has for it stays where it was heard.
    fn becomes(&mut self, is: Identity) {
        let mut now = places(&is);
        self.news.retain(|id, _| {
            let store = is.node.peers.get(id).map(|peer| peer.store);
            store.is_some_and(|store| self.heard.contains_key(&store))
        });
        for (id, (at, _)) in &self.news {
            now.insert(*id, *at);
        }
        (self.places, self.asks) = (now, others(&is));
        self.is = is;
    }

    /// What `NODE` is to say where that is something else than it says by now: the place of each of the
    /// others that was heard, and its start. Nobody goes by it before it is on the disk
    /// (`Named::wrote`). The places alone are in use at once, since an address says nothing about who
    /// somebody is.
    // D-311
    #[must_use]
    pub fn unwritten(&self) -> Option<NodeFile> {
        let mut next = self.is.node.clone();
        let keeps = self.is.rules != Variant::PlaceNotKept;
        for (id, (at, run)) in self.news.iter().filter(|_| keeps) {
            if let Some(peer) = next.peers.get_mut(id) {
                (peer.at, peer.run) = (at.to_string(), *run);
            }
        }
        // D-314: nothing that was known of the old store holds for the new one. D-327: the file has no place of a node
        // beyond the three, so it is where it was told to be.
        for (id, (count, store)) in &self.joined {
            let at = self.is.places.get(id).or_else(|| self.there.get(id));
            let new = Peer {
                count: *count,
                store: *store,
                run: Run::default(),
                at: at.map_or_else(|| "-".to_owned(), SocketAddr::to_string),
            };
            next.peers.insert(*id, new);
        }
        (next != self.is.node).then_some(next)
    }

    /// Goes by `node`, which is on the disk. A new store on its list is where the configuration has it until
    /// it is heard, or where a node beyond the three was told to be, and this node asks there. No start of the old
    /// store counts for it.
    // D-311, D-314, D-327
    fn wrote(&mut self, node: NodeFile) {
        let old = std::mem::replace(&mut self.is.node, node);
        for (id, peer) in &self.is.node.peers {
            let before = old.peers.get(id).map(|old| old.store);
            if before == Some(peer.store) {
                continue;
            }
            before.and_then(|store| self.heard.remove(&store));
            self.news.remove(id);
            self.told.remove(id);
            self.places.remove(id);
            // D-323: one that has asked for its place is where it asked from.
            let there = peer.at.parse().ok();
            if let Some(at) = there.or_else(|| self.is.places.get(id).copied()) {
                self.places.insert(*id, at);
            }
            for asked in self.asked.values_mut() {
                asked.known.remove(id);
            }
            self.asks.insert(*id);
        }
        let on_file = |id: &u64| self.is.node.peers.get(id).map_or(0, |peer| peer.count);
        self.joined.retain(|id, (count, _)| *count > on_file(id));
        self.there.retain(|id, _| self.joined.contains_key(id));
    }

    /// The three that founded the cluster, by their numbers: those of the digest that `NODE` has. The file has the
    /// same digest, or a start ends. It can name others only where the node is still founding, and then the list has
    /// its three and nobody else.
    // D-314, D-327
    fn three(&self) -> [u64; 3] {
        let founds = self.is.node.standing == Standing::Joining(Order::Init);
        let listed: Vec<u64> = self.is.node.peers.keys().copied().collect();
        let listed = <[u64; 3]>::try_from(listed).ok().filter(|_| founds);
        let mut three = listed.unwrap_or(self.is.three);
        three.sort_unstable();
        three
    }

    /// The count and the store of node `id` on the list that this node goes by.
    // D-314
    fn listed(&self, id: u64) -> Option<(u64, u64)> {
        let early = self.is.rules == Variant::ListUsedBeforeWritten;
        let early = self.joined.get(&id).filter(|_| early).copied();
        let peer = self.is.node.peers.get(&id);
        early.or(peer.map(|peer| (peer.count, peer.store)))
    }

    /// Whether the store that sent `head` is the one on file for its node.
    // D-314
    fn on_file(&self, head: &Head) -> bool {
        self.listed(head.node).map(|(_, store)| store) == Some(head.store)
    }

    /// Joins the list of the member that sent `head`, as [`lists::brings`] says. Where that member has a node beyond the
    /// three is used at once, if this node does not know it or has not heard that one yet: an address says nothing
    /// about who somebody is.
    // D-314, D-318, D-319, D-327
    fn joins(&mut self, at: SocketAddr, head: &Head, here: &Here) {
        let (own, three, rules) = (self.is.node.node, self.three(), self.is.rules);
        let (file, waiting) = (lists::places(&self.is.node), self.waiting());
        let (mine, says) = ((&file, &waiting), (head, here));
        let brings = lists::brings(own, three, mine, &mut self.given, says, rules);
        for (of, told, keeps) in brings.two {
            self.tells_two(TwoStores {
                of,
                at,
                told,
                keeps,
            });
        }
        if brings.ends.is_some() {
            (self.replaced, self.woken) = (brings.ends, true);
        }
        for (id, told) in brings.newer {
            let known = self.joined.get(&id).map_or(0, |(count, _)| *count);
            if told.0 > known {
                self.joined.insert(id, told);
                self.woken = true;
                let mut beyond = here.beyond.iter().flatten();
                let there = match id == head.node {
                    true => Some(at),
                    false => beyond
                        .find(|one| one.listed.node == id)
                        .and_then(|one| one.at),
                };
                self.there.remove(&id);
                self.there.extend(there.map(|there| (id, there)));
            }
        }
        for one in here.beyond.iter().flatten() {
            let (id, store, heard) = (one.listed.node, one.listed.store, one.listed.heard);
            let same = self.listed(id).is_some_and(|(_, listed)| listed == store);
            // It can have been heard here and not have answered yet.
            let unheard = self.asks.contains(&id) && !self.heard.contains_key(&store);
            let lacks = !self.places.contains_key(&id) || unheard && heard.is_some();
            let others = id != own && id != head.node;
            if let Some(there) = one.at.filter(|_| same && lacks && others) {
                self.places.insert(id, there);
            }
        }
    }

    /// The log says each second store of a number once.
    fn tells_two(&mut self, two: TwoStores) {
        if self.said_two.len() < KEPT && self.said_two.insert((two.of, two.told.1)) {
            self.two_stores.push(two);
        }
    }

    /// Whether `head` has a higher count than this node's list. What is on its way to the disk needs no second question.
    // D-314
    fn ahead(&self, head: &Head) -> bool {
        let mut both = self.three().into_iter().zip(head.counts);
        both.any(|(id, other)| {
            let mine = self.listed(id).map_or(0, |(count, _)| short(count));
            let known = self.joined.get(&id).map_or(0, |(count, _)| short(*count));
            other > mine.max(known)
        })
    }

    /// Rules 3 and 4 for a packet of the server, and rule 4 for a `Here` that answers no question: it only says
    /// that its sender goes by another list. `None` is a packet that nothing speaks against.
    ///
    /// No head says anything of a node beyond the three. So the old store of one hears this node's lines, and a `Here`
    /// with a newer line than this node has is one of a newer list.
    // D-314, D-327
    fn compares(
        &mut self,
        at: SocketAddr,
        head: &Head,
        here: Option<&Here>,
        now: Instant,
    ) -> Option<Verdict> {
        let (three, carried) = (self.three(), head.kind == Kind::Carried);
        let mine = three.map(|id| self.listed(id).map_or(0, |(count, _)| short(count)));
        let newer = |one: &Beyond| {
            let (id, count) = (one.listed.node, one.listed.count);
            let known = self.joined.get(&id).map_or(0, |(count, _)| short(*count));
            self.listed(id)
                .is_some_and(|(mine, _)| count > known.max(short(mine)))
        };
        let ahead =
            self.ahead(head) || here.is_some_and(|here| here.beyond.iter().flatten().any(newer));
        let behind = mine
            .into_iter()
            .zip(head.counts)
            .any(|(mine, other)| mine > other);
        let (same, on_file) = (mine == head.counts, self.on_file(head));
        let replaced = !three.contains(&head.node) && self.listed(head.node).is_some() && !on_file;
        let behind = behind || replaced;
        let fits = same && on_file && !ahead;
        if self.is.rules == Variant::CountsNotCompared || fits || !carried && !ahead {
            return None;
        }
        // D-327: a head has no count of a node beyond the three, so only its answer says under which its store is.
        let keeps = self.listed(head.node);
        if same && let Some(keeps) = keeps.filter(|_| three.contains(&head.node)) {
            let told = (keeps.0, head.store);
            self.tells_two(TwoStores {
                of: head.node,
                at,
                told,
                keeps,
            });
        }
        let mut says = Vec::new();
        if carried && behind && due(&mut self.lists, (at, ()), now, ASKED) {
            says.push((Kind::Here, head.store, self.here(0, 0, now).encode()));
        }
        if (ahead || same)
            && let Some(question) = self.asks_at(at, now)
        {
            says.push((Kind::Ask, 0, ask(question)));
        }
        let why = if same {
            Why::NotOnFile
        } else {
            Why::AnotherList
        };
        Some(Verdict::Lists(why, says))
    }

    /// Where this node asks now who is there, once a second at most, and under which number: for each of the
    /// others that has not answered yet by the same list, at the place where it was last and at the one of the
    /// configuration, wherever a packet came from that gives a doubt, and at the three where the server has sent to a
    /// name whose line or place this node does not have, or where a node beyond them has heard of a newer list of theirs.
    // D-311, D-327
    pub fn questions(&mut self, now: Instant) -> Vec<(SocketAddr, u64)> {
        let lasts = |since: &Instant| now.duration_since(*since) < DOUBTED;
        self.doubts.retain(|_, (_, since)| lasts(since));
        let mut all: BTreeSet<SocketAddr> = self.doubts.keys().copied().collect();
        let at = |id: &u64| [self.places.get(id), self.is.places.get(id)];
        all.extend(self.asks.iter().flat_map(at).flatten());
        if std::mem::take(&mut self.wants) || self.given.waits() {
            let own = self.is.node.node;
            let three = self.three().into_iter().filter(|id| *id != own);
            all.extend(three.filter_map(|id| self.places.get(&id)));
        }
        let asks = |at| Some((at, self.asks_at(at, now)?));
        all.into_iter().filter_map(asks).collect()
    }

    /// The number under which `at` is asked now who is there. `None`: it was asked less than a second ago.
    fn asks_at(&mut self, at: SocketAddr, now: Instant) -> Option<u64> {
        let waits = |asked: &Question| now.duration_since(asked.last) < ASKED;
        if let Some(asked) = self.asked.get_mut(&at) {
            if waits(asked) {
                return None;
            }
            asked.last = now;
            return Some(asked.number);
        }
        if self.asked.len() >= KEPT {
            self.asked.retain(|_, asked| waits(asked));
            if self.asked.len() >= KEPT {
                return None;
            }
        }
        let number = self.question;
        self.question = number.wrapping_add(1);
        let on_file = self.is.node.peers.keys();
        let known = on_file.map(|id| (*id, self.newest(*id))).collect();
        let last = now;
        self.asked.insert(
            at,
            Question {
                number,
                last,
                known,
            },
        );
        Some(number)
    }

    /// The newest start of node `id`, by its store on file, that this node knows of.
    fn newest(&self, id: u64) -> Run {
        let on_file = self.is.node.peers.get(&id).map(|peer| peer.run);
        let on_file = on_file.unwrap_or_default();
        let heard = self.news.get(&id).map_or(on_file, |(_, run)| *run);
        if heard.count < on_file.count {
            on_file
        } else {
            heard
        }
    }

    /// Takes note of an answer to `asked` from a start that cannot follow the one that was known then. The log
    /// says it once for each start of that node.
    // D-311
    fn looks_back(&mut self, at: SocketAddr, head: &Head, asked: &Question) {
        let id = head.node;
        let Some(known) = asked.known.get(&id).copied() else {
            return;
        };
        let peer = self.is.node.peers.get(&id);
        let on_file = peer.is_some_and(|peer| peer.store == head.store);
        if on_file && goes_back(head.run, known) && self.told.insert(id, head.run) != Some(head.run)
        {
            self.older.push(Older {
                answers: id,
                at,
                start: head.run.count,
                known: known.count,
            });
        }
    }

    /// Takes note of where the store that sent `head` is, if it is the one on file for its node. Where there is no
    /// line for that node, and none waits for its write, this one asks there. A node beyond the three does so too where a
    /// store that it does not have on file goes by a newer list of theirs, and it asks the three.
    fn hears(&mut self, at: SocketAddr, head: &Head, now: Instant) {
        // D-327: two of the three have to give it that list, and a new store can be where no file has it.
        let beyond = head.node != 0 && !self.three().contains(&self.is.node.node);
        let newer = beyond && self.ahead(head);
        self.wants |= newer;
        if !self.on_file(head) {
            // D-327: a node that only asks sends nothing else that would bring it on file.
            let node = head.node != 0 && self.is.node.standing == Standing::Member;
            let on_file = self.listed(head.node).is_some() || self.joined.contains_key(&head.node);
            if node && (newer || !on_file) && self.doubts.len() < KEPT {
                self.doubts.entry(at).or_insert((head.node, now));
            }
            return;
        }
        // An address changes only with a start, so a late packet of an earlier one moves nothing, also
        // where this node has heard of the later start before its own last one. If it is not late, that node
        // runs on an older copy of its disk and has forgotten what it said (ananke#460). It is not looked for
        // at a new address either, but the log says it: its answer to a question tells the two apart.
        let back = goes_back(head.run, self.newest(head.node));
        if back && self.is.rules != Variant::LatePacketMovesAt {
            if self.told.get(&head.node) != Some(&head.run) && self.doubts.len() < KEPT {
                self.doubts.entry(at).or_insert((head.node, now));
            }
            return;
        }
        self.places.insert(head.node, at);
        self.heard.insert(head.store, now);
        if head.node != self.is.node.node {
            self.news.insert(head.node, (at, head.run));
        }
    }

    /// Whether `NODE` does not have yet that node `id` is at `at`, as was heard.
    // D-314
    fn unkept(&self, at: SocketAddr, id: u64) -> bool {
        let peer = self.is.node.peers.get(&id);
        let kept = peer.is_some_and(|peer| peer.at == at.to_string());
        self.news.get(&id).is_some_and(|(there, _)| *there == at) && !kept
    }

    /// Whether `here` was said by the list that this node goes by, and by a node that has this one's store on file. The
    /// list says that of the three, and the lines behind it of a node beyond them.
    // D-314, D-327
    fn same_list(&self, here: &Here) -> bool {
        let same = |other: &Listed| {
            let mine = self
                .listed(other.node)
                .map(|(count, store)| (short(count), store));
            mine == Some((other.count, other.store))
        };
        let own = self.is.node.node;
        let mut beyond = here.beyond.iter().flatten().map(|one| &one.listed);
        let has_this_one =
            self.three().contains(&own) || beyond.any(|one| one.node == own && same(one));
        here.list.iter().all(same) && has_this_one
    }

    /// Node `id` has answered from `at`, so nobody else is there, and it is asked no more if that `ends` it.
    /// Whoever was thought to be is where the configuration has it. Where that is this very place it is sent
    /// nothing until it is heard, and this node goes on asking there.
    // D-311
    fn answered(&mut self, at: SocketAddr, head: &Head, ends: bool) {
        // D-314: an old store of a node says that the new one is not there, so this is a wrong place of it too.
        let (id, own) = (head.node, self.is.node.node);
        let is_it = self.listed(id).is_none_or(|(_, store)| store == head.store);
        if ends {
            self.asks.remove(&id);
        }
        let wrong = |(other, place): (&u64, &SocketAddr)| {
            (*place == at && (*other != id || !is_it) && *other != own).then_some(*other)
        };
        let wrong: Vec<u64> = self.places.iter().filter_map(wrong).collect();
        for other in wrong {
            self.places.remove(&other);
            if let Some(place) = self.is.places.get(&other).filter(|place| **place != at) {
                self.places.insert(other, *place);
            }
            self.asks.insert(other);
            if other != id {
                self.elsewhere.push((other, at, id));
            }
        }
    }

    /// The head of a packet of `kind` for the store `to`.
    #[must_use]
    pub fn head(&self, kind: Kind, to: u64) -> Head {
        let node = &self.is.node;
        // D-310: a client keeps to the first cluster that it hears of, and one that is only being founded can
        // still give way to another. So what a node that is no member tells a client names none.
        let to_a_client = kind == Kind::Carried && node.standing != Standing::Member;
        Head {
            kind,
            cluster: if to_a_client { 0 } else { node.cluster },
            node: node.node,
            store: node.store,
            run: node.run,
            to,
            // D-314: in the order of the list's three, whatever three the file names.
            counts: self
                .three()
                .map(|id| self.listed(id).map_or(0, |(count, _)| short(count))),
        }
    }

    /// Where a packet to `to` goes, and the store that it is for. `None` is a store not known. A node whose
    /// place is not known has its name there.
    #[must_use]
    pub fn whither(&self, to: SocketAddr) -> (SocketAddr, Option<u64>) {
        // D-327: each node has a name here, so a real address is a client's, whoever of the nodes is there now. The
        // broken node knows no names.
        let by_place = || match self.is.rules {
            Variant::RealAddressAsFrom => self.places.iter().find(|(_, at)| **at == to),
            _ => None,
        };
        let node = named(to).or_else(|| by_place().map(|(id, _)| *id));
        if let Some(id) = node {
            let store = self.listed(id).map(|(_, store)| store);
            return (
                self.places.get(&id).copied().unwrap_or(name(ServerId(id))),
                store,
            );
        }
        (to, None)
    }

    /// Whether it has heard the store that sent `head`.
    fn knows(&self, head: &Head) -> bool {
        self.heard.contains_key(&head.store)
    }

    /// This node's answer to `question`, which came with the number of the cluster `of`.
    #[must_use]
    pub fn here(&self, question: u64, of: u64, now: Instant) -> Here {
        let (node, three) = (&self.is.node, self.three());
        let listed = |id| {
            let Some((count, store)) = self.listed(id) else {
                return Listed {
                    node: id,
                    ..Listed::default()
                };
            };
            let ago = |at: &Instant| now.duration_since(*at).as_millis();
            Listed {
                node: id,
                count: short(count),
                store,
                heard: self
                    .heard
                    .get(&store)
                    .map(|at| u32::try_from(ago(at)).unwrap_or(u32::MAX - 1)),
            }
        };
        let beyond = node.peers.keys().filter(|id| !three.contains(id));
        let beyond = beyond.map(|id| Beyond {
            listed: listed(*id),
            at: self.places.get(id).copied(),
        });
        Here {
            question,
            is: Is::Stands(node.standing),
            reads: head::FORM,
            given_up: of != 0 && node.gave_up.contains(&of),
            founding: node.founding,
            unsettled: self.says(question, now),
            list: three.map(listed),
            beyond: Some(beyond.collect()),
        }
    }

    /// Keeps of `question` in which round of its own this node was as that one first came.
    // D-320
    fn comes(&mut self, question: u64) {
        let known = self.came.iter().position(|(number, _)| *number == question);
        let first = known.and_then(|at| self.came.remove(at));
        if self.came.len() >= QUESTIONS {
            self.came.pop_front();
        }
        self.came.push_back(first.unwrap_or((question, self.round)));
    }

    /// In how many ranges the node is not settled, for whoever asks by `question`. A number that rests on answers counts
    /// for that one only where this node asked for each of them after the question had come, and only as long as it
    /// holds. So whoever hears a number knows that nothing in it is older than its question, whatever the clocks say.
    // D-320
    fn says(&self, question: u64, now: Instant) -> Option<u32> {
        let (ranges, rests) = self.unsettled?;
        let came = self.came.iter().find(|(number, _)| *number == question);
        let came = came.map_or(self.round, |(_, round)| *round);
        let at_hand = self.is.rules == Variant::NumberAtHandAnswers;
        let counts = |rests: Rests| (rests.round > came || at_hand) && now < rests.until;
        rests.is_none_or(counts).then_some(ranges)
    }

    /// Takes the number of the ranges in which the node is not settled, with what it rests on. Gives it with whether the
    /// log says it, where it is another one than before or the log has not said it yet and does now.
    // D-320
    fn counts(
        &mut self,
        counted: Option<(u32, Option<Rests>)>,
        now: Instant,
    ) -> Option<(Option<u32>, bool)> {
        let unknown = (self.is.rules == Variant::UnknownIsSettled).then_some((0, None));
        let counted = counted.or(unknown);
        let ranges = counted.map(|(ranges, _)| ranges);
        let changed = self.unsettled.map(|(ranges, _)| ranges) != ranges;
        self.unsettled = counted;
        let line = self.unsettled_line;
        let loud = ranges.is_some_and(|ranges| match line {
            None => true,
            Some((_, last)) if ranges == 0 => last != 0,
            Some((at, last)) => last != ranges && now.duration_since(at) >= SAID,
        });
        if let Some(ranges) = ranges.filter(|_| loud) {
            self.unsettled_line = Some((now, ranges));
        }
        (changed || loud).then_some((ranges, loud))
    }

    /// What the node does with the packet of `head` and `body` that came from `at`.
    pub fn judge(&mut self, at: SocketAddr, head: &Head, body: &Bytes, now: Instant) -> Verdict {
        let (cluster, store) = (self.is.node.cluster, self.is.node.store);
        let member = self.is.node.standing == Standing::Member;
        let (carried, client) = (head.kind == Kind::Carried, head.node == 0);
        // Rule 0.
        if self.is.rules != Variant::NoReceiver {
            if head.to != 0 && head.to != store {
                let ours = !client && head.cluster == cluster;
                return if ours && head.kind != Kind::Found {
                    Verdict::Found
                } else {
                    Verdict::Drop(Why::ForAnother)
                };
            }
            if head.to == 0 && carried && !client {
                return Verdict::Drop(Why::ForNobody);
            }
        }
        // Rule 2, and rule 5 for a client.
        if client && carried {
            return self.client(at, head, body, member);
        }
        if head.kind == Kind::Ask {
            let Some(question) = asked(body) else {
                return Verdict::Drop(Why::NoHead);
            };
            // Whoever begins or joins puts its own state into the answer.
            if !member {
                return Verdict::Take(at);
            }
            self.comes(question);
            let here = self.here(question, head.cluster, now);
            // D-311: who asks is where the question comes from, as with every other packet.
            if head.cluster == cluster && self.is.rules != Variant::AskMovesNothing {
                self.hears(at, head, now);
                // D-314: the answer ends the asking, and a crash takes back a place that is not on the disk.
                // Who asks does so again in a second.
                if self.is.rules != Variant::AnswersBeforeKept && self.unkept(at, head.node) {
                    return Verdict::Done;
                }
            }
            return Verdict::Answer(Kind::Here, head.store, here.encode());
        }
        // Rule 1, with what a node that is no member hears of any cluster. An operator has none.
        let told = matches!(head.kind, Kind::Here | Kind::Found) && !member;
        if head.cluster != cluster && !told && !matches!(head.kind, Kind::Order | Kind::Told) {
            return Verdict::Drop(Why::AnotherCluster);
        }
        // Rule 5.
        if carried && !member {
            return Verdict::Drop(Why::NoMember);
        }
        match head.kind {
            // D-323: a new store asks a member for its place, and hears the no itself.
            Kind::Take if member => return self.takes(at, head, body, now),
            Kind::Refused if !member => return Verdict::Take(at),
            Kind::Take | Kind::Refused | Kind::Gone => return Verdict::Drop(Why::NotYet),
            // D-309: a member takes no order, and says where it stands. D-324: whoever typed `replace` with its number
            // hears in how many ranges it is not settled, by the question that he has drawn.
            Kind::Order if member => {
                let node = self.is.node.node;
                let asks = Replaces::decode(body).filter(|order| order.node == node);
                let told = match asks.and_then(|_| Replaces::question(body)) {
                    Some(question) => {
                        self.comes(question);
                        Told::Unsettled(question, self.says(question, now))
                    }
                    None => Told::Member(node, cluster),
                };
                return Verdict::Answer(Kind::Told, 0, told.encode());
            }
            Kind::Order | Kind::Told => return Verdict::Take(at),
            _ if head.cluster != cluster => return Verdict::Take(at),
            _ => {}
        }
        // It is a node of this cluster.
        let here = Here::decode(body).filter(|_| head.kind == Kind::Here);
        let open = self.asked.get(&at).cloned();
        let number = here.as_ref().map(|here| here.question);
        let open = open.filter(|asked| number == Some(asked.number));
        if let Some(asked) = &open {
            self.asked.remove(&at);
            // What the answer leaves open gives a doubt of its own. And where the store on file has answered by a start
            // that can follow its last one, no doubt about that node is left at another place.
            let is_it = self.on_file(head) && !goes_back(head.run, self.newest(head.node));
            self.doubts
                .retain(|there, (of, _)| *there != at && !(is_it && *of == head.node));
            self.looks_back(at, head, asked);
        }
        let answers = open.is_some();
        // D-314: a list comes from a member alone, and from the answer to a question alone.
        let counts = answers || self.is.rules == Variant::ListFromAnyHere;
        let of_a_member = |here: &Here| here.is == Is::Stands(Standing::Member);
        if member
            && counts
            && let Some(here) = here.as_ref()
            && of_a_member(here)
        {
            self.joins(at, head, here);
        }
        self.hears(at, head, now);
        if member && (carried || head.kind == Kind::Here && !answers) {
            if let Some(verdict) = self.compares(at, head, here.as_ref(), now) {
                return verdict;
            }
            // The broken node takes what is not on file. The right one is never here with such a packet.
            if carried && !self.on_file(head) {
                self.heard.insert(head.store, now);
            }
        }
        if member && self.is.rules != Variant::WrongOneStays {
            // D-311: a `Found` says that this node has sent there what was meant for somebody else, and
            // only the answer to a question says who is there now.
            let others = |(id, place): (&u64, &SocketAddr)| *place == at && *id != head.node;
            let wrong = head.kind == Kind::Found && self.places.iter().any(others);
            if wrong && let Some(question) = self.asks_at(at, now) {
                return Verdict::Answer(Kind::Ask, 0, ask(question));
            }
            let unknown = self.listed(head.node).is_none();
            if answers && (unknown || self.places.get(&head.node) == Some(&at)) {
                // D-314: by another list this node's store may not be on file there. It is asked on.
                let ends = here.is_some_and(|here| self.same_list(&here));
                self.answered(at, head, ends || self.is.rules == Variant::AnyAnswerEnds);
            }
        }
        if answers && self.is.rules == Variant::BeyondByLastAnswer {
            self.goes_by_the_last(at, head, now);
        }
        let from = match self.is.rules {
            Variant::RealAddressAsFrom => at,
            _ if head.node == 0 => at,
            _ => name(ServerId(head.node)),
        };
        if carried || !member {
            Verdict::Take(from)
        } else {
            Verdict::Done
        }
    }

    /// The broken node keeps a node beyond the three in memory alone, by whoever has answered for it last.
    // D-327
    fn goes_by_the_last(&mut self, at: SocketAddr, head: &Head, now: Instant) {
        if self.three().contains(&head.node) {
            return;
        }
        self.joined.remove(&head.node);
        let last = Peer {
            count: 1,
            store: head.store,
            run: head.run,
            at: at.to_string(),
        };
        let before = self.is.node.peers.insert(head.node, last);
        let another = before.filter(|before| before.store != head.store);
        another.and_then(|before| self.heard.remove(&before.store));
        self.places.insert(head.node, at);
        self.heard.insert(head.store, now);
    }

    /// Rule 2, and what a client hears of a node that is no member yet.
    fn client(&self, at: SocketAddr, head: &Head, body: &Bytes, member: bool) -> Verdict {
        // A node's own tasks ask under numbers with this bit (`crate::server::meta_client`).
        let request = RangedRequest::decode(body.clone()).ok();
        let Some(asked) = request.filter(|asked| asked.request.client & (1 << 62) == 0) else {
            return Verdict::Drop(Why::NoRequest);
        };
        let refusal = if !member && self.is.rules != Variant::JoiningTakesClients {
            SplitRefusal::NoMemberYet
        } else if head.cluster != 0 && head.cluster != self.is.node.cluster {
            SplitRefusal::AnotherCluster
        } else {
            return Verdict::Take(at);
        };
        let answer = RangedResponse {
            range: asked.range,
            response: Response {
                client: asked.request.client,
                seq: asked.request.seq,
                reply: Reply::Outcome(Outcome::Refused(refusal)),
            },
        };
        Verdict::Answer(Kind::Carried, 0, answer.encode())
    }
}

/// How a socket speaks.
enum Speaks {
    /// Packets as they are, without a head: a node of before, and the clients of such nodes.
    Plain,
    /// As a client, with the number of its cluster, once it has heard it.
    Client(AtomicU64),
    /// As a node that knows who it is.
    Node(Box<Mutex<Book>>),
}

/// A socket whose packets have a head, or a plain one: see the head of this file.
pub struct Named<E: Environment> {
    env: E,
    socket: <E::Net as Network>::Socket,
    speaks: Speaks,
    /// Has something in it once there is a list that `NODE` does not have.
    // D-314
    wakes: Queue<()>,
}

impl<E: Environment> Named<E> {
    /// The socket as it is. It adds no byte, no wait and no draw, and says nothing.
    pub fn plain(env: E, socket: <E::Net as Network>::Socket) -> Self {
        let speaks = Speaks::Plain;
        Self {
            env,
            socket,
            speaks,
            wakes: Queue::new(),
        }
    }

    /// A client's socket to nodes that know who they are.
    pub fn client(env: E, socket: <E::Net as Network>::Socket) -> Self {
        Self::client_of(env, socket, None)
    }

    /// [`Named::client`] of a client that knows the number of its `cluster`, so that its first packet
    /// names it, and no answer changes it.
    // D-311
    pub fn client_of(
        env: E,
        socket: <E::Net as Network>::Socket,
        cluster: Option<NonZeroU64>,
    ) -> Self {
        let speaks = Speaks::Client(AtomicU64::new(cluster.map_or(0, NonZeroU64::get)));
        Self {
            env,
            socket,
            speaks,
            wakes: Queue::new(),
        }
    }

    /// The socket of the node `is`.
    pub fn node(env: E, socket: <E::Net as Network>::Socket, is: Identity) -> Self {
        let book = Book::new(is, env.rng().next_u64());
        let speaks = Speaks::Node(Box::new(Mutex::new(book)));
        Self {
            env,
            socket,
            speaks,
            wakes: Queue::new(),
        }
    }

    /// The longest packet that this socket sends.
    #[must_use]
    pub fn largest(&self) -> usize {
        match self.speaks {
            Speaks::Plain => MAX_FRAME_LEN,
            Speaks::Client(_) | Speaks::Node(_) => MAX_FRAME_LEN - HEAD_LEN,
        }
    }

    /// Goes by another identity from here on: another `NODE`, once that is on the disk.
    pub fn becomes(&self, is: Identity) {
        if let Speaks::Node(book) = &self.speaks {
            lock(book).becomes(is);
        }
    }

    /// `node` as it goes to the disk. The broken node leaves out the others beyond the three.
    // D-327
    pub(super) fn kept(&self, node: &NodeFile) -> NodeFile {
        let mut kept = node.clone();
        if let Speaks::Node(book) = &self.speaks {
            let book = lock(book);
            let broken = [Variant::BeyondNotKept, Variant::BeyondByLastAnswer];
            if broken.contains(&book.is.rules) {
                let (three, own) = (book.three(), kept.node);
                kept.peers.retain(|id, _| three.contains(id) || *id == own);
            }
        }
        kept
    }

    /// What `NODE` says, and what it is to say ([`Book::unwritten`]).
    // D-311
    pub(super) fn unwritten(&self) -> Option<(NodeFile, NodeFile)> {
        let Speaks::Node(book) = &self.speaks else {
            return None;
        };
        let (book, now) = (lock(book), self.env.clock().now());
        Some((book.is.node.clone(), book.writes(now)?))
    }

    /// Says to a new store that has asked for its place what has come of it, once that is decided.
    // D-323
    pub(super) async fn decided(&self) {
        let Speaks::Node(book) = &self.speaks else {
            return;
        };
        let says = lock(book).decided(self.env.clock().now());
        if let Some((at, kind, to, body)) = says {
            // One that is lost is asked for again a second later.
            let _ = self.say(at, kind, to, &body).await;
        }
    }

    /// This node's number, and how many stores it has had, once another disk has this one's place.
    // D-318
    pub(super) fn replaced(&self) -> Option<(u64, u64)> {
        let Speaks::Node(book) = &self.speaks else {
            return None;
        };
        let book = lock(book);
        Some((book.is.node.node, book.replaced?))
    }

    /// Goes by `node` from here on, which is on the disk.
    // D-311
    pub(super) fn wrote(&self, node: NodeFile) {
        if let Speaks::Node(book) = &self.speaks {
            lock(book).wrote(node);
        }
    }

    /// Ends once another node has told of a list that `NODE` does not have, or that this one is replaced.
    // D-314
    pub(super) async fn new_list(&self) {
        self.wakes.pop().await;
    }

    /// Says from now on in how many ranges the node is not settled, with what that rests on, and `None` where it does
    /// not know ([`Here::unsettled`]).
    // D-320
    pub(crate) fn unsettled(&self, counted: Option<(u32, Option<Rests>)>) {
        let Speaks::Node(book) = &self.speaks else {
            return;
        };
        let (node, said) = {
            let mut book = lock(book);
            let now = self.env.clock().now();
            (book.is.node.node, book.counts(counted, now))
        };
        if let Some((ranges, loud)) = said {
            self.env
                .trace(TraceEvent::NodeUnsettled { node, ranges, loud });
        }
    }

    /// The node is about to ask the others for that number, in the round `round`. Each question that has come by now
    /// waits for the answers to a later one.
    // D-320
    pub(crate) fn begins_round(&self, round: u64) {
        if let Speaks::Node(book) = &self.speaks {
            lock(book).round = round;
        }
    }

    /// The rules that a node goes by, and the right ones where the socket is of none.
    // D-320
    pub(crate) fn rules(&self) -> Variant {
        match &self.speaks {
            Speaks::Node(book) => lock(book).is.rules,
            _ => Variant::Correct,
        }
    }

    /// Says from now on that the node is settled, since its engine was never rebuilt. No replica of it can wait for
    /// a word then, and it needs no answer for that. Nothing is traced: it was so from the start.
    // D-320
    pub(crate) fn never_rebuilt(&self) {
        if let Speaks::Node(book) = &self.speaks {
            lock(book).unsettled = Some((0, None));
        }
    }

    /// The node has ended. Some tasks of its server live on where its process does (D-294), and from here on
    /// they send nothing and take nothing.
    // D-311
    pub(super) fn ends(&self) {
        if let Speaks::Node(book) = &self.speaks {
            lock(book).ended = true;
        }
    }

    /// Asks where the others are that have not answered yet by the same list ([`Book::questions`]).
    // D-311
    pub(super) async fn asks(&self) {
        let Speaks::Node(book) = &self.speaks else {
            return;
        };
        let all = lock(book).questions(self.env.clock().now());
        for (at, question) in all {
            // One that is lost is asked for again a second later.
            let _ = self.say(at, Kind::Ask, 0, &ask(question)).await;
        }
    }

    /// Sends one of the identity's own packets to the address `at`, for the store `to`.
    ///
    /// # Errors
    ///
    /// The socket's.
    pub async fn say(&self, at: SocketAddr, kind: Kind, to: u64, body: &[u8]) -> io::Result<()> {
        let head = match &self.speaks {
            Speaks::Node(book) => {
                let book = lock(book);
                if book.ended {
                    return Err(gone());
                }
                book.head(kind, to)
            }
            Speaks::Client(cluster) => client_head(kind, cluster),
            Speaks::Plain => return Ok(()),
        };
        self.socket.send(at, head.seal(body)).await
    }

    fn drops(&self, book: &Mutex<Book>, at: SocketAddr, head: Option<&Head>, why: Why) {
        let mut book = lock(book);
        if due(&mut book.said, (at, why), self.env.clock().now(), SAID) {
            self.env.trace(TraceEvent::NodeDrops {
                node: book.is.node.node,
                at,
                from: head.map_or(0, |head| head.node),
                store: head.map_or(0, |head| head.store),
                cluster: head.map_or(0, |head| head.cluster),
                why: why.as_str(),
            });
        }
    }

    /// The next packet that this node takes, the identity's own too. What a member answers by itself,
    /// and what nobody takes, is not among them.
    ///
    /// # Errors
    ///
    /// The socket's.
    pub async fn next(&self) -> io::Result<Taken> {
        loop {
            let (at, packet) = self.socket.recv().await?;
            let taken = |from, head, body| Taken {
                from,
                at,
                head,
                body,
            };
            let book = match &self.speaks {
                Speaks::Plain => return Ok(taken(at, None, packet)),
                Speaks::Client(cluster) => {
                    let Read::Whole(head, body) = Head::read(&packet) else {
                        continue;
                    };
                    // The first answer says which cluster is asked. Another one refuses, and stays another.
                    // What a node says of itself to whoever asks is no answer to a request.
                    let answers = head.kind == Kind::Carried;
                    if answers && cluster.load(Ordering::Relaxed) == 0 {
                        cluster.store(head.cluster, Ordering::Relaxed);
                    }
                    return Ok(taken(at, Some(head), body));
                }
                Speaks::Node(book) if lock(book).ended => return Err(gone()),
                Speaks::Node(book) => book,
            };
            let (head, body) = match Head::read(&packet) {
                Read::Whole(head, body) => (head, body),
                Read::Later => {
                    self.drops(book, at, None, Why::Later);
                    continue;
                }
                Read::Nothing => {
                    self.drops(book, at, None, Why::NoHead);
                    continue;
                }
            };
            let now = self.env.clock().now();
            let (verdict, first, elsewhere, older) = {
                let mut book = lock(book);
                let before = book.knows(&head);
                let verdict = book.judge(at, &head, &body, now);
                let elsewhere = std::mem::take(&mut book.elsewhere);
                let older = std::mem::take(&mut book.older);
                (verdict, !before && book.knows(&head), elsewhere, older)
            };
            let (two_stores, woken) = {
                let mut book = lock(book);
                let two_stores = std::mem::take(&mut book.two_stores);
                (two_stores, std::mem::take(&mut book.woken))
            };
            if woken {
                self.wakes.push(());
            }
            for it in two_stores {
                self.env.trace(TraceEvent::NodeTwoStores {
                    node: lock(book).is.node.node,
                    of: it.of,
                    at: it.at,
                    count: it.told.0,
                    store: it.told.1,
                    kept_count: it.keeps.0,
                    kept: it.keeps.1,
                });
            }
            for it in older {
                self.env.trace(TraceEvent::NodeOlder {
                    node: lock(book).is.node.node,
                    answers: it.answers,
                    at: it.at,
                    start: it.start,
                    known: it.known,
                });
            }
            for (thought, at, answers) in elsewhere {
                self.env.trace(TraceEvent::NodeElsewhere {
                    node: lock(book).is.node.node,
                    thought,
                    at,
                    answers,
                });
            }
            if first {
                self.env.trace(TraceEvent::NodeHears {
                    node: lock(book).is.node.node,
                    from: head.node,
                    store: head.store,
                    at,
                });
            }
            match verdict {
                Verdict::Take(from) => return Ok(taken(from, Some(head), body)),
                // What the socket does not take is as good as lost, and whoever waits for it asks again.
                Verdict::Answer(kind, to, body) => {
                    let _ = self.say(at, kind, to, &body).await;
                }
                Verdict::Drop(why) => self.drops(book, at, Some(&head), why),
                Verdict::Lists(why, says) => {
                    self.drops(book, at, Some(&head), why);
                    for (kind, to, body) in says {
                        let _ = self.say(at, kind, to, &body).await;
                    }
                }
                Verdict::Found => {
                    self.drops(book, at, Some(&head), Why::ForAnother);
                    let tells = due(&mut lock(book).found, (at, ()), now, ASKED);
                    if tells {
                        let _ = self.say(at, Kind::Found, head.store, &[]).await;
                    }
                }
                Verdict::Done => {}
            }
        }
    }
}

#[cfg(test)]
#[path = "named_tests.rs"]
mod tests;

/// What the tasks of a node that has ended get of its socket.
fn gone() -> io::Error {
    io::Error::other("the node has ended")
}

/// A client's head. It knows no store, and takes the cluster's number from the first answer.
fn client_head(kind: Kind, cluster: &AtomicU64) -> Head {
    Head {
        kind,
        cluster: cluster.load(Ordering::Relaxed),
        node: 0,
        store: 0,
        run: super::Run::default(),
        to: 0,
        counts: [0; 3],
    }
}

impl<E: Environment> Socket for Named<E> {
    fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }

    async fn send(&self, to: SocketAddr, msg: Bytes) -> io::Result<()> {
        let book = match &self.speaks {
            Speaks::Plain => return self.socket.send(to, msg).await,
            Speaks::Client(_) => return self.say(to, Kind::Carried, 0, &msg).await,
            Speaks::Node(book) => book,
        };
        let now = self.env.clock().now();
        let (member, (at, store), question, broken) = {
            let mut book = lock(book);
            let member = book.is.node.standing == Standing::Member;
            let (at, store) = book.whither(to);
            // An answer to a client names no store. Any other packet to an unknown store is dropped
            // there, so the node there is asked, and the sender sends again.
            let client = msg.first() == Some(&RANGED_RESPONSE_TAG);
            let store = store.or(client.then_some(0));
            let nowhere = named(at).is_some();
            book.wants |= nowhere;
            let asks = store.is_none() && !nowhere;
            let question = asks.then(|| book.asks_at(at, now)).flatten();
            let broken = book.is.rules == Variant::NoReceiver;
            (member, (at, store), question, broken)
        };
        if !member {
            self.drops(book, at, None, Why::NoMember);
            return Ok(());
        }
        if named(at).is_some() {
            self.drops(book, at, None, Why::PlaceUnknown);
            return Ok(());
        }
        if let Some(question) = question {
            self.say(at, Kind::Ask, 0, &ask(question)).await?;
        }
        match store {
            Some(store) => {
                let to = if broken { 0 } else { store };
                self.say(at, Kind::Carried, to, &msg).await
            }
            None => {
                self.drops(book, at, None, Why::StoreUnknown);
                Ok(())
            }
        }
    }

    async fn recv(&self) -> io::Result<(SocketAddr, Bytes)> {
        loop {
            let taken = self.next().await?;
            let head = taken.head.as_ref();
            if head.is_none_or(|head| head.kind == Kind::Carried) {
                return Ok((taken.from, taken.body));
            }
        }
    }
}
