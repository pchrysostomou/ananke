//! The socket of a node that knows who it is ([`Named`]): each packet names its sender and the store
//! that it is for, and a node is known by a name and not by its address (ananke#43).
//!
//! *Names.* Inside a node each of the three that founded the cluster has a name in place of an address:
//! `0.0.0.N:0`, which nobody can bind or reach. The routes, the lookups, the collector and the records
//! of range 0 hold it. [`Named`] turns it into the place where the node is now, at each send, and
//! gives it as the sender of what comes from there. Every other node and every client keeps its real
//! address. A node's place is where the last packet of its store on file came from, and until then
//! where the configuration has it. So a wrong address costs packets, and it says nothing about who
//! somebody is.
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
//! Rules 3 and 4 of the design compare the list. No version does that yet, and `Take`, `Refused` and
//! `Gone` are dropped. The node names what it drops in its log, once a minute for each address and
//! reason ([`TraceEvent::NodeDrops`]).
// D-308

use std::collections::BTreeMap;
use std::io;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ananke_env::{Clock, Environment, Instant, MAX_FRAME_LEN, Network, Rng, Socket, TraceEvent};
use ananke_raft::apply::{Outcome, SplitRefusal};
use ananke_raft::client::{Reply, Response};
use ananke_raft::types::ServerId;
use bytes::Bytes;

use super::head::{self, HEAD_LEN, Head, Here, Is, Kind, Listed, Read, ask, asked};
use super::{Identity, Standing, Told, Variant};
use crate::client::{RANGED_RESPONSE_TAG, RangedRequest, RangedResponse};
use crate::server::lock;

/// How long a node says nothing more of what it drops from one address for one reason.
const SAID: Duration = Duration::from_secs(60);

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
    /// Has done with it: nothing is left to do or to say.
    Done,
}

/// What a node knows of itself and of the others, and what it goes by with each packet.
#[derive(Debug)]
pub struct Book {
    is: Identity,
    /// Where each of the three is, as far as this node knows.
    places: BTreeMap<u64, SocketAddr>,
    /// The other nodes that it heard of: each one's address and store.
    beyond: BTreeMap<u64, (SocketAddr, u64)>,
    /// When it last heard each of these stores, and the newest start of it that it heard.
    heard: BTreeMap<u64, (Instant, u64)>,
    said: BTreeMap<(SocketAddr, Why), Instant>,
    found: BTreeMap<(SocketAddr, ()), Instant>,
    /// The questions that wait for an answer.
    asked: BTreeMap<(SocketAddr, ()), Instant>,
    question: u64,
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

impl Book {
    /// What the node `is` knows at its start.
    #[must_use]
    pub fn new(is: Identity, question: u64) -> Self {
        Self {
            places: is.places.clone(),
            is,
            beyond: BTreeMap::new(),
            heard: BTreeMap::new(),
            said: BTreeMap::new(),
            found: BTreeMap::new(),
            asked: BTreeMap::new(),
            question,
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
            counts: self.is.three.map(|id| {
                let count = node.peers.get(&id).map_or(0, |peer| peer.count);
                u16::try_from(count).unwrap_or(u16::MAX)
            }),
        }
    }

    /// Where a packet to `to` goes, and the store that it is for. `None` is a store not known.
    #[must_use]
    pub fn whither(&self, to: SocketAddr) -> (SocketAddr, Option<u64>) {
        // The three have names here, so a real address is another node's, even where one of the three is
        // now: range 0 keeps the address of a node beyond for good. The broken node knows no names.
        let by_place = || match self.is.rules {
            Variant::RealAddressAsFrom => self.places.iter().find(|(_, at)| **at == to),
            _ => None,
        };
        let node = named(to).or_else(|| by_place().map(|(id, _)| *id));
        if let Some(id) = node {
            let store = self.is.node.peers.get(&id).map(|peer| peer.store);
            return (self.places.get(&id).copied().unwrap_or(to), store);
        }
        let mut beyond = self.beyond.values();
        (
            to,
            beyond.find(|(at, _)| *at == to).map(|(_, store)| *store),
        )
    }

    /// Whether it has heard the store that sent `head`.
    fn knows(&self, head: &Head) -> bool {
        let beyond = self.beyond.get(&head.node);
        self.heard.contains_key(&head.store)
            || beyond.is_some_and(|(_, store)| *store == head.store)
    }

    /// This node's answer to `question`, which came with the number of the cluster `of`.
    #[must_use]
    pub fn here(&self, question: u64, of: u64, now: Instant) -> Here {
        let node = &self.is.node;
        let list = self.is.three.map(|id| {
            let Some(peer) = node.peers.get(&id) else {
                return Listed {
                    node: id,
                    ..Listed::default()
                };
            };
            let ago = |at: &Instant| now.duration_since(*at).as_millis();
            Listed {
                node: id,
                count: u16::try_from(peer.count).unwrap_or(u16::MAX),
                store: peer.store,
                heard: self
                    .heard
                    .get(&peer.store)
                    .map(|(at, _)| u32::try_from(ago(at)).unwrap_or(u32::MAX - 1)),
            }
        });
        Here {
            question,
            is: Is::Stands(node.standing),
            reads: head::FORM,
            given_up: of != 0 && node.gave_up.contains(&of),
            founding: node.founding,
            // Nobody counts them yet.
            unsettled: None,
            list,
        }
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
            let here = self.here(question, head.cluster, now);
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
            Kind::Take | Kind::Refused | Kind::Gone => return Verdict::Drop(Why::NotYet),
            // D-309: a member takes no order, and says where it stands.
            Kind::Order if member => {
                let told = Told::Member(self.is.node.node, cluster).encode();
                return Verdict::Answer(Kind::Told, 0, told);
            }
            Kind::Order | Kind::Told => return Verdict::Take(at),
            _ if head.cluster != cluster => return Verdict::Take(at),
            _ => {}
        }
        // It is a node of this cluster.
        let question = Here::decode(body).map(|here| here.question);
        let answers = head.kind == Kind::Here
            && question == Some(self.question)
            && self.asked.remove(&(at, ())).is_some();
        let from = if self.is.three.contains(&head.node) {
            let peer = self.is.node.peers.get(&head.node);
            let last = self.heard.get(&head.store).map_or(0, |(_, start)| *start);
            // An address changes only with a start, so a late packet of an earlier one moves nothing.
            if peer.is_some_and(|peer| peer.store == head.store) && head.run.count >= last {
                self.places.insert(head.node, at);
                self.heard.insert(head.store, (now, head.run.count));
            }
            match self.is.rules {
                Variant::RealAddressAsFrom => at,
                _ => name(ServerId(head.node)),
            }
        } else {
            if carried || answers {
                // Whoever was at this address before is not there any more.
                self.beyond.retain(|_, (there, _)| *there != at);
                self.beyond.insert(head.node, (at, head.store));
            }
            at
        };
        if carried || !member {
            Verdict::Take(from)
        } else {
            Verdict::Done
        }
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
}

impl<E: Environment> Named<E> {
    /// The socket as it is. It adds no byte, no wait and no draw, and says nothing.
    pub fn plain(env: E, socket: <E::Net as Network>::Socket) -> Self {
        let speaks = Speaks::Plain;
        Self {
            env,
            socket,
            speaks,
        }
    }

    /// A client's socket to nodes that know who they are.
    pub fn client(env: E, socket: <E::Net as Network>::Socket) -> Self {
        let speaks = Speaks::Client(AtomicU64::new(0));
        Self {
            env,
            socket,
            speaks,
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
            lock(book).is = is;
        }
    }

    /// Sends one of the identity's own packets to the address `at`, for the store `to`.
    ///
    /// # Errors
    ///
    /// The socket's.
    pub async fn say(&self, at: SocketAddr, kind: Kind, to: u64, body: &[u8]) -> io::Result<()> {
        let head = match &self.speaks {
            Speaks::Node(book) => lock(book).head(kind, to),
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
            let (verdict, first) = {
                let mut book = lock(book);
                let before = book.knows(&head);
                let verdict = book.judge(at, &head, &body, now);
                (verdict, !before && book.knows(&head))
            };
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
            let asks = store.is_none() && due(&mut book.asked, (at, ()), now, ASKED);
            let question = asks.then_some(book.question);
            let broken = book.is.rules == Variant::NoReceiver;
            (member, (at, store), question, broken)
        };
        if !member {
            self.drops(book, at, None, Why::NoMember);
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
