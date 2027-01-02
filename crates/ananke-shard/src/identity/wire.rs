//! What a node that waits hears and says ([`Wire`]): the founding's packets behind the head of
//! [`super::head`], an operator's orders, and the seconds between them (ananke#43).
//!
//! | Kind | Its body, little-endian |
//! |---|---|
//! | `Ask`, `Here`, `Found`, `Take`, `Refused` | as in [`super::head`] |
//! | `Order` | the order (1), and the founding that it gives up (8) or 0 |
//! | `Order`, a `replace` | the order (1), the node that it is for (8), and 1 or 0 (1): a person's word that the lost disk is gone. Behind it the question (8) of whoever wants to hear how far it is |
//! | `Told` | what the order comes to (1), and two numbers (8 each) that say more, or 0 |
//! | `Told`, of a `replace` under way | 9 (1), the node that it waits for (8), why (1), 1 once its store is written (1), and that node's unsettled ranges and one more (6), or 0 where it does not know them |
//! | `Told`, of a member | 10 (1), the question that it answers (8), and its own unsettled ranges and one more (8), or 0 as above |
//!
//! A node shows its list only where its engine is whole too, so whoever hears a list hears that the node
//! *has* it. Bytes behind a body are ignored, and so is an order that this version does not know.
// D-309, D-323, D-324

use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Instant, Rng, TraceEvent, race};
use bytes::{BufMut, Bytes, BytesMut};

use super::founding::{Asked, Here, List, Packet, To, Told};
use super::head::{self, Is, Kind, Listed, Refused, ask, asked};
use super::named::Taken;
use super::ordered::Replaces;
use super::replacing::Waits;
use super::step::Event;
use super::{Identity, Named, NodeFile, Order, Standing, Variant};

/// How often a node that has something to found asks the others.
const SECOND: Duration = Duration::from_secs(1);

const ORDERS: [Order; 4] = [Order::Init, Order::Replace, Order::Restore, Order::Add];

/// Whether a node that says this of itself is of a cluster that has members. Whoever joins by another order
/// than `init` has its cluster from them, so no founding takes it in, and it begins none.
// D-318
fn of_members(is: Is, rules: Variant) -> bool {
    match is {
        Is::Blank | Is::Stands(Standing::Joining(Order::Init)) => false,
        Is::Stands(Standing::Joining(_)) => rules != Variant::ReplaceFounds,
        Is::Stands(Standing::Member) => true,
    }
}

fn two(what: u8, one: u64, other: u64) -> Bytes {
    let mut out = BytesMut::with_capacity(17);
    out.put_u8(what);
    out.put_u64_le(one);
    out.put_u64_le(other);
    out.freeze()
}

/// A number of ranges in a `Told`: one more than it is, and 0 where nobody knows it.
// D-324
fn counted(ranges: Option<u32>) -> u64 {
    ranges.map_or(0, |ranges| u64::from(ranges) + 1)
}

/// The number that [`counted`] has made `number` of.
fn ranges(number: u64) -> Option<u32> {
    u32::try_from(number.checked_sub(1)?).ok()
}

fn number(body: &[u8], at: usize) -> Option<u64> {
    let bytes = body.get(at..at + 8)?;
    bytes.try_into().ok().map(u64::from_le_bytes)
}

impl Asked {
    /// The body of an `Order`.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let order = ORDERS.iter().position(|order| *order == self.order);
        let code = u8::try_from(order.unwrap_or_default()).unwrap_or_default();
        two(code, self.give_up.unwrap_or(0), 0).slice(..9)
    }

    /// The order that `body` is, if this version knows it.
    #[must_use]
    pub fn decode(body: &[u8]) -> Option<Self> {
        Some(Self {
            order: *ORDERS.get(usize::from(*body.first()?))?,
            give_up: Some(number(body, 1)?).filter(|cluster| *cluster != 0),
        })
    }
}

impl Replaces {
    /// The body of an `Order` that is a `replace`.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let asked = Asked {
            order: Order::Replace,
            give_up: Some(self.node),
        };
        let mut out = BytesMut::from(&asked.encode()[..]);
        out.put_u8(u8::from(self.gone));
        out.freeze()
    }

    /// The body of an `Order` that is a `replace` of somebody who wants to hear how far it is. `question` is the
    /// number that he has drawn for that, never 0: as with an `Ask`, what is counted for it counts for him alone.
    // D-324
    #[must_use]
    pub fn asking(&self, question: u64) -> Bytes {
        let mut out = BytesMut::from(&self.encode()[..]);
        out.put_u64_le(question);
        out.freeze()
    }

    /// The question of whoever gave the `replace` that `body` is, if he has one.
    // D-324
    #[must_use]
    pub fn question(body: &[u8]) -> Option<u64> {
        Self::decode(body)?;
        number(body, 10).filter(|question| *question != 0)
    }

    /// The `replace` that `body` is. Any other order, and one that does not say whether the lost disk is gone, is
    /// none.
    #[must_use]
    pub fn decode(body: &[u8]) -> Option<Self> {
        let asked = Asked::decode(body).filter(|asked| asked.order == Order::Replace)?;
        Some(Self {
            node: asked.give_up?,
            gone: *body.get(9)? != 0,
        })
    }
}

impl Told {
    /// Its name in the trace, and the two numbers that it says there.
    #[must_use]
    pub fn parts(&self) -> (&'static str, u64, u64) {
        match *self {
            Told::Founds(cluster) => ("founds", 0, cluster),
            Told::NotFirst(node) => ("not first", node, 0),
            Told::Member(node, cluster) => ("member", node, cluster),
            Told::OtherFounding(node) => ("another [cluster]", node, 0),
            Told::Held(node, cluster) => ("held", node, cluster),
            Told::TooMany => ("too many", 0, 0),
            Told::Unknown => ("unknown", 0, 0),
            Told::OtherNode(node) => ("other node", node, 0),
            Told::Waits(one, other) => ("waits", one, other),
            Told::Replaces(false, None) => ("asks", 0, 0),
            Told::Replaces(true, None) => ("has begun", 0, 0),
            Told::Replaces(_, Some(waits)) => {
                let (why, of, _) = waits.parts();
                (why, of, 0)
            }
            Told::Unsettled(..) => ("unsettled", 0, 0),
        }
    }

    /// The two numbers in its body.
    // D-324
    fn numbers(&self) -> (u64, u64) {
        match *self {
            Told::Replaces(begun, waits) => {
                let of = |waits: Waits| (waits.number(), waits.parts());
                let (why, (_, node, ranges)) = waits.map_or((0, ("", 0, None)), of);
                let other = u64::from(why) | u64::from(begun) << 8 | counted(ranges) << 16;
                (node, other)
            }
            Told::Unsettled(question, ranges) => (question, counted(ranges)),
            _ => {
                let (_, one, other) = self.parts();
                (one, other)
            }
        }
    }

    /// The body of a `Told`.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let code = match self {
            Told::Founds(_) => 0,
            Told::NotFirst(_) => 1,
            Told::Member(..) => 2,
            Told::OtherFounding(_) => 3,
            Told::Held(..) => 4,
            Told::TooMany => 5,
            Told::Unknown => 6,
            Told::Waits(..) => 7,
            Told::OtherNode(_) => 8,
            Told::Replaces(..) => 9,
            Told::Unsettled(..) => 10,
        };
        let (one, other) = self.numbers();
        two(code, one, other)
    }

    /// What `body` says, if this version knows it.
    #[must_use]
    pub fn decode(body: &[u8]) -> Option<Self> {
        let (one, other) = (number(body, 1)?, number(body, 9)?);
        Some(match body.first()? {
            0 => Told::Founds(other),
            1 => Told::NotFirst(one),
            2 => Told::Member(one, other),
            3 => Told::OtherFounding(one),
            4 => Told::Held(one, other),
            5 => Told::TooMany,
            6 => Told::Unknown,
            7 => Told::Waits(one, other),
            8 => Told::OtherNode(one),
            9 => {
                let [why, begun, ..] = other.to_le_bytes();
                let waits = Waits::numbered(why, one, ranges(other >> 16));
                // A reason that only a later version knows.
                if why != 0 && waits.is_none() {
                    return None;
                }
                Told::Replaces(begun != 0, waits)
            }
            10 => Told::Unsettled(one, ranges(other)),
            _ => return None,
        })
    }
}

/// The socket of a node that waits, with who the node is in its packets.
pub struct Wire<'a, E: Environment> {
    env: E,
    socket: &'a Named<E>,
    is: Identity,
    /// Who gave the last order, and what it was told last.
    asker: Option<SocketAddr>,
    told: Option<Told>,
    /// Whether he hears each second how far a `replace` is. Who gave one without a question does not.
    // D-324
    hears: bool,
    second: Instant,
    look: Instant,
    /// Whether the node is at a `replace`. Its steps need the whole of each answer.
    // D-323
    pub(super) replaces: bool,
}

impl<'a, E: Environment> Wire<'a, E> {
    /// How a node with a blank directory names itself in its packets: without a cluster and a store.
    #[must_use]
    pub fn blank(node: u64, founding: u32) -> NodeFile {
        NodeFile {
            node,
            cluster: 0,
            store: 0,
            count: 0,
            run: super::Run::default(),
            standing: Standing::Joining(Order::Init),
            rebuilt: false,
            founding,
            peers: std::collections::BTreeMap::new(),
            gave_up: Vec::new(),
        }
    }

    /// `is` is who `socket` was made for.
    pub fn new(env: E, socket: &'a Named<E>, is: Identity) -> Self {
        let now = env.clock().now();
        Self {
            env,
            socket,
            is,
            asker: None,
            told: None,
            hears: false,
            second: now + SECOND,
            look: now + super::disk::LOOK,
            replaces: false,
        }
    }

    /// `node` stands in `NODE` from here on.
    pub(super) fn becomes(&mut self, node: &NodeFile) {
        if self.is.node != *node {
            self.is.node = node.clone();
            self.socket.becomes(self.is.clone());
        }
    }

    /// A random number, never 0 and never [`GONE`](super::lists::GONE).
    fn fresh(&self) -> u64 {
        self.env.rng().next_u64().clamp(1, super::lists::GONE - 1)
    }

    /// The next thing that happens: a minute, a second, a packet or an order.
    pub(super) async fn next(&mut self) -> Event {
        loop {
            let now = self.env.clock().now();
            if now >= self.look {
                self.look = now + super::disk::LOOK;
                return Event::Minute;
            }
            if now >= self.second {
                self.second = now + SECOND;
                return Event::Second(self.fresh());
            }
            let due = self.second.min(self.look);
            let first = {
                let packet = pin!(self.socket.next());
                let clock = pin!(self.env.clock().sleep_until(due));
                race(&self.env, packet, clock).await
            };
            match first {
                Either::Left(Ok(taken)) => {
                    if let Some(event) = self.event(&taken) {
                        return event;
                    }
                }
                // A socket that fails may do so again at once.
                Either::Left(Err(_)) => self.env.clock().sleep_until(due).await,
                Either::Right(()) => {}
            }
        }
    }

    fn event(&mut self, taken: &Taken) -> Option<Event> {
        let head = taken.head.as_ref()?;
        let packet = match head.kind {
            Kind::Ask => Packet::Ask(asked(&taken.body)?, head.cluster),
            Kind::Found => Packet::Found,
            Kind::Here => {
                let here = head::Here::decode(&taken.body)?;
                if self.replaces {
                    return Some(Event::Answer(*head, here, self.fresh()));
                }
                let listed = here.list.iter().map(|one| (one.node, one.store));
                let whole = here.list.iter().all(|one| one.store != 0);
                let list = whole.then(|| listed.collect::<List>());
                let says = Here {
                    node: head.node,
                    store: head.store,
                    cluster: head.cluster,
                    member: of_members(here.is, self.is.rules),
                    founding: here.founding,
                    has: whole,
                    list,
                    given_up: here.given_up,
                };
                Packet::Here(here.question, says)
            }
            Kind::Refused => return Some(Event::No(*head, Refused::decode(&taken.body)?)),
            Kind::Order => {
                let asked = Asked::decode(&taken.body)?;
                let replaces = Replaces::decode(&taken.body);
                self.asker = Some(taken.at);
                self.told = None;
                self.hears = replaces.is_none() || Replaces::question(&taken.body).is_some();
                self.env.trace(TraceEvent::NodeOrdered {
                    node: self.is.node.node,
                    order: asked.order.as_str(),
                    gives_up: asked.give_up.filter(|_| replaces.is_none()).unwrap_or(0),
                });
                if let Some(order) = replaces {
                    return Some(Event::Replace(order));
                }
                return Some(Event::Order(asked, self.fresh()));
            }
            _ => return None,
        };
        Some(Event::Packet(taken.at.to_string(), packet, self.fresh()))
    }

    /// Sends `packet`. One that is lost is asked for again a second later.
    pub(super) async fn send(&self, to: To, packet: Packet) {
        let node = match to {
            To::Node(id) => Some(id),
            To::Place(_) => None,
        };
        let at = match to {
            To::Place(at) => at.parse().ok(),
            To::Node(id) => {
                let peer = self.is.node.peers.get(&id);
                let known = peer.and_then(|peer| peer.at.parse().ok());
                known.or_else(|| self.is.places.get(&id).copied())
            }
        };
        let Some(at) = at else { return };
        let (kind, body) = match packet {
            Packet::Ask(question, _) => (Kind::Ask, ask(question)),
            Packet::Here(question, here) => (Kind::Here, self.here(question, &here).encode()),
            Packet::Found => (Kind::Found, Bytes::new()),
            Packet::Take(take) => (Kind::Take, take.encode()),
        };
        // D-319: a `Take` is for the store that the list has. One that has come into its place since does not
        // hear it.
        let store = match node.filter(|_| kind == Kind::Take) {
            Some(id) => self.is.node.peers.get(&id).map_or(0, |peer| peer.store),
            None => 0,
        };
        let _ = self.socket.say(at, kind, store, &body).await;
    }

    fn here(&self, question: u64, here: &Here) -> head::Here {
        let whole = here.list.as_ref().filter(|_| here.has);
        // The list can be that of another `[cluster]`, with another three than the file has now.
        let mut three = self.is.three;
        for (id, listed) in three.iter_mut().zip(whole.into_iter().flat_map(List::keys)) {
            *id = *listed;
        }
        let list = three.map(|id| {
            let store = match whole {
                Some(list) => list.get(&id).copied().unwrap_or(0),
                None if id == here.node => here.store,
                None => 0,
            };
            // A store that takes a lost one's place is not its node's first.
            let own = store != 0 && store == self.is.node.store;
            let count = if own { self.is.node.count.max(1) } else { 1 };
            let count = u16::try_from(count).unwrap_or(u16::MAX);
            Listed {
                node: id,
                count: if store == 0 { 0 } else { count },
                store,
                heard: None,
            }
        });
        head::Here {
            question,
            is: match here.store {
                0 => Is::Blank,
                _ => Is::Stands(self.is.node.standing),
            },
            reads: head::FORM,
            given_up: here.given_up,
            founding: here.founding,
            unsettled: None,
            list,
            beyond: Some(Vec::new()),
        }
    }

    /// Says `told` to who gave the last order. The trace has it once.
    pub(super) async fn tell(&mut self, told: Told) {
        let Some(at) = self.asker else { return };
        if matches!(told, Told::Replaces(..)) && !self.hears {
            return;
        }
        if self.told.as_ref() != Some(&told) {
            let (what, about, cluster) = told.parts();
            self.env.trace(TraceEvent::NodeTold {
                node: self.is.node.node,
                told: what,
                about,
                cluster,
            });
        }
        let _ = self.socket.say(at, Kind::Told, 0, &told.encode()).await;
        self.told = Some(told);
    }
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;
