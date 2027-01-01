//! The head of each packet between nodes, and the packets that are the identity's own (ananke#43).
//!
//! | tag | kind | cluster | node | store | run | to | counts | sum |
//! |---|---|---|---|---|---|---|---|---|
//! | 1 | 1 | 8 | 8 | 8 | 4 + 4 | 8 | 3 x 2 | 4 |
//!
//! These are 52 bytes, and each number is little-endian. Behind the head of kind 0 stands a packet of
//! the server or of a client, byte for byte as it is without a head, and the sum covers the head alone:
//! such a packet has the checks that it had. The other kinds are the identity's own, and the sum covers
//! what stands behind the head too.
//!
//! *Later versions.* The tag is the form of the head. [`TAG`] is the first, and those of [`LATER`] are
//! kept for later ones. This version reads none of them, and no kind that it does not know, but it can
//! say that a later version sent them. What stands behind a body that it knows is ignored, so a body
//! may grow.
// D-308

use std::net::SocketAddr;
use std::ops::RangeInclusive;

use ananke_storage::crc32c::crc32c;
use bytes::{BufMut, Bytes, BytesMut};

use super::{Order, Run, Standing};

/// How long a head is.
pub const HEAD_LEN: usize = 52;

/// The first byte of a head of this form. No packet without a head begins so
/// ([`crate::frame`], [`crate::client`], [`ananke_raft::client`]).
pub const TAG: u8 = 0x60;

/// The first bytes of the forms that later versions may have.
pub const LATER: RangeInclusive<u8> = 0x61..=0x6f;

/// The highest form that this version reads: what [`Here::reads`] says.
pub const FORM: u8 = 1;

/// Where the sum stands.
const SUM_AT: usize = HEAD_LEN - 4;

/// What a packet is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum Kind {
    /// A packet of the server or of a client.
    Carried = 0,
    /// "Who are you, and what do you know?"
    Ask = 1,
    /// The answer to [`Kind::Ask`].
    Here = 2,
    /// "Ask me."
    Found = 3,
    /// A new store asks for a node's place ([`Take`]). A version of before D-319 drops it.
    Take = 4,
    /// The answer that says no to [`Kind::Take`] ([`Refused`]). As that one.
    Refused = 5,
    /// Another store has the place of the one that this is for. Nothing that runs sends or takes it.
    Gone = 6,
    /// An operator's order.
    Order = 7,
    /// How the order stands.
    Told = 8,
}

impl Kind {
    /// Every kind, in the order of the numbers.
    pub const ALL: [Kind; 9] = [
        Kind::Carried,
        Kind::Ask,
        Kind::Here,
        Kind::Found,
        Kind::Take,
        Kind::Refused,
        Kind::Gone,
        Kind::Order,
        Kind::Told,
    ];
}

/// The numbers in front of a packet. A client's are 0, but for the kind and, once it has heard it, the
/// cluster's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    /// What stands behind it.
    pub kind: Kind,
    /// The cluster's number. 0 is a sender that knows none yet.
    pub cluster: u64,
    /// The node that sends.
    pub node: u64,
    /// Its store. 0 is a node that has none yet.
    pub store: u64,
    /// The start of that store. The count of the starts stays at the highest number of 32 bits.
    pub run: Run,
    /// The store that the packet is for. 0 is whoever is there.
    pub to: u64,
    /// *The list*, as counts: how many stores each of the three has had, as the sender knows it, in the
    /// order of the nodes' numbers.
    pub counts: [u16; 3],
}

/// What a packet turns out to be.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Read {
    /// A head of this version, and what stands behind it.
    Whole(Head, Bytes),
    /// A later version has sent it: a head of another form, or a kind that this one does not know.
    Later,
    /// It has no head, or one that is damaged.
    Nothing,
}

impl Head {
    /// The packet: this head in front of `body`.
    #[must_use]
    pub fn seal(&self, body: &[u8]) -> Bytes {
        let mut out = BytesMut::with_capacity(HEAD_LEN + body.len());
        out.put_u8(TAG);
        out.put_u8(self.kind as u8);
        out.put_u64_le(self.cluster);
        out.put_u64_le(self.node);
        out.put_u64_le(self.store);
        out.put_u32_le(u32::try_from(self.run.count).unwrap_or(u32::MAX));
        out.put_u32_le(self.run.random);
        out.put_u64_le(self.to);
        for count in self.counts {
            out.put_u16_le(count);
        }
        let sum = sum(self.kind as u8, &out, body);
        out.put_u32_le(sum);
        out.put_slice(body);
        out.freeze()
    }

    /// What `packet` is.
    #[must_use]
    pub fn read(packet: &Bytes) -> Read {
        match packet.first() {
            Some(&TAG) if packet.len() >= HEAD_LEN => {}
            Some(tag) if LATER.contains(tag) => return Read::Later,
            _ => return Read::Nothing,
        }
        let (head, body) = (&packet[..SUM_AT], packet.slice(HEAD_LEN..));
        let kind = head[1];
        if number(&packet[SUM_AT..HEAD_LEN]) != u64::from(sum(kind, head, &body)) {
            return Read::Nothing;
        }
        let Some(&kind) = Kind::ALL.get(usize::from(kind)) else {
            return Read::Later;
        };
        let count = |at: usize| u16::from_le_bytes([head[at], head[at + 1]]);
        let head = Head {
            kind,
            cluster: number(&head[2..10]),
            node: number(&head[10..18]),
            store: number(&head[18..26]),
            run: Run {
                count: number(&head[26..30]),
                random: small(&head[30..34]),
            },
            to: number(&head[34..42]),
            counts: [count(42), count(44), count(46)],
        };
        Read::Whole(head, body)
    }
}

/// The sum of a packet of the kind with this number.
fn sum(kind: u8, head: &[u8], body: &[u8]) -> u32 {
    if kind == Kind::Carried as u8 {
        return crc32c(head);
    }
    crc32c(&[head, body].concat())
}

/// The number that these bytes are, eight at most.
fn number(bytes: &[u8]) -> u64 {
    bytes
        .iter()
        .rev()
        .fold(0, |sum, byte| (sum << 8) | u64::from(*byte))
}

fn small(bytes: &[u8]) -> u32 {
    u32::try_from(number(bytes)).unwrap_or(u32::MAX)
}

/// What a node says of itself in [`Here`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Is {
    /// It has no place, and no order.
    Blank,
    /// What its `NODE` says.
    Stands(Standing),
}

/// Every state, at the place of its number in a packet.
const STATES: [Is; 6] = [
    Is::Blank,
    Is::Stands(Standing::Joining(Order::Init)),
    Is::Stands(Standing::Joining(Order::Replace)),
    Is::Stands(Standing::Joining(Order::Restore)),
    Is::Stands(Standing::Joining(Order::Add)),
    Is::Stands(Standing::Member),
];

/// One of the three on the list of whoever sends [`Here`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Listed {
    /// The node.
    pub node: u64,
    /// How many stores it has had. 0 is a node that is not on the list yet.
    pub count: u16,
    /// The last of them.
    pub store: u64,
    /// How many milliseconds ago the sender last took a packet of that store. `None` is never.
    pub heard: Option<u32>,
}

/// A node beyond the three, on the list of whoever sends [`Here`].
// D-327
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Beyond {
    /// What the list has of it, as of each of the three.
    pub listed: Listed,
    /// Where the sender has it. `None` is a place that it does not know.
    pub at: Option<SocketAddr>,
}

/// What a node answers to [`Kind::Ask`]. Its head says which node, store and cluster it is.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Here {
    /// The number of the question. The answer counts for that one alone.
    pub question: u64,
    /// What the node is.
    pub is: Is,
    /// The highest form of the head that it reads.
    pub reads: u8,
    /// Whether it has given up the founding that the question's head names.
    pub given_up: bool,
    /// The digest of its configuration of the cluster.
    pub founding: u32,
    /// In how many ranges it is not settled. `None` is a node that does not know, or has no answer of the others yet to
    /// what it asked them after this question had come for the first time.
    // D-320
    pub unsettled: Option<u32>,
    /// The list, in the order of the nodes' numbers.
    pub list: [Listed; 3],
    /// Every node beyond the three that the sender has on file, the sender too if it is beyond. It stands there always,
    /// also where it is empty. `None` is a version of before, which does not say it.
    // D-327
    pub beyond: Option<Vec<Beyond>>,
}

/// The length of [`Here`] on the wire, as far as the list goes. Behind it stand how many nodes beyond the three follow, in
/// two bytes, and each of them: its [`Listed`], the length of its address in one byte, and the address as a text.
const HERE_LEN: usize = 8 + 1 + 1 + 1 + 4 + 4 + 3 * LISTED_LEN;

/// The length of one of its [`Listed`].
const LISTED_LEN: usize = 8 + 2 + 8 + 4;

/// "Never", and "not known", in a number of 32 bits.
const NONE: u32 = u32::MAX;

impl Here {
    /// Its bytes behind the head.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let state = STATES.iter().position(|state| *state == self.is);
        let mut out = BytesMut::with_capacity(HERE_LEN);
        out.put_u64_le(self.question);
        out.put_u8(u8::try_from(state.unwrap_or_default()).unwrap_or_default());
        out.put_u8(self.reads);
        out.put_u8(u8::from(self.given_up));
        out.put_u32_le(self.founding);
        out.put_u32_le(self.unsettled.unwrap_or(NONE));
        for listed in &self.list {
            listed.put(&mut out);
        }
        if let Some(beyond) = &self.beyond {
            out.put_u16_le(u16::try_from(beyond.len()).unwrap_or(u16::MAX));
            for one in beyond.iter().take(usize::from(u16::MAX)) {
                one.listed.put(&mut out);
                let at = one.at.map(|at| at.to_string()).unwrap_or_default();
                out.put_u8(u8::try_from(at.len()).unwrap_or_default());
                out.put_slice(at.as_bytes());
            }
        }
        out.freeze()
    }

    /// The answer that `body` is. Bytes behind it are ignored. `None` is a body that is too short, or a
    /// state that this version does not know. One that ends with the list is that of a version of before.
    #[must_use]
    pub fn decode(body: &[u8]) -> Option<Self> {
        let (body, behind) = body.split_at_checked(HERE_LEN)?;
        let beyond = match behind {
            [] => None,
            _ => Some(beyond(behind)?),
        };
        let listed = |at: usize| Listed::read(&body[HERE_LEN - (3 - at) * LISTED_LEN..]);
        Some(Self {
            question: number(&body[..8]),
            is: *STATES.get(usize::from(body[8]))?,
            reads: body[9],
            given_up: body[10] != 0,
            founding: small(&body[11..15]),
            unsettled: known(&body[15..19]),
            list: [listed(0), listed(1), listed(2)],
            beyond,
        })
    }
}

impl Listed {
    fn put(&self, out: &mut BytesMut) {
        out.put_u64_le(self.node);
        out.put_u16_le(self.count);
        out.put_u64_le(self.store);
        out.put_u32_le(self.heard.unwrap_or(NONE));
    }

    /// The one that `bytes` begin with. They have its length at least.
    fn read(bytes: &[u8]) -> Self {
        Listed {
            node: number(&bytes[..8]),
            count: u16::from_le_bytes([bytes[8], bytes[9]]),
            store: number(&bytes[10..18]),
            heard: known(&bytes[18..LISTED_LEN]),
        }
    }
}

/// A number of 32 bits that can say that it is none.
fn known(bytes: &[u8]) -> Option<u32> {
    Some(small(bytes)).filter(|number| *number != NONE)
}

/// The nodes beyond the three that `bytes` begin with. `None`: they are too short.
// D-327
fn beyond(bytes: &[u8]) -> Option<Vec<Beyond>> {
    let (count, mut rest) = bytes.split_at_checked(2)?;
    let count = u16::from_le_bytes([count[0], count[1]]);
    let one = |_| {
        let (listed, behind) = rest.split_at_checked(LISTED_LEN + 1)?;
        let (at, behind) = behind.split_at_checked(usize::from(listed[LISTED_LEN]))?;
        rest = behind;
        Some(Beyond {
            listed: Listed::read(listed),
            at: std::str::from_utf8(at).ok().and_then(|at| at.parse().ok()),
        })
    };
    (0..count).map(one).collect()
}

/// What a new store asks of the two others ([`Kind::Take`]): that they write it into their lists in the
/// place of its node's last one. The head says which store it is, and by its counts the list that it was
/// decided on.
// D-319
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Take {
    /// The number of the question. [`Here`] says yes to it, and [`Refused`] no.
    pub question: u64,
    /// A person's word that the lost disk cannot be read any more. Then nobody has to be settled.
    pub gone: bool,
}

/// The length of [`Take`] on the wire.
const TAKE_LEN: usize = 8 + 1;

impl Take {
    /// Its bytes behind the head.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(TAKE_LEN);
        out.put_u64_le(self.question);
        out.put_u8(u8::from(self.gone));
        out.freeze()
    }

    /// The request that `body` is. Bytes behind it are ignored, and `None` is a body that is too short.
    #[must_use]
    pub fn decode(body: &[u8]) -> Option<Self> {
        let body = body.get(..TAKE_LEN)?;
        Some(Self {
            question: number(&body[..8]),
            gone: body[8] != 0,
        })
    }
}

/// Why a node does not take a new store.
// D-319
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum No {
    /// It is no member of that cluster.
    NoMember,
    /// It has another store for that node, under the same count or a higher one.
    AnotherStore,
    /// It has other counts for the two others than the head says.
    AnotherList,
    /// So many of its own replicas are not settled. `None` is a node that does not know.
    Unsettled(Option<u32>),
}

/// The answer that says no to a [`Take`] ([`Kind::Refused`]).
// D-319
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Refused {
    /// The number of the question.
    pub question: u64,
    /// Why.
    pub why: No,
}

/// The length of [`Refused`] on the wire.
const REFUSED_LEN: usize = 8 + 1 + 4;

impl Refused {
    /// Its bytes behind the head.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let (why, number) = match self.why {
            No::NoMember => (0, None),
            No::AnotherStore => (1, None),
            No::AnotherList => (2, None),
            No::Unsettled(replicas) => (3, replicas),
        };
        let mut out = BytesMut::with_capacity(REFUSED_LEN);
        out.put_u64_le(self.question);
        out.put_u8(why);
        out.put_u32_le(number.unwrap_or(NONE));
        out.freeze()
    }

    /// The answer that `body` is. Bytes behind it are ignored. `None` is a body that is too short, or a
    /// reason that this version does not know.
    #[must_use]
    pub fn decode(body: &[u8]) -> Option<Self> {
        let body = body.get(..REFUSED_LEN)?;
        let replicas = Some(small(&body[9..13])).filter(|number| *number != NONE);
        Some(Self {
            question: number(&body[..8]),
            why: match body[8] {
                0 => No::NoMember,
                1 => No::AnotherStore,
                2 => No::AnotherList,
                3 => No::Unsettled(replicas),
                _ => return None,
            },
        })
    }
}

/// The body of [`Kind::Ask`]: the question's number, which nobody else draws.
#[must_use]
pub fn ask(question: u64) -> Bytes {
    Bytes::copy_from_slice(&question.to_le_bytes())
}

#[cfg(test)]
#[path = "head_tests.rs"]
mod tests;

/// The question that `body` is.
#[must_use]
pub fn asked(body: &[u8]) -> Option<u64> {
    body.get(..8).map(number)
}
