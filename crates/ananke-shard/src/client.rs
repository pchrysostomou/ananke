//! A range and a generation on every client message, and the client's descriptor
//! cache (SHARD.md §3, §4; §12 Stage B and Stage C's routing).
//!
//! A client of a node says which range its key belongs to, because the node hosts
//! many and the key alone does not say, and the generation of the descriptor it
//! routed by (Q10). The envelope is [`ananke_raft::client`]'s request and response
//! with the range in front of them: `tag | range: u64 | generation: u64 | the raft
//! packet` for a request and `tag | range: u64 | the raft packet` for a response,
//! little-endian. One request is a node's own: the read a silent replica's node asks to
//! learn whether the range dropped it ([`CollectionRead`]; SHARD.md §7, Q27) has a tag of
//! its own and names the node that asks, `tag | range: u64 | generation: u64 |
//! asker: u64 | the raft packet`.
//!
//! It is an envelope and not a field inside [`ananke_raft::client::Request`] on
//! purpose. The range layer's boundary (Q40) is that `ananke-raft` names a range only
//! where the trace needs one; the client protocol of a *group* is the same protocol
//! whether or not a node hosts several, and the node is what has to tell them apart.
//!
//! [`Cache`] is where a client keeps what it knows of the ranges: an ordered map from
//! end key to descriptor with a leader hint per range, merged by §1's generation rule.
//! It is advisory — a server checks every key against its own descriptor, never the
//! client's — so a stale cache costs a round trip and never a wrong answer (§3).
// D-097: the generation on every request, and the client's cache.
// D-166: a collection read names the node that asks.
// D-259: a client waits before it asks a frozen range again.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Bound::{Excluded, Unbounded};
use std::time::Duration;

use ananke_raft::apply::Command;
use ananke_raft::client::{Request, Response};
use ananke_raft::types::ServerId;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use moirae_trace::Json;

use crate::descriptor::RangeDescriptor;
use crate::frame::int;
use crate::range::RangeId;

/// How long a client waits before it sends an operation again that was refused for the moment: by a
/// range that is frozen for a merge, or by a replica that lags behind (SHARD.md §3). A merge that
/// goes well ends in a few round trips, so the wait is short enough for a write to go again.
// D-259
pub const REFUSED_WAIT: Duration = Duration::from_millis(20);

/// The longest key that a node takes in a write, in bytes.
// D-299
pub const MAX_KEY_LEN: usize = 4 << 10;

/// The most that a write carries beside its key, in bytes: its value, and in a compare-and-set the
/// value that it expects as well.
///
/// 64 of the largest writes, which is as many as an append has (`max_batch`), are 8.3 MiB and fit into
/// a frame, [`MAX_FRAME_LEN`](ananke_env::MAX_FRAME_LEN). Nothing hangs on that any more: an append is
/// cut by its bytes too, and what cannot travel in one of its own gets into no log
/// ([`RaftConfig::max_append_bytes`](ananke_raft::RaftConfig::max_append_bytes) and
/// [`max_command`](ananke_raft::RaftConfig::max_command)).
// D-299
// D-329: why this bound need not hang on the append any more, and stays.
pub const MAX_VALUE_LEN: usize = 128 << 10;

/// The longest address that a node takes in a record of a node, in bytes. A name has 253 at most. The
/// address stands in the entry of each change that brings the node in (D-223).
// D-329
pub const MAX_ADDRESS_LEN: usize = 512;

/// Whether `command` is a write whose key or value is larger than a node takes, a split at such a key, or
/// a record of a node with a longer address. A node refuses it before it proposes it
/// ([`SplitRefusal::TooLarge`](ananke_raft::apply::SplitRefusal::TooLarge)), and a client does not send it.
// D-299
#[must_use]
pub fn is_too_large(command: &Command) -> bool {
    let (key, value) = match command {
        Command::Put { key, value } => (key, value.len()),
        Command::Delete { key } => (key, 0),
        Command::Cas { key, expect, value } => {
            (key, expect.as_ref().map_or(0, Bytes::len) + value.len())
        }
        Command::WriteAt { write, .. } => return is_too_large(write),
        // D-329: the other roads by which a client's bytes get into a log.
        Command::Split { key, .. } => (key, 0),
        Command::AddNode { address, .. } | Command::RemoveNode { address, .. } => {
            return address.len() > MAX_ADDRESS_LEN;
        }
        _ => return false,
    };
    key.len() > MAX_KEY_LEN || value > MAX_VALUE_LEN
}

/// The first byte of a ranged request: above [`ananke_raft::client::RESPONSE_TAG`]
/// and above every message tag, so a node tells the three apart by the first byte as
/// a server does today.
pub const RANGED_REQUEST_TAG: u8 = 0x50;
/// The first byte of a ranged response.
pub const RANGED_RESPONSE_TAG: u8 = 0x51;
/// The first byte of a [`CollectionRead`]: a tag of its own, so the receiver can discard
/// superseding polls while one is outstanding, and so the packet can carry its asker.
// D-166
pub const COLLECTION_READ_TAG: u8 = 0x52;

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

/// Whether a payload is a ranged client packet rather than a protocol frame or a
/// bare `ananke-raft` client packet.
#[must_use]
pub fn is_ranged(payload: &[u8]) -> bool {
    matches!(
        payload.first(),
        Some(&RANGED_REQUEST_TAG | &RANGED_RESPONSE_TAG | &COLLECTION_READ_TAG)
    )
}

/// A client's request, with the range its key belongs to and the generation of the
/// descriptor it routed by (SHARD.md §3, Q10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangedRequest {
    /// The range.
    pub range: RangeId,
    /// The generation the client believes that range is at: what the trace's
    /// `ClientSend` carries, and what check 17 reads a resend against (§8).
    // D-097
    pub generation: u64,
    /// The request.
    pub request: Request,
}

/// A read a node asks about a silent replica of its own, to learn whether the range
/// dropped it (SHARD.md §7, Q27): the location of the replica's span, asked of the meta
/// range, or the range's descriptor, asked of the range.
///
/// It names the node that asks, because the range's leader answers the second by who asks
/// it: a node its configuration in force or its change in flight names is refused. The
/// asker is a field of its own and is not read back from the request's client id. That id
/// is the node's with high bits set over it, which gives the node back only while node ids
/// stay below 2^62, and tells a collector from the node's `meta` task only below 2^61, and
/// nothing holds ids to either. The receiver holds the two against each other instead.
// D-166
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectionRead {
    /// The range asked.
    pub range: RangeId,
    /// The generation the asker believes that range is at, as on a [`RangedRequest`].
    pub generation: u64,
    /// The node that asks, whose replica is silent.
    pub asker: ServerId,
    /// The read: a [`Command::Lookup`] or a [`Command::DescribeRange`], and no other.
    pub request: Request,
}

/// A node's response, with the range it was answered for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangedResponse {
    /// The range.
    pub range: RangeId,
    /// The response.
    pub response: Response,
}

fn header(bytes: &mut Bytes, tag: u8) -> io::Result<RangeId> {
    if bytes.len() < 9 {
        return Err(bad("ranged client packet too short"));
    }
    if bytes.get_u8() != tag {
        return Err(bad("ranged client packet tag"));
    }
    Ok(RangeId(bytes.get_u64_le()))
}

impl RangedRequest {
    /// The wire form.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let inner = self.request.encode();
        let mut out = BytesMut::with_capacity(17 + inner.len());
        out.put_u8(RANGED_REQUEST_TAG);
        out.put_u64_le(self.range.get());
        out.put_u64_le(self.generation);
        out.put_slice(&inner);
        out.freeze()
    }

    /// Parses a ranged request.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything [`encode`](Self::encode) did not produce.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let range = header(&mut bytes, RANGED_REQUEST_TAG)?;
        if bytes.len() < 8 {
            return Err(bad("ranged client packet too short"));
        }
        Ok(Self {
            range,
            generation: bytes.get_u64_le(),
            request: Request::decode(bytes)?,
        })
    }
}

impl CollectionRead {
    /// The node whose removal the answer can prove: the asker of a descriptor read. A
    /// lookup's answer only says where the range is, so it proves nobody's.
    #[must_use]
    pub fn proving(&self) -> Option<ServerId> {
        (self.request.command == Command::DescribeRange).then_some(self.asker)
    }

    /// The wire form.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let inner = self.request.encode();
        let mut out = BytesMut::with_capacity(25 + inner.len());
        out.put_u8(COLLECTION_READ_TAG);
        out.put_u64_le(self.range.get());
        out.put_u64_le(self.generation);
        out.put_u64_le(self.asker.0);
        out.put_slice(&inner);
        out.freeze()
    }

    /// Parses a collection read.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything a collector does not send: a packet
    /// [`encode`](Self::encode) did not produce, and one whose command is not one of the
    /// two reads.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let range = header(&mut bytes, COLLECTION_READ_TAG)?;
        if bytes.len() < 16 {
            return Err(bad("ranged client packet too short"));
        }
        let generation = bytes.get_u64_le();
        let asker = ServerId(bytes.get_u64_le());
        let request = Request::decode(bytes)?;
        if !matches!(
            request.command,
            Command::Lookup { .. } | Command::DescribeRange
        ) {
            return Err(bad("a collection read is a location or a descriptor read"));
        }
        Ok(Self {
            range,
            generation,
            asker,
            request,
        })
    }
}

impl RangedResponse {
    /// The wire form.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let inner = self.response.encode();
        let mut out = BytesMut::with_capacity(9 + inner.len());
        out.put_u8(RANGED_RESPONSE_TAG);
        out.put_u64_le(self.range.get());
        out.put_slice(&inner);
        out.freeze()
    }

    /// Parses a ranged response.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything [`encode`](Self::encode) did not produce.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let range = header(&mut bytes, RANGED_RESPONSE_TAG)?;
        Ok(Self {
            range,
            response: Response::decode(bytes)?,
        })
    }
}

/// The studio's view of a ranged client packet ([`is_ranged`]), and `None` for any other
/// payload: what `ananke-raft`'s decoder shows of the packet inside, with the envelope's fields
/// after its `type`.
///
/// | packet | `type` | the envelope's fields |
/// |---|---|---|
/// | [`RangedRequest`] | `client.request` | `range`, `routedGeneration` |
/// | [`RangedResponse`] | `client.response` | `range` |
/// | [`CollectionRead`] | `shard.collection-read` | `range`, `routedGeneration`, `asker` |
///
/// A packet that its parser refuses is `client.malformed`, with its length. A move's request
/// has a `generation` of its own, so the envelope's goes by another name.
/// [`crate::frame::studio`] asks this first.
// D-166
#[must_use]
pub fn studio(payload: &[u8]) -> Option<Json> {
    if !is_ranged(payload) {
        return None;
    }
    let bytes = Bytes::copy_from_slice(payload);
    let decoded = match payload[0] {
        RANGED_REQUEST_TAG => RangedRequest::decode(bytes).map(|ranged| {
            let envelope = vec![
                ("range", ranged.range.get()),
                ("routedGeneration", ranged.generation),
            ];
            ("client.request", envelope, ranged.request.encode())
        }),
        RANGED_RESPONSE_TAG => RangedResponse::decode(bytes).map(|ranged| {
            let envelope = vec![("range", ranged.range.get())];
            ("client.response", envelope, ranged.response.encode())
        }),
        _ => CollectionRead::decode(bytes).map(|read| {
            let envelope = vec![
                ("range", read.range.get()),
                ("routedGeneration", read.generation),
                ("asker", read.asker.0),
            ];
            ("shard.collection-read", envelope, read.request.encode())
        }),
    };
    let Ok((kind, envelope, inner)) = decoded else {
        return Some(Json::obj(vec![
            ("type", Json::str("client.malformed")),
            ("len", int(payload.len() as u64)),
        ]));
    };
    let mut fields = vec![("type".to_owned(), Json::str(kind))];
    fields.extend(
        envelope
            .into_iter()
            .map(|(name, value)| (name.to_owned(), int(value))),
    );
    if let Some(Json::Object(packet)) = ananke_raft::client::studio(&inner) {
        fields.extend(packet.into_iter().filter(|(name, _)| name != "type"));
    }
    Some(Json::Object(fields))
}

/// One entry of a [`Cache`]: a span the client believes a range owns, at the
/// generation it learned it at.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cached {
    /// The range.
    pub range: RangeId,
    /// The span's first key, encoded.
    pub start: Bytes,
    /// The key past the span's last, encoded.
    pub end: Bytes,
    /// The descriptor's generation (SHARD.md §1).
    pub generation: u64,
    /// The range's voters as the descriptor named them.
    pub voters: Vec<ServerId>,
}

impl Cached {
    /// Whether `key`, encoded, lies in the entry's span.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start[..] <= *key && *key < self.end[..]
    }
}

/// A client's descriptor cache (SHARD.md §3): an ordered map from end key to the
/// span a range owns, with a leader hint per range, merged by §1's generation rule.
///
/// **The merge.** A descriptor learned replaces the cached entries it overlaps that
/// carry a lower generation, and where an entry of a higher generation overlaps it,
/// the entry stays and the learned descriptor is dropped for that part. An entry of
/// a lower generation is replaced for the part the learned descriptor overlaps and
/// kept for the rest: what the client believed of the keys outside the learned span
/// is still its best knowledge of them, at the generation it had. An entry at the
/// learned descriptor's own generation stays too — two owners of one key at one
/// generation is a contradiction the rule of §1 excludes, and the first learned
/// keeps its place. So the entries never overlap, and a lookup finds at most one.
///
/// Descriptors are learned from meta lookups and from `RangeMismatch` (§3). A
/// `RangeMismatch` from a node with no replica of the range, which carries no
/// descriptor of it and often nothing, keeps the entry: the client tries the cached
/// voters, then every other server, and when every one has refused it marks the range
/// for a lookup at its next route ([`Cache::mark_stale`]; D-195, K4 and K5). The cache
/// is advisory: with the server's three checks a stale cache costs a round trip and never
/// a wrong answer, which is the rule `TrustStaleDescriptor` breaks on the server (§10,
/// Q38).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Cache {
    /// The entries, keyed by end key: no two overlap.
    entries: BTreeMap<Bytes, Cached>,
    /// The leader last heard of, per range.
    hints: BTreeMap<RangeId, ServerId>,
    /// The ranges to look up again at the next route (D-195, K4).
    stale: BTreeSet<RangeId>,
}

impl Cache {
    /// An empty cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A cache holding `descriptors`, learned in order.
    #[must_use]
    pub fn seeded<'a>(descriptors: impl IntoIterator<Item = &'a RangeDescriptor>) -> Self {
        let mut cache = Self::new();
        for descriptor in descriptors {
            cache.learn(descriptor);
        }
        cache
    }

    /// The entry whose span contains `key`, encoded, if the cache holds one.
    #[must_use]
    pub fn lookup(&self, key: &[u8]) -> Option<&Cached> {
        self.entries
            .range::<[u8], _>((Excluded(key), Unbounded))
            .next()
            .map(|(_, entry)| entry)
            .filter(|entry| entry.contains(key))
    }

    /// Every entry, in key order.
    pub fn entries(&self) -> impl Iterator<Item = &Cached> {
        self.entries.values()
    }

    /// Merges `descriptor` by the generation rule, and says whether the cache
    /// changed.
    pub fn learn(&mut self, descriptor: &RangeDescriptor) -> bool {
        if descriptor.start >= descriptor.end {
            return false;
        }
        let (start, end, generation) = (
            descriptor.start.clone(),
            descriptor.end.clone(),
            descriptor.generation,
        );
        // The entries the learned span overlaps: every entry whose end lies past the
        // span's start, up to the first whose start lies at or past the span's end.
        let overlapping: Vec<Bytes> = self
            .entries
            .range::<[u8], _>((Excluded(&start[..]), Unbounded))
            .take_while(|(_, entry)| entry.start < end)
            .map(|(end, _)| end.clone())
            .collect();
        let mut changed = false;
        // The parts of the learned span not held at its generation or above.
        let mut uncovered: Vec<(Bytes, Bytes)> = vec![(start.clone(), end.clone())];
        for key in overlapping {
            let entry = self.entries.remove(&key).expect("listed");
            if entry.generation >= generation {
                // The entry stays, and the learned descriptor is dropped for the
                // part it covers.
                uncovered = uncovered
                    .into_iter()
                    .flat_map(|(s, e)| {
                        let mut parts = Vec::with_capacity(2);
                        if s < entry.start {
                            parts.push((s.clone(), e.clone().min(entry.start.clone())));
                        }
                        if e > entry.end {
                            parts.push((s.max(entry.end.clone()), e));
                        }
                        parts
                    })
                    .filter(|(s, e)| s < e)
                    .collect();
                self.entries.insert(key, entry);
                continue;
            }
            // A lower generation: replaced for the overlapped part, kept for the rest.
            changed = true;
            if entry.start < start {
                let left = Cached {
                    end: start.clone(),
                    ..entry.clone()
                };
                self.entries.insert(left.end.clone(), left);
            }
            if entry.end > end {
                let right = Cached {
                    start: end.clone(),
                    ..entry.clone()
                };
                self.entries.insert(right.end.clone(), right);
            }
        }
        for (s, e) in uncovered {
            changed = true;
            self.entries.insert(
                e.clone(),
                Cached {
                    range: descriptor.range,
                    start: s,
                    end: e,
                    generation,
                    voters: descriptor.voters.clone(),
                },
            );
        }
        changed
    }

    /// Forgets the entry that contains `key`: what the client as built did on a
    /// `RangeMismatch` that carried nothing, and what `ClientRetriesRefuser` keeps
    /// (D-195). The correct client keeps the entry (K5).
    pub fn evict(&mut self, key: &[u8]) -> Option<Cached> {
        let end = self.lookup(key).map(|entry| entry.end.clone())?;
        self.entries.remove(&end)
    }

    /// Marks `range` to be looked up again at the client's next route: every server
    /// an operation could send it to refused it with no replica (SHARD.md §3; D-195,
    /// K4). The entry stays until the lookup answers.
    // D-195
    pub fn mark_stale(&mut self, range: RangeId) {
        self.stale.insert(range);
    }

    /// Whether `range` was marked by [`Cache::mark_stale`], clearing the mark: the
    /// route that reads it looks the range up.
    // D-195
    pub fn take_stale(&mut self, range: RangeId) -> bool {
        self.stale.remove(&range)
    }

    /// Whether a replica of `range` refused the client's operation, with the descriptors in
    /// `refusal`, because the range is frozen for a merge (SHARD.md §6). The client then waits
    /// for [`REFUSED_WAIT`] before it sends the operation again. False where the key has moved,
    /// which it follows at once (§3).
    ///
    /// A frozen range holds the key and serves nothing, so its refusal names the range itself,
    /// and a client that only routed again would come straight back. So it waits, and its next
    /// route asks meta ([`Cache::mark_stale`]), which names the range that took this one in once
    /// there is one, and this range until then. A further refusal is answered in the same way,
    /// so the client asks once in every wait until the range serves again or meta names another.
    ///
    /// The leader that the client had heard of is forgotten, so that a read goes to another voter
    /// next, and so does the client's next operation. Every replica refuses by its own
    /// descriptor, whether it leads or not: one that is cut off from the others stays frozen
    /// when the freeze has ended, and would keep the client for as long as it is cut off.
    ///
    /// The wait never goes past the operation's own deadline: that is the caller's to see to. An
    /// operation whose patience ends first sends nothing more. It is given up at its deadline,
    /// not before, since the client's next operation would otherwise be at the range at once.
    ///
    /// The refusal is not final, since a freeze can end ([`crate::once::is_final`]). So a write
    /// keeps its number and this range, and goes back to the server that refused it, whatever meta
    /// says. Only that server can give the final refusal that a new number needs.
    // D-259
    pub fn frozen(&mut self, range: RangeId, refusal: &[RangeDescriptor]) -> bool {
        let own = refusal.iter().find(|own| own.range == range);
        let frozen = own.is_some_and(|own| own.state.is_subsumed());
        if frozen {
            self.mark_stale(range);
            self.clear_hint(range);
        }
        frozen
    }

    /// The leader last heard of for `range`.
    #[must_use]
    pub fn hint(&self, range: RangeId) -> Option<ServerId> {
        self.hints.get(&range).copied()
    }

    /// Records the leader last heard of for `range`.
    pub fn set_hint(&mut self, range: RangeId, leader: ServerId) {
        self.hints.insert(range, leader);
    }

    /// Forgets the leader hint for `range`.
    pub fn clear_hint(&mut self, range: RangeId) {
        self.hints.remove(&range);
    }
}

#[cfg(test)]
mod tests {
    use ananke_raft::apply::Outcome;
    use ananke_raft::client::{Reply, is_client};
    use ananke_raft::core::MAX_COMMAND_LEN;
    use ananke_raft::message::Incarnation;
    use ananke_raft::types::{Entry, Payload};
    use ananke_raft::{Frame, Message};

    use super::*;

    fn request() -> Request {
        Request {
            client: 3,
            seq: 9,
            command: Command::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            },
        }
    }

    /// Whether an append with as many entries as a leader sends at a time, each with `command`, fits a
    /// frame.
    fn a_full_append_fits(command: &Command) -> bool {
        let batch = ananke_raft::RaftConfig::default().max_batch as u64;
        let entry = |index| Entry {
            term: 1,
            index,
            payload: Payload::Command(command.encode()),
        };
        let frame = Frame {
            from: ServerId(1),
            message: Message::AppendEntries {
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: (1..=batch).map(entry).collect(),
                commit: 0,
                sent: 0,
                settled: false,
            },
        };
        crate::outbox::Outbox::new()
            .push(ServerId(2), RangeId(2), &frame)
            .is_ok()
    }

    #[test]
    fn a_full_append_of_the_largest_writes_fits_a_frame() {
        let bytes = |len: usize| Bytes::from(vec![7; len]);
        let put = |key, value| Command::Put {
            key: bytes(key),
            value: bytes(value),
        };
        let cas = |expect, value| Command::Cas {
            key: bytes(MAX_KEY_LEN),
            expect: Some(bytes(expect)),
            value: bytes(value),
        };
        let at = |write| Command::WriteAt {
            generation: u64::MAX,
            write: Box::new(write),
        };
        let split = |key| Command::Split {
            key: bytes(key),
            right: 0,
        };
        let add = |address| Command::AddNode {
            node: 4,
            address: bytes(address),
            replaces: None,
            store: None,
        };
        let (half, whole) = (MAX_VALUE_LEN / 2, MAX_VALUE_LEN);
        for largest in [
            put(MAX_KEY_LEN, whole),
            at(put(MAX_KEY_LEN, whole)),
            cas(half, half),
            at(cas(0, whole)),
        ] {
            assert!(!is_too_large(&largest));
            assert!(a_full_append_fits(&largest));
        }
        for larger in [
            put(MAX_KEY_LEN + 1, 0),
            put(1, whole + 1),
            at(put(1, whole + 1)),
            cas(half, half + 1),
            Command::Delete {
                key: bytes(MAX_KEY_LEN + 1),
            },
            split(MAX_KEY_LEN + 1),
            add(MAX_ADDRESS_LEN + 1),
        ] {
            assert!(is_too_large(&larger));
        }
        assert!(!is_too_large(&split(MAX_KEY_LEN)));
        assert!(!is_too_large(&add(MAX_ADDRESS_LEN)));
        // Why both values of a compare-and-set count together.
        assert!(!a_full_append_fits(&cas(whole, whole)));
    }

    /// What the core lets into a log fits into a frame of its own, also where the append names a store and where the
    /// node goes by a name, which makes its frames shorter.
    // D-329
    #[test]
    fn the_longest_command_fits_a_frame_of_its_own() {
        let cap = ananke_env::MAX_FRAME_LEN - crate::identity::head::HEAD_LEN;
        let fits = |len: usize| {
            let entry = Entry {
                term: 1,
                index: 1,
                payload: Payload::Command(Bytes::from(vec![7; len])),
            };
            let message = Message::SettledAppend {
                store: Incarnation(1),
                holds: true,
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: vec![entry],
                commit: 0,
                sent: 0,
            };
            let from = ServerId(1);
            crate::outbox::Outbox::with_frame_cap(cap)
                .push(ServerId(2), RangeId(2), &Frame { from, message })
                .is_ok()
        };
        assert!(fits(MAX_COMMAND_LEN), "the longest command");
        assert!(!fits(cap), "one with no room for what stands around it");
    }

    #[test]
    fn a_ranged_request_carries_its_range_and_the_raft_request() {
        let ranged = RangedRequest {
            range: RangeId(7),
            generation: 3,
            request: request(),
        };
        let wire = ranged.encode();
        assert!(is_ranged(&wire));
        // Told apart from a bare raft client packet and from a protocol frame by
        // the first byte, which is what the node's `net` task reads.
        assert!(!is_client(&wire));
        assert_eq!(RangedRequest::decode(wire).unwrap(), ranged);
    }

    /// The collector's envelope, `tag | range | generation | asker | request`: the packet
    /// carries the node that asks beside what a ranged request carries, field by field in
    /// that order, for each of the two reads and for no other command. Each envelope is
    /// told by its first byte and refused by the other's parser, so no packet is taken for
    /// a read whose asker it does not state.
    // D-166
    #[test]
    fn a_collection_read_carries_its_asker_and_only_a_location_or_descriptor_read() {
        for command in [
            Command::Lookup {
                key: Bytes::from_static(b"k"),
            },
            Command::DescribeRange,
        ] {
            let read = CollectionRead {
                range: RangeId(7),
                generation: 3,
                asker: ServerId(5),
                request: Request {
                    command,
                    ..request()
                },
            };
            let wire = read.encode();
            assert!(is_ranged(&wire));
            assert!(!is_client(&wire));
            assert_eq!(wire[0], COLLECTION_READ_TAG);
            let field =
                |at: usize| u64::from_le_bytes(wire[at..at + 8].try_into().expect("eight bytes"));
            assert_eq!([field(1), field(9), field(17)], [7, 3, 5]);
            assert_eq!(wire.slice(25..), read.request.encode());
            assert_eq!(CollectionRead::decode(wire.clone()).unwrap(), read);

            let ranged = RangedRequest {
                range: read.range,
                generation: read.generation,
                request: read.request.clone(),
            };
            assert!(RangedRequest::decode(wire).is_err());
            assert!(CollectionRead::decode(ranged.encode()).is_err());
        }
        let write = CollectionRead {
            range: RangeId(7),
            generation: 3,
            asker: ServerId(5),
            request: request(),
        };
        assert!(CollectionRead::decode(write.encode()).is_err());
    }

    #[test]
    fn a_ranged_response_carries_the_range_it_was_answered_for() {
        let ranged = RangedResponse {
            range: RangeId(4),
            response: Response {
                client: 3,
                seq: 9,
                reply: Reply::Outcome(Outcome::Done),
            },
        };
        let wire = ranged.encode();
        assert!(is_ranged(&wire));
        assert_eq!(RangedResponse::decode(wire).unwrap(), ranged);
    }

    /// The studio sees a ranged packet as the client's packet inside it, with its range and
    /// the generation it was routed by, and a collection read under a type of its own, with
    /// the node that asks. One that no parser takes is malformed, and a frame is not a client
    /// packet at all. `frame::studio`, which a scenario names, shows each the same way.
    // D-166
    #[test]
    fn the_studio_sees_a_ranged_packet_with_its_range_and_a_collectors_read_with_its_asker() {
        let read = CollectionRead {
            range: RangeId(7),
            generation: 3,
            asker: ServerId(5),
            request: Request {
                command: Command::DescribeRange,
                ..request()
            },
        };
        let ranged = RangedRequest {
            range: RangeId(7),
            generation: 3,
            request: request(),
        };
        let answered = RangedResponse {
            range: RangeId(4),
            response: Response {
                client: 3,
                seq: 9,
                reply: Reply::Outcome(Outcome::Done),
            },
        };
        for (packet, shown) in [
            (
                read.encode(),
                vec![
                    ("type", Json::str("shard.collection-read")),
                    ("range", Json::Int(7)),
                    ("routedGeneration", Json::Int(3)),
                    ("asker", Json::Int(5)),
                    ("client", Json::Int(3)),
                    ("seq", Json::Int(9)),
                    ("op", Json::str("describe-range")),
                ],
            ),
            (
                ranged.encode(),
                vec![
                    ("type", Json::str("client.request")),
                    ("range", Json::Int(7)),
                    ("routedGeneration", Json::Int(3)),
                    ("client", Json::Int(3)),
                    ("seq", Json::Int(9)),
                    ("op", Json::str("put")),
                    ("key", Json::str("k")),
                ],
            ),
            (
                answered.encode(),
                vec![
                    ("type", Json::str("client.response")),
                    ("range", Json::Int(4)),
                    ("client", Json::Int(3)),
                    ("seq", Json::Int(9)),
                    ("reply", Json::str("done")),
                ],
            ),
            (
                read.encode().slice(..25),
                vec![
                    ("type", Json::str("client.malformed")),
                    ("len", Json::Int(25)),
                ],
            ),
        ] {
            let shown = Json::obj(shown);
            assert_eq!(studio(&packet), Some(shown.clone()));
            assert_eq!(crate::frame::studio(&packet), shown);
        }
        assert_eq!(studio(&[crate::frame::VERSION]), None);
        assert_eq!(studio(&[]), None);
    }

    #[test]
    fn a_torn_or_mistagged_packet_is_refused() {
        let wire = RangedRequest {
            range: RangeId(1),
            generation: 1,
            request: request(),
        }
        .encode();
        assert!(RangedRequest::decode(wire.slice(0..5)).is_err());
        assert!(RangedRequest::decode(wire.slice(0..12)).is_err());
        assert!(RangedResponse::decode(wire.clone()).is_err());
        assert!(RangedRequest::decode(Bytes::new()).is_err());

        let read = CollectionRead {
            range: RangeId(1),
            generation: 1,
            asker: ServerId(2),
            request: Request {
                command: Command::DescribeRange,
                ..request()
            },
        }
        .encode();
        // Torn anywhere before the request it wraps, the asker's eight bytes included.
        for end in 0..=25 {
            assert!(CollectionRead::decode(read.slice(0..end)).is_err(), "{end}");
        }
    }

    fn descriptor(
        range: u64,
        start: &'static str,
        end: &'static str,
        generation: u64,
    ) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(range),
            start: Bytes::from_static(start.as_bytes()),
            end: Bytes::from_static(end.as_bytes()),
            generation,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: ananke_env::RangeState::Live,
            since: 0,
        }
    }

    fn spans(cache: &Cache) -> Vec<(u64, &str, &str, u64)> {
        cache
            .entries()
            .map(|entry| {
                (
                    entry.range.get(),
                    std::str::from_utf8(&entry.start).unwrap(),
                    std::str::from_utf8(&entry.end).unwrap(),
                    entry.generation,
                )
            })
            .collect()
    }

    #[test]
    fn a_seeded_cache_answers_a_lookup_by_span() {
        let cache = Cache::seeded(&[descriptor(2, "a", "k", 1), descriptor(3, "k", "z", 1)]);
        assert_eq!(cache.lookup(b"a").map(|e| e.range), Some(RangeId(2)));
        assert_eq!(cache.lookup(b"j").map(|e| e.range), Some(RangeId(2)));
        assert_eq!(cache.lookup(b"k").map(|e| e.range), Some(RangeId(3)));
        assert_eq!(cache.lookup(b"y").map(|e| e.range), Some(RangeId(3)));
        assert_eq!(cache.lookup(b"z"), None);
        assert_eq!(cache.lookup(b"0"), None);
    }

    #[test]
    fn a_higher_generation_replaces_the_part_it_overlaps_and_keeps_the_rest() {
        // A client that knew one range over everything, at generation 0, learns the
        // right half's descriptor from a `RangeMismatch`: the stale entry is
        // replaced where the learned span overlaps it and kept on either side.
        let mut cache = Cache::seeded(&[descriptor(2, "a", "z", 0)]);
        assert!(cache.learn(&descriptor(3, "k", "p", 1)));
        assert_eq!(
            spans(&cache),
            vec![(2, "a", "k", 0), (3, "k", "p", 1), (2, "p", "z", 0)]
        );
        assert_eq!(cache.lookup(b"m").map(|e| e.range), Some(RangeId(3)));
        assert_eq!(cache.lookup(b"q").map(|e| e.range), Some(RangeId(2)));
        // And learning it again changes nothing.
        assert!(!cache.learn(&descriptor(3, "k", "p", 1)));
    }

    #[test]
    fn a_lower_or_equal_generation_is_dropped_where_a_higher_one_stands() {
        let mut cache = Cache::seeded(&[descriptor(3, "k", "p", 2)]);
        // Lower: dropped for the overlapped part, kept for the uncovered parts.
        assert!(cache.learn(&descriptor(2, "a", "z", 1)));
        assert_eq!(
            spans(&cache),
            vec![(2, "a", "k", 1), (3, "k", "p", 2), (2, "p", "z", 1)]
        );
        // Equal, a different range over the same keys: the entry stays.
        assert!(!cache.learn(&descriptor(4, "k", "p", 2)));
        assert_eq!(cache.lookup(b"m").map(|e| e.range), Some(RangeId(3)));
        // Wholly inside a higher one: nothing to learn.
        assert!(!cache.learn(&descriptor(5, "l", "m", 1)));
        assert_eq!(spans(&cache).len(), 3);
    }

    #[test]
    fn an_eviction_forgets_the_entry_and_a_hint_is_kept_per_range() {
        let mut cache = Cache::seeded(&[descriptor(2, "a", "k", 1), descriptor(3, "k", "z", 1)]);
        cache.set_hint(RangeId(3), ServerId(2));
        assert_eq!(cache.hint(RangeId(3)), Some(ServerId(2)));
        assert_eq!(cache.hint(RangeId(2)), None);
        assert_eq!(cache.evict(b"m").map(|e| e.range), Some(RangeId(3)));
        assert_eq!(cache.lookup(b"m"), None);
        assert_eq!(cache.lookup(b"b").map(|e| e.range), Some(RangeId(2)));
        assert_eq!(cache.evict(b"m"), None);
        cache.clear_hint(RangeId(3));
        assert_eq!(cache.hint(RangeId(3)), None);
        // An empty span is not a descriptor the cache takes.
        assert!(!cache.learn(&descriptor(9, "q", "q", 5)));
    }

    /// A range every server refused with no replica is marked for one lookup and keeps
    /// its entry and its other ranges' hints until then (D-195, K4 and K5).
    #[test]
    fn a_stale_mark_is_taken_once_and_keeps_the_entry() {
        let mut cache = Cache::seeded(&[descriptor(2, "a", "m", 1), descriptor(3, "m", "z", 1)]);
        cache.set_hint(RangeId(2), ServerId(1));
        assert!(!cache.take_stale(RangeId(3)));
        cache.mark_stale(RangeId(3));
        assert_eq!(cache.lookup(b"q").map(|e| e.range), Some(RangeId(3)));
        assert_eq!(cache.hint(RangeId(2)), Some(ServerId(1)));
        assert!(!cache.take_stale(RangeId(2)));
        assert!(cache.take_stale(RangeId(3)));
        assert!(!cache.take_stale(RangeId(3)));
        assert_eq!(cache.lookup(b"q").map(|e| e.range), Some(RangeId(3)));
    }

    /// A frozen range is waited for, and then asked again through meta and at another server; a
    /// range that the key has left is not waited for (SHARD.md §3, §6).
    // D-259
    #[test]
    fn a_frozen_range_is_waited_for_and_looked_up_and_one_that_the_key_left_is_not() {
        let in_state = |range, state| RangeDescriptor {
            state,
            ..descriptor(range, "m", "z", 2)
        };
        let frozen = |range| {
            in_state(
                range,
                ananke_env::RangeState::Subsumed {
                    into: 2,
                    into_start: Bytes::from_static(b"a"),
                    begun: 7,
                    index: 9,
                },
            )
        };
        let merging = ananke_env::RangeState::Merging {
            right: 4,
            right_generation: 1,
            begun: 7,
        };
        let holding = || {
            let mut cache =
                Cache::seeded(&[descriptor(2, "a", "m", 1), descriptor(3, "m", "z", 1)]);
            cache.set_hint(RangeId(2), ServerId(1));
            cache.set_hint(RangeId(3), ServerId(2));
            cache
        };

        let mut cache = holding();
        assert!(cache.frozen(RangeId(3), &[frozen(3)]));
        assert_eq!(cache.hint(RangeId(3)), None, "the leader is forgotten");
        assert_eq!(cache.hint(RangeId(2)), Some(ServerId(1)));
        assert!(cache.take_stale(RangeId(3)), "the next route asks meta");
        assert!(!cache.take_stale(RangeId(2)));
        assert_eq!(
            cache.lookup(b"q").map(|entry| entry.range),
            Some(RangeId(3))
        );

        // The range that refused decides, and no other descriptor beside its own: a live one, a
        // merging one, which serves, and a frozen neighbour in the answer of a live range.
        let moved: [&[RangeDescriptor]; 4] = [
            &[],
            &[in_state(3, ananke_env::RangeState::Live)],
            &[in_state(3, merging)],
            &[in_state(3, ananke_env::RangeState::Live), frozen(4)],
        ];
        for refusal in moved {
            let mut cache = holding();
            assert!(!cache.frozen(RangeId(3), refusal));
            assert_eq!(cache, holding(), "nothing changed: {refusal:?}");
        }
    }
}
