//! A range's descriptor (SHARD.md §1; Q3, Q5, Q6): the range-local copy, the
//! authority, kept under the replica's own key prefix beside its Raft state
//! (`PURPOSE_DESCRIPTOR`, D-060) and written in the same batch as the apply that
//! changes it. In Stage C's first slice only a bootstrap writes one (§2); a split, a
//! subsume, a merge and a `C_new` write theirs in the slices that build them.
//!
//! A span is an interval of the engine's key order over **encoded** keys,
//! `tenant | table | user_key` (SPEC §2.6), so the system ranges' spans in tenant 1
//! and a user range's in tenant 2 are intervals of one order and check 19's tiling
//! is one question. The last range's end is the keyspace's end, which is
//! [`keyspace_end`].

use std::io;

use ananke_env::RangeState;
use ananke_raft::types::ServerId;
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::range::RangeId;

/// The generation a bootstrap writes every range at (SHARD.md §2): the first, which
/// every split, merge and configuration change of the range then raises (§1, Q6).
// D-097
pub const FIRST_GENERATION: u64 = 1;

/// The key past every key: one tenant past the last, which no encoded key reaches.
/// The last range's end (SHARD.md §1).
#[must_use]
pub fn keyspace_end() -> Bytes {
    Bytes::copy_from_slice(&u64::MAX.to_be_bytes())
}

/// A range's descriptor as every replica holds it (SHARD.md §1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangeDescriptor {
    /// The range.
    pub range: RangeId,
    /// The span's first key, encoded.
    pub start: Bytes,
    /// The key past the span's last, encoded.
    pub end: Bytes,
    /// Rises at every split, merge and configuration change of the range (Q6).
    pub generation: u64,
    /// The plain configuration the range last committed: never joint, never a
    /// learner (SHARD.md §1).
    pub voters: Vec<ServerId>,
    /// `Live`, or the state of a merge, with its attempt (§6).
    pub state: RangeState,
    /// The generation at which the range last gained keys by a merge, or zero if it never did. A
    /// split leaves it with the left half. A write that names an older generation is refused
    /// ([`crate::once::is_from_before`]).
    // D-NNN
    pub since: u64,
}

/// Set in the state's byte of a range that has gained keys by a merge. A build without the fence
/// refuses such bytes, and does not serve the range without it.
const FENCED: u8 = 0x80;

const TAG_LIVE: u8 = 0;
const TAG_MERGING: u8 = 1;
const TAG_SUBSUMED: u8 = 2;

impl RangeDescriptor {
    /// The voters after one move from a live user range. System ranges have fixed voters.
    #[must_use]
    pub fn moved_voters(&self, from: ServerId, to: ServerId) -> Option<Vec<ServerId>> {
        if self.range.is_system() || self.state != RangeState::Live || self.voters.contains(&to) {
            return None;
        }
        let mut voters = self.voters.clone();
        let slot = voters.iter_mut().find(|voter| **voter == from)?;
        *slot = to;
        voters.sort_unstable();
        Some(voters)
    }

    /// Whether `key`, encoded, lies in the span.
    #[must_use]
    pub fn contains(&self, key: &[u8]) -> bool {
        self.start[..] <= *key && *key < self.end[..]
    }

    /// The descriptor's bytes: `range | start_len | start | end_len | end | generation
    /// | voters_len | voters | state`, every integer little-endian. The state is one byte,
    /// and nothing follows it on a live range. On a merging one `right | right_generation |
    /// begun` follows, and on a subsumed one `into | into_start_len | into_start | begun |
    /// index`. A range that has gained keys by a merge has the state's byte marked, and `since`
    /// between that byte and the state's fields. No other range has a byte of it.
    // D-240: the fields of a merge's states. A live range's bytes are those of Stage C.
    // D-NNN: `since`.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(64 + self.start.len() + self.end.len());
        out.put_u64_le(self.range.get());
        out.put_u32_le(u32::try_from(self.start.len()).expect("a key fits u32"));
        out.put_slice(&self.start);
        out.put_u32_le(u32::try_from(self.end.len()).expect("a key fits u32"));
        out.put_slice(&self.end);
        out.put_u64_le(self.generation);
        out.put_u32_le(u32::try_from(self.voters.len()).expect("voters fit u32"));
        for voter in &self.voters {
            out.put_u64_le(voter.0);
        }
        let since = self.since;
        let put_tag = |out: &mut BytesMut, tag: u8| {
            if since == 0 {
                out.put_u8(tag);
            } else {
                out.put_u8(tag | FENCED);
                out.put_u64_le(since);
            }
        };
        match &self.state {
            RangeState::Merging {
                right,
                right_generation,
                begun,
            } => {
                put_tag(&mut out, TAG_MERGING);
                out.put_u64_le(*right);
                out.put_u64_le(*right_generation);
                out.put_u64_le(*begun);
            }
            RangeState::Subsumed {
                into,
                into_start,
                begun,
                index,
            } => {
                put_tag(&mut out, TAG_SUBSUMED);
                out.put_u64_le(*into);
                out.put_u32_le(u32::try_from(into_start.len()).expect("a key fits u32"));
                out.put_slice(into_start);
                out.put_u64_le(*begun);
                out.put_u64_le(*index);
            }
            RangeState::Live => put_tag(&mut out, TAG_LIVE),
            // Live is the worst guess for a state without bytes: a frozen range would serve.
            _ => unreachable!("a range's state that has no bytes"),
        }
        out.freeze()
    }

    /// The descriptor `encode` wrote.
    ///
    /// # Errors
    ///
    /// Bytes that are not one.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        let bad = || io::Error::new(io::ErrorKind::InvalidData, "a range descriptor");
        let take = |bytes: &mut Bytes, n: usize| -> io::Result<Bytes> {
            if bytes.len() < n {
                return Err(bad());
            }
            Ok(bytes.split_to(n))
        };
        if bytes.len() < 8 {
            return Err(bad());
        }
        let range = RangeId(bytes.get_u64_le());
        if bytes.len() < 4 {
            return Err(bad());
        }
        let n = bytes.get_u32_le() as usize;
        let start = take(&mut bytes, n)?;
        if bytes.len() < 4 {
            return Err(bad());
        }
        let n = bytes.get_u32_le() as usize;
        let end = take(&mut bytes, n)?;
        if bytes.len() < 12 {
            return Err(bad());
        }
        let generation = bytes.get_u64_le();
        let n = bytes.get_u32_le() as usize;
        if bytes.len() < n * 8 + 1 {
            return Err(bad());
        }
        let voters = (0..n).map(|_| ServerId(bytes.get_u64_le())).collect();
        let tag = bytes.get_u8();
        let since = if tag & FENCED == 0 {
            0
        } else {
            if bytes.len() < 8 {
                return Err(bad());
            }
            let since = bytes.get_u64_le();
            if since == 0 {
                return Err(bad());
            }
            since
        };
        let state = match tag & !FENCED {
            TAG_LIVE => RangeState::Live,
            TAG_MERGING => {
                if bytes.len() < 24 {
                    return Err(bad());
                }
                RangeState::Merging {
                    right: bytes.get_u64_le(),
                    right_generation: bytes.get_u64_le(),
                    begun: bytes.get_u64_le(),
                }
            }
            TAG_SUBSUMED => {
                if bytes.len() < 12 {
                    return Err(bad());
                }
                let into = bytes.get_u64_le();
                let n = bytes.get_u32_le() as usize;
                let into_start = take(&mut bytes, n)?;
                if bytes.len() < 16 {
                    return Err(bad());
                }
                RangeState::Subsumed {
                    into,
                    into_start,
                    begun: bytes.get_u64_le(),
                    index: bytes.get_u64_le(),
                }
            }
            _ => return Err(bad()),
        };
        if !bytes.is_empty() {
            return Err(bad());
        }
        Ok(Self {
            range,
            start,
            end,
            generation,
            voters,
            state,
            since,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_descriptor_survives_its_encoding_and_knows_its_span() {
        let descriptor = RangeDescriptor {
            range: RangeId(7),
            start: Bytes::from_static(b"\x00\x00\x00\x00\x00\x00\x00\x02k2"),
            end: Bytes::from_static(b"\x00\x00\x00\x00\x00\x00\x00\x02k4"),
            generation: 3,
            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
            state: RangeState::Live,
            since: 0,
        };
        assert_eq!(
            RangeDescriptor::decode(descriptor.encode()).unwrap(),
            descriptor
        );
        assert!(descriptor.contains(b"\x00\x00\x00\x00\x00\x00\x00\x02k3"));
        assert!(!descriptor.contains(b"\x00\x00\x00\x00\x00\x00\x00\x02k4"));
        assert!(!descriptor.contains(b"\x00\x00\x00\x00\x00\x00\x00\x02k1"));
        assert!(RangeDescriptor::decode(Bytes::from_static(b"\x01\x02")).is_err());
        let mut torn = descriptor.encode().to_vec();
        torn.push(0);
        assert!(RangeDescriptor::decode(Bytes::from(torn)).is_err());
    }

    fn in_state(state: RangeState) -> RangeDescriptor {
        RangeDescriptor {
            range: RangeId(7),
            start: Bytes::from_static(b"b"),
            end: Bytes::from_static(b"cc"),
            generation: 3,
            voters: vec![ServerId(1), ServerId(9)],
            state,
            since: 0,
        }
    }

    /// The bytes before the state of [`in_state`]'s descriptor, written out by hand.
    const BEFORE_THE_STATE: &[u8] = b"\x07\0\0\0\0\0\0\0\
        \x01\0\0\0b\
        \x02\0\0\0cc\
        \x03\0\0\0\0\0\0\0\
        \x02\0\0\0\
        \x01\0\0\0\0\0\0\0\
        \x09\0\0\0\0\0\0\0";

    /// A store of a build from before a merge had bytes holds live descriptors and no other.
    /// It still opens, so the bytes of a live one are written out here and may not move.
    // D-240
    #[test]
    fn a_live_descriptor_has_the_bytes_that_a_store_of_an_earlier_build_holds() {
        let stored = [BEFORE_THE_STATE, b"\0"].concat();
        let live = in_state(RangeState::Live);
        assert_eq!(live.encode(), stored);
        assert_eq!(RangeDescriptor::decode(Bytes::from(stored)).unwrap(), live);
    }

    /// Both states of a merge keep every field, in the order that `encode` states. A state cut
    /// short anywhere is refused, and so is a byte after its last. A state's byte alone is one
    /// cut short too: no build has written that.
    // D-240
    #[test]
    fn a_merges_states_keep_their_attempt_and_a_torn_one_is_refused() {
        let merging = RangeState::Merging {
            right: 8,
            right_generation: 0x0102,
            begun: 40,
        };
        let subsumed = |into_start: &'static [u8]| RangeState::Subsumed {
            into: 6,
            into_start: Bytes::from_static(into_start),
            begun: 40,
            index: 17,
        };
        let cases: [(RangeState, &[u8]); 3] = [
            (
                merging,
                b"\x01\
                \x08\0\0\0\0\0\0\0\
                \x02\x01\0\0\0\0\0\0\
                \x28\0\0\0\0\0\0\0",
            ),
            (
                subsumed(b"a"),
                b"\x02\
                \x06\0\0\0\0\0\0\0\
                \x01\0\0\0a\
                \x28\0\0\0\0\0\0\0\
                \x11\0\0\0\0\0\0\0",
            ),
            (
                subsumed(b""),
                b"\x02\
                \x06\0\0\0\0\0\0\0\
                \0\0\0\0\
                \x28\0\0\0\0\0\0\0\
                \x11\0\0\0\0\0\0\0",
            ),
        ];
        for (state, bytes) in cases {
            let descriptor = in_state(state);
            let whole = Bytes::from([BEFORE_THE_STATE, bytes].concat());
            assert_eq!(descriptor.encode(), whole, "{descriptor:?}");
            assert_eq!(RangeDescriptor::decode(whole.clone()).unwrap(), descriptor);
            for cut in 0..whole.len() {
                assert!(
                    RangeDescriptor::decode(whole.slice(..cut)).is_err(),
                    "{descriptor:?} cut at {cut}"
                );
            }
            let longer = [&whole[..], b"\0"].concat();
            assert!(
                RangeDescriptor::decode(Bytes::from(longer)).is_err(),
                "{descriptor:?} with a byte after it"
            );
        }
        let unknown = [BEFORE_THE_STATE, b"\x03"].concat();
        assert!(RangeDescriptor::decode(Bytes::from(unknown)).is_err());
    }

    /// `since` stands behind the state's byte, in every state, and only where a merge has given the
    /// range keys. Bytes without it read as zero, and are what a range without a merge still has.
    /// Cut short anywhere it is refused: read as zero, it would let every late copy in.
    // D-NNN
    #[test]
    fn the_fence_has_bytes_only_after_a_merge_and_a_torn_one_is_refused() {
        let states = [
            RangeState::Live,
            RangeState::Merging {
                right: 8,
                right_generation: 2,
                begun: 40,
            },
            RangeState::Subsumed {
                into: 6,
                into_start: Bytes::from_static(b"a"),
                begun: 40,
                index: 17,
            },
        ];
        for state in states {
            let old = in_state(state);
            let fenced = RangeDescriptor {
                since: 0x0203,
                ..old.clone()
            };
            let (before, whole) = (old.encode(), fenced.encode());
            assert_eq!(RangeDescriptor::decode(before.clone()).unwrap().since, 0);
            let (span, state) = before.split_at(BEFORE_THE_STATE.len());
            let by_hand = [
                span,
                &[state[0] | 0x80],
                b"\x03\x02\0\0\0\0\0\0",
                &state[1..],
            ]
            .concat();
            assert_eq!(whole, by_hand);
            assert_eq!(RangeDescriptor::decode(whole.clone()).unwrap(), fenced);
            for cut in 0..whole.len() {
                assert!(
                    RangeDescriptor::decode(whole.slice(..cut)).is_err(),
                    "{fenced:?} cut at {cut}"
                );
            }
            // No build writes a mark with nothing behind it.
            let mut none = by_hand;
            none[span.len() + 1..span.len() + 9].fill(0);
            assert!(RangeDescriptor::decode(Bytes::from(none)).is_err());
        }
    }
}
