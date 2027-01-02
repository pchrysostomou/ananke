//! The state machine adapter (RAFT.md §3): the key-value commands a Raft entry
//! carries, applied to the engine under the user tenant with the applied index in the
//! same batch.
//!
//! A command is `tag: u8 | key_len: u32 | key | ...`: a put with `value_len: u32 |
//! value`, a delete with nothing more, a compare-and-set with `has_expect: u8 |
//! [expect_len: u32 | expect] | value_len: u32 | value`, a get with nothing more.
//! Compare-and-set exists so that an entry applied twice, or a lost write, shows as
//! a wrong boolean in the linearizability check and not only as a stale value later.
//! A get goes through the log until read-index reads arrive (RAFT.md §1, stage C):
//! it is applied like any entry, reads the key at its place in the order, and is
//! linearizable by construction.

use std::io;

use ananke_env::Environment;
use ananke_storage::WriteBatch;
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::store::{RaftStore, key};
use crate::types::Index;

/// The tenant user data lives under (SHARD.md §1): tenant 0 is the protocol's
/// own, tenant 1 the system tenant, and the user's data starts at tenant 2.
// PROPOSED(D-060): user data moves from tenant 1 to tenant 2.
pub const USER_TENANT: u64 = 2;

/// The system tenant (SHARD.md §1): the catalogue and the tables the database
/// keeps about itself. Nothing in Stage A writes a key under it; it is named
/// here so that nothing else takes it.
// PROPOSED(D-060): tenant 1 is the system tenant.
pub const SYSTEM_TENANT: u64 = 1;

const USER_TABLE: u64 = 0;

/// A key of the user's key-value store, as the engine sees it.
#[must_use]
pub fn user_key(user: &[u8]) -> Bytes {
    key(USER_TENANT, USER_TABLE, user)
}

/// The user key an encoded key of the user's store carries: the inverse of
/// [`user_key`], `None` for a key of another tenant or table.
// D-100: a restart reads a split's right half back from its descriptor.
#[must_use]
pub fn user_key_of(encoded: &[u8]) -> Option<&[u8]> {
    let prefix = user_key(&[]);
    encoded.strip_prefix(&prefix[..])
}

/// A command the state machine applies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    /// Set `key` to `value`.
    Put {
        /// The key.
        key: Bytes,
        /// The value.
        value: Bytes,
    },
    /// Remove `key`.
    Delete {
        /// The key.
        key: Bytes,
    },
    /// Set `key` to `value` if it holds `expect` (none for absent); the result says
    /// whether it did.
    Cas {
        /// The key.
        key: Bytes,
        /// The value it must hold, or none for absent.
        expect: Option<Bytes>,
        /// The value to set.
        value: Bytes,
    },
    /// Read `key`: served by the leader's lease or a heartbeat round, never
    /// through the log (RAFT.md §1).
    Get {
        /// The key.
        key: Bytes,
    },
    /// An operator's request that the leader hand leadership to server `to`
    /// (thesis §3.10). Never an entry: the server acts on it directly.
    Transfer {
        /// The server to lead next.
        to: u64,
    },
    /// An operator's request that the group's voters become `voters` (RAFT.md
    /// §1, joint consensus). The command is only the trigger: the leader
    /// catches new servers up as learners and drives the joint and `C_new`
    /// configuration ENTRIES; the command itself is never one.
    Change {
        /// The servers that are to be the voters.
        voters: Vec<u64>,
    },
    /// The meta range's update (SHARD.md §1): descriptors, each encoded by the range
    /// layer (`ananke_shard::descriptor::RangeDescriptor`), which the meta range's
    /// state machine applies as a maximum by generation. An entry, applied by the
    /// range layer before [`apply_command`] sees it; this crate reads nothing of it
    /// (SHARD.md, Q40), and a one-group server never receives one.
    // D-098
    MetaUpdate {
        /// The descriptors, encoded.
        descriptors: Vec<Bytes>,
    },
    /// A lookup (SHARD.md §1, §3): asked of the root, the meta range's descriptor;
    /// asked of the meta range, the descriptor of the range whose span holds `key`.
    /// A read, served as a get is and never an entry, and not a command that touches
    /// `key`: it asks *about* it (Q36), so [`Command::key`] is `None`.
    // D-098
    Lookup {
        /// The key asked about.
        key: Bytes,
    },
    /// A node's refill of its block of range ids (SHARD.md §5, Q17): asked of range 0,
    /// whose apply grants the block at the counter to `node`, records it with `run`,
    /// the node's run nonce, and advances the counter past it. An entry, applied by
    /// the range layer before [`apply_command`] sees it, as a `MetaUpdate` is; this
    /// crate reads nothing of it, and a one-group server never receives one. It
    /// touches no key of the command's own, so [`Command::key`] is `None`.
    // D-099
    Refill {
        /// The asking node.
        node: u64,
        /// The nonce of the node's current run.
        run: u64,
    },
    /// Register a node with the root range (SHARD.md §2, Q8).
    AddNode {
        /// Cluster-wide server id.
        node: u64,
        /// Socket address in the root record's text format.
        address: Bytes,
        /// How many times the node's record had been changed when the command was made: 0 for a node
        /// that is not in the register. Range 0 refuses the command for a record with another count,
        /// so a copy that comes late undoes no newer command. `None` is a command from before the
        /// count, which is refused only where a record was changed since the node was added.
        // D-277
        replaces: Option<u64>,
        /// The store that the node has, as its count and its number. Range 0 takes it where it has no record of the
        /// node, and from then on no other one. `None` is a command that says nothing of a store.
        // D-330
        store: Option<(u64, u64)>,
    },
    /// Mark a node for draining at its registered address (SHARD.md §7, Q8).
    RemoveNode {
        /// Cluster-wide server id.
        node: u64,
        /// Socket address the operator expects to remove.
        address: Bytes,
        /// As in [`Command::AddNode`].
        // D-277
        replaces: Option<u64>,
    },
    /// Read a node's registration from the leader of the root range.
    LookupNode {
        /// Cluster-wide server id.
        node: u64,
    },
    /// Read the addressed range's own applied descriptor through its leader (Q31).
    DescribeRange,
    /// Ask this node whether a replica of the addressed range is present (Q26).
    ProbeReplica,
    /// Ask the range leader for one replacement at the stated descriptor generation.
    MoveReplica {
        /// Generation observed by the operator.
        generation: u64,
        /// The voter to remove.
        from: u64,
        /// The node to admit.
        to: u64,
    },
    /// A split of the range at `key` (SHARD.md §5, Q18, Q19): asked by an operator
    /// with `right` zero, and proposed by the leader with `right` the id it took from
    /// its node's block for the right half. An entry the range layer applies —
    /// every replica at the same index re-checks it and writes both halves'
    /// descriptors and the right half's Raft state in one batch — which this crate
    /// reads nothing of, and a one-group server never receives. It touches no key of
    /// its own: `key` is where the span is cut, so [`Command::key`] is `None` and
    /// the range layer checks it against the span itself.
    // D-100
    Split {
        /// The right half's first key.
        key: Bytes,
        /// The right half's range id; zero until the leader takes one.
        right: u64,
    },
    /// The first entry of a merge, in the log of the range on the left, L (SHARD.md §6): R,
    /// the range to its right, is to end and L to take its keys. The entry's index names the
    /// attempt, and every later command of it carries that index as `begun`. As the merge's
    /// other entries, it is for the range layer to apply. This crate reads nothing of it, and
    /// a one-group server refuses it.
    // D-208, D-240
    MergeBegin {
        /// R's range id.
        right: u64,
        /// R's generation as the coordinator read it.
        right_generation: u64,
        /// Where L ends and R begins: the encoded key, as a descriptor holds it. An L that
        /// was split since no longer ends there.
        boundary: Bytes,
        /// The voters of both ranges.
        voters: Vec<u64>,
    },
    /// The entry in R's log that freezes R for the attempt (SHARD.md §6).
    // D-208, D-240
    Subsume {
        /// L's range id.
        into: u64,
        /// L's start key, encoded, by which R's leader finds L in meta.
        into_start: Bytes,
        /// The index of the attempt's `MergeBegin` in L's log.
        begun: u64,
        /// The generation that R must still have.
        right_generation: u64,
        /// The voters that R must still have.
        voters: Vec<u64>,
    },
    /// The entry in L's log by which L takes R's keys and R ends (SHARD.md §6).
    // D-208, D-240
    Merge {
        /// R's descriptor as it was frozen, encoded by the range layer
        /// (`ananke_shard::descriptor::RangeDescriptor`).
        right: Bytes,
        /// The index of the attempt's `MergeBegin` in L's log.
        begun: u64,
        /// The index of the attempt's `Subsume` in R's log, which each node's replica of R
        /// must have applied.
        right_index: u64,
    },
    /// The entry in L's log that gives the attempt up (SHARD.md §6).
    // D-208, D-240
    MergeAbort {
        /// R's range id.
        right: u64,
        /// The index of the attempt's `MergeBegin` in L's log.
        begun: u64,
    },
    /// The entry in R's log that ends the freeze of an attempt that was given up
    /// (SHARD.md §6).
    // D-208, D-240
    Unfreeze {
        /// L's range id.
        from: u64,
        /// The index of the attempt's `MergeBegin` in L's log.
        begun: u64,
        /// The index of the attempt's `Subsume` in R's log.
        index: u64,
    },
    /// An operator's request to L's leader that it merge the range to L's right into L
    /// (SHARD.md §6, Q25). Never an entry: the leader proposes the entries above.
    // D-208, D-240
    RequestMerge {
        /// The range to the right.
        right: u64,
    },
    /// How a range stands in the attempt that `left` and `begun` name (SHARD.md §6). A read,
    /// and never an entry. L's leader asks it of R, to learn whether R is frozen for the
    /// attempt. R's leader asks it of L, or of the range that took L in, to learn whether the
    /// attempt was given up.
    // D-208, D-240
    MergeStatus {
        /// L's range id. An index names an attempt only together with it, since a range that
        /// took L in has attempts of its own.
        left: u64,
        /// The index of the attempt's `MergeBegin` in L's log.
        begun: u64,
    },
    /// Ask this node which replicas it holds, which of them lead and which can not vote
    /// (SHARD.md §7, Q31). It is asked of a node and not of a range: the range on the message
    /// is echoed and decides nothing. Never an entry. The range layer answers it from memory
    /// with an `ananke_shard::summary::NodeSummary`, and a one-group server refuses it.
    // D-246
    NodeSummary,
    /// A write with the generation of its range that the client went by: the form that a write has
    /// in the log of a range which has taken another in (SHARD.md §3). The leader makes it, and no
    /// client sends it. The log of a range that never merged has the bytes that it always had. A
    /// write without a generation counts as named at 0.
    // D-267
    WriteAt {
        /// The generation, and never 0, which has the form without one.
        generation: u64,
        /// A put, a delete or a compare-and-set, and no other command.
        write: Box<Command>,
    },
}

impl Command {
    /// The key the command touches, if it touches one.
    #[must_use]
    pub fn key(&self) -> Option<&Bytes> {
        match self {
            Command::Put { key, .. }
            | Command::Delete { key }
            | Command::Cas { key, .. }
            | Command::Get { key } => Some(key),
            Command::WriteAt { write, .. } => write.key(),
            Command::Transfer { .. }
            | Command::Change { .. }
            | Command::MetaUpdate { .. }
            | Command::Lookup { .. }
            | Command::Refill { .. }
            | Command::Split { .. }
            | Command::AddNode { .. }
            | Command::RemoveNode { .. }
            | Command::LookupNode { .. }
            | Command::DescribeRange
            | Command::ProbeReplica
            | Command::MoveReplica { .. }
            | Command::MergeBegin { .. }
            | Command::Subsume { .. }
            | Command::Merge { .. }
            | Command::MergeAbort { .. }
            | Command::Unfreeze { .. }
            | Command::RequestMerge { .. }
            | Command::MergeStatus { .. }
            | Command::NodeSummary => None,
        }
    }

    /// The command without the generation that it names, if it names one.
    // D-267
    #[must_use]
    pub fn bare(&self) -> &Command {
        match self {
            Command::WriteAt { write, .. } => write,
            other => other,
        }
    }

    /// The generation that a write names, and 0 where it names none.
    // D-267
    #[must_use]
    pub fn generation(&self) -> u64 {
        match self {
            Command::WriteAt { generation, .. } => *generation,
            _ => 0,
        }
    }

    /// Whether the command is a read: served at an applied index, never an entry.
    // D-098
    #[must_use]
    pub fn is_read(&self) -> bool {
        matches!(
            self,
            Command::Get { .. }
                | Command::Lookup { .. }
                | Command::LookupNode { .. }
                | Command::DescribeRange
                | Command::MergeStatus { .. }
        )
    }

    /// Whether the command is one of a merge's (SHARD.md §6): its five entries, the request
    /// that starts one and the read that asks after one.
    // D-240
    #[must_use]
    pub fn is_merge(&self) -> bool {
        matches!(
            self,
            Command::MergeBegin { .. }
                | Command::Subsume { .. }
                | Command::Merge { .. }
                | Command::MergeAbort { .. }
                | Command::Unfreeze { .. }
                | Command::RequestMerge { .. }
                | Command::MergeStatus { .. }
        )
    }
}

/// What applying a command produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// A put or delete took effect.
    Done,
    /// Whether a compare-and-set took effect.
    Swapped(bool),
    /// What a get found.
    Value(Option<Bytes>),
    /// A split was refused, at its proposal or at its apply (SHARD.md §5, Q23;
    /// D-100), with the reason.
    Refused(SplitRefusal),
}

/// Why a split was refused (SHARD.md §5): the leader's checks at proposal, for
/// liveness, and every replica's re-check at apply, against shared state.
// D-100
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SplitRefusal {
    /// The key is not strictly inside the range's span.
    KeyOutsideSpan,
    /// The range's descriptor is not `Live`.
    NotLive,
    /// The configuration in force at the split is joint, or a change is in flight.
    ConfigurationChanging,
    /// The node's block of range ids holds none and range 0 has not refilled it
    /// (Stage C's question 1, D-092).
    NoRangeId,
    /// The range is a system range, which neither splits nor merges in Phase 3
    /// (SHARD.md §1).
    SystemRange,
    /// The node was told no wait for a merge's coordinator, so it begins none (D-191).
    // D-261
    NoMergeWait,
    /// The range has a split that is open on its leader's node (SHARD.md §5): the leader does not
    /// know yet that a majority of the right half's voters has that half. No merge begins with such
    /// a range, on either side.
    // D-262
    SplitOpen,
    /// The key or the value of a write is larger than a node takes. The node refused it before it
    /// proposed it, and so does every other node, so the write never takes effect.
    // D-299
    TooLarge,
    /// The client names another cluster than the node's. The node did nothing.
    // D-308
    AnotherCluster,
    /// The node has no place in a cluster yet. It did nothing.
    // D-308
    NoMemberYet,
}

impl SplitRefusal {
    /// The reason's wire byte.
    #[must_use]
    pub fn code(self) -> u8 {
        match self {
            SplitRefusal::KeyOutsideSpan => 1,
            SplitRefusal::NotLive => 2,
            SplitRefusal::ConfigurationChanging => 3,
            SplitRefusal::NoRangeId => 4,
            SplitRefusal::SystemRange => 5,
            SplitRefusal::NoMergeWait => 6,
            SplitRefusal::SplitOpen => 7,
            SplitRefusal::TooLarge => 8,
            SplitRefusal::AnotherCluster => 9,
            SplitRefusal::NoMemberYet => 10,
        }
    }

    /// The reason a wire byte names.
    #[must_use]
    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(SplitRefusal::KeyOutsideSpan),
            2 => Some(SplitRefusal::NotLive),
            3 => Some(SplitRefusal::ConfigurationChanging),
            4 => Some(SplitRefusal::NoRangeId),
            5 => Some(SplitRefusal::SystemRange),
            6 => Some(SplitRefusal::NoMergeWait),
            7 => Some(SplitRefusal::SplitOpen),
            8 => Some(SplitRefusal::TooLarge),
            9 => Some(SplitRefusal::AnotherCluster),
            10 => Some(SplitRefusal::NoMemberYet),
            _ => None,
        }
    }

    /// The reason's name, for the studio.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            SplitRefusal::KeyOutsideSpan => "key-outside-span",
            SplitRefusal::NotLive => "not-live",
            SplitRefusal::ConfigurationChanging => "configuration-changing",
            SplitRefusal::NoRangeId => "no-range-id",
            SplitRefusal::SystemRange => "system-range",
            SplitRefusal::NoMergeWait => "no-merge-wait",
            SplitRefusal::SplitOpen => "split-open",
            SplitRefusal::TooLarge => "too-large",
            SplitRefusal::AnotherCluster => "another-cluster",
            SplitRefusal::NoMemberYet => "no-member-yet",
        }
    }
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

fn put_bytes(out: &mut BytesMut, bytes: &[u8]) {
    out.put_u32_le(u32::try_from(bytes.len()).expect("length fits u32"));
    out.put_slice(bytes);
}

fn get_bytes(rest: &mut Bytes) -> io::Result<Bytes> {
    if rest.len() < 4 {
        return Err(bad("command torn"));
    }
    let len = rest.get_u32_le() as usize;
    if rest.len() < len {
        return Err(bad("command torn"));
    }
    Ok(rest.split_to(len))
}

fn get_u64(rest: &mut Bytes) -> io::Result<u64> {
    if rest.len() < 8 {
        return Err(bad("command torn"));
    }
    Ok(rest.get_u64_le())
}

fn put_ids(out: &mut BytesMut, ids: &[u64]) {
    out.put_u32_le(u32::try_from(ids.len()).expect("id count fits u32"));
    for id in ids {
        out.put_u64_le(*id);
    }
}

fn get_ids(rest: &mut Bytes) -> io::Result<Vec<u64>> {
    if rest.len() < 4 {
        return Err(bad("command torn"));
    }
    let count = rest.get_u32_le() as usize;
    if rest.len() / 8 < count {
        return Err(bad("command torn"));
    }
    Ok((0..count).map(|_| rest.get_u64_le()).collect())
}

impl Command {
    /// The command's bytes, what an entry's payload carries.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(32);
        match self {
            Command::Put { key, value } => {
                out.put_u8(0);
                put_bytes(&mut out, key);
                put_bytes(&mut out, value);
            }
            Command::Delete { key } => {
                out.put_u8(1);
                put_bytes(&mut out, key);
            }
            Command::Cas { key, expect, value } => {
                out.put_u8(2);
                put_bytes(&mut out, key);
                match expect {
                    Some(expect) => {
                        out.put_u8(1);
                        put_bytes(&mut out, expect);
                    }
                    None => out.put_u8(0),
                }
                put_bytes(&mut out, value);
            }
            Command::Get { key } => {
                out.put_u8(3);
                put_bytes(&mut out, key);
            }
            Command::Transfer { to } => {
                out.put_u8(4);
                out.put_u64_le(*to);
            }
            Command::Change { voters } => {
                out.put_u8(5);
                out.put_u32_le(u32::try_from(voters.len()).expect("voter count fits u32"));
                for voter in voters {
                    out.put_u64_le(*voter);
                }
            }
            Command::MetaUpdate { descriptors } => {
                out.put_u8(6);
                out.put_u16_le(u16::try_from(descriptors.len()).expect("descriptors fit u16"));
                for descriptor in descriptors {
                    put_bytes(&mut out, descriptor);
                }
            }
            Command::Lookup { key } => {
                out.put_u8(7);
                put_bytes(&mut out, key);
            }
            Command::Refill { node, run } => {
                out.put_u8(8);
                out.put_u64_le(*node);
                out.put_u64_le(*run);
            }
            // D-330: 27 is 10 with the count, if there is one, and the store behind it.
            Command::AddNode {
                node,
                address,
                replaces,
                store: Some((count, store)),
            } => {
                out.put_u8(27);
                out.put_u64_le(*node);
                put_bytes(&mut out, address);
                out.put_u8(u8::from(replaces.is_some()));
                for number in replaces.iter().chain([count, store]) {
                    out.put_u64_le(*number);
                }
            }
            Command::AddNode {
                node,
                address,
                replaces,
                store: None,
            }
            | Command::RemoveNode {
                node,
                address,
                replaces,
            } => {
                // D-277: 25 and 26 are 10 and 11 with the count behind them. A command that says no
                // count has the bytes from before it, and one from before it is read as saying none.
                let tag = match (matches!(self, Command::AddNode { .. }), replaces) {
                    (true, None) => 10,
                    (false, None) => 11,
                    (true, Some(_)) => 25,
                    (false, Some(_)) => 26,
                };
                out.put_u8(tag);
                out.put_u64_le(*node);
                put_bytes(&mut out, address);
                if let Some(count) = replaces {
                    out.put_u64_le(*count);
                }
            }
            Command::LookupNode { node } => {
                out.put_u8(12);
                out.put_u64_le(*node);
            }
            Command::DescribeRange => out.put_u8(13),
            Command::ProbeReplica => out.put_u8(14),
            Command::MoveReplica {
                generation,
                from,
                to,
            } => {
                out.put_u8(15);
                for field in [generation, from, to] {
                    out.put_u64_le(*field);
                }
            }
            Command::Split { key, right } => {
                out.put_u8(9);
                put_bytes(&mut out, key);
                out.put_u64_le(*right);
            }
            Command::MergeBegin {
                right,
                right_generation,
                boundary,
                voters,
            } => {
                out.put_u8(16);
                out.put_u64_le(*right);
                out.put_u64_le(*right_generation);
                put_bytes(&mut out, boundary);
                put_ids(&mut out, voters);
            }
            Command::Subsume {
                into,
                into_start,
                begun,
                right_generation,
                voters,
            } => {
                out.put_u8(17);
                out.put_u64_le(*into);
                put_bytes(&mut out, into_start);
                out.put_u64_le(*begun);
                out.put_u64_le(*right_generation);
                put_ids(&mut out, voters);
            }
            Command::Merge {
                right,
                begun,
                right_index,
            } => {
                out.put_u8(18);
                put_bytes(&mut out, right);
                out.put_u64_le(*begun);
                out.put_u64_le(*right_index);
            }
            Command::MergeAbort { right, begun } => {
                out.put_u8(19);
                out.put_u64_le(*right);
                out.put_u64_le(*begun);
            }
            Command::Unfreeze { from, begun, index } => {
                out.put_u8(20);
                out.put_u64_le(*from);
                out.put_u64_le(*begun);
                out.put_u64_le(*index);
            }
            Command::RequestMerge { right } => {
                out.put_u8(21);
                out.put_u64_le(*right);
            }
            Command::MergeStatus { left, begun } => {
                out.put_u8(22);
                out.put_u64_le(*left);
                out.put_u64_le(*begun);
            }
            Command::NodeSummary => out.put_u8(23),
            Command::WriteAt { generation, write } => {
                out.put_u8(24);
                out.put_u64_le(*generation);
                out.put_slice(&write.encode());
            }
        }
        out.freeze()
    }

    /// Whether `encoded` is a [`Merge`](Self::Merge). Its first byte alone tells, so the question
    /// decodes nothing.
    // D-260: a node looks for a merge in every entry that it hands to its state machine.
    #[must_use]
    pub fn encodes_merge(encoded: &[u8]) -> bool {
        encoded.first() == Some(&18)
    }

    /// Whether `encoded` is a [`Split`](Self::Split). Its first byte tells, as for a merge.
    // D-320: a node looks for a split in what its logs hold and it has not applied.
    #[must_use]
    pub fn encodes_split(encoded: &[u8]) -> bool {
        encoded.first() == Some(&9)
    }

    /// Parses a command.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything [`encode`](Self::encode) did not produce.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        if bytes.is_empty() {
            return Err(bad("command empty"));
        }
        let command = match bytes.get_u8() {
            0 => Command::Put {
                key: get_bytes(&mut bytes)?,
                value: get_bytes(&mut bytes)?,
            },
            1 => Command::Delete {
                key: get_bytes(&mut bytes)?,
            },
            2 => {
                let key = get_bytes(&mut bytes)?;
                if bytes.is_empty() {
                    return Err(bad("command torn"));
                }
                let expect = match bytes.get_u8() {
                    0 => None,
                    1 => Some(get_bytes(&mut bytes)?),
                    _ => return Err(bad("command malformed")),
                };
                Command::Cas {
                    key,
                    expect,
                    value: get_bytes(&mut bytes)?,
                }
            }
            3 => Command::Get {
                key: get_bytes(&mut bytes)?,
            },
            4 => {
                if bytes.len() < 8 {
                    return Err(bad("command torn"));
                }
                Command::Transfer {
                    to: bytes.get_u64_le(),
                }
            }
            5 => {
                if bytes.len() < 4 {
                    return Err(bad("command torn"));
                }
                let count = bytes.get_u32_le() as usize;
                if bytes.len() < count * 8 {
                    return Err(bad("command torn"));
                }
                Command::Change {
                    voters: (0..count).map(|_| bytes.get_u64_le()).collect(),
                }
            }
            6 => {
                if bytes.len() < 2 {
                    return Err(bad("command torn"));
                }
                let count = bytes.get_u16_le();
                let mut descriptors = Vec::with_capacity(usize::from(count));
                for _ in 0..count {
                    descriptors.push(get_bytes(&mut bytes)?);
                }
                Command::MetaUpdate { descriptors }
            }
            7 => Command::Lookup {
                key: get_bytes(&mut bytes)?,
            },
            8 => {
                if bytes.len() < 16 {
                    return Err(bad("command torn"));
                }
                Command::Refill {
                    node: bytes.get_u64_le(),
                    run: bytes.get_u64_le(),
                }
            }
            9 => {
                let key = get_bytes(&mut bytes)?;
                if bytes.len() < 8 {
                    return Err(bad("command torn"));
                }
                Command::Split {
                    key,
                    right: bytes.get_u64_le(),
                }
            }
            tag @ (10 | 11 | 25 | 26) => {
                if bytes.len() < 8 {
                    return Err(bad("command torn"));
                }
                let node = bytes.get_u64_le();
                let address = get_bytes(&mut bytes)?;
                let replaces = if tag < 25 {
                    None
                } else if bytes.len() < 8 {
                    return Err(bad("command torn"));
                } else {
                    Some(bytes.get_u64_le())
                };
                if matches!(tag, 10 | 25) {
                    Command::AddNode {
                        node,
                        address,
                        replaces,
                        store: None,
                    }
                } else {
                    Command::RemoveNode {
                        node,
                        address,
                        replaces,
                    }
                }
            }
            // D-330
            27 => {
                let node = get_u64(&mut bytes)?;
                let address = get_bytes(&mut bytes)?;
                if bytes.is_empty() {
                    return Err(bad("command torn"));
                }
                let replaces = match bytes.get_u8() {
                    0 => None,
                    1 => Some(get_u64(&mut bytes)?),
                    _ => return Err(bad("command torn")),
                };
                Command::AddNode {
                    node,
                    address,
                    replaces,
                    store: Some((get_u64(&mut bytes)?, get_u64(&mut bytes)?)),
                }
            }
            12 => {
                if bytes.len() < 8 {
                    return Err(bad("command torn"));
                }
                Command::LookupNode {
                    node: bytes.get_u64_le(),
                }
            }
            13 => Command::DescribeRange,
            14 => Command::ProbeReplica,
            15 => {
                if bytes.len() < 24 {
                    return Err(bad("command torn"));
                }
                Command::MoveReplica {
                    generation: bytes.get_u64_le(),
                    from: bytes.get_u64_le(),
                    to: bytes.get_u64_le(),
                }
            }
            16 => Command::MergeBegin {
                right: get_u64(&mut bytes)?,
                right_generation: get_u64(&mut bytes)?,
                boundary: get_bytes(&mut bytes)?,
                voters: get_ids(&mut bytes)?,
            },
            17 => Command::Subsume {
                into: get_u64(&mut bytes)?,
                into_start: get_bytes(&mut bytes)?,
                begun: get_u64(&mut bytes)?,
                right_generation: get_u64(&mut bytes)?,
                voters: get_ids(&mut bytes)?,
            },
            18 => Command::Merge {
                right: get_bytes(&mut bytes)?,
                begun: get_u64(&mut bytes)?,
                right_index: get_u64(&mut bytes)?,
            },
            19 => Command::MergeAbort {
                right: get_u64(&mut bytes)?,
                begun: get_u64(&mut bytes)?,
            },
            20 => Command::Unfreeze {
                from: get_u64(&mut bytes)?,
                begun: get_u64(&mut bytes)?,
                index: get_u64(&mut bytes)?,
            },
            21 => Command::RequestMerge {
                right: get_u64(&mut bytes)?,
            },
            22 => Command::MergeStatus {
                left: get_u64(&mut bytes)?,
                begun: get_u64(&mut bytes)?,
            },
            23 => Command::NodeSummary,
            24 => {
                let generation = get_u64(&mut bytes)?;
                // Asked before the rest is parsed, so that no packet can nest the form.
                if generation == 0 || !matches!(bytes.first().copied(), Some(0..=2)) {
                    return Err(bad("command malformed"));
                }
                Command::WriteAt {
                    generation,
                    write: Box::new(Command::decode(std::mem::take(&mut bytes))?),
                }
            }
            _ => return Err(bad("command malformed")),
        };
        if !bytes.is_empty() {
            return Err(bad("command has trailing bytes"));
        }
        Ok(command)
    }
}

/// Applies `command` as entry `index`: reads what a compare-and-set needs, then
/// writes the command's effect and the applied index in one synced batch through
/// the store. A no-op entry applies as an empty batch, so the applied index still
/// advances durably.
///
/// # Errors
///
/// The engine's.
pub async fn apply_command<E: Environment>(
    store: &RaftStore<E>,
    index: Index,
    command: Option<&Command>,
) -> io::Result<Outcome> {
    let mut batch = WriteBatch::new();
    let outcome = match command.map(Command::bare) {
        None => Outcome::Done,
        Some(Command::Put { key, value }) => {
            batch.put(user_key(key), value.clone());
            Outcome::Done
        }
        Some(Command::Delete { key }) => {
            batch.delete(user_key(key));
            Outcome::Done
        }
        Some(Command::Cas { key, expect, value }) => {
            let held = store.engine().get(&user_key(key)).await?;
            if held == *expect {
                batch.put(user_key(key), value.clone());
                Outcome::Swapped(true)
            } else {
                Outcome::Swapped(false)
            }
        }
        Some(Command::Get { key }) => Outcome::Value(store.engine().get(&user_key(key)).await?),
        // A meta update is the range layer's, applied by the node's applier before
        // this is called; a lookup is a read and never an entry (D-098).
        Some(Command::Transfer { .. })
        | Some(Command::Change { .. })
        | Some(Command::MetaUpdate { .. })
        | Some(Command::Lookup { .. })
        | Some(Command::Refill { .. })
        | Some(Command::Split { .. })
        | Some(Command::AddNode { .. })
        | Some(Command::RemoveNode { .. })
        | Some(Command::LookupNode { .. })
        | Some(Command::DescribeRange)
        | Some(Command::ProbeReplica)
        | Some(Command::NodeSummary)
        // `bare` has taken the generation off, and the form does not nest.
        | Some(Command::WriteAt { .. })
        | Some(Command::MoveReplica { .. })
        // The range layer applies a merge's entries itself (D-240, D-259). This is the one-group
        // server's, which refuses them all.
        | Some(Command::MergeBegin { .. })
        | Some(Command::Subsume { .. })
        | Some(Command::Merge { .. })
        | Some(Command::MergeAbort { .. })
        | Some(Command::Unfreeze { .. })
        | Some(Command::RequestMerge { .. })
        | Some(Command::MergeStatus { .. }) => Outcome::Done,
    };
    store.apply(index, batch).await?;
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A write that names a generation is the write as it was with nine bytes in front, and one that
    /// names none has not changed. The form holds a write and nothing else. Its tag is the first
    /// that a build without the fence has no command for, so such a build refuses the request that has
    /// it, and it stands still at the `Merge` that comes before the first such entry.
    // D-267
    #[test]
    fn a_write_names_its_generation_in_front_and_no_other_command_can() {
        let (key, value) = (Bytes::from_static(b"k"), Bytes::from_static(b"v"));
        let put = Command::Put {
            key: key.clone(),
            value: value.clone(),
        };
        let delete = Command::Delete { key: key.clone() };
        let swap = Command::Cas {
            key: key.clone(),
            expect: None,
            value,
        };
        let front: &[u8] = b"\x18\x07\0\0\0\0\0\0\0";
        let zero: &[u8] = b"\x18\0\0\0\0\0\0\0\0";
        let writes: [(Command, &[u8]); 3] = [
            (put, b"\0\x01\0\0\0k\x01\0\0\0v"),
            (delete, b"\x01\x01\0\0\0k"),
            (swap, b"\x02\x01\0\0\0k\0\x01\0\0\0v"),
        ];
        for (write, bytes) in writes {
            assert_eq!(write.encode(), bytes);
            assert_eq!((write.generation(), write.bare()), (0, &write));
            let named = Command::WriteAt {
                generation: 7,
                write: Box::new(write.clone()),
            };
            let whole = Bytes::from([front, bytes].concat());
            assert_eq!(named.encode(), whole);
            assert_eq!(Command::decode(whole.clone()).unwrap(), named);
            assert_eq!((named.generation(), named.bare()), (7, &write));
            assert_eq!(named.key(), Some(&key));
            assert!(!named.is_read() && !named.is_merge());
            for cut in 0..whole.len() {
                assert!(Command::decode(whole.slice(..cut)).is_err(), "cut {cut}");
            }
            let trailing = [&whole[..], &[0]].concat();
            let nested = [front, &whole[..]].concat();
            let unnamed = [zero, bytes].concat();
            for wrong in [trailing, nested, unnamed] {
                assert!(Command::decode(Bytes::from(wrong)).is_err());
            }
        }
        let split = Command::Split {
            key: key.clone(),
            right: 9,
        };
        for other in [Command::Get { key }, split, Command::NodeSummary] {
            let wrapped = [front, &other.encode()[..]].concat();
            assert!(Command::decode(Bytes::from(wrapped)).is_err(), "{other:?}");
        }
    }

    #[test]
    fn commands_round_trip_and_torn_ones_are_refused() {
        let commands = [
            Command::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            },
            Command::Delete {
                key: Bytes::from_static(b""),
            },
            Command::Cas {
                key: Bytes::from_static(b"k"),
                expect: None,
                value: Bytes::from_static(b"1"),
            },
            Command::Cas {
                key: Bytes::from_static(b"k"),
                expect: Some(Bytes::from_static(b"1")),
                value: Bytes::from_static(b"2"),
            },
            Command::Get {
                key: Bytes::from_static(b"k"),
            },
            Command::Transfer { to: 3 },
            Command::Change {
                voters: vec![1, 2, 3, 4, 5],
            },
            Command::MetaUpdate {
                descriptors: vec![Bytes::from_static(b"d1"), Bytes::from_static(b"")],
            },
            Command::MetaUpdate {
                descriptors: Vec::new(),
            },
            Command::Lookup {
                key: Bytes::from_static(b"k"),
            },
            Command::Refill {
                node: 3,
                run: 0x1122_3344_5566_7788,
            },
            Command::Split {
                key: Bytes::from_static(b"m"),
                right: 7,
            },
            Command::AddNode {
                node: 4,
                address: Bytes::from_static(b"127.0.0.1:7014"),
                replaces: None,
                store: None,
            },
            Command::AddNode {
                node: 4,
                address: Bytes::from_static(b"127.0.0.1:7014"),
                replaces: Some(0),
                store: None,
            },
            Command::AddNode {
                node: 4,
                address: Bytes::from_static(b"0.0.0.4:0"),
                replaces: None,
                store: Some((1, 7)),
            },
            Command::AddNode {
                node: 4,
                address: Bytes::from_static(b"0.0.0.4:0"),
                replaces: Some(0),
                store: Some((1, 0x1122_3344_5566_7788)),
            },
            Command::RemoveNode {
                node: 4,
                address: Bytes::from_static(b"[::1]:7014"),
                replaces: None,
            },
            Command::RemoveNode {
                node: 4,
                address: Bytes::from_static(b"[::1]:7014"),
                replaces: Some(3),
            },
            Command::LookupNode { node: 4 },
            Command::DescribeRange,
            Command::ProbeReplica,
            Command::NodeSummary,
            Command::MoveReplica {
                generation: 7,
                from: 2,
                to: 4,
            },
            Command::Split {
                key: Bytes::new(),
                right: 0,
            },
        ];
        for command in commands {
            let bytes = command.encode();
            assert_eq!(Command::decode(bytes.clone()).unwrap(), command);
            for cut in 0..bytes.len() {
                assert!(
                    Command::decode(bytes.slice(..cut)).is_err(),
                    "{command:?} cut at {cut}"
                );
            }
        }
    }

    /// An `AddNode` that names no store has the tag and the bytes of before, with a count and without one. One that names
    /// a store has a tag that no older program knows, so none takes it for something else.
    // D-330
    #[test]
    fn an_add_without_a_store_has_the_bytes_of_before() {
        let add = |replaces, store| {
            let (node, address) = (4, Bytes::from_static(b"a"));
            let add = Command::AddNode {
                node,
                address,
                replaces,
                store,
            };
            add.encode()
        };
        let node = b"\x04\0\0\0\0\0\0\0\x01\0\0\0a";
        let three = b"\x03\0\0\0\0\0\0\0";
        assert_eq!(add(None, None), [&b"\x0a"[..], node].concat());
        assert_eq!(add(Some(3), None), [&b"\x19"[..], node, three].concat());
        let store = b"\x01\0\0\0\0\0\0\0\x07\0\0\0\0\0\0\0";
        let whole = [&b"\x1b"[..], node, b"\x01", three, store].concat();
        assert_eq!(add(Some(3), Some((1, 7))), whole);
    }

    /// Every command of a merge beside its bytes, written out by hand: a tag from 16 to 22 in
    /// D-208's order, then the fields in the order of the type, integers little-endian, keys
    /// and voters after their count.
    // D-240
    fn merge_commands() -> [(Command, &'static [u8]); 7] {
        [
            (
                Command::MergeBegin {
                    right: 3,
                    right_generation: 0x0102,
                    boundary: Bytes::from_static(b"kk"),
                    voters: vec![1, 2],
                },
                b"\x10\
                \x03\0\0\0\0\0\0\0\
                \x02\x01\0\0\0\0\0\0\
                \x02\0\0\0kk\
                \x02\0\0\0\
                \x01\0\0\0\0\0\0\0\
                \x02\0\0\0\0\0\0\0",
            ),
            (
                Command::Subsume {
                    into: 2,
                    into_start: Bytes::from_static(b"a"),
                    begun: 40,
                    right_generation: 6,
                    voters: vec![1],
                },
                b"\x11\
                \x02\0\0\0\0\0\0\0\
                \x01\0\0\0a\
                \x28\0\0\0\0\0\0\0\
                \x06\0\0\0\0\0\0\0\
                \x01\0\0\0\
                \x01\0\0\0\0\0\0\0",
            ),
            (
                Command::Merge {
                    right: Bytes::from_static(b"d"),
                    begun: 40,
                    right_index: 17,
                },
                b"\x12\
                \x01\0\0\0d\
                \x28\0\0\0\0\0\0\0\
                \x11\0\0\0\0\0\0\0",
            ),
            (
                Command::MergeAbort {
                    right: 3,
                    begun: 40,
                },
                b"\x13\
                \x03\0\0\0\0\0\0\0\
                \x28\0\0\0\0\0\0\0",
            ),
            (
                Command::Unfreeze {
                    from: 2,
                    begun: 40,
                    index: 17,
                },
                b"\x14\
                \x02\0\0\0\0\0\0\0\
                \x28\0\0\0\0\0\0\0\
                \x11\0\0\0\0\0\0\0",
            ),
            (
                Command::RequestMerge { right: 3 },
                b"\x15\
                \x03\0\0\0\0\0\0\0",
            ),
            (
                Command::MergeStatus { left: 2, begun: 40 },
                b"\x16\
                \x02\0\0\0\0\0\0\0\
                \x28\0\0\0\0\0\0\0",
            ),
        ]
    }

    /// The commands of a merge have the tags and the bytes that D-208 and D-240 give them. Cut
    /// short anywhere or with a byte after the last, none of them parses. A count of voters
    /// that the bytes do not hold is refused before anything is read or reserved for it.
    // D-240
    #[test]
    fn a_merges_commands_have_their_tags_and_bytes_and_torn_ones_are_refused() {
        for (command, bytes) in merge_commands() {
            assert_eq!(command.encode(), bytes, "{command:?}");
            let whole = Bytes::from_static(bytes);
            assert_eq!(Command::decode(whole.clone()).unwrap(), command);
            for cut in 0..whole.len() {
                assert!(
                    Command::decode(whole.slice(..cut)).is_err(),
                    "{command:?} cut at {cut}"
                );
            }
            let longer = [bytes, b"\0"].concat();
            assert!(
                Command::decode(Bytes::from(longer)).is_err(),
                "{command:?} with a byte after it"
            );
        }
        let without_voters = Command::MergeBegin {
            right: 3,
            right_generation: 6,
            boundary: Bytes::new(),
            voters: Vec::new(),
        }
        .encode();
        let mut counted = without_voters.to_vec();
        let count = counted.len() - 4;
        counted[count..].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(Command::decode(Bytes::from(counted)).is_err());
        assert!(Command::decode(without_voters).is_ok());
    }

    /// The question what a node holds is one byte, tag 23, and with a byte after it it is none.
    /// It is no read of a range, since no leader answers it, and no part of a merge.
    // D-246
    #[test]
    fn a_nodes_summary_is_asked_with_one_byte() {
        let asked = Command::NodeSummary;
        assert_eq!(asked.encode(), &b"\x17"[..]);
        assert_eq!(Command::decode(asked.encode()).unwrap(), asked);
        assert!(Command::decode(Bytes::from_static(b"\x17\0")).is_err());
        assert_eq!(asked.key(), None);
        assert!(!asked.is_read() && !asked.is_merge());
    }

    /// The merge's commands and no others are a merge's. They touch no key, and one of them is
    /// a read.
    // D-240
    #[test]
    fn a_merges_commands_touch_no_key_and_only_its_status_is_a_read() {
        for (command, _) in merge_commands() {
            assert!(command.is_merge(), "{command:?}");
            assert_eq!(command.key(), None, "{command:?}");
            assert_eq!(
                command.is_read(),
                matches!(command, Command::MergeStatus { .. }),
                "{command:?}"
            );
        }
        for command in [
            Command::Put {
                key: Bytes::from_static(b"k"),
                value: Bytes::from_static(b"v"),
            },
            Command::Split {
                key: Bytes::from_static(b"k"),
                right: 3,
            },
            Command::Change { voters: vec![1] },
            Command::DescribeRange,
        ] {
            assert!(!command.is_merge(), "{command:?}");
        }
    }
}
