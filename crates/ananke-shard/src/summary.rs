//! What a node says of the replicas it holds, from its memory (SHARD.md §7, Q31).
//!
//! The rebalancer asks every node with
//! [`Command::NodeSummary`](ananke_raft::apply::Command::NodeSummary), and
//! [`View::of`](crate::rebalance::View::of) puts the answers beside meta's records. A node
//! answers between two steps of its cores. It writes nothing for it, traces nothing and waits
//! for no range's disk.
//!
//! An answer is a hint. It can be old by the time somebody reads it, and two nodes can say that
//! they lead one range. The later term is the one to believe. Whoever is asked for a move or a
//! hand-over on the strength of it looks again before anything changes (D-163).
//!
//! The bytes are the node's flags (1), how many replicas follow (4), and for each replica, by
//! ascending range id, the range's id (8), the replica's term (8), the generation of its descriptor
//! (8) and its flags (1). Where the flags say that a change swaps one voter for another, the voter
//! that leaves (8) and the one that comes (8) follow. Integers are little-endian. A flag that this
//! build does not know is refused and not passed over: the asker would not know what it missed.
// D-246
// D-269: the two ends of a change, and the generation.

use std::collections::BTreeSet;
use std::io;

use ananke_env::{MAX_FRAME_LEN, RangeState};
use ananke_raft::core::Role;
use ananke_raft::{Raft, ServerId, Term};
use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::descriptor::RangeDescriptor;
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::round::Cores;

/// The bytes before the replicas: the node's flags and the count.
const HEADER: usize = 1 + 4;
/// The bytes of one replica.
const RECORD: usize = 8 + 8 + 8 + 1;
/// The bytes behind it, where a change swaps one voter for another.
const ENDS: usize = 8 + 8;
/// The bytes of the packet around an answer: a
/// [`RangedResponse`](crate::client::RangedResponse) that carries a value.
const ENVELOPE: usize = 32;
/// The largest packet that a node sends, whether it knows who it is (D-308) or not.
const LARGEST: usize = MAX_FRAME_LEN - crate::identity::head::HEAD_LEN;

/// How many replicas one answer can name: as many as fit in the largest frame that a socket
/// takes. SHARD.md §4's ten thousand ranges need 250 kB of its 16 MiB, and 410 kB if every one of
/// them changes a voter.
pub const MOST_REPLICAS: usize = (LARGEST - ENVELOPE - HEADER) / RECORD;

/// The node's one flag.
const RESEEDED: u8 = 1;
/// Beside it in the same byte, in every answer: the replicas have their generations. An answer without
/// it is of the form before, 17 bytes a replica, and is refused. Its length alone would not tell: a
/// replica with a change and one without were as long together as two are now.
// D-269
const WITH_GENERATIONS: u8 = 1 << 1;

const LEADS: u8 = 1;
const QUARANTINED: u8 = 1 << 1;
const CHANGING: u8 = 1 << 2;
const HANDING_OVER: u8 = 1 << 3;
const LIVE: u8 = 1 << 4;
const SWAPS: u8 = 1 << 5;
const KNOWN: u8 = LEADS | QUARANTINED | CHANGING | HANDING_OVER | LIVE | SWAPS;

/// What a node says of one of its replicas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplicaSummary {
    /// The range.
    pub range: RangeId,
    /// The replica's term. Of two nodes that say they lead the range, the one with the later
    /// term is right.
    pub term: Term,
    /// The generation of the last descriptor that it has applied, 0 where it has applied none. If
    /// the replica leads its range, a record of the range with an earlier one is old. If it is not
    /// `changing` either, that descriptor has the voters in force.
    // D-269
    pub generation: u64,
    /// Whether it leads its range. It says so of itself, by its own role, and not of the leader
    /// that it last heard of.
    pub leads: bool,
    /// Whether it is quarantined: a re-seed built its store, and it never votes (D-035), or not before its leader has
    /// told it that it votes again (D-316).
    pub quarantined: bool,
    /// Whether a change of voters is under way as this replica knows it: until it has applied the
    /// change's last configuration. [`Raft::changing`](ananke_raft::Raft::changing) ends with the
    /// commit, and the descriptor moves only with the apply, which is a task of its own. An answer
    /// between the two would say that nothing is under way, at the generation of the voters before.
    /// A follower that is behind can say so after the change has ended.
    // D-269: until the apply, and not until the commit.
    pub changing: bool,
    /// The voter that leaves and the one that comes in its place, if the replica leads its range and
    /// the change under way swaps one for the other. The first is read from the descriptor at
    /// `generation`, so a leader names both for as long as the change is under way. That is so of one
    /// that took over with the last configuration in its log too, which nowhere names the first.
    // D-269
    pub swaps: Option<(ServerId, ServerId)>,
    /// Whether it leads and was asked to hand over in its term
    /// ([`Raft::handing_over`](ananke_raft::Raft::handing_over)).
    pub handing_over: bool,
    /// Whether the last descriptor that it has applied is live. One that has applied none is not.
    /// The correct node has no such one: a replica is made with its descriptor, by an install and
    /// by a re-seed too. So a replica is live here until a merge of its range begins.
    pub live: bool,
}

impl ReplicaSummary {
    fn flags(&self) -> u8 {
        [
            (self.leads, LEADS),
            (self.quarantined, QUARANTINED),
            (self.changing, CHANGING),
            (self.handing_over, HANDING_OVER),
            (self.live, LIVE),
            (self.swaps.is_some(), SWAPS),
        ]
        .into_iter()
        .filter_map(|(on, flag)| on.then_some(flag))
        .sum()
    }
}

/// What a node says of itself and of every replica that it holds. A placeholder is no replica,
/// and is not named. A learner is one: that it does not vote is for meta to say.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeSummary {
    /// Whether a re-seed built the node's engine, in this run or before it. It says so for as long as it has that
    /// engine. Which replicas it had before, it does not know, so it cannot say when it has all of them back: it names
    /// those that are there, and of each whether it waits for its word ([`ReplicaSummary::quarantined`]). Whoever knows
    /// meta's voters sees the rest ([`NodeView::reseeded`](crate::rebalance::NodeView::reseeded)).
    // D-316: the flag alone does not say that a node is well again.
    pub reseeded: bool,
    /// Its replicas, by ascending range id.
    pub replicas: Vec<ReplicaSummary>,
}

/// What a node's tables say of a replica: the last descriptor that it has applied, as far as an
/// answer needs it. The default is the word for a replica that has applied none.
// D-269
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Described {
    pub(crate) generation: u64,
    pub(crate) live: bool,
    pub(crate) voters: Vec<ServerId>,
}

impl From<&RangeDescriptor> for Described {
    fn from(held: &RangeDescriptor) -> Self {
        Self {
            generation: held.generation,
            live: held.state == RangeState::Live,
            voters: held.voters.clone(),
        }
    }
}

/// The two ends of the change that `core` leads, if it swaps one of the voters `before` it for
/// another. Those are the voters of the replica's descriptor. It keeps them until the change is over,
/// while the core's own configuration gives them up with the last entry. The voters after it are the
/// ones that the core was asked for, then the joint entry's new ones, and then the last entry's.
///
/// With nothing under way the two are the same voters, and there are no ends.
fn swapped(core: &Raft, before: &[ServerId]) -> Option<(ServerId, ServerId)> {
    if core.role() != Role::Leader {
        return None;
    }
    let (held, asked) = (core.membership(), core.change_in_flight());
    let after = match &asked {
        Some(change) => change.new_voters,
        None => held.new_voters.as_deref().unwrap_or(&held.voters),
    };
    let only = |of: &[ServerId], but: &[ServerId]| {
        let mut rest = of.iter().filter(|voter| !but.contains(voter));
        rest.next().copied().filter(|_| rest.next().is_none())
    };
    Some((only(before, after)?, only(after, before)?))
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

impl NodeSummary {
    /// What `cores` say now, on a node whose engine a re-seed built or not.
    ///
    /// `described` is the word of the node's tables for a range, and `None` where they have the
    /// replica no more. Its state is deleted then, and its core is about to go.
    pub(crate) fn read(
        cores: &Cores,
        reseeded: bool,
        variants: RangeVariants,
        mut described: impl FnMut(RangeId) -> Option<Described>,
    ) -> Self {
        let replicas = cores.ranges().filter_map(|range| {
            let Described {
                generation,
                live,
                voters,
            } = described(range)?;
            let unsaid = variants.contains(RangeVariant::LeaderNamesNoGeneration);
            let by_commit = variants.contains(RangeVariant::ChangeOverAtItsCommit);
            cores.core(range).map(|core| ReplicaSummary {
                range,
                term: core.term(),
                generation: if unsaid { 0 } else { generation },
                leads: core.role() == Role::Leader,
                quarantined: core.quarantined() && !core.votes_again(),
                changing: core.changing() || !by_commit && core.membership_index() > core.applied(),
                swaps: swapped(core, &voters),
                handing_over: core.handing_over(),
                live,
            })
        });
        Self {
            reseeded,
            replicas: replicas.collect(),
        }
    }

    /// Whether the node, which votes on `votes_on` by meta's word, has all of these replicas and none that waits for its
    /// word. A range that it does not name has not come back to it since the loss.
    // D-316: a rebuilt node is not emptied where its stores vote again.
    pub(crate) fn has_all_back(&self, votes_on: impl IntoIterator<Item = RangeId>) -> bool {
        let named: BTreeSet<RangeId> = self.replicas.iter().map(|it| it.range).collect();
        let waits = self.replicas.iter().any(|it| it.quarantined);
        !waits && votes_on.into_iter().all(|range| named.contains(&range))
    }

    /// The bytes. `None` for more than a frame holds, which is [`MOST_REPLICAS`] replicas with no
    /// change of voters: the node then answers with no value, which nobody can take for a node that
    /// holds nothing.
    #[must_use]
    pub fn encode(&self) -> Option<Bytes> {
        let swaps = self.replicas.iter().filter(|said| said.swaps.is_some());
        let length = HEADER + RECORD * self.replicas.len() + ENDS * swaps.count();
        if length > LARGEST - ENVELOPE {
            return None;
        }
        let count = u32::try_from(self.replicas.len()).expect("a frame's replicas fit u32");
        let mut out = BytesMut::with_capacity(length);
        out.put_u8(WITH_GENERATIONS | if self.reseeded { RESEEDED } else { 0 });
        out.put_u32_le(count);
        for replica in &self.replicas {
            out.put_u64_le(replica.range.get());
            out.put_u64_le(replica.term);
            out.put_u64_le(replica.generation);
            out.put_u8(replica.flags());
            if let Some((leaves, comes)) = replica.swaps {
                out.put_u64_le(leaves.0);
                out.put_u64_le(comes.0);
            }
        }
        Some(out.freeze())
    }

    /// Parses an answer.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything that [`encode`](Self::encode) does not give: bytes missing or
    /// left over, a flag that is not known, and ranges that do not ascend, so also one that is
    /// named twice.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        if bytes.len() < HEADER {
            return Err(bad("node summary cut short"));
        }
        let node = bytes.get_u8();
        if node & WITH_GENERATIONS == 0 {
            return Err(bad("node summary without generations"));
        }
        if node & !(RESEEDED | WITH_GENERATIONS) != 0 {
            return Err(bad("node summary with an unknown flag"));
        }
        let count = bytes.get_u32_le() as usize;
        let another_length = || bad("node summary of another length than it says");
        if count > MOST_REPLICAS || bytes.len() < count * RECORD {
            return Err(another_length());
        }
        let mut replicas: Vec<ReplicaSummary> = Vec::with_capacity(count);
        for _ in 0..count {
            if bytes.len() < RECORD {
                return Err(another_length());
            }
            let range = RangeId(bytes.get_u64_le());
            let term = bytes.get_u64_le();
            let generation = bytes.get_u64_le();
            let flags = bytes.get_u8();
            if flags & !KNOWN != 0 {
                return Err(bad("node summary with an unknown flag"));
            }
            if replicas.last().is_some_and(|last| last.range >= range) {
                return Err(bad("node summary whose ranges do not ascend"));
            }
            let swaps = flags & SWAPS != 0;
            if swaps && bytes.len() < ENDS {
                return Err(another_length());
            }
            replicas.push(ReplicaSummary {
                range,
                term,
                generation,
                leads: flags & LEADS != 0,
                quarantined: flags & QUARANTINED != 0,
                changing: flags & CHANGING != 0,
                swaps: swaps.then(|| (ServerId(bytes.get_u64_le()), ServerId(bytes.get_u64_le()))),
                handing_over: flags & HANDING_OVER != 0,
                live: flags & LIVE != 0,
            });
        }
        if !bytes.is_empty() {
            return Err(another_length());
        }
        Ok(Self {
            reseeded: node & RESEEDED != 0,
            replicas,
        })
    }
}

#[cfg(test)]
mod tests {
    use ananke_raft::apply::Outcome;
    use ananke_raft::client::{Reply, Response};
    use ananke_raft::message::Message;
    use ananke_raft::types::{Configuration, Entry, Payload};
    use ananke_raft::{Input, Raft, RaftConfig, ServerId};

    use super::*;
    use crate::client::RangedResponse;
    use crate::variant::NodeVariants;

    const ME: ServerId = ServerId(1);
    const OTHER: ServerId = ServerId(2);

    /// What the tables of a node say of a replica whose descriptor is live at generation 7, and
    /// names `voters`.
    fn live_at_7(voters: &[ServerId]) -> Option<Described> {
        Some(Described {
            generation: 7,
            live: true,
            voters: voters.to_vec(),
        })
    }

    /// Its generation is three more than its term.
    fn replica(range: u64, term: Term, flags: u8) -> ReplicaSummary {
        ReplicaSummary {
            range: RangeId(range),
            term,
            generation: term + 3,
            leads: flags & LEADS != 0,
            quarantined: flags & QUARANTINED != 0,
            changing: flags & CHANGING != 0,
            swaps: (flags & SWAPS != 0).then_some((ServerId(3), ServerId(4))),
            handing_over: flags & HANDING_OVER != 0,
            live: flags & LIVE != 0,
        }
    }

    fn bytes(summary: &NodeSummary) -> Bytes {
        summary.encode().expect("it fits in a frame")
    }

    /// The bytes written out by hand: the node's flags, the count, then the id, the term, the
    /// generation and the flags of each replica, and the ends of the change that swaps node 3 for
    /// node 4.
    #[test]
    fn an_answer_has_its_bytes_and_reads_back() {
        let summary = NodeSummary {
            reseeded: true,
            replicas: vec![
                replica(1, 0x0102, LIVE | LEADS),
                replica(300, 7, QUARANTINED),
                replica(301, 7, LEADS | CHANGING | SWAPS),
            ],
        };
        let written = b"\x03\x03\0\0\0\
            \x01\0\0\0\0\0\0\0\x02\x01\0\0\0\0\0\0\x05\x01\0\0\0\0\0\0\x11\
            \x2c\x01\0\0\0\0\0\0\x07\0\0\0\0\0\0\0\x0a\0\0\0\0\0\0\0\x02\
            \x2d\x01\0\0\0\0\0\0\x07\0\0\0\0\0\0\0\x0a\0\0\0\0\0\0\0\x25\
            \x03\0\0\0\0\0\0\0\x04\0\0\0\0\0\0\0";
        assert_eq!(bytes(&summary), &written[..]);
        // Every mix of flags, on a node with and without the mark, and a node that holds nothing.
        for reseeded in [false, true] {
            let replicas = (0..=KNOWN).map(|flags| replica(u64::from(flags), 9, flags));
            let every = NodeSummary {
                reseeded,
                replicas: replicas.collect(),
            };
            assert_eq!(NodeSummary::decode(bytes(&every)).unwrap(), every);
            let nothing = NodeSummary {
                reseeded,
                replicas: Vec::new(),
            };
            assert_eq!(NodeSummary::decode(bytes(&nothing)).unwrap(), nothing);
        }
    }

    /// Every cut is refused, a cut between two replicas too, and so is a byte after the last.
    #[test]
    fn a_cut_answer_is_refused_wherever_it_is_cut() {
        let whole = bytes(&NodeSummary {
            reseeded: false,
            replicas: [LIVE, SWAPS, LIVE, SWAPS]
                .iter()
                .zip(0..)
                .map(|(flags, range)| replica(range, 3, *flags))
                .collect(),
        });
        for cut in 0..whole.len() {
            assert!(NodeSummary::decode(whole.slice(..cut)).is_err(), "{cut}");
        }
        let longer = [&whole[..], b"\0"].concat();
        assert!(NodeSummary::decode(Bytes::from(longer)).is_err());
        // A count that no frame holds is refused before anything is reserved for it.
        let mut counted = whole.to_vec();
        counted[1..5].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(NodeSummary::decode(Bytes::from(counted)).is_err());
    }

    /// An answer as it was before the generation was in it, 17 bytes a replica, is refused: with no
    /// replica, with one or more, and where the two ends of a change make it as long as an answer
    /// is now.
    // D-269
    #[test]
    fn an_answer_without_generations_is_refused() {
        let older = |flags: &[u8]| {
            let mut out = BytesMut::new();
            out.put_u8(0);
            out.put_u32_le(u32::try_from(flags.len()).expect("a few"));
            for (range, flags) in (2..).zip(flags) {
                out.put_u64_le(range);
                out.put_u64_le(3);
                out.put_u8(*flags);
                if flags & SWAPS != 0 {
                    out.put_u64_le(3);
                    out.put_u64_le(4);
                }
            }
            out.freeze()
        };
        let changes = LIVE | LEADS | CHANGING | SWAPS;
        assert_eq!(older(&[LIVE]).len(), HEADER + 17);
        for flags in [
            &[][..],
            &[LIVE],
            &[LIVE | LEADS, LIVE, LIVE],
            &[changes],
            &[changes, LIVE],
            &[LIVE, changes],
            &[changes, changes],
        ] {
            assert!(NodeSummary::decode(older(flags)).is_err(), "{flags:x?}");
        }
        assert_eq!(older(&[changes, LIVE]).len(), HEADER + 2 * RECORD);
    }

    /// Every bit that no flag has is refused, on the node and on a replica, alone and beside the
    /// ones that are known.
    #[test]
    fn an_unknown_flag_is_refused() {
        let whole = bytes(&NodeSummary {
            reseeded: true,
            replicas: vec![replica(1, 3, KNOWN), replica(2, 3, 0)],
        });
        let (node, first) = (0, HEADER + RECORD - 1);
        let second = first + ENDS + RECORD;
        // The second replica has no change, so the flag of one would lack the ends.
        let of_node = RESEEDED | WITH_GENERATIONS;
        for (at, known) in [(node, of_node), (first, KNOWN), (second, KNOWN & !SWAPS)] {
            for bit in (0..8).map(|bit| 1u8 << bit) {
                let mut changed = whole.to_vec();
                changed[at] |= bit;
                let read = NodeSummary::decode(Bytes::from(changed));
                assert_eq!(read.is_ok(), known & bit != 0, "byte {at}, bit {bit:#x}");
            }
        }
    }

    /// A range that is named twice is refused, and so are ranges out of their order.
    #[test]
    fn a_range_named_twice_is_refused() {
        for ranges in [[2, 2], [3, 2]] {
            let summary = NodeSummary {
                reseeded: false,
                replicas: ranges.map(|range| replica(range, 3, LIVE)).to_vec(),
            };
            assert!(NodeSummary::decode(bytes(&summary)).is_err(), "{ranges:?}");
        }
    }

    /// The most replicas that an answer names fill the largest frame, and one more does not fit.
    /// A node that holds more answers with no value. Three hundred take 7.5 kB.
    #[test]
    fn an_answer_names_as_many_replicas_as_a_frame_holds_and_no_more() {
        let packet = |replicas: usize| {
            let summary = NodeSummary {
                reseeded: false,
                replicas: (0..replicas as u64)
                    .map(|range| replica(range, 1, LIVE))
                    .collect(),
            };
            let reply = Reply::Outcome(Outcome::Value(summary.encode()));
            let response = Response {
                client: 1,
                seq: 1,
                reply,
            };
            let range = RangeId(0);
            RangedResponse { range, response }.encode()
        };
        let most = packet(MOST_REPLICAS);
        assert!(most.len() <= LARGEST && most.len() + RECORD > LARGEST);
        let answered = RangedResponse::decode(most).unwrap().response.reply;
        let Reply::Outcome(Outcome::Value(Some(value))) = answered else {
            panic!("no value");
        };
        let read = NodeSummary::decode(value).unwrap();
        assert_eq!(read.replicas.len(), MOST_REPLICAS);
        let refused = RangedResponse::decode(packet(MOST_REPLICAS + 1)).unwrap();
        assert_eq!(refused.response.reply, Reply::Outcome(Outcome::Value(None)));
        assert_eq!(packet(300).len(), ENVELOPE + HEADER + 300 * RECORD);
        assert_eq!(300 * RECORD, 7_500);
    }

    fn core(range: RangeId, voters: &[ServerId], quarantined: bool) -> Raft {
        let config = RaftConfig {
            range: range.get(),
            ..RaftConfig::default()
        };
        let voters = Configuration::of(voters);
        Raft::restore_compacted(
            ME,
            voters.clone(),
            config,
            7,
            0,
            None,
            0,
            0,
            Some(voters),
            Vec::new(),
            quarantined,
        )
    }

    /// An append of `entry` from the leader of term 1, which says that `commit` is committed.
    fn append(entry: Payload, commit: u64) -> Input {
        Input::Message {
            from: OTHER,
            message: Message::AppendEntries {
                term: 1,
                prev_index: 0,
                prev_term: 0,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    payload: entry,
                }],
                commit,
                sent: 0,
                settled: false,
            },
            now: 0,
        }
    }

    /// What a node with this one core says of it, with `described` as its tables' word.
    fn said(core: &Raft, described: Option<Described>) -> Option<ReplicaSummary> {
        let range = RangeId(core.config().range);
        let mut cores = Cores::new(NodeVariants::correct());
        cores.insert(range, core.clone());
        let summary = NodeSummary::read(&cores, false, RangeVariants::correct(), |asked| {
            assert_eq!(asked, range);
            described.clone()
        });
        assert!(summary.replicas.len() <= 1);
        summary.replicas.into_iter().next()
    }

    /// A replica leads when its own role says so. One that has only heard of a leader does not.
    #[test]
    fn a_replica_that_knows_the_leader_does_not_say_that_it_leads() {
        let voters = [ME, OTHER, ServerId(3)];
        let mut follower = core(RangeId(2), &voters, false);
        follower.step(append(Payload::Noop, 0));
        assert_eq!(follower.leader(), Some(OTHER));
        let said_by = said(&follower, live_at_7(&voters)).expect("held");
        assert_eq!((said_by.term, said_by.leads), (1, false));
        let mut leader = core(RangeId(2), &[ME], false);
        leader.step(Input::Campaign);
        assert_eq!(leader.role(), Role::Leader);
        assert!(said(&leader, live_at_7(&[ME])).expect("held").leads);
    }

    /// A change is under way until the replica has applied its last configuration, long after its
    /// leader has put the joint entry in the log and is catching nobody up. The commit is not the
    /// end of it: the descriptor, and with it the generation in the answer, moves with the apply.
    #[test]
    fn a_change_is_under_way_until_its_last_configuration_is_applied() {
        let plain = || Payload::Config(Configuration::of(&[ME, OTHER, ServerId(4)]));
        for (commit, applied, changing) in [(0, 0, true), (1, 0, true), (1, 1, false)] {
            let voters = [ME, OTHER, ServerId(3)];
            let mut follower = core(RangeId(2), &voters, false);
            follower.step(append(plain(), commit));
            follower.step(Input::Applied(applied));
            assert!(follower.change_in_flight().is_none());
            assert_eq!(follower.membership_index(), 1);
            // The core itself, which a split and a next change ask, goes by the commit.
            assert_eq!(follower.changing(), commit == 0);
            let said_by = said(&follower, live_at_7(&voters)).expect("held");
            let at = format!("commit {commit}, applied {applied}");
            assert_eq!(said_by.changing, changing, "{at}");
        }
        // The other end: a leader that is still catching the new voter up.
        let mut leader = core(RangeId(2), &[ME], false);
        leader.step(Input::Campaign);
        let commit = leader.commit();
        assert_eq!((commit, leader.changing()), (leader.last_index(), false));
        // It takes no change on before it has applied an entry of its term.
        leader.step(Input::Applied(commit));
        leader.step(Input::Change(vec![ME, OTHER]));
        assert!(leader.change_in_flight().is_some());
        assert!(said(&leader, live_at_7(&[ME])).expect("held").changing);
    }

    /// What `core`, whose descriptor names `voters`, says of a change: whether one is under way, and
    /// its two ends.
    fn change(core: &Raft, voters: &[ServerId]) -> (bool, Option<(ServerId, ServerId)>) {
        let said_by = said(core, live_at_7(voters)).expect("held");
        (said_by.changing, said_by.swaps)
    }

    /// `from` says that it has the whole log of `leader`.
    fn answers(leader: &mut Raft, from: ServerId) {
        let message = Message::AppendEntriesResponse {
            term: leader.term(),
            success: true,
            prev_index: 0,
            match_index: leader.last_index(),
            hint: 0,
            echo: 0,
            local: 0,
            incarnation: 1,
            refused: false,
            reseeded: false,
        };
        leader.step(Input::Message {
            from,
            message,
            now: 0,
        });
    }

    /// A leader names both ends of a change of one voter while it catches the new one up, while its
    /// configuration is joint, and after the last configuration until it has applied that. Its core no
    /// longer has the voter that leaves then, and its descriptor still does.
    #[test]
    fn a_leader_names_both_ends_of_a_change_until_it_has_applied_the_last_configuration() {
        let comes = ServerId(3);
        let mut leader = core(RangeId(2), &[ME], false);
        leader.step(Input::Campaign);
        leader.step(Input::Applied(leader.commit()));
        assert_eq!(change(&leader, &[ME]), (false, None));
        // A change that only adds a voter has no two ends.
        leader.step(Input::Change(vec![ME, OTHER]));
        assert_eq!(change(&leader, &[ME]), (true, None));
        for _ in 0..8 {
            answers(&mut leader, OTHER);
        }
        leader.step(Input::Applied(leader.commit()));
        let (before, after) = ([ME, OTHER], [ME, comes]);
        assert_eq!(change(&leader, &before), (false, None));
        leader.step(Input::Change(after.to_vec()));
        let mut stands = Vec::new();
        for _ in 0..8 {
            let joint = leader.membership().new_voters.is_some();
            stands.push((joint, leader.changing(), change(&leader, &before)));
            for from in [OTHER, comes] {
                answers(&mut leader, from);
            }
        }
        stands.dedup();
        let swaps = (true, Some((OTHER, comes)));
        let phases = [
            (false, true, swaps),
            (true, true, swaps),
            (false, true, swaps),
            // The last configuration is committed, and not applied.
            (false, false, swaps),
        ];
        assert_eq!(stands, phases);
        // The descriptor moves first, and the core hears of it then.
        assert_eq!(change(&leader, &after), (true, None));
        leader.step(Input::Applied(leader.commit()));
        assert_eq!(change(&leader, &after), (false, None));
    }

    /// A leader that took over with the last configuration in its log, and with no word in its core of the
    /// voter that leaves, names both ends too. Of a change that swaps more than one voter it names
    /// none, and says that it is under way.
    #[test]
    fn a_leader_that_finds_the_last_configuration_names_both_ends() {
        for (before, ends) in [
            (vec![OTHER], Some((OTHER, ME))),
            (vec![OTHER, ServerId(3)], None),
        ] {
            let mut leader = core(RangeId(2), &before, false);
            leader.step(append(Payload::Config(Configuration::of(&[ME])), 0));
            assert_eq!(change(&leader, &before), (true, None), "a follower");
            // The leader that it has heard of is silent from now on.
            let elected = (0..1_000).any(|_| {
                leader.step(Input::Tick);
                leader.role() == Role::Leader
            });
            assert!(elected);
            assert_eq!(change(&leader, &before), (true, ends), "from {before:?}");
        }
    }

    /// A replica on a store that a re-seed built says that it does not vote.
    #[test]
    fn a_replica_that_never_votes_says_so() {
        for quarantined in [false, true] {
            let voters = [ME, OTHER, ServerId(3)];
            let said_by = said(&core(RangeId(2), &voters, quarantined), live_at_7(&voters));
            assert_eq!(said_by.expect("held").quarantined, quarantined);
        }
    }

    /// Where a store that was built after a loss votes again, each replica says whether it waits for its word, and the
    /// node goes on saying that its engine was rebuilt. It is well once it names each range that it votes on and none
    /// of its replicas waits: here it votes on ranges 2 and 3, and then on range 4 too, which has not come back.
    // D-316
    #[test]
    fn a_rebuilt_node_says_so_and_of_each_replica_whether_it_is_told() {
        let voters = [ME, OTHER, ServerId(3)];
        let says = |told: [bool; 2]| {
            let mut cores = Cores::new(NodeVariants::correct());
            for (told, range) in told.into_iter().zip([2, 3]) {
                let config = RaftConfig {
                    range,
                    names_stores: true,
                    rebuilt_stores_vote: true,
                    ..RaftConfig::default()
                };
                let mut core = Raft::restore_compacted(
                    ME,
                    Configuration::of(&voters),
                    config,
                    7,
                    1,
                    None,
                    0,
                    0,
                    None,
                    Vec::new(),
                    true,
                );
                if told {
                    core.vote_again(5);
                }
                cores.insert(RangeId(range), core);
            }
            let live = |_| live_at_7(&voters);
            let summary = NodeSummary::read(&cores, true, RangeVariants::correct(), live);
            let each: Vec<bool> = summary.replicas.iter().map(|it| it.quarantined).collect();
            let back = [&[2, 3][..], &[2, 3, 4]]
                .map(|votes_on| summary.has_all_back(votes_on.iter().copied().map(RangeId)));
            (each, summary.reseeded, back)
        };
        let no = [false, false];
        assert_eq!(says([false, false]), (vec![true, true], true, no));
        assert_eq!(says([true, false]), (vec![false, true], true, no));
        assert_eq!(
            says([true, true]),
            (vec![false, false], true, [true, false])
        );
    }

    /// A replica whose state is deleted is named no more, though its core is still there. One
    /// that has applied no descriptor is named, as not live and at generation 0.
    #[test]
    fn a_deleted_replica_is_not_named_and_one_without_a_descriptor_is_not_live() {
        let one = core(RangeId(2), &[ME, OTHER, ServerId(3)], false);
        assert_eq!(said(&one, None), None);
        for (generation, live) in [(0, false), (7, false), (8, true)] {
            let described = Described {
                generation,
                live,
                ..Described::default()
            };
            let said_by = said(&one, Some(described)).expect("held");
            assert_eq!((said_by.generation, said_by.live), (generation, live));
        }
    }
}
