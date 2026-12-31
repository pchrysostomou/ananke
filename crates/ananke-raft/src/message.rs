//! Messages between servers and their wire form (RAFT.md §3), and the decoder that
//! shows them in the moirae studio.
//!
//! One frame is `kind: u8 | from: u64 | term: u64 | fields`, everything little-endian,
//! entries as `count: u32` then per entry `term: u64 | index: u64 | payload`, a payload
//! as `tag: u8` then, for a command, `len: u32 | bytes`, and for a configuration the
//! voter, new-voter and learner lists as `count: u32 | ids`. A configuration that carries
//! its voters' addresses has a tag of its own and then `count: u32`, and per address
//! `id: u64 | len: u32 | bytes`. A frame that does not decode is a dropped message, never a
//! panic.

use std::collections::BTreeMap;
use std::io;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use moirae_trace::Json;

use crate::core::{RaftConfig, Variant};
use crate::types::{Configuration, Entry, Index, Payload, ServerId, Term};

/// The store incarnation of an answer that a replica gives as if it had no store, although it has
/// one: a replica that waits for a snapshot of its range ([`Input::Stalled`](crate::Input::Stalled)).
/// The server puts 0 in its place on the way out, where any other answer gets the store's own.
// D-276
pub const NO_STORE: u64 = u64::MAX;

/// The number of a store, as the three messages have it that say which store they are for: a request for a
/// vote, its answer, and the append with the word that a loss is settled ([`RaftConfig::names_stores`]).
///
/// It is the number that `incarnation` carries in an answer to an append (RAFT.md §3): each store that a
/// re-seed built has drawn one of its own. A node's `NODE` file and the head of its packets carry another
/// number, which is the disk's and which a re-seed keeps, so one disk can have two of these after each other.
/// This one has a type, and the compiler lets neither stand for the other.
///
/// [`RaftConfig::names_stores`]: crate::core::RaftConfig::names_stores
// D-312: a vote, its answer and the word name the store that they are for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Incarnation(pub u64);

/// A message of the protocol. Every one carries the sender's current term, or for a
/// pre-vote the term the sender would start.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    /// "Would you vote for me in `term`?", asked without leaving the current term
    /// (thesis §9.6).
    PreVote {
        /// The term the sender would start.
        term: Term,
        /// The sender's last log index.
        last_index: Index,
        /// The sender's last log term.
        last_term: Term,
    },
    /// The answer to a pre-vote: `term` is the prospective term when granted, the
    /// responder's current term when refused.
    PreVoteResponse {
        /// See above.
        term: Term,
        /// Whether the sender would vote.
        granted: bool,
    },
    /// Figure 2's RequestVote. With `transfer` set the leader asked for this
    /// election (thesis §3.10), and a follower that has heard from its leader votes
    /// anyway. The mark is for that one election: the candidate's next one carries none
    /// (D-215).
    RequestVote {
        /// The candidate's term.
        term: Term,
        /// The candidate's last log index.
        last_index: Index,
        /// The candidate's last log term.
        last_term: Term,
        /// Whether the leader asked for this election.
        transfer: bool,
        /// The store that asks, where the messages name stores. The core sets it to 0 and the server
        /// puts its store's number there on the way out, as it does with `incarnation` in an answer. The
        /// frame's kind says whether it is there, and without it the frame is what it was.
        // D-312
        asker: Option<Incarnation>,
    },
    /// The answer to a vote request.
    RequestVoteResponse {
        /// The responder's current term.
        term: Term,
        /// Whether the vote was granted.
        granted: bool,
        /// The request's `asker`, given back, with a yes and with a no. A candidate that named its store
        /// takes no answer without the number, and none with another one ([`Message::heard_by`]).
        // D-312
        asker: Option<Incarnation>,
    },
    /// Figure 2's AppendEntries, a heartbeat when `entries` is empty.
    AppendEntries {
        /// The leader's term.
        term: Term,
        /// The index of the entry before `entries`.
        prev_index: Index,
        /// Its term.
        prev_term: Term,
        /// The entries to store.
        entries: Vec<Entry>,
        /// The leader's commit index.
        commit: Index,
        /// The leader's clock when it sent this, in nanoseconds, opaque to the
        /// follower and echoed back in the response: what a lease is measured
        /// from, and what tells a read-index round which acknowledgements came
        /// after the read (RAFT.md §1). The server stamps it on the way out. Where reads share
        /// rounds it is what the core gave the latest read, if that is later (D-297).
        sent: u64,
        /// Whether the receiver's loss is settled (RAFT.md §1): this leader heard its
        /// re-seeded mark, appended a fence after that, and committed the fence without it.
        /// The receiver keeps the word beside its quarantine mark, and its answers carry
        /// the re-seeded mark no more.
        ///
        /// It is carried in the frame's kind and not in a byte of its own: an append that
        /// says so has the same body and the same length as one that does not. Only a
        /// follower that sets the mark is ever sent one.
        // D-212: a re-seeded follower counts behind a fence.
        settled: bool,
    },
    /// [`AppendEntries`](Self::AppendEntries) with the word that a loss is settled, for one store, where the
    /// messages name stores. A core sends it and none takes it: the server on whose store it comes in makes
    /// an AppendEntries of it, with the word if the store is the one that is named and without it if it is
    /// another one ([`Message::heard_by`]).
    // D-312: a vote, its answer and the word name the store that they are for.
    SettledAppend {
        /// The store whose loss is settled: the number that the leader has heard from this follower.
        store: Incarnation,
        /// Whether the leader says too that this store holds the fence itself (D-315), so that it may vote. A leader
        /// that goes by the rule before looks only whether the fence is committed.
        holds: bool,
        /// As in an AppendEntries, like the five after it.
        term: Term,
        /// See above.
        prev_index: Index,
        /// See above.
        prev_term: Term,
        /// See above.
        entries: Vec<Entry>,
        /// See above.
        commit: Index,
        /// See above.
        sent: u64,
    },
    /// The answer to AppendEntries. `prev_index` is the request's, so the leader
    /// can tell a rejection of its outstanding probe from a stale one; `match_index`
    /// is `prev_index` plus the entries stored, moirae's deviation D1; `hint` is
    /// where the leader should resume after a rejection: the follower's last index
    /// plus one, or the first index of the term that conflicted. That is an index of the
    /// log, so it is 1 at least. A rejection with a `hint` of 0 is another answer: the
    /// append was of an earlier term ([`Message::answers_an_earlier_term`]).
    AppendEntriesResponse {
        /// The responder's current term.
        term: Term,
        /// Whether the entries were stored.
        success: bool,
        /// The request's `prev_index`.
        prev_index: Index,
        /// See above.
        match_index: Index,
        /// See above.
        // D-215: a rejection with a hint of 0 answers an append of an earlier term.
        hint: Index,
        /// The request's `sent`, echoed.
        echo: u64,
        /// The follower's clock when it answered, in nanoseconds, for the leader's
        /// drift guard (RAFT.md §1). The server stamps it on the way out.
        local: u64,
        /// The responder's store incarnation (RAFT.md §3): 1 for a store started
        /// fresh, a fresh value for every store a re-seed rebuilt, 0 from a
        /// one-group refused server that has no store at all. A leader that sees
        /// it change forgets what it knew of the follower's log, since a re-seeded
        /// store may have lost entries the follower once acknowledged. The server
        /// stamps it on the way out, like `local`.
        ///
        /// It says *which* store answered, and nothing about whether there is one
        /// to commit with: that is `refused`. A replica that has a store and answers as if it
        /// had none says [`NO_STORE`], and 0 goes out.
        // D-042: store incarnations.
        incarnation: u64,
        /// Whether this is a **refused** server's rejection: the answerer lost its
        /// state, holds nothing of this log, and can commit nothing for the leader
        /// until its re-seed puts something in it (RAFT.md §3). Check quorum counts
        /// such a rejection only beside re-seed progress in the same window
        /// (D-049), so the mark has to reach the leader that counts the answer, and
        /// it therefore rides on the wire rather than being inferred there.
        ///
        /// Never set on a success. It is carried in the same byte as `success`, so
        /// a response frame is the length it always was.
        // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
        refused: bool,
        /// Whether the answerer runs on a store that a **re-seed** built and that no leader
        /// has told that its loss is settled (RAFT.md §1). The store it lost may have voted
        /// for a candidate that has not taken office yet. So a leader that sees this appends
        /// a fence, and counts the answerer in no majority before the fence is committed.
        ///
        /// `refused` says that nothing of the log is there yet, and it ends with the first
        /// entry or snapshot. This one stays until a leader has settled the loss, and it
        /// comes with successes too. A placeholder on a node that never lost an engine sets
        /// `refused` and not this. It rides in the byte of `success` and `refused`.
        // D-212: a re-seeded follower counts behind a fence.
        reseeded: bool,
    },
    /// The leader asks the receiver to start an election at once, without a
    /// pre-vote (thesis §3.10, leadership transfer).
    TimeoutNow {
        /// The leader's term.
        term: Term,
    },
    /// One chunk of a snapshot's checkpoint (RAFT.md §1): the files are streamed in
    /// order, each chunk naming its file, the offset the data starts at and the
    /// file's total size, so the receiver can assemble them in a staging directory
    /// and acknowledge what it has. The stream's identity is the snapshot's last index
    /// and term, the leader's term and the take that the files are of: a chunk of a
    /// different identity starts the staging directory over.
    InstallSnapshot {
        /// The leader's term.
        term: Term,
        /// The snapshot's last applied index.
        last_index: Index,
        /// That entry's term.
        last_term: Term,
        /// The take that the files are of, as [`take_mark`] gives its number; 0 from a
        /// leader that does not say it. Two takes at one index and term can hold other
        /// files, and other contents under one name.
        // D-226: a stream is known by its take as well.
        take: u32,
        /// What the layer above says of the state that the files hold, which this crate does not
        /// read: the range layer names the splits here whose right halves may not be on a
        /// majority yet (SHARD.md §5). It stands with the first byte of each file, for an assembly
        /// can begin at any of them, and with the last chunk, as it is when that chunk is sent. It
        /// is empty elsewhere and where there is nothing to say.
        // D-262, D-276
        open: Bytes,
        /// The name of the file this chunk belongs to.
        file: Bytes,
        /// Where in the file the data starts.
        offset: u64,
        /// The file's total size in bytes, below [`SIZE_LIMIT`].
        total: u64,
        /// Whether this is the last chunk of the last file: the receiver installs
        /// once it has it.
        done: bool,
        /// The bytes.
        data: Bytes,
    },
    /// The answer to a chunk: where the receiver is, so a resend after loss resumes
    /// from the last acknowledged offset of the last file rather than from zero.
    InstallSnapshotResponse {
        /// The receiver's current term.
        term: Term,
        /// The snapshot's last index, echoed.
        last_index: Index,
        /// The snapshot's last term, echoed.
        last_term: Term,
        /// The stream's take, echoed.
        // D-226: a stream is known by its take as well.
        take: u32,
        /// The file the receiver expects data for next.
        file: Bytes,
        /// How many bytes of it the receiver has, below [`SIZE_LIMIT`].
        offset: u64,
        /// Whether the receiver wants more, has installed, or wants the stream to
        /// start over.
        status: SnapshotStatus,
        /// The receiver's store incarnation, as on
        /// [`AppendEntriesResponse`](Message::AppendEntriesResponse): on an
        /// `Installed` answer from a re-seed, the incarnation of the store the
        /// install built. The server stamps it on the way out.
        // D-042: store incarnations.
        incarnation: u64,
    },
}

/// Where an [`Message::InstallSnapshotResponse`] leaves the transfer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotStatus {
    /// The chunk was taken (or was already held); send from `file` at `offset`.
    More,
    /// The snapshot is installed: the receiver runs on it.
    Installed,
    /// The receiver cannot use the stream, because the identity changed under it
    /// or the assembled store failed its checks: start over from the first file,
    /// or take a fresh snapshot.
    ///
    /// This is the answer RAFT.md:210-212's bound counts: twice the stream is
    /// restarted from its first byte, and at the third such ask the sender counts the
    /// checkpoint unusable.
    Restart,
    /// The receiver is assembling as many streams as its per-node cap allows and this
    /// is not one of them (RAFT.md:214-218). Nothing was staged, nothing was disturbed
    /// and no slot was taken; the stream takes one on the first chunk it sends while a
    /// slot is free.
    ///
    /// It is a status of its own rather than a second use of
    /// [`Restart`](SnapshotStatus::Restart) because the two say opposite things to a
    /// sender: a restart says the ground this stream covered is gone, and a wait says
    /// the receiver is busy and nothing has changed. No single bound is right for
    /// both — a node whose receive cap is below its range count makes cap-waits
    /// ordinary, and counting them against RAFT.md's restart bound declares a perfectly
    /// usable checkpoint unusable after two asks and forces a pointless retake (D-090).
    // PROPOSED(D-090): a cap-wait is its own status, so the restart bound counts a
    // start-over and nothing else.
    Waiting,
    /// The stream completed, and its snapshot's span overlaps another initialised
    /// replica on the receiving node, so nothing was installed (the range layer's
    /// overlap rule, SHARD.md §5, Q27). A node's sender — the range layer's `snapshot`
    /// task — ends the stream and lets its range's core stream again after a minimum
    /// election timeout: from a fresh take if its checkpoint predates its range's last
    /// split or merge, since only a newer snapshot can stop overlapping, and otherwise
    /// from the same checkpoint, since the overlap is the receiver's to clear.
    ///
    /// A receiver that has left the range answers the same to a checkpoint from before that,
    /// whatever its span (SHARD.md §7). The sender does with it what it does with an overlap,
    /// and its fresh take is what ends it, so the two share a status. The receiver's own trace
    /// says which of them it was.
    ///
    /// A status of its own for the reason [`Waiting`](SnapshotStatus::Waiting) is one:
    /// the checkpoint is sound, so counting the refusal against RAFT.md:210-212's restart
    /// bound would declare it unusable and force a retake that cannot help (#177). The
    /// one-group server holds one group, so no receiver of its ever sends it; its sender,
    /// were it to hear one, ends the stream with no retake and no wait, and its core asks
    /// again at its next replication (`node.rs`). That arm is reached by no run.
    // D-110: the overlap rule's refusal is its own status.
    // D-211: and a checkpoint's from before the receiver's removal.
    Overlaps,
}

impl SnapshotStatus {
    fn tag(self) -> u8 {
        match self {
            SnapshotStatus::More => 0,
            SnapshotStatus::Installed => 1,
            SnapshotStatus::Restart => 2,
            SnapshotStatus::Waiting => 3,
            SnapshotStatus::Overlaps => 4,
        }
    }

    fn of(tag: u8) -> io::Result<Self> {
        Ok(match tag {
            0 => SnapshotStatus::More,
            1 => SnapshotStatus::Installed,
            2 => SnapshotStatus::Restart,
            3 => SnapshotStatus::Waiting,
            4 => SnapshotStatus::Overlaps,
            _ => return Err(bad("snapshot status malformed")),
        })
    }

    /// The status as the studio shows it.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            SnapshotStatus::More => "more",
            SnapshotStatus::Installed => "installed",
            SnapshotStatus::Restart => "restart",
            SnapshotStatus::Waiting => "waiting",
            SnapshotStatus::Overlaps => "overlaps",
        }
    }
}

impl Message {
    /// The term the message carries.
    #[must_use]
    pub fn term(&self) -> Term {
        match self {
            Message::PreVote { term, .. }
            | Message::PreVoteResponse { term, .. }
            | Message::RequestVote { term, .. }
            | Message::RequestVoteResponse { term, .. }
            | Message::AppendEntries { term, .. }
            | Message::SettledAppend { term, .. }
            | Message::AppendEntriesResponse { term, .. }
            | Message::InstallSnapshot { term, .. }
            | Message::InstallSnapshotResponse { term, .. }
            | Message::TimeoutNow { term } => *term,
        }
    }

    /// Whether only the leader of a term sends this, so that a replica that gets it has heard a leader.
    #[must_use]
    pub fn is_a_leaders(&self) -> bool {
        match self {
            Message::AppendEntries { .. }
            | Message::SettledAppend { .. }
            | Message::InstallSnapshot { .. }
            | Message::TimeoutNow { .. } => true,
            Message::PreVote { .. }
            | Message::PreVoteResponse { .. }
            | Message::RequestVote { .. }
            | Message::RequestVoteResponse { .. }
            | Message::AppendEntriesResponse { .. }
            | Message::InstallSnapshotResponse { .. } => false,
        }
    }

    /// The message's kind, as the studio labels it.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Message::PreVote { .. } => "pre-vote",
            Message::PreVoteResponse { .. } => "pre-vote-response",
            Message::RequestVote { .. } => "request-vote",
            Message::RequestVoteResponse { .. } => "request-vote-response",
            Message::AppendEntries { .. } | Message::SettledAppend { .. } => "append-entries",
            Message::AppendEntriesResponse { .. } => "append-entries-response",
            Message::TimeoutNow { .. } => "timeout-now",
            Message::InstallSnapshot { .. } => "install-snapshot",
            Message::InstallSnapshotResponse { .. } => "install-snapshot-response",
        }
    }

    /// Whether this answers an append of an earlier term than the answer's own: the responder was
    /// in a later term when the append came, refused it for that, and told its term. A `hint`
    /// of 0 on a rejection means this and nothing else. Whoever refuses an append of its own
    /// term says where to resume, which is 1 at least: a follower whose log does not fit, a
    /// refused server, and a node that holds no replica of the range (RAFT.md §3; D-180).
    ///
    /// If such an answer is in the term of a leader, that server led before, in an earlier term,
    /// and maybe in a process that has ended. The leader takes nothing from it (RAFT.md §1).
    // D-215: a leader takes nothing from an answer to an append of an earlier term.
    #[must_use]
    pub fn answers_an_earlier_term(&self) -> bool {
        matches!(
            self,
            Message::AppendEntriesResponse {
                success: false,
                hint: 0,
                ..
            }
        )
    }

    /// This append with the word that a loss is settled, for the store `store` alone. Any other message is what
    /// it was.
    // D-312
    pub(crate) fn for_store(self, store: Incarnation, holds: bool) -> Self {
        match self {
            Message::AppendEntries {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                settled: true,
            } => Message::SettledAppend {
                store,
                holds,
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
            },
            other => other,
        }
    }

    /// This append as an AppendEntries, with the word or without it. Any other message is what it was.
    // D-312
    pub(crate) fn with_the_word(self, settled: bool) -> Self {
        match self {
            Message::AppendEntries {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                ..
            }
            | Message::SettledAppend {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                ..
            } => Message::AppendEntries {
                term,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                settled,
            },
            other => other,
        }
    }

    /// What the core hears of this message on a server that runs on the store `mine`: nothing of an answer to a
    /// request for a vote that another store sent, and an append without its word where the word is for another
    /// store. The server asks where it takes the message out of its inbox, since the core does not know the number
    /// of its store, and since a message can wait there while another store takes the place of the one that it came
    /// to. A message that waits after that, behind a persist or a held range, goes with its core when the store
    /// changes. `mine` is looked up only for a message that says something of a store.
    ///
    /// Where the messages name stores ([`RaftConfig::names_stores`]), one without a number says nothing of this
    /// store: such an answer is dropped, and such a word is not taken. Where they do not, each message without a
    /// number is heard as it is.
    // D-312: a vote, its answer and the word name the store that they are for.
    #[must_use]
    pub fn heard_by(self, config: &RaftConfig, mine: impl FnOnce() -> u64) -> Option<Self> {
        let has = |variant| config.variants.contains(variant);
        match &self {
            Message::RequestVoteResponse { asker, .. } if config.names_stores => {
                let counts = match asker {
                    None => has(Variant::VoteForNoStoreCounts),
                    Some(asker) => {
                        has(Variant::VoteForAnotherStoreCounts) || *asker == Incarnation(mine())
                    }
                };
                counts.then_some(self)
            }
            Message::AppendEntries { settled: true, .. } if config.names_stores => {
                Some(self.with_the_word(false))
            }
            Message::SettledAppend { store, holds, .. } => {
                let mine = has(Variant::WordForAnotherStoreTaken) || *store == Incarnation(mine());
                // D-315: where the word gives the vote back, one that says less is not taken.
                let enough = *holds || !config.votes_again();
                Some(self.with_the_word(mine && enough))
            }
            _ => Some(self),
        }
    }

    fn tag(&self) -> u8 {
        match self {
            Message::PreVote { .. } => 1,
            Message::PreVoteResponse { .. } => 2,
            Message::RequestVote { asker: None, .. } => 3,
            Message::RequestVoteResponse { asker: None, .. } => 4,
            // D-312: the bodies of the kinds 3, 4 and 10, and the number of a store behind them.
            Message::RequestVote { asker: Some(_), .. } => 12,
            Message::RequestVoteResponse { asker: Some(_), .. } => 13,
            Message::SettledAppend { holds: false, .. } => 14,
            // D-315: the same body, from a leader that knows that this store holds its fence.
            Message::SettledAppend { holds: true, .. } => 15,
            Message::AppendEntries { settled: false, .. } => 5,
            // D-212: the same body as kind 5, from a leader that has settled the receiver's
            // loss.
            Message::AppendEntries { settled: true, .. } => 10,
            Message::AppendEntriesResponse { .. } => 6,
            Message::TimeoutNow { .. } => 7,
            // D-262: the body of kind 8, and what the layer above says behind it.
            Message::InstallSnapshot { open, .. } if !open.is_empty() => 11,
            Message::InstallSnapshot { .. } => 8,
            Message::InstallSnapshotResponse { .. } => 9,
        }
    }
}

/// A message with its sender: what goes on the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    /// The sender.
    pub from: ServerId,
    /// The message.
    pub message: Message,
}

fn bad(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what.to_owned())
}

fn put_ids(out: &mut BytesMut, ids: &[ServerId]) {
    out.put_u32_le(u32::try_from(ids.len()).expect("member count fits u32"));
    for id in ids {
        out.put_u64_le(id.0);
    }
}

fn get_ids(rest: &mut Bytes) -> io::Result<Vec<ServerId>> {
    if rest.len() < 4 {
        return Err(bad("member list torn"));
    }
    let count = rest.get_u32_le() as usize;
    if rest.len() < count * 8 {
        return Err(bad("member list torn"));
    }
    Ok((0..count).map(|_| ServerId(rest.get_u64_le())).collect())
}

/// Appends a payload's wire form: a tag, then a command's bytes or a configuration's
/// lists. Shared with the store, which keeps entries under the same form.
///
/// A configuration that carries addresses has a tag of its own, and its addresses come
/// after the lists. One that carries none keeps the tag and the bytes that it had before
/// there were any, so each configuration has one form only.
// D-223: a configuration carries its voters' addresses.
pub(crate) fn put_payload(out: &mut BytesMut, payload: &Payload) {
    match payload {
        Payload::Noop => out.put_u8(0),
        Payload::Command(bytes) => {
            out.put_u8(1);
            out.put_u32_le(u32::try_from(bytes.len()).expect("command fits u32"));
            out.put_slice(bytes);
        }
        Payload::Config(config) => {
            out.put_u8(if config.addresses.is_empty() { 2 } else { 3 });
            put_ids(out, &config.voters);
            match &config.new_voters {
                Some(new) => {
                    out.put_u8(1);
                    put_ids(out, new);
                }
                None => out.put_u8(0),
            }
            put_ids(out, &config.learners);
            if !config.addresses.is_empty() {
                put_addresses(out, &config.addresses);
            }
        }
    }
}

/// Appends a count, and each server's id with the length and the bytes of its address,
/// in the order of the ids.
// D-223
fn put_addresses(out: &mut BytesMut, addresses: &BTreeMap<ServerId, Bytes>) {
    out.put_u32_le(u32::try_from(addresses.len()).expect("member count fits u32"));
    for (server, address) in addresses {
        out.put_u64_le(server.0);
        out.put_u32_le(u32::try_from(address.len()).expect("an address fits u32"));
        out.put_slice(address);
    }
}

/// Parses the addresses that [`put_addresses`] wrote. It writes none for a configuration
/// without any, and one for each server in order, so anything else is malformed.
// D-223
fn get_addresses(rest: &mut Bytes) -> io::Result<BTreeMap<ServerId, Bytes>> {
    if rest.len() < 4 {
        return Err(bad("address list torn"));
    }
    let count = rest.get_u32_le();
    if count == 0 {
        return Err(bad("address list empty"));
    }
    let mut addresses = BTreeMap::new();
    for _ in 0..count {
        if rest.len() < 12 {
            return Err(bad("address torn"));
        }
        let server = ServerId(rest.get_u64_le());
        let len = rest.get_u32_le() as usize;
        if rest.len() < len {
            return Err(bad("address torn"));
        }
        if addresses
            .last_key_value()
            .is_some_and(|(last, _)| *last >= server)
        {
            return Err(bad("address list out of order"));
        }
        // A copy, because a configuration outlives the frame that brought it.
        addresses.insert(server, Bytes::copy_from_slice(&rest.split_to(len)));
    }
    Ok(addresses)
}

/// Parses a payload written by [`put_payload`].
pub(crate) fn get_payload(rest: &mut Bytes) -> io::Result<Payload> {
    if rest.is_empty() {
        return Err(bad("payload torn"));
    }
    Ok(match rest.get_u8() {
        0 => Payload::Noop,
        1 => {
            if rest.len() < 4 {
                return Err(bad("command torn"));
            }
            let len = rest.get_u32_le() as usize;
            if rest.len() < len {
                return Err(bad("command torn"));
            }
            Payload::Command(rest.split_to(len))
        }
        tag @ (2 | 3) => {
            let voters = get_ids(rest)?;
            if rest.is_empty() {
                return Err(bad("configuration torn"));
            }
            let new_voters = match rest.get_u8() {
                0 => None,
                1 => Some(get_ids(rest)?),
                _ => return Err(bad("configuration malformed")),
            };
            let learners = get_ids(rest)?;
            let addresses = match tag {
                2 => BTreeMap::new(),
                _ => get_addresses(rest)?,
            };
            Payload::Config(Configuration {
                voters,
                new_voters,
                learners,
                addresses,
            })
        }
        _ => return Err(bad("payload malformed")),
    })
}

fn put_entries(out: &mut BytesMut, entries: &[Entry]) {
    out.put_u32_le(u32::try_from(entries.len()).expect("entry count fits u32"));
    for entry in entries {
        out.put_u64_le(entry.term);
        out.put_u64_le(entry.index);
        put_payload(out, &entry.payload);
    }
}

fn get_entries(rest: &mut Bytes) -> io::Result<Vec<Entry>> {
    if rest.len() < 4 {
        return Err(bad("entry list torn"));
    }
    let count = rest.get_u32_le() as usize;
    let mut entries = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        if rest.len() < 16 {
            return Err(bad("entry torn"));
        }
        let term = rest.get_u64_le();
        let index = rest.get_u64_le();
        let payload = get_payload(rest)?;
        entries.push(Entry {
            term,
            index,
            payload,
        });
    }
    Ok(entries)
}

impl Frame {
    /// The wire form.
    #[must_use]
    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(64);
        out.put_u8(self.message.tag());
        out.put_u64_le(self.from.0);
        out.put_u64_le(self.message.term());
        match &self.message {
            Message::PreVote {
                last_index,
                last_term,
                ..
            } => {
                out.put_u64_le(*last_index);
                out.put_u64_le(*last_term);
            }
            Message::RequestVote {
                last_index,
                last_term,
                transfer,
                asker,
                ..
            } => {
                out.put_u64_le(*last_index);
                out.put_u64_le(*last_term);
                out.put_u8(u8::from(*transfer));
                put_store(&mut out, *asker);
            }
            Message::TimeoutNow { .. } => {}
            Message::PreVoteResponse { granted, .. } => out.put_u8(u8::from(*granted)),
            Message::RequestVoteResponse { granted, asker, .. } => {
                out.put_u8(u8::from(*granted));
                put_store(&mut out, *asker);
            }
            Message::AppendEntries {
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                ..
            } => {
                out.put_u64_le(*prev_index);
                out.put_u64_le(*prev_term);
                out.put_u64_le(*commit);
                out.put_u64_le(*sent);
                put_entries(&mut out, entries);
            }
            Message::SettledAppend {
                store,
                prev_index,
                prev_term,
                entries,
                commit,
                sent,
                ..
            } => {
                out.put_u64_le(*prev_index);
                out.put_u64_le(*prev_term);
                out.put_u64_le(*commit);
                out.put_u64_le(*sent);
                put_entries(&mut out, entries);
                put_store(&mut out, Some(*store));
            }
            Message::AppendEntriesResponse {
                success,
                prev_index,
                match_index,
                hint,
                echo,
                local,
                incarnation,
                refused,
                reseeded,
                ..
            } => {
                out.put_u8(answer_byte(*success, *refused, *reseeded));
                out.put_u64_le(*prev_index);
                out.put_u64_le(*match_index);
                out.put_u64_le(*hint);
                out.put_u64_le(*echo);
                out.put_u64_le(*local);
                out.put_u64_le(*incarnation);
            }
            Message::InstallSnapshot {
                last_index,
                last_term,
                take,
                open,
                file,
                offset,
                total,
                done,
                data,
                ..
            } => {
                out.put_u64_le(*last_index);
                out.put_u64_le(*last_term);
                out.put_u32_le(u32::try_from(file.len()).expect("file name fits u32"));
                out.put_slice(file);
                out.put_u64_le(*offset);
                out.put_u64_le(marked(*total, *take));
                out.put_u8(u8::from(*done));
                out.put_u32_le(u32::try_from(data.len()).expect("chunk fits u32"));
                out.put_slice(data);
                if !open.is_empty() {
                    out.put_u32_le(u32::try_from(open.len()).expect("the names fit u32"));
                    out.put_slice(open);
                }
            }
            Message::InstallSnapshotResponse {
                last_index,
                last_term,
                take,
                file,
                offset,
                status,
                incarnation,
                ..
            } => {
                out.put_u64_le(*last_index);
                out.put_u64_le(*last_term);
                out.put_u32_le(u32::try_from(file.len()).expect("file name fits u32"));
                out.put_slice(file);
                out.put_u64_le(marked(*offset, *take));
                out.put_u8(status.tag());
                out.put_u64_le(*incarnation);
            }
        }
        out.freeze()
    }

    /// Parses a frame.
    ///
    /// # Errors
    ///
    /// `InvalidData` for anything [`encode`](Self::encode) did not produce.
    pub fn decode(mut bytes: Bytes) -> io::Result<Self> {
        if bytes.len() < 17 {
            return Err(bad("frame too short"));
        }
        let tag = bytes.get_u8();
        let from = ServerId(bytes.get_u64_le());
        let term = bytes.get_u64_le();
        let u64_field = |bytes: &mut Bytes| -> io::Result<u64> {
            if bytes.len() < 8 {
                return Err(bad("frame torn"));
            }
            Ok(bytes.get_u64_le())
        };
        let bytes_field = |bytes: &mut Bytes| -> io::Result<Bytes> {
            if bytes.len() < 4 {
                return Err(bad("frame torn"));
            }
            let len = bytes.get_u32_le() as usize;
            if bytes.len() < len {
                return Err(bad("frame torn"));
            }
            Ok(bytes.split_to(len))
        };
        let message = match tag {
            1 | 3 | 12 => {
                let last_index = u64_field(&mut bytes)?;
                let last_term = u64_field(&mut bytes)?;
                if tag == 1 {
                    Message::PreVote {
                        term,
                        last_index,
                        last_term,
                    }
                } else {
                    if bytes.is_empty() {
                        return Err(bad("frame torn"));
                    }
                    let transfer = match bytes.get_u8() {
                        0 => false,
                        1 => true,
                        _ => return Err(bad("frame malformed")),
                    };
                    let asker = match tag {
                        12 => Some(Incarnation(u64_field(&mut bytes)?)),
                        _ => None,
                    };
                    Message::RequestVote {
                        term,
                        last_index,
                        last_term,
                        transfer,
                        asker,
                    }
                }
            }
            7 => Message::TimeoutNow { term },
            2 | 4 | 13 => {
                if bytes.is_empty() {
                    return Err(bad("frame torn"));
                }
                let granted = match bytes.get_u8() {
                    0 => false,
                    1 => true,
                    _ => return Err(bad("frame malformed")),
                };
                if tag == 2 {
                    Message::PreVoteResponse { term, granted }
                } else {
                    let asker = match tag {
                        13 => Some(Incarnation(u64_field(&mut bytes)?)),
                        _ => None,
                    };
                    Message::RequestVoteResponse {
                        term,
                        granted,
                        asker,
                    }
                }
            }
            5 | 10 | 14 | 15 => {
                let prev_index = u64_field(&mut bytes)?;
                let prev_term = u64_field(&mut bytes)?;
                let commit = u64_field(&mut bytes)?;
                let sent = u64_field(&mut bytes)?;
                let entries = get_entries(&mut bytes)?;
                if tag >= 14 {
                    Message::SettledAppend {
                        holds: tag == 15,
                        store: Incarnation(u64_field(&mut bytes)?),
                        term,
                        prev_index,
                        prev_term,
                        entries,
                        commit,
                        sent,
                    }
                } else {
                    Message::AppendEntries {
                        term,
                        prev_index,
                        prev_term,
                        entries,
                        commit,
                        sent,
                        settled: tag == 10,
                    }
                }
            }
            6 => {
                if bytes.is_empty() {
                    return Err(bad("frame torn"));
                }
                let (success, refused, reseeded) = answer_of(bytes.get_u8())?;
                let prev_index = u64_field(&mut bytes)?;
                let match_index = u64_field(&mut bytes)?;
                let hint = u64_field(&mut bytes)?;
                let echo = u64_field(&mut bytes)?;
                let local = u64_field(&mut bytes)?;
                let incarnation = u64_field(&mut bytes)?;
                Message::AppendEntriesResponse {
                    term,
                    success,
                    prev_index,
                    match_index,
                    hint,
                    echo,
                    local,
                    incarnation,
                    refused,
                    reseeded,
                }
            }
            8 | 11 => {
                let last_index = u64_field(&mut bytes)?;
                let last_term = u64_field(&mut bytes)?;
                let file = bytes_field(&mut bytes)?;
                let offset = u64_field(&mut bytes)?;
                let (total, take) = unmarked(u64_field(&mut bytes)?);
                if bytes.is_empty() {
                    return Err(bad("frame torn"));
                }
                let done = match bytes.get_u8() {
                    0 => false,
                    1 => true,
                    _ => return Err(bad("frame malformed")),
                };
                let data = bytes_field(&mut bytes)?;
                // D-262: kind 11 says something, so an empty field is not what a sender writes.
                let open = if tag == 11 {
                    bytes_field(&mut bytes)?
                } else {
                    Bytes::new()
                };
                if tag == 11 && open.is_empty() {
                    return Err(bad("frame malformed"));
                }
                Message::InstallSnapshot {
                    term,
                    last_index,
                    last_term,
                    take,
                    open,
                    file,
                    offset,
                    total,
                    done,
                    data,
                }
            }
            9 => {
                let last_index = u64_field(&mut bytes)?;
                let last_term = u64_field(&mut bytes)?;
                let file = bytes_field(&mut bytes)?;
                let (offset, take) = unmarked(u64_field(&mut bytes)?);
                if bytes.is_empty() {
                    return Err(bad("frame torn"));
                }
                let status = SnapshotStatus::of(bytes.get_u8())?;
                let incarnation = u64_field(&mut bytes)?;
                Message::InstallSnapshotResponse {
                    term,
                    last_index,
                    last_term,
                    take,
                    file,
                    offset,
                    status,
                    incarnation,
                }
            }
            _ => return Err(bad("unknown message kind")),
        };
        if !bytes.is_empty() {
            return Err(bad("frame has trailing bytes"));
        }
        Ok(Self { from, message })
    }
}

/// The number of a store at the end of a frame, where there is one. The frame's kind says whether there is.
// D-312
fn put_store(out: &mut BytesMut, store: Option<Incarnation>) {
    if let Some(Incarnation(number)) = store {
        out.put_u64_le(number);
    }
}

/// How many of the 64 bits that name a size in a frame of a snapshot's stream carry the
/// size. The 24 bits above them carry the mark of the take, so no frame is longer than it
/// was without it: the simulator writes a frame at a modelled rate, and a longer one would
/// move the schedule of every run with a stream.
// D-226: a stream is known by its take as well.
const SIZE_BITS: u32 = 40;

/// A file of a snapshot's stream is shorter than this, 2^40 bytes: no frame can name a
/// longer one, and [`Sender::open`](crate::snapshot::Sender::open) refuses it.
pub const SIZE_LIMIT: u64 = 1 << SIZE_BITS;

/// What the frames of a stream say of the take numbered `take`: its last 24 bits. Two
/// takes at one index and term have the same mark only where 16,777,216 takes, or a
/// multiple of that, lie between them.
// D-226: a stream is known by its take as well.
#[must_use]
pub fn take_mark(take: u64) -> u32 {
    unmarked(take << SIZE_BITS).1
}

/// A size with the mark of a take above it.
///
/// # Panics
///
/// If one of the two does not fit. A sender opens no stream with such a file, and a
/// receiver answers with no size above the one that it was told.
fn marked(size: u64, take: u32) -> u64 {
    assert!(size < SIZE_LIMIT, "a size of 2^40 bytes or more in a frame");
    let mark = u64::from(take) << SIZE_BITS;
    assert!(
        mark >> SIZE_BITS == u64::from(take),
        "a mark of more than 24 bits"
    );
    mark | size
}

/// The size and the mark that [`marked`] put together.
fn unmarked(both: u64) -> (u64, u32) {
    let mark = u32::try_from(both >> SIZE_BITS).expect("24 bits fit 32");
    (both % SIZE_LIMIT, mark)
}

fn int(v: u64) -> Json {
    i64::try_from(v).map_or_else(|_| Json::Str(v.to_string()), Json::Int)
}

/// The one byte an [`Message::AppendEntriesResponse`] spends on what kind of answer
/// it is: bit 0 is `success`, bit 1 the refused mark (D-049), bit 2 the re-seeded mark
/// (D-212). One byte and not three, so that a mark leaves every response frame exactly the
/// length it was —
/// the simulator drains a link at a modelled rate and bounds an outbox in bytes
/// (D-056, D-072), so a frame that grew by one byte would move schedules on seeds
/// that have nothing to do with these rules.
// PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
// D-212: a re-seeded follower counts behind a fence.
fn answer_byte(success: bool, refused: bool, reseeded: bool) -> u8 {
    u8::from(success) | (u8::from(refused) << 1) | (u8::from(reseeded) << 2)
}

/// The inverse of [`answer_byte`]: `success`, `refused` and `reseeded`. A byte claiming
/// both success and the refused mark is malformed: a refused server holds nothing of the
/// log, so nothing ever fits in it, and a frame saying otherwise is not one this codec
/// produced. So is a byte with any other bit.
// PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
// D-212: a re-seeded follower counts behind a fence.
fn answer_of(byte: u8) -> io::Result<(bool, bool, bool)> {
    let (success, refused, reseeded) = (byte & 1 != 0, byte & 2 != 0, byte & 4 != 0);
    if byte > 7 || (success && refused) {
        return Err(bad("frame malformed"));
    }
    Ok((success, refused, reseeded))
}

/// The studio's view of a frame: an object whose `type` is `raft.<kind>`, with the
/// sender, the term and the fields the studio filters by, and for AppendEntries the
/// entry range rather than the entries. A frame that does not decode is
/// `raft.malformed` with its length. Pass it to `ananke_env::moirae::Export`.
#[must_use]
pub fn studio(payload: &[u8]) -> Json {
    if let Some(json) = crate::client::studio(payload) {
        return json;
    }
    let Ok(frame) = Frame::decode(Bytes::copy_from_slice(payload)) else {
        return Json::obj(vec![
            ("type", Json::str("raft.malformed")),
            ("len", int(payload.len() as u64)),
        ]);
    };
    let mut fields = vec![
        ("type", Json::str(&format!("raft.{}", frame.message.kind()))),
        ("from", int(frame.from.0)),
        ("term", int(frame.message.term())),
    ];
    match &frame.message {
        Message::PreVote {
            last_index,
            last_term,
            ..
        } => {
            fields.push(("lastIndex", int(*last_index)));
            fields.push(("lastTerm", int(*last_term)));
        }
        Message::RequestVote {
            last_index,
            last_term,
            transfer,
            asker,
            ..
        } => {
            fields.push(("lastIndex", int(*last_index)));
            fields.push(("lastTerm", int(*last_term)));
            fields.push(("transfer", Json::Bool(*transfer)));
            fields.extend(asker.map(|asker| ("asker", int(asker.0))));
        }
        Message::TimeoutNow { .. } => {}
        Message::PreVoteResponse { granted, .. } => {
            fields.push(("granted", Json::Bool(*granted)));
        }
        Message::RequestVoteResponse { granted, asker, .. } => {
            fields.push(("granted", Json::Bool(*granted)));
            fields.extend(asker.map(|asker| ("asker", int(asker.0))));
        }
        Message::AppendEntries {
            prev_index,
            entries,
            commit,
            ..
        }
        | Message::SettledAppend {
            prev_index,
            entries,
            commit,
            ..
        } => {
            fields.push(("prevIndex", int(*prev_index)));
            fields.push(("entries", int(entries.len() as u64)));
            if let (Some(first), Some(last)) = (entries.first(), entries.last()) {
                fields.push(("firstIndex", int(first.index)));
                fields.push(("lastIndex", int(last.index)));
            }
            fields.push(("commit", int(*commit)));
            // Carried only when set, as `refused` and `reseeded` are below.
            // D-212: a re-seeded follower counts behind a fence.
            match &frame.message {
                Message::AppendEntries { settled: true, .. } => {
                    fields.push(("settled", Json::Bool(true)));
                }
                // D-312
                Message::SettledAppend { store, holds, .. } => {
                    fields.push(("settled", Json::Bool(true)));
                    if *holds {
                        fields.push(("holds", Json::Bool(true)));
                    }
                    fields.push(("store", int(store.0)));
                }
                _ => {}
            }
        }
        Message::AppendEntriesResponse {
            success,
            prev_index,
            match_index,
            hint,
            incarnation,
            refused,
            reseeded,
            ..
        } => {
            fields.push(("success", Json::Bool(*success)));
            fields.push(("prevIndex", int(*prev_index)));
            fields.push(("matchIndex", int(*match_index)));
            fields.push(("hint", int(*hint)));
            fields.push(("incarnation", int(*incarnation)));
            // Carried only when set, as `RaftQuorumLost`'s `uncounted` is (D-049):
            // an ordinary answer's studio line is the line it always was.
            // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
            if *refused {
                fields.push(("refused", Json::Bool(true)));
            }
            // D-212: a re-seeded follower counts behind a fence.
            if *reseeded {
                fields.push(("reseeded", Json::Bool(true)));
            }
        }
        Message::InstallSnapshot {
            last_index,
            last_term,
            take,
            file,
            offset,
            total,
            done,
            data,
            ..
        } => {
            fields.push(("lastIndex", int(*last_index)));
            fields.push(("lastTerm", int(*last_term)));
            fields.push(("file", Json::str(&String::from_utf8_lossy(file))));
            fields.push(("offset", int(*offset)));
            fields.push(("total", int(*total)));
            fields.push(("len", int(data.len() as u64)));
            fields.push(("done", Json::Bool(*done)));
            if *take != 0 {
                fields.push(("take", int(u64::from(*take))));
            }
        }
        Message::InstallSnapshotResponse {
            last_index,
            last_term,
            take,
            file,
            offset,
            status,
            incarnation,
            ..
        } => {
            fields.push(("lastIndex", int(*last_index)));
            fields.push(("lastTerm", int(*last_term)));
            fields.push(("file", Json::str(&String::from_utf8_lossy(file))));
            fields.push(("offset", int(*offset)));
            fields.push(("status", Json::str(status.name())));
            fields.push(("incarnation", int(*incarnation)));
            if *take != 0 {
                fields.push(("take", int(u64::from(*take))));
            }
        }
    }
    Json::obj(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every_kind() -> Vec<Message> {
        vec![
            Message::PreVote {
                term: 3,
                last_index: 7,
                last_term: 2,
            },
            Message::PreVoteResponse {
                term: 3,
                granted: true,
            },
            Message::RequestVote {
                term: 3,
                last_index: 7,
                last_term: 2,
                transfer: true,
                asker: None,
            },
            Message::TimeoutNow { term: 3 },
            Message::RequestVoteResponse {
                term: 3,
                granted: false,
                asker: None,
            },
            Message::AppendEntries {
                term: 3,
                prev_index: 7,
                prev_term: 2,
                entries: vec![
                    Entry {
                        term: 3,
                        index: 8,
                        payload: Payload::Noop,
                    },
                    Entry {
                        term: 3,
                        index: 9,
                        payload: Payload::Command(Bytes::from_static(b"put k v")),
                    },
                    Entry {
                        term: 3,
                        index: 10,
                        payload: Payload::Config(Configuration {
                            voters: vec![ServerId(1), ServerId(2), ServerId(3)],
                            new_voters: Some(vec![ServerId(2), ServerId(3), ServerId(4)]),
                            learners: vec![ServerId(4)],
                            addresses: BTreeMap::new(),
                        }),
                    },
                ],
                commit: 6,
                sent: 123_456_789,
                settled: false,
            },
            Message::AppendEntriesResponse {
                term: 3,
                success: false,
                prev_index: 9,
                match_index: 7,
                hint: 5,
                echo: 123_456_789,
                local: 987_654_321,
                incarnation: 4,
                refused: false,
                reseeded: false,
            },
            // The refused server's rejection, the answer D-049's rule is about: the
            // same shape with the mark set, so the round trip covers both values of
            // the byte they share.
            // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
            Message::AppendEntriesResponse {
                term: 3,
                success: false,
                prev_index: 9,
                match_index: 0,
                hint: 1,
                echo: 0,
                local: 987_654_321,
                incarnation: 4,
                refused: true,
                reseeded: false,
            },
            Message::InstallSnapshot {
                term: 3,
                last_index: 40,
                last_term: 2,
                take: 0,
                open: Bytes::new(),
                file: Bytes::from_static(b"000001.sst"),
                offset: 4096,
                total: 9000,
                done: false,
                data: Bytes::from_static(b"some table bytes"),
            },
            Message::InstallSnapshotResponse {
                term: 3,
                last_index: 40,
                last_term: 2,
                take: 0,
                file: Bytes::from_static(b"000001.sst"),
                offset: 4112,
                status: SnapshotStatus::More,
                incarnation: 4,
            },
            // The cap-wait's answer, which only a node ever sends: last in this list on
            // purpose, so the `find`s below still take the `More` response above.
            // PROPOSED(D-090): a cap-wait is its own status, so it is its own tag.
            Message::InstallSnapshotResponse {
                term: 3,
                last_index: 40,
                last_term: 2,
                take: 0,
                file: Bytes::new(),
                offset: 0,
                status: SnapshotStatus::Waiting,
                incarnation: 4,
            },
        ]
    }

    /// Every status survives the wire, and an unknown tag is refused.
    ///
    /// `Waiting` is tag 3 and was added by D-090; until this existed nothing in the
    /// tree encoded or decoded it, because the one-group receiver never sends it and
    /// the node's own scenario does not reach its cap. A status that does not round
    /// trip is a sender told to start over when it was told to wait. `Overlaps` is tag
    /// 4, added by D-110.
    // PROPOSED(D-090): a cap-wait is its own status, so it is its own tag.
    // D-110: and so is the overlap rule's refusal.
    #[test]
    fn every_snapshot_status_round_trips_through_its_tag() {
        let every = [
            SnapshotStatus::More,
            SnapshotStatus::Installed,
            SnapshotStatus::Restart,
            SnapshotStatus::Waiting,
            SnapshotStatus::Overlaps,
        ];
        for status in every {
            assert_eq!(
                SnapshotStatus::of(status.tag()).expect("a known tag"),
                status,
                "{} did not survive its own tag",
                status.name()
            );
        }
        // The tags are distinct, so no two statuses are the same byte on the wire.
        let mut tags: Vec<u8> = every.iter().map(|status| status.tag()).collect();
        tags.sort_unstable();
        tags.dedup();
        assert_eq!(tags.len(), every.len(), "two statuses share a tag");
        assert!(
            SnapshotStatus::of(every.len() as u8).is_err(),
            "an unknown status tag is refused rather than guessed"
        );
    }

    #[test]
    fn every_kind_round_trips_and_a_torn_frame_is_refused() {
        for message in every_kind() {
            let frame = Frame {
                from: ServerId(2),
                message,
            };
            let bytes = frame.encode();
            assert_eq!(Frame::decode(bytes.clone()).unwrap(), frame);
            for cut in 1..bytes.len() {
                assert!(
                    Frame::decode(bytes.slice(..cut)).is_err(),
                    "{} cut at {cut}",
                    frame.message.kind()
                );
            }
            let mut long = bytes.to_vec();
            long.push(0);
            assert!(Frame::decode(Bytes::from(long)).is_err());
        }
        assert!(Frame::decode(Bytes::from_static(b"")).is_err());
        let mut unknown = every_kind()[0].clone();
        let _ = &mut unknown;
        let mut bytes = Frame {
            from: ServerId(1),
            message: unknown,
        }
        .encode()
        .to_vec();
        bytes[0] = 9;
        assert!(Frame::decode(Bytes::from(bytes)).is_err());
    }

    fn configuration(addresses: &[(u64, &'static [u8])]) -> Payload {
        let carried = addresses.iter();
        Payload::Config(Configuration {
            voters: vec![ServerId(1), ServerId(4)],
            new_voters: Some(vec![ServerId(5)]),
            learners: vec![ServerId(6)],
            addresses: carried
                .map(|&(server, address)| (ServerId(server), Bytes::from_static(address)))
                .collect(),
        })
    }

    /// The bytes of a configuration, by hand, where it carries no address and where it
    /// carries two. The first are those of every build of the store format so far, so a store
    /// and a group without a joined voter read and write what they did. The second have the
    /// same lists under another tag, and the addresses after them.
    // D-223: a configuration carries its voters' addresses.
    #[test]
    fn a_configuration_without_addresses_keeps_its_bytes() {
        let encoded = |payload: &Payload| -> Vec<u8> {
            let mut out = BytesMut::new();
            put_payload(&mut out, payload);
            out.to_vec()
        };
        let id = |n: u64| n.to_le_bytes().to_vec();
        let lists = [
            vec![2, 0, 0, 0],
            id(1),
            id(4),
            vec![1, 1, 0, 0, 0],
            id(5),
            vec![1, 0, 0, 0],
            id(6),
        ]
        .concat();
        let plain = [vec![2], lists.clone()].concat();
        assert_eq!(encoded(&configuration(&[])), plain);

        let two = configuration(&[(4, b"a:1"), (5, b"bc:2")]);
        let carried = [
            vec![3],
            lists.clone(),
            vec![2, 0, 0, 0],
            id(4),
            vec![3, 0, 0, 0],
            b"a:1".to_vec(),
            id(5),
            vec![4, 0, 0, 0],
            b"bc:2".to_vec(),
        ]
        .concat();
        assert_eq!(encoded(&two), carried);
        assert_ne!(two.hash(), configuration(&[]).hash(), "the hash feels them");
        assert_ne!(
            two.hash(),
            configuration(&[(4, b"a:1"), (5, b"bc:3")]).hash()
        );

        for (payload, bytes) in [(configuration(&[]), &plain), (two, &carried)] {
            let mut rest = Bytes::from(bytes.clone());
            assert_eq!(get_payload(&mut rest).expect("whole"), payload);
            assert!(rest.is_empty());
            for cut in 0..bytes.len() {
                let torn = get_payload(&mut Bytes::from(bytes[..cut].to_vec()));
                assert!(torn.is_err(), "cut at {cut}");
            }
        }
        // The tag that says there are addresses, with none; and two that are out of order.
        let none = [vec![3], lists.clone(), vec![0; 4]].concat();
        let twice = [
            vec![3],
            lists,
            vec![2, 0, 0, 0],
            id(5),
            vec![0; 4],
            id(5),
            vec![0; 4],
        ]
        .concat();
        for malformed in [none, twice] {
            assert!(get_payload(&mut Bytes::from(malformed)).is_err());
        }
    }

    fn append_saying(settled: bool) -> Message {
        let mut message = every_kind()
            .into_iter()
            .find(|m| matches!(m, Message::AppendEntries { .. }))
            .expect("an AppendEntries");
        let Message::AppendEntries { settled: says, .. } = &mut message else {
            unreachable!("found above");
        };
        *says = settled;
        message
    }

    fn answer(success: bool, refused: bool, reseeded: bool) -> Message {
        Message::AppendEntriesResponse {
            term: 3,
            success,
            prev_index: 9,
            match_index: 0,
            hint: 1,
            echo: 0,
            local: 987_654_321,
            incarnation: 4,
            refused,
            reseeded,
        }
    }

    fn encoded(message: Message) -> Bytes {
        Frame {
            from: ServerId(2),
            message,
        }
        .encode()
    }

    /// An append with the word that a loss is settled goes round, as one without it does. The
    /// two differ in their first byte alone, the frame's kind, so no frame of a group without
    /// a re-seed changes and none grows.
    // D-212: a re-seeded follower counts behind a fence.
    #[test]
    fn an_append_with_the_word_is_the_same_frame_under_another_kind() {
        let (plain, says) = (encoded(append_saying(false)), encoded(append_saying(true)));
        assert_eq!((plain[0], says[0]), (5, 10));
        assert_eq!(plain[1..], says[1..]);
        for (bytes, settled) in [(plain, false), (says, true)] {
            assert_eq!(
                Frame::decode(bytes.clone()).unwrap().message,
                append_saying(settled)
            );
            for cut in 1..bytes.len() {
                assert!(Frame::decode(bytes.slice(..cut)).is_err(), "cut at {cut}");
            }
        }
    }

    /// The six answers there are, each with the two marks it can carry, go round in one byte.
    /// A byte that claims success and the refused mark is no answer, with the re-seeded mark
    /// or without it, and neither is one with a bit that means nothing.
    // PROPOSED(D-087): D-049's rule keyed on a refused mark the answer carries.
    // D-212: a re-seeded follower counts behind a fence.
    #[test]
    fn the_six_answers_go_round_in_one_byte_and_no_other_byte_is_one() {
        let plain = encoded(answer(false, false, false));
        // `kind | from | term`, and then the byte.
        let at = 1 + 8 + 8;
        let mut bytes_of_answers = Vec::new();
        for (success, refused) in [(false, false), (true, false), (false, true)] {
            for reseeded in [false, true] {
                let bytes = encoded(answer(success, refused, reseeded));
                assert_eq!(bytes.len(), plain.len());
                assert_eq!(
                    Frame::decode(bytes.clone()).unwrap().message,
                    answer(success, refused, reseeded)
                );
                bytes_of_answers.push(bytes[at]);
            }
        }
        assert_eq!(bytes_of_answers, [0, 4, 1, 5, 2, 6]);
        for byte in 0..=u8::MAX {
            let mut bytes = plain.to_vec();
            bytes[at] = byte;
            assert_eq!(
                Frame::decode(Bytes::from(bytes)).is_ok(),
                bytes_of_answers.contains(&byte),
                "an answer's byte of {byte}"
            );
        }
    }

    /// A chunk that names something is of kind 11, with the names behind what a chunk of kind 8
    /// has; one that names nothing is what it was, byte for byte. Kind 11 with nothing behind it,
    /// or with a name cut short, is malformed.
    // D-262
    #[test]
    fn a_chunk_that_names_something_is_of_a_kind_of_its_own() {
        let [plain, _] = of_a_take(1);
        let names = Bytes::from_static(b"what the layer above says");
        let mut naming = plain.clone();
        let Message::InstallSnapshot { open, .. } = &mut naming else {
            panic!("a chunk");
        };
        *open = names.clone();
        let frame = |message| Frame {
            from: ServerId(2),
            message,
        };
        let (without, with) = (frame(plain).encode(), frame(naming.clone()).encode());
        let kind = without
            .iter()
            .zip(&with)
            .position(|(without, with)| without != with)
            .expect("the two differ");
        assert_eq!((without[kind], with[kind]), (8, 11), "the kinds");
        assert_eq!(with[kind + 1..without.len()], without[kind + 1..]);
        assert_eq!(with.len(), without.len() + 4 + names.len());
        assert_eq!(
            Frame::decode(with.clone()).expect("a frame").message,
            naming
        );
        for end in without.len()..with.len() {
            Frame::decode(with.slice(..end)).expect_err("the names are cut short");
        }
        let mut empty = without.to_vec();
        empty[kind] = 11;
        empty.extend_from_slice(&0u32.to_le_bytes());
        Frame::decode(Bytes::from(empty)).expect_err("kind 11 says something");
    }

    /// A chunk and an answer of a stream of the take marked `take`, with the largest size
    /// and the largest place that a frame can name.
    fn of_a_take(take: u32) -> [Message; 2] {
        let file = Bytes::from_static(b"000001.sst");
        [
            Message::InstallSnapshot {
                term: 3,
                last_index: 40,
                last_term: 2,
                take,
                open: Bytes::new(),
                file: file.clone(),
                offset: 4096,
                total: SIZE_LIMIT - 1,
                done: true,
                data: Bytes::from_static(b"sixteen bytes!!!"),
            },
            Message::InstallSnapshotResponse {
                term: 3,
                last_index: 40,
                last_term: 2,
                take,
                file,
                offset: SIZE_LIMIT - 1,
                status: SnapshotStatus::More,
                incarnation: 7,
            },
        ]
    }

    /// The take's mark goes round beside the largest size, in a frame as long as one that
    /// says no take, and the two frames differ in three bytes alone: the upper ones of the
    /// size. A frame of a build before D-226 has zeros there, so it is read as one that says
    /// no take, and a frame that says none is that build's, byte for byte.
    // D-226: a stream is known by its take as well.
    #[test]
    fn a_takes_mark_goes_round_in_the_three_bytes_above_a_size() {
        for (kind, none) in of_a_take(0).into_iter().enumerate() {
            let before = encoded(none.clone());
            assert_eq!(
                Frame::decode(before.clone()).expect("a frame").message,
                none
            );
            for mark in [1, 0x01_0203, 0xFF_FFFF] {
                let message = of_a_take(mark)[kind].clone();
                let frame = encoded(message.clone());
                assert_eq!(
                    Frame::decode(frame.clone()).expect("a frame").message,
                    message
                );
                assert_eq!(frame.len(), before.len(), "no frame is longer");
                let differ: Vec<(usize, u8)> = frame
                    .iter()
                    .zip(&before)
                    .enumerate()
                    .filter(|(_, (a, b))| a != b)
                    .map(|(at, (a, _))| (at, *a))
                    .collect();
                let bytes = mark.to_le_bytes();
                assert!(differ.iter().all(|(_, byte)| bytes[..3].contains(byte)));
                assert_eq!(differ.len(), bytes.iter().filter(|b| **b != 0).count());
                assert!(differ.windows(2).all(|two| two[0].0 + 1 == two[1].0));
            }
        }
    }

    /// The mark is the number's last 24 bits: two takes that follow each other never share
    /// it, and the count goes round behind 16,777,215.
    #[test]
    fn two_takes_that_follow_each_other_have_two_marks() {
        for take in [0, 1, 9, 0xFF_FFFE, 0xFF_FFFF, 0x100_0000, u64::MAX - 1] {
            assert_ne!(take_mark(take), take_mark(take + 1), "take {take}");
            assert_eq!(u64::from(take_mark(take)), take % 0x100_0000);
        }
    }

    /// A size that no frame can name is never cut: nothing encodes it.
    #[test]
    #[should_panic(expected = "a size of 2^40 bytes or more in a frame")]
    fn a_size_of_two_to_the_fortieth_is_not_encoded() {
        let _ = marked(SIZE_LIMIT, 1);
    }

    /// Nor is a mark that does not fit: it would be read as another take's.
    #[test]
    #[should_panic(expected = "a mark of more than 24 bits")]
    fn a_mark_of_twenty_five_bits_is_not_encoded() {
        let _ = marked(1, 0x100_0000);
    }

    /// The studio names the take where a frame says one, and the size without it.
    #[test]
    fn the_studio_names_the_take_of_a_stream_that_says_one() {
        for (take, named) in [(0, None), (12, Some(Json::Int(12)))] {
            for message in of_a_take(take) {
                let Json::Object(fields) = studio(&encoded(message)) else {
                    panic!("an object")
                };
                let field = |name: &str| {
                    let found = fields.iter().find(|(key, _)| key == name);
                    found.map(|(_, value)| value.clone())
                };
                assert_eq!(field("take"), named);
                let size = field("total").or_else(|| field("offset"));
                assert_eq!(size, Some(int(SIZE_LIMIT - 1)));
            }
        }
    }

    /// The studio names the word and both marks where they are set, and says nothing where
    /// they are not.
    // D-212: a re-seeded follower counts behind a fence.
    #[test]
    fn the_studio_names_the_word_and_the_marks_only_where_they_are_set() {
        let named = |message: Message| {
            let Json::Object(fields) = studio(&encoded(message)) else {
                panic!("an object")
            };
            ["settled", "refused", "reseeded"].map(|name| {
                fields
                    .iter()
                    .any(|(k, v)| k == name && *v == Json::Bool(true))
            })
        };
        assert_eq!(named(append_saying(false)), [false; 3]);
        assert_eq!(named(append_saying(true)), [true, false, false]);
        assert_eq!(named(answer(true, false, false)), [false; 3]);
        assert_eq!(named(answer(true, false, true)), [false, false, true]);
        assert_eq!(named(answer(false, true, true)), [false, true, true]);
    }

    #[test]
    fn the_studio_sees_the_kind_the_term_and_the_range() {
        let frame = Frame {
            from: ServerId(2),
            message: every_kind()
                .into_iter()
                .find(|m| matches!(m, Message::AppendEntries { .. }))
                .expect("an AppendEntries"),
        };
        let json = studio(&frame.encode());
        let Json::Object(fields) = json else {
            panic!("an object")
        };
        let get = |name: &str| {
            fields
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(get("type"), Some(Json::str("raft.append-entries")));
        assert_eq!(get("term"), Some(Json::Int(3)));
        assert_eq!(get("firstIndex"), Some(Json::Int(8)));
        assert_eq!(get("lastIndex"), Some(Json::Int(10)));
        assert_eq!(get("entries"), Some(Json::Int(3)));
        let Json::Object(fields) = studio(b"junk") else {
            panic!("an object")
        };
        assert_eq!(fields[0].1, Json::str("raft.malformed"));
    }

    #[test]
    fn the_studio_sees_a_snapshot_chunks_file_offset_and_identity() {
        let frame = Frame {
            from: ServerId(1),
            message: every_kind()
                .into_iter()
                .find(|m| matches!(m, Message::InstallSnapshot { .. }))
                .expect("an InstallSnapshot"),
        };
        let Json::Object(fields) = studio(&frame.encode()) else {
            panic!("an object")
        };
        let get = |name: &str| {
            fields
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(get("type"), Some(Json::str("raft.install-snapshot")));
        assert_eq!(get("lastIndex"), Some(Json::Int(40)));
        assert_eq!(get("lastTerm"), Some(Json::Int(2)));
        assert_eq!(get("file"), Some(Json::str("000001.sst")));
        assert_eq!(get("offset"), Some(Json::Int(4096)));
        assert_eq!(get("total"), Some(Json::Int(9000)));
        assert_eq!(get("done"), Some(Json::Bool(false)));
        let response = Frame {
            from: ServerId(2),
            message: every_kind()
                .into_iter()
                .find(|m| matches!(m, Message::InstallSnapshotResponse { .. }))
                .expect("an InstallSnapshotResponse"),
        };
        let Json::Object(fields) = studio(&response.encode()) else {
            panic!("an object")
        };
        let type_of = fields.iter().find(|(k, _)| k == "type").map(|(_, v)| v);
        assert_eq!(type_of, Some(&Json::str("raft.install-snapshot-response")));
        let status = fields.iter().find(|(k, _)| k == "status").map(|(_, v)| v);
        assert_eq!(status, Some(&Json::str("more")));
        let incarnation = fields
            .iter()
            .find(|(k, _)| k == "incarnation")
            .map(|(_, v)| v);
        assert_eq!(incarnation, Some(&Json::Int(4)));
    }

    /// The studio sees the responder's store incarnation on an AppendEntries
    /// response, so a re-seeded follower's answers can be told from its old
    /// store's (D-042).
    #[test]
    fn the_studio_sees_the_incarnation_on_an_append_response() {
        let frame = Frame {
            from: ServerId(2),
            message: every_kind()
                .into_iter()
                .find(|m| matches!(m, Message::AppendEntriesResponse { .. }))
                .expect("an AppendEntriesResponse"),
        };
        let Json::Object(fields) = studio(&frame.encode()) else {
            panic!("an object")
        };
        let get = |name: &str| {
            fields
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(get("type"), Some(Json::str("raft.append-entries-response")));
        assert_eq!(get("hint"), Some(Json::Int(5)));
        assert_eq!(get("incarnation"), Some(Json::Int(4)));
    }
}
