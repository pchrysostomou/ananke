//! An answer that this node has no route for (SHARD.md §5; D-180, D-230).
//!
//! A Raft message goes to a server id: through the per-peer [`Outbox`](crate::outbox::Outbox)
//! or in a frame of the `snapshot` task, to the address that this node's configuration file, a
//! configuration of a range on this node or range 0 gives (§2, Q8; §7; D-159, D-223). A server
//! can ask this node something while the node has none of the three: the node was away while
//! the server joined the range, or it holds nothing of the range, or range 0 has no leader to
//! ask. Then the answer goes back to the transport sender of the frame that brought the
//! request, the address that `recv` gave that frame (D-015).
//!
//! [`Asked`] is the request as far as its one answer must fit it. An output that is no answer
//! to it never gets the address, so a request of this node's own cannot go this way. The
//! address goes with the answer and with nothing else: no map holds it, and no later send
//! finds it.
//!
//! **The frame says whom it is for** ([`Builder::for_one`]). A route is the address of one
//! server: a file names it so, and range 0 gives no address to two. The sender of a frame has
//! no such promise. Another server can be reached at the same address, or have it after the
//! one that asked. An answer names the server it is from and not the one it is for, and a vote
//! that a second candidate of the term took for its own would count twice. So a server drops a
//! returned frame that is not for it.
// D-180
// D-230: an answer without a route goes back to its request's sender.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use ananke_env::TraceEvent;
use ananke_raft::{Frame, Message, ServerId};
use bytes::Bytes;

use crate::frame::Builder;
use crate::range::RangeId;

/// What a request asks, as far as its answer's kind follows from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    PreVote,
    Vote,
    Append,
    Chunk,
}

/// A request that this node took off its socket, as far as its one answer must fit it.
///
/// It is not `Clone`: whoever sends the answer takes it, so that one request sends back one
/// answer.
#[derive(Debug)]
pub(crate) struct Asked {
    /// The transport sender of the frame that carried it (D-015).
    pub(crate) sender: SocketAddr,
    /// The server that the Raft frame named.
    from: ServerId,
    kind: Kind,
}

impl Asked {
    /// What `message` asks, if it is a request that is answered and came in a frame from
    /// `sender`. A message with no such sender did not come off the socket, and nothing goes
    /// back for it. A `TimeoutNow` is a request that nobody answers.
    pub(crate) fn of(
        from: ServerId,
        sender: Option<SocketAddr>,
        message: &Message,
    ) -> Option<Self> {
        let kind = match message {
            Message::PreVote { .. } => Kind::PreVote,
            Message::RequestVote { .. } => Kind::Vote,
            Message::AppendEntries { .. } | Message::SettledAppend { .. } => Kind::Append,
            Message::InstallSnapshot { .. } => Kind::Chunk,
            _ => return None,
        };
        Some(Self {
            sender: sender?,
            from,
            kind,
        })
    }

    /// Whether `message`, which leaves for `to`, answers this request: it is of the answer's
    /// kind and goes to the server that asked.
    pub(crate) fn is_answered_by(&self, to: ServerId, message: &Message) -> bool {
        let kind = match message {
            Message::PreVoteResponse { .. } => Kind::PreVote,
            Message::RequestVoteResponse { .. } => Kind::Vote,
            Message::AppendEntriesResponse { .. } => Kind::Append,
            Message::InstallSnapshotResponse { .. } => Kind::Chunk,
            _ => return false,
        };
        to == self.from && kind == self.kind
    }
}

/// Whether `message` is all of what a node with no replica of a range says to an append
/// (SHARD.md §5): not a success, the refused mark, a match of 0, a hint of 1, an echo of 0 and
/// store incarnation 0. `local`, the sender's clock, says nothing beside such an echo, and the
/// re-seeded mark says what the node lost before (D-212).
// D-180
pub(crate) fn is_a_placeholders_rejection(message: &Message) -> bool {
    matches!(
        message,
        Message::AppendEntriesResponse {
            success: false,
            match_index: 0,
            hint: 1,
            echo: 0,
            incarnation: 0,
            refused: true,
            ..
        }
    )
}

/// What the node traces as it sends `frame`, an answer about `range`, back for `to`. A
/// placeholder's rejection has an event of its own, which says what it rejected.
pub(crate) fn event(to: ServerId, range: RangeId, frame: &Frame) -> TraceEvent {
    match frame.message {
        Message::AppendEntriesResponse {
            term, prev_index, ..
        } if is_a_placeholders_rejection(&frame.message) => {
            TraceEvent::PlaceholderRefusalReturned {
                server: frame.from.0,
                leader: to.0,
                range: range.get(),
                term,
                prev_index,
            }
        }
        _ => TraceEvent::AnswerReturned {
            server: frame.from.0,
            range: range.get(),
            to: to.0,
            kind: frame.message.kind(),
        },
    }
}

/// The answers of one flush that go back, each in a frame to the sender of the request it
/// answers, with nothing but such answers beside it.
///
/// A frame is cut under the socket's cap, as the outbox's are. A server owed more than one
/// frame carries gets another in the same flush, since nothing here waits for a later one.
pub(crate) struct Returns {
    cap: usize,
    to: BTreeMap<(SocketAddr, ServerId), Vec<Builder>>,
}

impl Returns {
    /// No answer yet, for frames of at most `cap` bytes.
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            cap,
            to: BTreeMap::new(),
        }
    }

    /// Puts `frame`, an answer about `range`, in the frame that goes back to `to` at `sender`.
    /// `false` is an answer that no frame under the cap can carry, which the outbox would
    /// refuse too (D-072).
    pub(crate) fn push(
        &mut self,
        (sender, to): (SocketAddr, ServerId),
        range: RangeId,
        frame: &Frame,
    ) -> bool {
        let bytes = frame.encode();
        let frames = self.to.entry((sender, to)).or_default();
        if !frames.last().is_some_and(|frame| frame.fits(bytes.len())) {
            let next = Builder::for_one(self.cap, to);
            if !next.fits(bytes.len()) {
                return false;
            }
            frames.push(next);
        }
        let last = frames.last_mut().expect("a frame with room for it");
        last.push(range, &bytes);
        true
    }

    /// The frames so far, each with the sender it goes back to. None is left here.
    pub(crate) fn take(&mut self) -> impl Iterator<Item = (SocketAddr, Bytes)> + use<> {
        let to = std::mem::take(&mut self.to);
        to.into_iter().flat_map(|((sender, _), frames)| {
            frames
                .into_iter()
                .map(move |frame| (sender, frame.finish()))
        })
    }
}

#[cfg(test)]
mod tests {
    use ananke_raft::snapshot::{installed, waiting};

    use super::*;
    use crate::frame::{HEADER_LEN, TAG_LEN, decode};

    const ME: ServerId = ServerId(5);
    const LEADER: ServerId = ServerId(4);
    const RANGE: RangeId = RangeId(9);
    /// A returned frame's header: the server that it is for, beside the ordinary one.
    const RETURNED_LEN: usize = HEADER_LEN + 8;

    fn address(host: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, host], 7000))
    }

    /// Every message, by what it is.
    fn messages() -> [Message; 9] {
        [
            Message::PreVote {
                term: 3,
                last_index: 11,
                last_term: 2,
            },
            Message::RequestVote {
                term: 3,
                last_index: 11,
                last_term: 2,
                transfer: false,
                asker: None,
            },
            Message::AppendEntries {
                term: 3,
                prev_index: 11,
                prev_term: 2,
                entries: Vec::new(),
                commit: 11,
                sent: 70,
                settled: false,
            },
            Message::InstallSnapshot {
                term: 3,
                last_index: 11,
                last_term: 2,
                take: 0,
                open: Bytes::new(),
                file: Bytes::from_static(b"f"),
                offset: 0,
                total: 1,
                done: true,
                data: Bytes::from_static(b"d"),
            },
            Message::TimeoutNow { term: 3 },
            Message::PreVoteResponse {
                term: 3,
                granted: true,
            },
            Message::RequestVoteResponse {
                term: 3,
                granted: true,
                asker: None,
            },
            refusal(),
            installed(3, (11, 2, 0)),
        ]
    }

    /// What a placeholder answers an append of term 3 at previous index 11, as it leaves: the
    /// host has stamped its clock, and the incarnation of no store.
    fn refusal() -> Message {
        Message::AppendEntriesResponse {
            term: 3,
            success: false,
            prev_index: 11,
            match_index: 0,
            hint: 1,
            echo: 0,
            local: 90,
            incarnation: 0,
            refused: true,
            reseeded: false,
        }
    }

    fn from_me(message: Message) -> Frame {
        Frame { from: ME, message }
    }

    /// The four requests that are answered and their four answers, each with the other alone,
    /// and only to the server that asked. Nothing else is an answer: no request of this node's
    /// own, whoever it is for, gets the address. A message that came in no frame has none.
    // D-230: an answer without a route goes back to its request's sender.
    #[test]
    fn the_address_is_for_the_answer_to_its_own_request_and_for_no_request() {
        let answered = [(0, 5), (1, 6), (2, 7), (3, 8)];
        let messages = messages();
        for (asks, request) in messages.iter().enumerate() {
            let asked = Asked::of(LEADER, Some(address(4)), request);
            assert_eq!(asked.is_some(), asks < 4, "{request:?} is answered");
            assert!(Asked::of(LEADER, None, request).is_none());
            for (says, message) in messages.iter().enumerate() {
                let fits = |to| {
                    let asked = asked.as_ref();
                    asked.is_some_and(|asked| asked.is_answered_by(to, message))
                };
                assert_eq!(
                    fits(LEADER),
                    answered.contains(&(asks, says)),
                    "{request:?}, {message:?}"
                );
                assert!(!fits(ServerId(1)), "to another server");
            }
        }
        let waits = waiting(3, (11, 2, 0));
        let chunk = Asked::of(LEADER, Some(address(4)), &messages[3]);
        assert!(chunk.is_some_and(|chunk| chunk.is_answered_by(LEADER, &waits)));
    }

    /// A placeholder's rejection is traced as that, with the append that it rejects, and every
    /// other answer by its kind. With any field of the rejection changed but the clock and the
    /// re-seeded mark it is another answer.
    #[test]
    fn a_returned_answer_is_traced_by_what_it_says() {
        let rejection = TraceEvent::PlaceholderRefusalReturned {
            server: 5,
            leader: 4,
            range: 9,
            term: 3,
            prev_index: 11,
        };
        let traced = |message| event(LEADER, RANGE, &from_me(message));
        assert_eq!(traced(refusal()), rejection);
        let changed = |change: &str| {
            let mut message = refusal();
            let Message::AppendEntriesResponse {
                success,
                match_index,
                hint,
                echo,
                local,
                incarnation,
                refused,
                reseeded,
                ..
            } = &mut message
            else {
                unreachable!("a refusal is an append's response");
            };
            match change {
                "success" => *success = true,
                "a match" => *match_index = 1,
                "a hint past the first entry" => *hint = 2,
                "an echo" => *echo = 70,
                "another clock" => *local = 0,
                "a store's incarnation" => *incarnation = 1,
                "no refused mark" => *refused = false,
                "the re-seeded mark" => *reseeded = true,
                other => unreachable!("{other}"),
            }
            message
        };
        assert_eq!(traced(changed("another clock")), rejection);
        assert_eq!(traced(changed("the re-seeded mark")), rejection);
        let other = |kind| TraceEvent::AnswerReturned {
            server: 5,
            range: 9,
            to: 4,
            kind,
        };
        for change in [
            "success",
            "a match",
            "a hint past the first entry",
            "an echo",
            "a store's incarnation",
            "no refused mark",
        ] {
            let message = changed(change);
            let kind = message.kind();
            assert_eq!(traced(message), other(kind), "{change}");
        }
        for message in &messages()[5..7] {
            assert_eq!(traced(message.clone()), other(message.kind()));
        }
    }

    /// Each server gets its own frame back, with its id in it and nothing but answers to it,
    /// also where two are at one address. A server owed more than one frame carries gets the
    /// rest in another at once, cut under the cap. Nothing is left for the next flush.
    #[test]
    fn answers_go_back_in_frames_of_their_own_under_the_cap() {
        let one = from_me(refusal()).encode().len();
        let cap = RETURNED_LEN + 2 * (TAG_LEN + one);
        let mut returns = Returns::new(cap);
        for range in 1..=3 {
            assert!(returns.push((address(4), LEADER), RangeId(range), &from_me(refusal())));
        }
        let same_address = (address(4), ServerId(6));
        assert!(returns.push(same_address, RANGE, &from_me(refusal())));
        let frames: Vec<(SocketAddr, Bytes)> = returns.take().collect();
        let read: Vec<(SocketAddr, Option<ServerId>, Vec<u64>)> = frames
            .iter()
            .map(|(sender, frame)| {
                assert!(frame.len() <= cap, "a frame under the cap");
                let decoded = decode(frame).expect("a frame");
                let ranges = decoded.messages.iter().map(|message| {
                    assert_eq!(message.frame, from_me(refusal()));
                    message.range.get()
                });
                (*sender, decoded.to, ranges.collect())
            })
            .collect();
        assert_eq!(
            read,
            [
                (address(4), Some(LEADER), vec![1, 2]),
                (address(4), Some(LEADER), vec![3]),
                (address(4), Some(ServerId(6)), vec![9]),
            ]
        );
        assert_eq!(returns.take().count(), 0, "nothing is kept");
        let mut none_fits = Returns::new(cap - TAG_LEN - one - 1);
        assert!(!none_fits.push((address(4), LEADER), RANGE, &from_me(refusal())));
        assert_eq!(none_fits.take().count(), 0);
    }
}
