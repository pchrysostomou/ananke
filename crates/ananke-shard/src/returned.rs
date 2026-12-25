//! A placeholder's rejection where the node holds no route to the leader it answers
//! (SHARD.md §5, D-180).
//!
//! A Raft message that the `raft` task sends goes to a server id, through the per-peer
//! [`Outbox`](crate::outbox::Outbox), to the address configuration names or the one range
//! 0 registered (§2, Q8; D-159). A node can be reached by a leader it holds neither for:
//! it restarted or lost its store while range 0 had no leader to answer its lookup, or it
//! is cut off from every replica of range 0. Its placeholder's rejection would then be
//! dropped, and the leader would count the silent node able to confirm reads it never can
//! (D-129). So the rejection goes back to the transport sender of the frame that carried
//! the AppendEntries, the address `recv` gave that frame (D-015).
//!
//! That path is gated on what the message says, and not on who asked for it. [`Returns`]
//! builds every frame that takes it, and holds only [`Rejection`]s. A [`Rejection`] comes
//! from [`Taken::rejection`] alone, which refuses every message but a placeholder's one
//! answer to the append it is about. So an acknowledgement, a vote and a chunk answer
//! never go this way, whatever built them: a leader would count as able a replica it
//! cannot hear from.
//!
//! [`Returns`] is one round's. Nothing in it is kept or sent again, and nothing is learned
//! from it: the address is read once, off the frame being answered.
// D-180

use std::collections::BTreeMap;
use std::net::SocketAddr;

use ananke_env::TraceEvent;
use ananke_raft::{Frame, Index, Message, ServerId, Term};
use bytes::Bytes;

use crate::frame::Builder;
use crate::range::RangeId;

/// An AppendEntries this node took off its socket, as far as its one rejection must match
/// it.
///
/// It is not `Clone`, and [`rejection`](Self::rejection) consumes it, so that one append
/// sends back one rejection.
#[derive(Debug)]
pub(crate) struct Taken {
    /// The transport sender of the frame that carried it (D-015).
    sender: SocketAddr,
    /// The leader the Raft frame named.
    leader: ServerId,
    range: RangeId,
    term: Term,
    prev_index: Index,
}

impl Taken {
    /// What `message` asks, if it is an AppendEntries and came in a frame from `sender`.
    /// A message with no such sender did not come off the socket in this round, and
    /// draws nothing that could go back.
    pub(crate) fn append(
        range: RangeId,
        leader: ServerId,
        sender: Option<SocketAddr>,
        message: &Message,
    ) -> Option<Self> {
        let Message::AppendEntries {
            term, prev_index, ..
        } = *message
        else {
            return None;
        };
        Some(Self {
            sender: sender?,
            leader,
            range,
            term,
            prev_index,
        })
    }

    /// `frame`, which leaves for `to`, as this append's rejection; `None` if it is
    /// anything else.
    ///
    /// It is one only if it is addressed to the leader that sent the append, repeats the
    /// append's term and previous index, and says all of what a node with no replica says
    /// (SHARD.md §5): not a success, the refused mark, a match of 0, a hint of 1, an echo
    /// of 0 and store incarnation 0. Read it as it leaves, stamped: a node whose store
    /// for the range opened meanwhile stamps that store's incarnation, and is no
    /// placeholder's any more. `local`, the sender's clock, is stamped too and says
    /// nothing: a leader reads it only beside an echo. The re-seeded mark may be there or
    /// not: it says what the node lost before, and a node that lost an engine is the one
    /// that most needs this way back (D-212).
    pub(crate) fn rejection(self, to: ServerId, frame: &Frame) -> Option<Rejection> {
        let Message::AppendEntriesResponse {
            term,
            success: false,
            prev_index,
            match_index: 0,
            hint: 1,
            echo: 0,
            local: _,
            incarnation: 0,
            refused: true,
            reseeded: _,
        } = frame.message
        else {
            return None;
        };
        (to == self.leader && term == self.term && prev_index == self.prev_index).then(|| {
            Rejection {
                of: self,
                from: frame.from,
                bytes: frame.encode(),
            }
        })
    }
}

/// One placeholder's rejection of one append, encoded as it leaves.
/// [`Taken::rejection`] is the only thing that makes one.
#[derive(Debug)]
pub(crate) struct Rejection {
    of: Taken,
    from: ServerId,
    bytes: Bytes,
}

impl Rejection {
    /// What the node traces as it sends it back.
    pub(crate) fn event(&self) -> TraceEvent {
        TraceEvent::PlaceholderRefusalReturned {
            server: self.from.0,
            leader: self.of.leader.0,
            range: self.of.range.get(),
            term: self.of.term,
            prev_index: self.of.prev_index,
        }
    }
}

/// One round's rejections, each in a frame to the sender of the append it answers, with
/// nothing but such rejections beside it.
///
/// A frame is cut under the socket's cap, as the outbox's are. A sender owed more than one
/// frame carries gets another in the same round, since nothing here waits for a later one.
pub(crate) struct Returns {
    cap: usize,
    to: BTreeMap<SocketAddr, Vec<Builder>>,
}

impl Returns {
    /// No rejection yet, for frames of at most `cap` bytes.
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            cap,
            to: BTreeMap::new(),
        }
    }

    /// Puts `rejection` in its sender's frame. `false` is a rejection no frame under the
    /// cap can carry, which the outbox would refuse too (D-072).
    pub(crate) fn push(&mut self, rejection: &Rejection) -> bool {
        let len = rejection.bytes.len();
        let frames = self.to.entry(rejection.of.sender).or_default();
        if !frames.last().is_some_and(|frame| frame.fits(len)) {
            let next = Builder::new(self.cap);
            if !next.fits(len) {
                return false;
            }
            frames.push(next);
        }
        let frame = frames.last_mut().expect("a frame with room for it");
        frame.push(rejection.of.range, &rejection.bytes);
        true
    }

    /// The round's frames, each with the sender it goes back to.
    pub(crate) fn frames(self) -> impl Iterator<Item = (SocketAddr, Bytes)> {
        self.to.into_iter().flat_map(|(sender, frames)| {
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

    fn address(host: u8) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, host], 7000))
    }

    /// The append every rejection here is about, unless a check says otherwise.
    fn append() -> Message {
        Message::AppendEntries {
            term: 3,
            prev_index: 11,
            prev_term: 2,
            entries: Vec::new(),
            commit: 11,
            sent: 70,
            settled: false,
        }
    }

    fn taken() -> Taken {
        Taken::append(RANGE, LEADER, Some(address(4)), &append()).expect("an append off the wire")
    }

    /// What a placeholder answers [`append`], as it leaves: the host has stamped its clock,
    /// and the incarnation of no store.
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

    fn rejection(range: RangeId, sender: SocketAddr) -> Rejection {
        Taken::append(range, LEADER, Some(sender), &append())
            .and_then(|append| append.rejection(LEADER, &from_me(refusal())))
            .expect("a placeholder's rejection of its append")
    }

    /// The gate is on what the message says (D-180). A placeholder's rejection of the
    /// append passes it. The same message with any one field changed does not, but for two:
    /// `local`, the sender's clock, which says nothing without an echo, and the re-seeded
    /// mark, which speaks of what the node lost. Nor does it pass when it goes to another
    /// server than the append's.
    #[test]
    fn only_a_placeholders_rejection_of_the_append_it_answers_may_go_back() {
        let passes = |to, message| taken().rejection(to, &from_me(message)).is_some();
        assert!(passes(LEADER, refusal()));
        assert!(!passes(ServerId(1), refusal()), "to another server");

        let changed = |change: &str| {
            let mut message = refusal();
            let Message::AppendEntriesResponse {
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
            } = &mut message
            else {
                unreachable!("a refusal is an append's response");
            };
            match change {
                "a higher term" => *term += 1,
                "a lower term" => *term -= 1,
                "success" => *success = true,
                "a higher previous index" => *prev_index += 1,
                "a lower previous index" => *prev_index -= 1,
                "a match" => *match_index = 1,
                "a hint past the first entry" => *hint = 2,
                "no hint" => *hint = 0,
                "an echo" => *echo = 70,
                "another clock" => *local = 0,
                "a store's incarnation" => *incarnation = 1,
                "no refused mark" => *refused = false,
                "the re-seeded mark" => *reseeded = true,
                other => unreachable!("{other}"),
            }
            message
        };
        assert!(passes(LEADER, changed("another clock")));
        // D-212: a placeholder on a node that a re-seed rebuilt says so, and goes back too.
        assert!(passes(LEADER, changed("the re-seeded mark")));
        for change in [
            "a higher term",
            "a lower term",
            "success",
            "a higher previous index",
            "a lower previous index",
            "a match",
            "a hint past the first entry",
            "no hint",
            "an echo",
            "a store's incarnation",
            "no refused mark",
        ] {
            assert!(!passes(LEADER, changed(change)), "{change}");
        }
    }

    /// No other message goes back, whatever a placeholder sends it for: not a grant, not a
    /// chunk's answer and not an acknowledgement as a replica would send it.
    #[test]
    fn no_other_message_may_go_back() {
        for message in [
            append(),
            Message::RequestVoteResponse {
                term: 3,
                granted: true,
            },
            Message::PreVoteResponse {
                term: 3,
                granted: true,
            },
            installed(3, (11, 2, 0, 0)),
            waiting(3, (11, 2, 0, 0)),
            Message::AppendEntriesResponse {
                term: 3,
                success: true,
                prev_index: 11,
                match_index: 11,
                hint: 12,
                echo: 70,
                local: 90,
                incarnation: 0,
                refused: false,
                reseeded: false,
            },
        ] {
            let frame = from_me(message);
            assert!(taken().rejection(LEADER, &frame).is_none(), "{frame:?}");
        }
    }

    /// Only an AppendEntries off the wire draws a rejection that may go back.
    #[test]
    fn only_an_append_with_a_transport_sender_draws_one() {
        assert!(
            Taken::append(RANGE, LEADER, None, &append()).is_none(),
            "no frame brought it in this round"
        );
        for message in [
            refusal(),
            Message::RequestVote {
                term: 3,
                last_index: 11,
                last_term: 2,
                transfer: false,
            },
            waiting(3, (11, 2, 0, 0)),
        ] {
            let taken = Taken::append(RANGE, LEADER, Some(address(4)), &message);
            assert!(taken.is_none(), "{message:?}");
        }
    }

    /// What is traced says which append was answered, and by whom.
    #[test]
    fn a_rejection_is_traced_with_the_append_it_answers() {
        assert_eq!(
            rejection(RANGE, address(4)).event(),
            TraceEvent::PlaceholderRefusalReturned {
                server: 5,
                leader: 4,
                range: 9,
                term: 3,
                prev_index: 11,
            }
        );
    }

    /// What each frame carries, by the sender it goes back to.
    fn carried(returns: Returns) -> Vec<(SocketAddr, Vec<RangeId>)> {
        returns
            .frames()
            .map(|(sender, frame)| {
                let decoded = decode(&frame).expect("a frame this module built decodes");
                assert_eq!(decoded.malformed, 0);
                for tagged in &decoded.messages {
                    assert_eq!(tagged.frame, from_me(refusal()));
                }
                let ranges = decoded.messages.iter().map(|tagged| tagged.range).collect();
                (sender, ranges)
            })
            .collect()
    }

    /// One frame to a sender, whichever ranges it carried appends of, and one sender's
    /// rejections never beside another's.
    #[test]
    fn each_sender_gets_one_frame_of_its_own_rejections() {
        let mut returns = Returns::new(4096);
        for (range, host) in [(7, 4), (8, 1), (9, 4)] {
            assert!(returns.push(&rejection(RangeId(range), address(host))));
        }
        assert_eq!(
            carried(returns),
            [
                (address(1), vec![RangeId(8)]),
                (address(4), vec![RangeId(7), RangeId(9)]),
            ]
        );
        assert!(carried(Returns::new(4096)).is_empty(), "nothing to answer");
    }

    /// A round owes a sender more rejections than a frame carries: the rest leave in
    /// frames of their own in the same round, since nothing here waits for a later one.
    /// Where the cap admits no rejection at all, none is sent and the caller is told.
    #[test]
    fn a_full_frame_is_followed_by_another_in_the_same_round() {
        let one = TAG_LEN + from_me(refusal()).encode().len();
        let mut returns = Returns::new(HEADER_LEN + 2 * one);
        for range in 1..=5 {
            assert!(returns.push(&rejection(RangeId(range), address(4))));
        }
        let ranges = |ids: &[u64]| ids.iter().copied().map(RangeId).collect::<Vec<_>>();
        assert_eq!(
            carried(returns),
            [
                (address(4), ranges(&[1, 2])),
                (address(4), ranges(&[3, 4])),
                (address(4), ranges(&[5])),
            ]
        );

        let mut returns = Returns::new(HEADER_LEN + one - 1);
        assert!(!returns.push(&rejection(RANGE, address(4))));
        assert!(carried(returns).is_empty());
    }
}
