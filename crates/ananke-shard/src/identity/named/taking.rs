//! What a member does where a new store asks for the place of a lost one ([`Kind::Take`]): S4 of
//! [`mod@crate::identity::replacing`], over the book of its socket.
//!
//! [`asked`] says yes or no, by the list on the disk and by what waits for its write. What it says yes to waits
//! there too, so no other list lands beside it. The task that writes `NODE` asks it again directly before the
//! write, since a newer list can have come, and only behind the write the node says `Here`. A crash before that
//! leaves the old list, and the next `Take` comes.
// D-323

use std::net::SocketAddr;

use ananke_env::Instant;
use bytes::Bytes;

use super::super::head::{Head, Kind, Refused, Take};
use super::super::lists::{self, Place, Places};
use super::super::replacing::{Answer, asked};
use super::super::{NodeFile, Variant};
use super::{Book, Verdict, Why, short};

/// A new store that this node takes, until `NODE` has it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Taking {
    /// Where it has asked from, with which head, and by which request last.
    at: SocketAddr,
    head: Head,
    take: Take,
    /// Its place on the list.
    place: Place,
}

impl Book {
    /// In how many ranges the node is not settled, by the last number that holds still. A question gets a number
    /// only once the others were asked behind it ([`Book::says`]), and each `Take` is a new question. What the
    /// question before it was answered with is what the new store has decided on, and this is no older.
    fn at_hand(&self, now: Instant) -> Option<u32> {
        let (ranges, rests) = self.unsettled?;
        let holds = rests.is_none_or(|rests| now < rests.until);
        holds.then_some(ranges)
    }

    /// What this node has heard of and not written yet: what others have told, and the new store that it takes.
    pub(super) fn waiting(&self) -> Places {
        let taken = self.taking.iter().map(|it| (it.head.node, it.place));
        lists::joined(&self.joined, &taken.collect())
    }

    fn asked_by(&self, it: &Taking, waiting: &Places, now: Instant) -> Answer {
        let (at, rules) = (it.at.to_string(), self.is.rules);
        let unsettled = self.at_hand(now);
        asked(
            &self.is.node,
            self.three(),
            waiting,
            unsettled,
            &at,
            &it.head,
            &it.take,
            rules,
        )
    }

    /// What the node says to the one of `it`, or `None` where the store has to be written first.
    fn answer(&self, it: &Taking, answer: &Answer, now: Instant) -> Option<(Kind, Bytes)> {
        let question = it.take.question;
        match *answer {
            Answer::Has => {
                let here = self.here(question, it.head.cluster, now);
                Some((Kind::Here, here.encode()))
            }
            Answer::Refuses(why) => Some((Kind::Refused, Refused { question, why }.encode())),
            Answer::Writes(_) => None,
        }
    }

    /// A [`Take`] has come. Its question counts as one that has come to this node, so that the number for it is there
    /// early (D-320).
    pub(super) fn takes(
        &mut self,
        at: SocketAddr,
        head: &Head,
        body: &Bytes,
        now: Instant,
    ) -> Verdict {
        let Some(take) = Take::decode(body) else {
            return Verdict::Drop(Why::NoHead);
        };
        self.comes(take.question);
        let mut it = Taking {
            at,
            head: *head,
            take,
            place: (0, head.store),
        };
        let answer = self.asked_by(&it, &self.waiting(), now);
        if let Some((kind, body)) = self.answer(&it, &answer, now) {
            return Verdict::Answer(kind, head.store, body);
        }
        if let Answer::Writes(next) = answer {
            it.place.0 = next.peers.get(&head.node).map_or(0, |peer| peer.count);
            (self.taking, self.woken) = (Some(it), true);
            if self.is.rules == Variant::TakenBeforeWritten {
                let mut here = self.here(take.question, head.cluster, now);
                let its = here.list.iter_mut().filter(|it| it.node == head.node);
                its.for_each(|its| (its.count, its.store) = (short(it.place.0), head.store));
                return Verdict::Answer(Kind::Here, head.store, here.encode());
            }
        }
        Verdict::Done
    }

    /// What `NODE` is to say now: [`Book::unwritten`], and the new store where the node still takes it.
    pub(super) fn writes(&self, now: Instant) -> Option<NodeFile> {
        let next = self.unwritten();
        let Some(it) = &self.taking else {
            return next;
        };
        let Answer::Writes(new) = self.asked_by(it, &self.joined, now) else {
            return next;
        };
        let mut next = next.unwrap_or_else(|| self.is.node.clone());
        let new = new.peers.into_iter().filter(|(id, _)| *id == it.head.node);
        next.peers.extend(new);
        Some(next)
    }

    /// The answer to the new store that this node takes, once it is decided: `Here` where `NODE` has it by now, and
    /// `Refused` where a newer list has come before the write.
    pub(super) fn decided(&mut self, now: Instant) -> Option<(SocketAddr, Kind, u64, Bytes)> {
        let it = self.taking?;
        let answer = self.asked_by(&it, &self.joined, now);
        let (kind, body) = self.answer(&it, &answer, now)?;
        self.taking = None;
        Some((it.at, kind, it.head.store, body))
    }
}
