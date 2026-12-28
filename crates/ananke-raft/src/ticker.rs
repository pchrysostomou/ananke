//! When a server's loop steps its ticks (RAFT.md §1 and §3, D-215, D-279).
//!
//! The one-group server ([`crate::node`]) and the node of `ananke-shard` have one loop each,
//! which steps one thing after another into the cores: a tick, a message, a request, an answer
//! of the server's own tasks. A core has no clock. With its answer to an append it promises the
//! leader to vote for nobody else for one shortest election timeout, and it counts that promise
//! in ticks, from the step that took the append. So what the promise is worth in time is the
//! loop's business.
//!
//! A loop can be late. It waits for its disk, or its process does not run for a while, and
//! meanwhile ticks fall due and messages wait. If such a loop steps a waiting append before
//! those ticks, they are counted against a promise that is younger than they are, and the
//! promise ends too early by as much. The leader's lease runs from the sending of the append and
//! knows nothing of that. So **an append of its core's own term or of a later one waits until the
//! ticks that were due when the loop took it are stepped, all but one of them**.
//!
//! The loop reads its clock once for that, after the append has left the inbox
//! ([`Ticker::took_append`]). The append was sent before that reading, and at most one tick that
//! was due before it is stepped after the append. So it does not matter where in the loop the
//! process stood still. A tick that falls due while the others are stepped is younger than the
//! append and counts rightly, so it does not go first. That bounds what an append waits for,
//! also in a server whose ticks take it longer than a tick.
//!
//! One tick can stay, because the lease leaves room for it. The promise is `n` ticks, the
//! minimum election timeout. If one of them is owed it comes at once, and the last of them comes
//! more than `n - 2` ticks of time after the reading. The leader counts `n - 1` ticks of time from
//! the sending, scaled down by the drift bound, less a margin of one tick
//! ([`RaftConfig::lease_span_nanos`](crate::core::RaftConfig::lease_span_nanos)). With the
//! default values the promise lasts 80 ms by the follower's clock. That is 79.92 ms by a
//! leader's clock which is as slow against it as the bound allows, and the lease is 79.91 ms.
//!
//! Nothing else has to wait, since nothing else makes a promise that a lease counts on. An append
//! of an earlier term than its core is in makes none either. The core refuses it whatever is
//! stepped before it, since a core's term only rises. So an append waits if it is of its core's
//! own term or of a later one ([`Ticker::waits`]).
//!
//! That is worth something to a leader. Check quorum counts its window in ticks, so a leader whose
//! disk was slow would lose its office for ticks that went first, with the answers of a majority
//! in its inbox. The one-group server's loop takes one message at a time, so there only what came
//! behind an append waits with it. The append that a leader waits for is of a later term, and
//! that ends its office in any case. The node's loop takes a round, which is every message in its
//! inbox. If one append among them waits the round waits as a whole, and with it the answers for
//! the ranges that the node leads.
//!
//! **A read waits for the ticks that are due when its turn comes** (D-279). The loop serves every
//! read itself, from its engine, and that takes time. Reads come in rows: one event confirms
//! several, or one event after another confirms one. If a row went on whatever is due, no range of
//! the node would get a tick for as long. So the loop serves one read at a time. Before each it
//! reads its clock once ([`Ticker::read_waits`]) and steps the ticks that were due by then, all of
//! them, since a read has no promise that a tick could end too late. Nothing else goes between two
//! reads of a row. A tick that falls due after that reading waits for the next read's turn, so a
//! read waits for ticks that were due and never for those that come: the reads go on also in a
//! server whose ticks take it longer than a tick.
//!
//! **Before a tick ends an office for want of answers, the answers that wait count** (D-279). What
//! is said above of a leader whose loop is late is true of every such tick: the answers of a
//! majority can wait in the inbox behind it. So before the loop steps a tick, it asks the core
//! whether that tick would end its office ([`Ticker::answers_first`]). If it would, the loop gives
//! the core the answers to that office which wait ([`Ticker::answers`]), the oldest first, until
//! the tick would not end it any more or none is left. Then it steps the tick. What counts is the
//! core's own judgement: an answer of an earlier term keeps no office, nor does one of a follower
//! that is in no majority. Only answers to an office are taken before their turn, never an append,
//! so a follower's promise is counted as before. Where no office would end nothing is asked of the
//! inbox, and the loop does what it did.

use std::time::Duration;

use ananke_env::Instant;

use crate::core::{Raft, Variant, Variants};
use crate::message::Message;
use crate::types::Term;

/// The ticks of one loop: when the next one falls due, and which of them go before an append.
#[derive(Clone, Copy, Debug)]
pub struct Ticker {
    tick: Duration,
    due: Instant,
    /// What the clock read after the loop had last taken an append.
    append: Instant,
    /// What the clock read when the turn of the read that waits came, if one waits.
    // D-279: a tick that is due goes before the next read.
    read: Option<Instant>,
    /// Whether late ticks go first: not under [`Variant::LateTicksAfterMessages`].
    late_first: bool,
}

impl Ticker {
    /// The ticks of a loop that starts at `now`. The first one falls due a `tick` later.
    #[must_use]
    pub fn new(now: Instant, tick: Duration, variants: Variants) -> Self {
        Self {
            tick,
            due: now + tick,
            append: now,
            read: None,
            late_first: !variants.contains(Variant::LateTicksAfterMessages),
        }
    }

    /// When the next tick falls due, by the server's clock: what the loop sleeps until.
    #[must_use]
    pub fn due(&self) -> Instant {
        self.due
    }

    /// The loop steps the next tick. No tick is left out: the one after it falls due a tick
    /// after this one did, however late the loop is.
    pub fn step(&mut self) {
        self.due += self.tick;
    }

    /// Whether `message` waits for the ticks of a late loop at a core that is in `term`: whether
    /// it is an append of that term or of a later one. The core refuses an append of an earlier
    /// term, and promises nothing with that. By the time it comes to the message its term can have
    /// risen, and it never falls, so what does not wait is refused then too.
    #[must_use]
    pub fn waits(message: &Message, term: Term) -> bool {
        matches!(message, Message::AppendEntries { term: of, .. } if *of >= term)
    }

    /// Whether the answers that wait go before the next tick at `core`: whether that tick would
    /// end its office for want of them ([`Raft::next_tick_ends_office`]). Never under
    /// [`Variant::WaitingAnswersDoNotCount`].
    // D-279: the answers that wait count before an office ends.
    #[must_use]
    pub fn answers_first(core: &Raft) -> bool {
        let as_it_was = Variant::WaitingAnswersDoNotCount;
        !core.config().variants.contains(as_it_was) && core.next_tick_ends_office()
    }

    /// Whether `message` answers a leader's office in `term`: what goes before a tick that would
    /// end that office. An answer to an append of an earlier term does not, whatever term it names
    /// ([`Message::answers_an_earlier_term`]).
    // D-279: the answers that wait count before an office ends.
    #[must_use]
    pub fn answers(message: &Message, term: Term) -> bool {
        matches!(message, Message::AppendEntriesResponse { term: of, .. } if *of == term)
            && !message.answers_an_earlier_term()
    }

    /// The loop has taken an append that [waits](Self::waits) from its inbox, alone or with other
    /// messages, and read `now` from its clock after that. The append waits as long as
    /// [`goes_first`](Self::goes_first) says so.
    pub fn took_append(&mut self, now: Instant) {
        self.append = now;
    }

    /// A read waits to be served. Its turn comes now, if it has not come before: `now` reads the
    /// clock for it, once however many ticks go first.
    // D-279: a tick that is due goes before the next read.
    pub fn read_waits(&mut self, now: impl FnOnce() -> Instant) {
        self.read.get_or_insert_with(now);
    }

    /// The loop serves the read whose turn it was. The next one has a turn of its own.
    // D-279: a tick that is due goes before the next read.
    pub fn read_goes(&mut self) {
        self.read = None;
    }

    /// Whether the next tick goes before what the loop has to do next.
    ///
    /// Before the append that the loop took last it goes if that tick and the one after it were
    /// both due by then. Once this is false it stays so until the loop takes another append. It is
    /// always false under [`Variant::LateTicksAfterMessages`], whose loop steps what it has taken
    /// whatever it owes. Before a read that waits it goes if it was due when the read's turn came
    /// ([`read_waits`](Self::read_waits)).
    #[must_use]
    pub fn goes_first(&self) -> bool {
        let before_the_append = self.late_first && self.due + self.tick <= self.append;
        before_the_append || self.read.is_some_and(|turn| self.due <= turn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::RaftConfig;
    use crate::types::{Entry, Payload};

    const TICK: Duration = Duration::from_millis(10);

    fn at(micros: u64) -> Instant {
        Instant::ZERO + Duration::from_micros(micros)
    }

    /// How many ticks go before an append that a loop took at `now`.
    fn first(ticker: &mut Ticker, now: Instant) -> u64 {
        ticker.took_append(now);
        let mut stepped = 0;
        while ticker.goes_first() {
            ticker.step();
            stepped += 1;
        }
        stepped
    }

    /// D-279: an answer to an append of an earlier term says nothing to this office, so it keeps its
    /// place in the inbox. So does an answer of another term.
    #[test]
    fn only_an_answer_to_this_office_is_taken_before_its_turn() {
        let answer = |term, success, hint| Message::AppendEntriesResponse {
            term,
            success,
            prev_index: 7,
            match_index: 7,
            hint,
            echo: 1,
            local: 1,
            incarnation: 1,
            refused: false,
            reseeded: false,
        };
        assert!(Ticker::answers(&answer(5, true, 1), 5), "a success");
        assert!(
            Ticker::answers(&answer(5, false, 3), 5),
            "a log that does not fit"
        );
        assert!(
            !Ticker::answers(&answer(5, false, 0), 5),
            "to an append of an earlier term"
        );
        assert!(
            !Ticker::answers(&answer(4, true, 1), 5),
            "of an earlier term"
        );
    }

    /// An append does not wait in a loop that owes no tick or one. In a loop that owes more, all
    /// but the last of them go first, and every tick keeps the time at which it fell due.
    #[test]
    fn an_append_waits_for_all_ticks_that_are_due_but_one() {
        for (now, stepped, due) in [
            (0, 0, 10_000),
            (9_999, 0, 10_000),
            (10_000, 0, 10_000),
            (19_999, 0, 10_000),
            (20_000, 1, 20_000),
            (29_999, 1, 20_000),
            (30_000, 2, 30_000),
            (1_000_000, 99, 1_000_000),
        ] {
            let mut ticker = Ticker::new(at(0), TICK, Variants::correct());
            assert_eq!(ticker.due(), at(10_000));
            assert!(!ticker.goes_first(), "no append waits");
            assert_eq!(first(&mut ticker, at(now)), stepped, "at {now} us");
            assert_eq!(ticker.due(), at(due), "at {now} us");
        }
    }

    /// A tick that falls due while the late ones are stepped does not go first. So the append has
    /// its turn also if a tick takes longer to step than a tick is long.
    #[test]
    fn a_tick_that_fell_due_after_the_taking_does_not_go_first() {
        let mut ticker = Ticker::new(at(0), TICK, Variants::correct());
        ticker.took_append(at(35_000));
        let (mut now, mut stepped) = (35_000, 0);
        while ticker.goes_first() {
            ticker.step();
            stepped += 1;
            now += 24_000;
        }
        assert_eq!((stepped, now), (2, 83_000));
        assert_eq!(
            ticker.due(),
            at(30_000),
            "one that was due then is still owed"
        );
    }

    /// What goes before a tick that would end an office is an answer to that office, whether the
    /// follower took the append or not. The core says itself which of them count.
    #[test]
    fn an_answer_is_to_the_office_of_its_own_term() {
        let answer = |term, success, hint| Message::AppendEntriesResponse {
            term,
            success,
            prev_index: 3,
            match_index: 3,
            hint,
            echo: 1,
            local: 1,
            incarnation: 1,
            refused: false,
            reseeded: false,
        };
        assert!(Ticker::answers(&answer(5, true, 0), 5));
        assert!(Ticker::answers(&answer(5, false, 1), 5));
        assert!(
            !Ticker::answers(&answer(4, true, 0), 5),
            "an earlier office"
        );
        assert!(
            !Ticker::answers(&answer(6, false, 1), 5),
            "it ends this one"
        );
        assert!(
            !Ticker::answers(&answer(5, false, 0), 5),
            "to an append of an earlier term"
        );
        let granted = true;
        let vote = Message::RequestVoteResponse { term: 5, granted };
        assert!(!Ticker::answers(&vote, 5));
    }

    /// What waits is an append of the core's own term or of a later one, with an entry or without.
    /// No other message that a core takes does.
    #[test]
    fn an_append_waits_unless_the_core_is_in_a_later_term() {
        let append = |term, entries| Message::AppendEntries {
            term,
            prev_index: 3,
            prev_term: 2,
            entries,
            commit: 3,
            sent: 1,
            settled: false,
        };
        let entry = Entry {
            term: 2,
            index: 4,
            payload: Payload::Noop,
        };
        for entries in [Vec::new(), vec![entry]] {
            let waits = [4, 5, 6].map(|term| Ticker::waits(&append(term, entries.clone()), 5));
            assert_eq!(waits, [false, true, true], "{entries:?}");
        }
        let (last_index, last_term, granted) = (3, 2, true);
        for other in [
            Message::PreVote {
                term: 6,
                last_index,
                last_term,
            },
            Message::PreVoteResponse { term: 6, granted },
            Message::RequestVote {
                term: 6,
                last_index,
                last_term,
                transfer: false,
            },
            Message::RequestVoteResponse { term: 6, granted },
            Message::TimeoutNow { term: 6 },
            Message::AppendEntriesResponse {
                term: 6,
                success: true,
                prev_index: 3,
                match_index: 3,
                hint: 1,
                echo: 1,
                local: 1,
                incarnation: 1,
                refused: false,
                reseeded: false,
            },
        ] {
            assert!(!Ticker::waits(&other, 5), "{other:?}");
        }
    }

    /// Every tick that is due when a read's turn comes goes before that read, the last one too.
    /// The clock is read once for a turn. What falls due while those ticks are stepped goes before
    /// the next read, so the reads go on also if a tick takes longer to step than a tick is long.
    // D-279
    #[test]
    fn every_tick_that_is_due_goes_before_a_read_and_the_reads_go_on() {
        let mut ticker = Ticker::new(at(0), TICK, Variants::correct());
        assert!(!ticker.goes_first(), "no read waits");
        let (mut now, mut before, mut readings) = (9_999, Vec::new(), 0);
        for _ in 0..4 {
            let mut stepped = 0;
            loop {
                ticker.read_waits(|| {
                    readings += 1;
                    at(now)
                });
                if !ticker.goes_first() {
                    break;
                }
                ticker.step();
                stepped += 1;
                now += 12_000;
            }
            ticker.read_goes();
            assert!(!ticker.goes_first(), "no read waits");
            before.push(stepped);
            now += 20_001;
        }
        // The turns came at 9,999, 30,000, 86,001 and 166,002 us.
        assert_eq!((before, readings), (vec![0, 3, 5, 8], 4));
    }

    /// The loop as it was built: an append goes before every tick that is due.
    #[test]
    fn late_ticks_after_messages_lets_no_append_wait() {
        let variants = Variant::LateTicksAfterMessages.into();
        let mut ticker = Ticker::new(at(0), TICK, variants);
        assert_eq!(first(&mut ticker, at(1_000_000)), 0);
        assert_eq!(ticker.due(), at(10_000));
    }

    /// The sum that the rule rests on. A loop takes an append, reads `now`, and steps the ticks
    /// that go first and then the append. The promise ends with the `n`th tick from there,
    /// stepped at the instant it falls due, which is the earliest it can be. By then the lease
    /// that counts on the promise has ended, also if the append took no time at all and the
    /// leader's clock is as slow against the follower's as the drift bound allows. With a second
    /// tick owed it has not, if that tick was due for as little as 20 us.
    #[test]
    fn the_lease_ends_before_the_promise_does_with_one_tick_owed_and_not_with_two() {
        let config = RaftConfig::default();
        let promise = config.election_ticks.0;
        let lease = u128::from(config.lease_span_nanos());
        // From `now` to the promise's last tick, by the leader's clock.
        let by_the_leader = |ticker: &Ticker, now: Instant| {
            let mut last = *ticker;
            for _ in 1..promise {
                last.step();
            }
            let nanos = last.due().duration_since(now).as_nanos();
            nanos * 1_000_000 / u128::from(1_000_000 + config.drift_bound_ppm)
        };
        for now in (0..200_000).step_by(7).chain([19_999, 20_000, 29_999]) {
            let mut ticker = Ticker::new(at(0), TICK, Variants::correct());
            let now = at(now);
            first(&mut ticker, now);
            let promised = by_the_leader(&ticker, now);
            assert!(promised > lease, "at {now:?}: {promised} against {lease}");
        }
        let ticker = Ticker::new(at(0), TICK, Variants::correct());
        let two_owed = by_the_leader(&ticker, at(20_020));
        assert!(two_owed < lease, "{two_owed} against {lease}");
    }
}
