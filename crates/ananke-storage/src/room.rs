//! The line of those who wait until the engine has room for more work (D-331).
//!
//! A full memtable stands in memory and in the log until the flusher has made a table of it. So their
//! number has a bound ([`EngineConfig::full_memtables`](crate::EngineConfig::full_memtables)), and
//! whoever brings new work asks for room before that work gets a number
//! ([`Engine::room`](crate::Engine::room)). Who finds none stands in this line.
//!
//! Only the first in the line looks for room, and the next one looks once the first has gone on. What
//! the first one writes counts by then. So a table that was written lets in as much as it made room
//! for, and not everybody at once, and nobody is overtaken.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::Waker;

use ananke_env::Instant;

/// Those who wait, in the order in which they came.
#[derive(Debug, Default)]
pub(crate) struct Line(Mutex<State>);

#[derive(Debug, Default)]
struct State {
    /// The place that the next one gets who comes.
    next: u64,
    waiting: VecDeque<(u64, Waker)>,
    /// Since when nobody has gone on without somebody behind him who waits.
    since: Option<Instant>,
}

/// What came of a look.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Look {
    /// There is room, and nobody was there before. With the time at which the waiting began, if this
    /// ends it: nobody stands in the line any more.
    Goes(Option<Instant>),
    /// There is none yet. Whether the waiting begins with this one.
    Waits(bool),
}

impl Line {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether nobody waits.
    pub(crate) fn is_empty(&self) -> bool {
        self.lock().waiting.is_empty()
    }

    /// Looks for room for the one at `place`, which is none for one who has just come, and takes a place
    /// in the line where there is no room or somebody was there before.
    ///
    /// `room` is asked under the line's lock. Whoever makes room does so first and calls
    /// [`wake`](Self::wake) then, so no one goes to sleep on room that was made since he looked.
    pub(crate) fn look(
        &self,
        place: &mut Option<u64>,
        waker: &Waker,
        room: impl FnOnce() -> bool,
        now: impl FnOnce() -> Instant,
    ) -> Look {
        let (looked, next) = {
            let mut line = self.lock();
            let first = line.waiting.front().map(|(at, _)| *at);
            if first == *place && room() {
                if place.take().is_some() {
                    line.waiting.pop_front();
                }
                let next = line.waiting.front().map(|(_, waker)| waker.clone());
                let ended = line.since.take_if(|_| next.is_none());
                (Look::Goes(ended), next)
            } else {
                match *place {
                    Some(at) => {
                        if let Some(own) = line.waiting.iter_mut().find(|(other, _)| *other == at) {
                            own.1.clone_from(waker);
                        }
                    }
                    None => {
                        let at = line.next;
                        line.next += 1;
                        line.waiting.push_back((at, waker.clone()));
                        *place = Some(at);
                    }
                }
                let begins = line.since.is_none();
                if begins {
                    line.since = Some(now());
                }
                (Look::Waits(begins), None)
            }
        };
        if let Some(next) = next {
            next.wake();
        }
        looked
    }

    /// Takes the one at `place` out of the line, who waits no more.
    pub(crate) fn leave(&self, place: u64) {
        self.lock().waiting.retain(|(at, _)| *at != place);
        // He can have been the first, and called to a room that is still there.
        self.wake();
    }

    /// Has the first in the line look again.
    pub(crate) fn wake(&self) {
        let first = self.lock().waiting.front().map(|(_, waker)| waker.clone());
        if let Some(first) = first {
            first.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    #[derive(Default)]
    struct Called(AtomicUsize);

    impl Wake for Called {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Three who come while there is no room, each with the count of his calls.
    fn three_wait(line: &Line) -> Vec<(Option<u64>, Arc<Called>)> {
        let mut all = Vec::new();
        for n in 0..3 {
            let (mut place, called) = (None, Arc::new(Called::default()));
            let waker = Waker::from(called.clone());
            let at = || Instant::from_nanos(n);
            let looked = line.look(&mut place, &waker, || false, at);
            assert_eq!(looked, Look::Waits(n == 0), "the first one begins it");
            all.push((place, called));
        }
        all
    }

    fn calls(all: &[(Option<u64>, Arc<Called>)]) -> Vec<usize> {
        let count = |(_, called): &(_, Arc<Called>)| called.0.load(Ordering::Relaxed);
        all.iter().map(count).collect()
    }

    /// Room calls the first alone, who calls the next as he goes on, and nobody goes before his turn.
    /// The last one ends the waiting, which has lasted since the first came.
    #[test]
    fn who_waits_goes_on_in_the_order_of_coming() {
        let line = Line::default();
        let mut all = three_wait(&line);
        line.wake();
        assert_eq!(calls(&all), [1, 0, 0]);
        let later = || Instant::from_nanos(9);
        let waker = Waker::from(Arc::new(Called::default()));
        let mut new = None;
        let looked = line.look(&mut new, &waker, || true, later);
        assert_eq!(
            looked,
            Look::Waits(false),
            "one who has just come overtakes"
        );
        for n in 0..3 {
            for other in n + 1..3 {
                let place = &mut all[other].0;
                let looked = line.look(place, &waker, || true, later);
                assert_eq!(looked, Look::Waits(false), "{other} goes before {n}");
            }
            let looked = line.look(&mut all[n].0, &waker, || true, later);
            assert_eq!((looked, all[n].0), (Look::Goes(None), None));
        }
        let looked = line.look(&mut new, &waker, || true, later);
        assert_eq!(looked, Look::Goes(Some(Instant::from_nanos(0))));
        assert!(line.is_empty());
    }

    /// One who waits no more was perhaps the one that the room had called.
    #[test]
    fn who_leaves_the_line_calls_the_next() {
        let line = Line::default();
        let all = three_wait(&line);
        line.wake();
        line.leave(all[0].0.expect("a place"));
        assert_eq!(calls(&all), [1, 1, 0]);
    }
}
