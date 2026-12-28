//! A queue between two tasks of one server (RAFT.md §3): the `net` task fills the
//! `raft` task's inbox, the `raft` task hands entries to the `apply` task. It is an
//! async queue with no runtime behind it, like the engine's turnstile: a consumer
//! that finds it empty parks its waker, and the next push wakes it. One consumer at a
//! time; any number of producers.
//!
//! The queue is unbounded. Bounding, with the policy of which message to drop, is
//! the inbox's business in `node.rs`, done through [`Queue::count`] and
//! [`Queue::remove_first`] before a push. A consumer that does not take the oldest says which with
//! [`Queue::pop_at`].

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

struct Inner<T> {
    items: VecDeque<T>,
    waker: Option<Waker>,
    closed: bool,
}

/// See the module documentation.
pub struct Queue<T> {
    inner: Arc<Mutex<Inner<T>>>,
}

impl<T> Clone for Queue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Queue<T> {
    /// An empty, open queue.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                items: VecDeque::new(),
                waker: None,
                closed: false,
            })),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<T>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Appends `item` and wakes the consumer.
    pub fn push(&self, item: T) {
        let waker = {
            let mut inner = self.lock();
            inner.items.push_back(item);
            inner.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// The next item, once there is one; `None` once the queue is closed and empty.
    pub fn pop(&self) -> Pop<'_, T> {
        Pop(self)
    }

    /// The item at the place that `choose` names, with that place, once there is one; `None` once
    /// the queue is closed and empty. `choose` sees what waits, the oldest first, and is asked only
    /// while something does. A place that holds nothing takes the oldest.
    // D-278: the `apply` task does what waits between two takes.
    pub fn pop_at<F>(&self, choose: F) -> PopAt<'_, T, F>
    where
        F: FnMut(&VecDeque<T>) -> usize,
    {
        PopAt {
            queue: self,
            choose,
        }
    }

    /// Closes the queue: what is in it is still delivered, then `pop` returns `None`.
    pub fn close(&self) {
        let waker = {
            let mut inner = self.lock();
            inner.closed = true;
            inner.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// How many items are queued.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().items.len()
    }

    /// Whether nothing is queued.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// How many queued items satisfy `pred`.
    pub fn count(&self, pred: impl Fn(&T) -> bool) -> usize {
        self.lock().items.iter().filter(|item| pred(item)).count()
    }

    /// Removes and returns the oldest queued item satisfying `pred`.
    pub fn remove_first(&self, pred: impl Fn(&T) -> bool) -> Option<T> {
        let mut inner = self.lock();
        let at = inner.items.iter().position(pred)?;
        inner.items.remove(at)
    }
}

/// See [`Queue::pop`].
#[must_use = "futures do nothing unless polled"]
pub struct Pop<'a, T>(&'a Queue<T>);

impl<T> Future for Pop<'_, T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut inner = self.0.lock();
        if let Some(item) = inner.items.pop_front() {
            return Poll::Ready(Some(item));
        }
        if inner.closed {
            return Poll::Ready(None);
        }
        inner.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// See [`Queue::pop_at`].
#[must_use = "futures do nothing unless polled"]
pub struct PopAt<'a, T, F> {
    queue: &'a Queue<T>,
    choose: F,
}

impl<T, F> Future for PopAt<'_, T, F>
where
    F: FnMut(&VecDeque<T>) -> usize + Unpin,
{
    type Output = Option<(usize, T)>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let queue = self.queue;
        let mut inner = queue.lock();
        if !inner.items.is_empty() {
            let named = (self.choose)(&inner.items);
            let at = if named < inner.items.len() { named } else { 0 };
            return Poll::Ready(inner.items.remove(at).map(|item| (at, item)));
        }
        if inner.closed {
            return Poll::Ready(None);
        }
        inner.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn items_come_out_in_order_and_a_closed_queue_drains_then_ends() {
        let queue: Queue<u32> = Queue::new();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(Pin::new(&mut queue.pop()).poll(&mut cx).is_pending());
        queue.push(1);
        queue.push(2);
        queue.push(3);
        assert_eq!(queue.len(), 3);
        assert_eq!(queue.count(|&x| x > 1), 2);
        assert_eq!(queue.remove_first(|&x| x > 1), Some(2));
        assert_eq!(
            Pin::new(&mut queue.pop()).poll(&mut cx),
            Poll::Ready(Some(1))
        );
        queue.close();
        assert_eq!(
            Pin::new(&mut queue.pop()).poll(&mut cx),
            Poll::Ready(Some(3))
        );
        assert_eq!(Pin::new(&mut queue.pop()).poll(&mut cx), Poll::Ready(None));
        assert!(queue.is_empty());
    }

    /// The item that is chosen comes out with its place, and the others keep their order. The
    /// choice is asked of what waits then, and never of an empty queue. A consumer that waits is
    /// woken by the next push, and a closed queue is emptied before it ends.
    // D-278
    #[test]
    fn a_chosen_item_comes_out_with_its_place_and_the_others_keep_their_order() {
        let queue: Queue<u32> = Queue::new();
        let mut cx = Context::from_waker(Waker::noop());
        let mut take = |place: usize| {
            Pin::new(&mut queue.pop_at(|items: &VecDeque<u32>| {
                assert!(!items.is_empty(), "asked of an empty queue");
                place
            }))
            .poll(&mut cx)
        };
        assert!(take(0).is_pending());
        for item in 1..=4 {
            queue.push(item);
        }
        assert_eq!(take(2), Poll::Ready(Some((2, 3))));
        assert_eq!(take(1), Poll::Ready(Some((1, 2))));
        assert_eq!(take(7), Poll::Ready(Some((0, 1))), "no such place");
        queue.close();
        assert_eq!(take(0), Poll::Ready(Some((0, 4))));
        assert_eq!(take(0), Poll::Ready(None));
    }

    /// A consumer that waits in [`Queue::pop_at`] is woken by a push, as one in [`Queue::pop`] is.
    // D-278
    #[test]
    fn a_push_wakes_a_consumer_that_chooses() {
        struct Woken(std::sync::atomic::AtomicBool);
        impl std::task::Wake for Woken {
            fn wake(self: Arc<Self>) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let queue: Queue<u32> = Queue::new();
        let woken = Arc::new(Woken(false.into()));
        let waker = Waker::from(woken.clone());
        let mut cx = Context::from_waker(&waker);
        let mut pop = queue.pop_at(|_: &VecDeque<u32>| 0);
        assert!(Pin::new(&mut pop).poll(&mut cx).is_pending());
        queue.push(7);
        assert!(woken.0.load(std::sync::atomic::Ordering::SeqCst), "asleep");
        assert_eq!(Pin::new(&mut pop).poll(&mut cx), Poll::Ready(Some((0, 7))));
    }
}
