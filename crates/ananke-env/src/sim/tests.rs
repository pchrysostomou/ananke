//! Simulator unit tests. Scenario-level determinism is covered in `tests/sim_env.rs`.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;

use moirae_sched::Policy;

use super::*;
use crate::{
    Clock, DirEntryOp, DropReason, File, FileSystem, MessageId, Network, OpenOptions, Rng, Socket,
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// Yields to the scheduler once.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            Poll::Ready(())
        } else {
            self.0 = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }
}

type Log<T> = Arc<Mutex<Vec<T>>>;

fn log<T>() -> Log<T> {
    Arc::new(Mutex::new(Vec::new()))
}

fn addr(port: u16) -> std::net::SocketAddr {
    std::net::SocketAddr::from(([10, 0, 0, 1], port))
}

fn events(sim: &Sim) -> Vec<TraceEvent> {
    sim.trace().into_iter().map(|r| r.event).collect()
}

#[test]
fn timers_advance_virtual_time_in_order() {
    let mut sim = Sim::new(SimConfig::new(1));
    let n = sim.add_node();
    let env = sim.env(n);
    let fired: Log<(u64, Instant)> = log();
    for (i, delay) in [30u64, 10, 20].into_iter().enumerate() {
        let (env, fired) = (env.clone(), fired.clone());
        env.clone().spawn("timer", async move {
            env.clock().sleep(ms(delay)).await;
            fired.lock().unwrap().push((i as u64, env.clock().now()));
        });
    }
    sim.run_until(Instant::from_nanos(1_000_000_000));
    let fired = fired.lock().unwrap().clone();
    assert_eq!(
        fired,
        vec![
            (1, Instant::from_nanos(10_000_000)),
            (2, Instant::from_nanos(20_000_000)),
            (0, Instant::from_nanos(30_000_000))
        ]
    );
    assert_eq!(
        sim.now(),
        Instant::from_nanos(1_000_000_000),
        "run_until lands exactly on the deadline"
    );
    assert!(events(&sim).contains(&TraceEvent::TimeAdvanced {
        to: Instant::from_nanos(10_000_000)
    }));
}

#[test]
fn sleep_honours_the_clock_contract_under_skew_and_drift() {
    for (skew, drift) in [
        (0, 0),
        (-5_000_000, 0),
        (7_000_000, 0),
        (0, 500),
        (0, -500),
        (-3_000_000, 250_000),
        (3_000_000, -250_000),
    ] {
        let mut sim = Sim::new(SimConfig::new(7));
        let n = sim.add_node_with_clock(skew, drift);
        let env = sim.env(n);
        let checked: Log<bool> = log();
        let c = checked.clone();
        env.clone().spawn("sleeper", async move {
            for delay in [1u64, 7, 33, 1000] {
                let before = env.clock().now();
                env.clock().sleep(Duration::from_micros(delay)).await;
                let after = env.clock().now();
                assert!(
                    after >= before + Duration::from_micros(delay),
                    "skew {skew} drift {drift}: {after:?} < {before:?} + {delay}us"
                );
                // Sleeping until the past resolves at once.
                env.clock().sleep_until(before).await;
                assert_eq!(env.clock().now(), after);
            }
            c.lock().unwrap().push(true);
        });
        sim.run_until(Instant::from_nanos(1_000_000_000));
        assert_eq!(
            checked.lock().unwrap().len(),
            1,
            "skew {skew} drift {drift}: task did not finish"
        );
    }
}

#[test]
fn skewed_clocks_disagree_with_global_time() {
    let mut sim = Sim::new(SimConfig::new(3));
    let ahead = sim.add_node_with_clock(5_000_000, 0);
    let fast = sim.add_node_with_clock(0, 100_000);
    sim.run_until(Instant::from_nanos(100_000_000));
    assert_eq!(
        sim.env(ahead).clock().now(),
        Instant::from_nanos(105_000_000)
    );
    assert_eq!(
        sim.env(fast).clock().now(),
        Instant::from_nanos(110_000_000)
    );
    assert_eq!(
        sim.env(ahead).clock().wall() - sim.env(fast).clock().wall(),
        Duration::ZERO
    );
    assert_eq!(
        sim.env(fast).clock().wall() - sim.env(ahead).clock().wall(),
        ms(5)
    );
}

#[test]
fn scheduler_records_every_poll_and_interleaves_deterministically() {
    let order_for = |seed: u64| {
        let mut sim = Sim::new(SimConfig::new(seed));
        let n = sim.add_node();
        let env = sim.env(n);
        let order: Log<&'static str> = log();
        for name in ["a", "b"] {
            let order = order.clone();
            env.spawn(name, async move {
                for _ in 0..5 {
                    order.lock().unwrap().push(name);
                    YieldOnce(false).await;
                }
            });
        }
        sim.run_until(Instant::ZERO);
        let polls = events(&sim)
            .iter()
            .filter(|e| matches!(e, TraceEvent::TaskPolled { .. }))
            .count();
        assert_eq!(
            polls, 12,
            "each task is polled six times: five yields plus completion"
        );
        assert_eq!(
            events(&sim)
                .iter()
                .filter(|e| matches!(e, TraceEvent::TaskCompleted { .. }))
                .count(),
            2
        );
        let order = order.lock().unwrap().clone();
        assert_eq!(order.len(), 10);
        order
    };
    assert_eq!(order_for(11), order_for(11));
    let distinct = (0..20)
        .map(order_for)
        .collect::<std::collections::BTreeSet<_>>();
    assert!(
        distinct.len() > 1,
        "random scheduling should produce more than one interleaving over 20 seeds"
    );
}

#[test]
fn abort_drops_a_task_without_a_completion_event() {
    let mut sim = Sim::new(SimConfig::new(1));
    let n = sim.add_node();
    let env = sim.env(n);
    let ran: Log<()> = log();
    let r = ran.clone();
    let e = env.clone();
    let handle = env.spawn("victim", async move {
        e.clock().sleep(ms(10)).await;
        r.lock().unwrap().push(());
    });
    sim.run_until(Instant::from_nanos(1_000_000));
    handle.abort();
    sim.run_until(Instant::from_nanos(100_000_000));
    assert!(ran.lock().unwrap().is_empty());
    assert!(
        !events(&sim)
            .iter()
            .any(|e| matches!(e, TraceEvent::TaskCompleted { .. }))
    );
}

/// A message arrives its drawn delay after its last byte is written: two bytes at the
/// default gigabit take 16 nanoseconds (D-056).
#[test]
fn messages_are_delivered_after_the_configured_delay() {
    let mut config = SimConfig::new(5);
    config.net.delay_min = ms(5);
    config.net.delay_max = ms(5);
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let got: Log<(std::net::SocketAddr, Bytes, Instant)> = log();
    let g = got.clone();
    let env_b = sim.env(b);
    env_b.clone().spawn("receiver", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        let (from, msg) = sock.recv().await.unwrap();
        g.lock().unwrap().push((from, msg, env_b.clock().now()));
    });
    let env_a = sim.env(a);
    env_a.clone().spawn("sender", async move {
        let sock = env_a.net().bind(addr(1)).await.unwrap();
        sock.send(addr(2), Bytes::from_static(b"hi")).await.unwrap();
    });
    sim.run_until(Instant::from_nanos(1_000_000_000));
    let got = got.lock().unwrap().clone();
    assert_eq!(
        got,
        vec![(
            addr(1),
            Bytes::from_static(b"hi"),
            Instant::from_nanos(5_000_016)
        )]
    );
    let ev = events(&sim);
    let sent = ev.iter().find_map(|e| match e {
        TraceEvent::MessageSent {
            id,
            from,
            to,
            payload,
        } if *from == addr(1) && *to == addr(2) && payload.bytes()[..] == b"hi"[..] => Some(*id),
        _ => None,
    });
    let sent = sent.expect("a MessageSent for the ping");
    assert!(ev.iter().any(|e| matches!(e, TraceEvent::MessageDelivered { id, from, to, len: 2, .. } if *id == sent && *from == addr(1) && *to == addr(2))));
}

/// A link that writes 1 000 bytes a second, a one-millisecond delay, duplication at
/// `p_duplicate`, and a receiver on port 2 that logs each message's first byte, its
/// sender's port and when it arrived.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
fn slow_link(seed: u64, queue: usize, p_duplicate: f64) -> (Sim, NodeId, Log<(u8, u16, Instant)>) {
    let mut config = SimConfig::new(seed);
    config.net.delay_min = ms(1);
    config.net.delay_max = ms(1);
    config.net.p_duplicate = p_duplicate;
    config.net.link_bytes_per_sec = 1_000;
    config.net.send_queue_len = queue;
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let got: Log<(u8, u16, Instant)> = log();
    let g = got.clone();
    let env_b = sim.env(b);
    env_b.clone().spawn("receiver", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        loop {
            let (from, msg) = sock.recv().await.unwrap();
            g.lock()
                .unwrap()
                .push((msg[0], from.port(), env_b.clock().now()));
        }
    });
    (sim, a, got)
}

/// From `node` on port `port`, one 100-byte frame to port 2 per tag of each burst,
/// tags `first..end`, the bursts `gap` apart, each burst's frames sent at one instant;
/// the socket, and so its queue, stays bound.
fn bursts(sim: &Sim, node: NodeId, port: u16, gap: Duration, bursts: &[(u8, u8)]) {
    let env = sim.env(node);
    let bursts = bursts.to_vec();
    env.clone().spawn("bursts", async move {
        let sock = env.net().bind(addr(port)).await.unwrap();
        for (first, end) in bursts {
            for tag in first..end {
                sock.send(addr(2), Bytes::from(vec![tag; 100]))
                    .await
                    .unwrap();
            }
            env.clock().sleep(gap).await;
        }
        env.clock().sleep(ms(10_000)).await;
    });
}

/// A receiver on `port` of `node` that logs each message's first byte, its sender's
/// port and when it arrived into `got`, as [`slow_link`]'s does.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
fn receiver(sim: &Sim, node: NodeId, port: u16, got: &Log<(u8, u16, Instant)>) {
    let env = sim.env(node);
    let g = got.clone();
    env.clone().spawn("receiver", async move {
        let sock = env.net().bind(addr(port)).await.unwrap();
        loop {
            let (from, msg) = sock.recv().await.unwrap();
            g.lock()
                .unwrap()
                .push((msg[0], from.port(), env.clock().now()));
        }
    });
}

/// From `node` on port `port`, one `len`-byte frame per `(destination port, tag)` of
/// `frames`, all sent at one instant; the socket, and so its queues, stay bound.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
fn send_frames(sim: &Sim, node: NodeId, port: u16, len: usize, frames: &[(u16, u8)]) {
    let env = sim.env(node);
    let frames = frames.to_vec();
    env.clone().spawn("frames", async move {
        let sock = env.net().bind(addr(port)).await.unwrap();
        for (to, tag) in frames {
            sock.send(addr(to), Bytes::from(vec![tag; len]))
                .await
                .unwrap();
        }
        env.clock().sleep(ms(10_000)).await;
    });
}

fn at_ms(millis: u64) -> Instant {
    Instant::from_nanos(millis * 1_000_000)
}

/// `at_ms(millis)` plus `nanos`.
fn at_ms_ns(millis: u64, nanos: u64) -> Instant {
    Instant::from_nanos(millis * 1_000_000 + nanos)
}

/// The received log, in arrival order with ties by tag.
fn arrivals(got: &Log<(u8, u16, Instant)>) -> Vec<(u8, u16, Instant)> {
    let mut got = got.lock().unwrap().clone();
    got.sort_by_key(|&(tag, _, at)| (at, tag));
    got
}

/// Every id a `QueueFull` drop was traced for, in trace order.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
fn queue_full_drops(sim: &Sim) -> Vec<MessageId> {
    events(sim)
        .iter()
        .filter_map(|e| match e {
            TraceEvent::MessageDropped {
                id,
                reason: DropReason::QueueFull,
                ..
            } => Some(*id),
            _ => None,
        })
        .collect()
}

/// Every id the trace delivered, in trace order.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
fn delivered(sim: &Sim) -> Vec<MessageId> {
    events(sim)
        .iter()
        .filter_map(|e| match e {
            TraceEvent::MessageDelivered { id, .. } => Some(*id),
            _ => None,
        })
        .collect()
}

/// D-015's queue in the simulator (D-056): a sending socket writes one frame at a time
/// to a destination at the link's rate, so a frame sent behind others waits for them,
/// and its delay starts when its own last byte is written. The queue belongs to the
/// socket and the destination: another socket of the same node is not held behind
/// it. And a queue that has drained holds nothing back: a frame sent after it is
/// written from the instant it is sent.
#[test]
fn a_frame_waits_only_for_the_frames_ahead_of_it_on_its_sockets_link() {
    let (mut sim, a, got) = slow_link(21, 1024, 0.0);
    bursts(&sim, a, 1, ms(500), &[(0, 3), (9, 10)]);
    bursts(&sim, a, 3, ms(500), &[(7, 8)]);
    sim.run_until(Instant::from_nanos(2_000_000_000));
    assert_eq!(
        arrivals(&got),
        vec![
            (0, 1, at_ms(101)),
            (7, 3, at_ms(101)),
            (1, 1, at_ms(201)),
            (2, 1, at_ms(301)),
            (9, 1, at_ms(601)),
        ]
    );
    assert!(!events(&sim).iter().any(|e| matches!(
        e,
        TraceEvent::MessageDropped {
            reason: DropReason::QueueFull,
            ..
        }
    )));
}

/// The bound (D-015, D-056): with two frames allowed to wait behind the one being
/// written, each frame sent into a full queue drops the oldest waiting frame, traced
/// `MessageDropped` with `QueueFull` on the sender's node under the dropped frame's
/// id, and the frames behind it move up, so the survivors leave as a queue that never
/// held the dropped ones would send them. The frame being written is never dropped,
/// nor the newest: a queue that dropped the newest frame instead would deliver tags 1
/// and 2 here, and one that counted the frame being written against the bound would
/// drop tag 4 as well. A duplicate of a dropped frame is cancelled with it.
///
/// The drop's place in the trace is the clause's too, and is asserted as the ordered
/// `(kind, id)` sequence: each `QueueFull` record sits *after* the `MessageSent` of the
/// frame whose admission displaced it, as `RealEnv` emits them (D-056). Tracing it
/// before that send pairs the drop with the previous send instead, and no verdict,
/// arrival or filtered list of dropped ids would say so.
#[test]
fn a_full_queue_drops_its_oldest_waiting_frame_and_the_frames_behind_it_move_up() {
    for (p_duplicate, copies) in [(0.0, 1), (1.0, 2)] {
        let (mut sim, a, got) = slow_link(22, 2, p_duplicate);
        bursts(&sim, a, 1, ms(500), &[(0, 6)]);
        sim.run_until(Instant::from_nanos(1_000_000_000));
        let expected: Vec<(u8, u16, Instant)> = [(0, at_ms(101)), (4, at_ms(201)), (5, at_ms(301))]
            .into_iter()
            .flat_map(|(tag, when)| std::iter::repeat_n((tag, 1, when), copies))
            .collect();
        assert_eq!(arrivals(&got), expected, "p_duplicate {p_duplicate}");
        let dropped: Vec<(MessageId, Option<NodeId>)> = sim
            .trace()
            .iter()
            .filter_map(|r| match r.event {
                TraceEvent::MessageDropped {
                    id,
                    from,
                    to,
                    reason: DropReason::QueueFull,
                } if from == addr(1) && to == addr(2) => Some((id, r.node)),
                _ => None,
            })
            .collect();
        assert_eq!(
            dropped,
            [1, 2, 3].map(|id| (MessageId::new(id), Some(a))),
            "p_duplicate {p_duplicate}"
        );
        let order: Vec<(&str, u64)> = sim
            .trace()
            .iter()
            .filter_map(|r| match r.event {
                TraceEvent::MessageSent { id, from, to, .. }
                    if from == addr(1) && to == addr(2) =>
                {
                    Some(("sent", id.get()))
                }
                TraceEvent::MessageDropped {
                    id,
                    from,
                    to,
                    reason: DropReason::QueueFull,
                } if from == addr(1) && to == addr(2) => Some(("dropped", id.get())),
                _ => None,
            })
            .collect();
        assert_eq!(
            order,
            vec![
                ("sent", 0),
                ("sent", 1),
                ("sent", 2),
                ("sent", 3),
                ("dropped", 1),
                ("sent", 4),
                ("dropped", 2),
                ("sent", 5),
                ("dropped", 3),
            ],
            "p_duplicate {p_duplicate}"
        );
    }
}

/// The bound counts the frames a queue still holds, not the frames it has ever held
/// (D-056): a frame whose last byte is written has left the queue, so a burst sent
/// after the link has drained finds an empty queue and drops nothing. A queue that
/// kept its written frames would count the first burst against the second's bound,
/// evict frames it had already delivered — tracing `QueueFull` for ids the trace also
/// delivers — and drop a frame of the new burst instead: tag 3 would be lost and tags
/// 4 and 5 would arrive 200 ms early. Nothing else in the tree reaches the drop path
/// through the default bound, so this is where the eviction is held.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
#[test]
fn a_written_frame_leaves_the_queue_so_the_bound_counts_what_is_outstanding() {
    let (mut sim, a, got) = slow_link(28, 2, 0.0);
    bursts(&sim, a, 1, ms(500), &[(0, 3), (3, 6)]);
    sim.run_until(Instant::from_nanos(2_000_000_000));
    assert_eq!(
        arrivals(&got),
        vec![
            (0, 1, at_ms(101)),
            (1, 1, at_ms(201)),
            (2, 1, at_ms(301)),
            (3, 1, at_ms(601)),
            (4, 1, at_ms(701)),
            (5, 1, at_ms(801)),
        ]
    );
    assert!(
        queue_full_drops(&sim).is_empty(),
        "a queue the link drained between the bursts dropped a frame"
    );
    let delivered = delivered(&sim);
    assert!(
        !queue_full_drops(&sim)
            .iter()
            .any(|id| delivered.contains(id)),
        "a frame was dropped for a full queue and delivered too"
    );
}

/// The eviction's boundary (D-056): a frame whose last byte is written *at this
/// instant* has left the queue and holds no slot against the bound, so a frame sent
/// at exactly that instant is admitted behind an empty queue. Testing `written < now`
/// instead would keep it, and with one slot the frame behind would be dropped: tag 1
/// would be lost and tag 2 would arrive at 201 ms. A discrete-event simulator makes
/// exact-instant coincidences common — 13 % of the raft sweep's sends on seed 42 share
/// an instant with the previous send on their link — so the boundary is asserted.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
#[test]
fn a_frame_written_at_this_instant_has_already_left_the_queue() {
    let (mut sim, a, got) = slow_link(29, 1, 0.0);
    bursts(&sim, a, 1, ms(100), &[(0, 1), (1, 3)]);
    sim.run_until(Instant::from_nanos(1_000_000_000));
    assert_eq!(
        arrivals(&got),
        vec![(0, 1, at_ms(101)), (1, 1, at_ms(201)), (2, 1, at_ms(301)),]
    );
    assert!(
        queue_full_drops(&sim).is_empty(),
        "the frame written at the instant of the next send held a slot against the bound"
    );
}

/// The queue belongs to a (sending socket, destination) pair, not to the socket
/// (D-056): a burst to one destination does not hold back a frame to another. One
/// socket sends three 100-byte frames to port 2 and one to port 4 at one instant; a
/// queue shared by the socket's destinations would write the fourth behind the three
/// and deliver it at 401 ms instead of 101 ms. Only eight pinned raft seeds notice that
/// today, and they notice it as a moved schedule — a failure whose documented answer is
/// to re-audit and re-pin — so the model's own rule is asserted here.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
#[test]
fn a_frame_waits_only_behind_the_frames_to_its_own_destination() {
    let mut config = SimConfig::new(23);
    config.net.delay_min = ms(1);
    config.net.delay_max = ms(1);
    config.net.link_bytes_per_sec = 1_000;
    let mut sim = Sim::new(config);
    let (a, b, c) = (sim.add_node(), sim.add_node(), sim.add_node());
    let got: Log<(u8, u16, Instant)> = log();
    receiver(&sim, b, 2, &got);
    receiver(&sim, c, 4, &got);
    send_frames(&sim, a, 1, 100, &[(2, 0), (2, 1), (2, 2), (4, 3)]);
    sim.run_until(Instant::from_nanos(1_000_000_000));
    assert_eq!(
        arrivals(&got),
        vec![
            (0, 1, at_ms(101)),
            (3, 1, at_ms(101)),
            (1, 1, at_ms(201)),
            (2, 1, at_ms(301)),
        ]
    );
}

/// Every byte takes time (D-056): a write time is rounded *up* to the nanosecond, so a
/// frame the link would write in less than a nanosecond still takes one and still holds
/// the queue. Rounding down would cost nothing on the two rates the suite configures —
/// a gigabit and `slow_link`'s thousand bytes a second both divide exactly, so no seed
/// at any tier could see it — and would silently undo the whole model on any link
/// faster than a byte a nanosecond: every frame written at the instant it is sent, the
/// queue drained on every admit, and the bound unreachable. Here six one-byte frames go
/// into a queue of two: three are dropped, and under a write time of zero all six would
/// arrive together at 1 ms.
// PROPOSED(D-056): SimEnv's bounded, drop-oldest queue per (sending socket,
// destination), drained at a modelled per-link rate.
#[test]
fn a_frame_takes_time_on_a_link_faster_than_a_byte_a_nanosecond() {
    let mut config = SimConfig::new(24);
    config.net.delay_min = ms(1);
    config.net.delay_max = ms(1);
    config.net.link_bytes_per_sec = 2_000_000_000;
    config.net.send_queue_len = 2;
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let got: Log<(u8, u16, Instant)> = log();
    receiver(&sim, b, 2, &got);
    send_frames(
        &sim,
        a,
        1,
        1,
        &[(2, 0), (2, 1), (2, 2), (2, 3), (2, 4), (2, 5)],
    );
    sim.run_until(Instant::from_nanos(1_000_000_000));
    assert_eq!(
        arrivals(&got),
        vec![
            (0, 1, at_ms_ns(1, 1)),
            (4, 1, at_ms_ns(1, 2)),
            (5, 1, at_ms_ns(1, 3)),
        ]
    );
    assert_eq!(
        queue_full_drops(&sim),
        [1, 2, 3].map(MessageId::new),
        "a link faster than a byte a nanosecond stopped filling its queue"
    );
}

fn ping_and_count(config: SimConfig, setup: impl FnOnce(&mut Sim, NodeId, NodeId)) -> (Sim, usize) {
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let received: Log<()> = log();
    let r = received.clone();
    let env_b = sim.env(b);
    env_b.clone().spawn("receiver", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        loop {
            sock.recv().await.unwrap();
            r.lock().unwrap().push(());
        }
    });
    let env_a = sim.env(a);
    env_a.clone().spawn("sender", async move {
        let sock = env_a.net().bind(addr(1)).await.unwrap();
        for _ in 0..20 {
            sock.send(addr(2), Bytes::from_static(b"ping"))
                .await
                .unwrap();
            env_a.clock().sleep(ms(1)).await;
        }
    });
    sim.run_until(Instant::from_nanos(1_000_000));
    setup(&mut sim, a, b);
    sim.run_until(Instant::from_nanos(1_000_000_000));
    let count = received.lock().unwrap().len();
    (sim, count)
}

#[test]
fn partitions_drop_with_reason_and_heal() {
    let (sim, count) = ping_and_count(SimConfig::new(2), |sim, a, b| sim.partition(&[a], &[b]));
    assert!(
        count <= 1,
        "only the first ping, sent before the partition, may get through: {count}"
    );
    assert!(events(&sim).iter().any(|e| matches!(
        e,
        TraceEvent::MessageDropped {
            reason: DropReason::Partitioned,
            ..
        }
    )));

    let (_, count) = ping_and_count(SimConfig::new(2), |sim, a, b| {
        sim.partition(&[a], &[b]);
        sim.heal();
    });
    assert_eq!(count, 20);

    // Asymmetric: a -> b blocked, b -> a not.
    let (sim, count) = ping_and_count(SimConfig::new(2), |sim, a, b| sim.block(a, b));
    assert!(count <= 1);
    assert!(
        !sim.shared
            .lock()
            .fabric
            .is_blocked(NodeId::new(1), NodeId::new(1))
    );
}

/// A frame-length limit on one direction is a path-MTU black hole (D-049): frames
/// over the bound are lost at the send and in flight, shorter ones pass, the other
/// direction is untouched, and the heal lifts it. Every loss and the limit itself
/// are traced.
#[test]
fn a_frame_length_limit_loses_long_frames_only_until_the_heal() {
    let mut sim = Sim::new(SimConfig::new(4));
    let (a, b) = (sim.add_node(), sim.add_node());
    let received: Log<(std::net::SocketAddr, usize)> = log();
    for (node, port) in [(a, 1), (b, 2)] {
        let r = received.clone();
        let env = sim.env(node);
        env.clone().spawn("receiver", async move {
            let sock = env.net().bind(addr(port)).await.unwrap();
            loop {
                let (from, bytes) = sock.recv().await.unwrap();
                r.lock().unwrap().push((from, bytes.len()));
            }
        });
    }
    let send = |sim: &Sim, node: NodeId, from: u16, to: u16, len: usize| {
        let env = sim.env(node);
        env.clone().spawn("sender", async move {
            let sock = env.net().bind(addr(from)).await.unwrap();
            sock.send(addr(to), Bytes::from(vec![0u8; len]))
                .await
                .unwrap();
        });
    };
    // In flight when the limit lands: lost at its delivery.
    send(&sim, a, 11, 2, 64);
    sim.run_until(Instant::from_nanos(1));
    sim.limit_frames(a, b, 32);
    sim.run_until(Instant::from_nanos(100_000_000));
    send(&sim, a, 12, 2, 16);
    send(&sim, a, 13, 2, 64);
    send(&sim, b, 14, 1, 64);
    sim.run_until(Instant::from_nanos(200_000_000));
    let mut got = received.lock().unwrap().clone();
    got.sort_unstable();
    assert_eq!(got, vec![(addr(12), 16), (addr(14), 64)]);
    sim.heal();
    send(&sim, a, 15, 2, 64);
    sim.run_until(Instant::from_nanos(300_000_000));
    assert!(received.lock().unwrap().contains(&(addr(15), 64)));
    let ev = events(&sim);
    let oversized = ev
        .iter()
        .filter(|e| {
            matches!(
                e,
                TraceEvent::MessageDropped {
                    reason: DropReason::Oversized,
                    ..
                }
            )
        })
        .count();
    assert_eq!(oversized, 2, "the frame in flight and the one sent after");
    assert!(ev.contains(&TraceEvent::LinkLimited {
        from: a,
        to: b,
        max_len: 32
    }));
    assert!(ev.contains(&TraceEvent::LinkUnlimited { from: a, to: b }));
}

#[test]
fn injected_drops_lose_everything_at_probability_one() {
    let mut config = SimConfig::new(9);
    config.net.p_drop = 1.0;
    let (sim, count) = ping_and_count(config, |_, _, _| {});
    assert_eq!(count, 0);
    assert_eq!(
        events(&sim)
            .iter()
            .filter(|e| matches!(
                e,
                TraceEvent::MessageDropped {
                    reason: DropReason::Injected,
                    ..
                }
            ))
            .count(),
        20
    );
}

/// The pair for duplication: at probability one every message arrives twice, the
/// copy traced as such, and at zero never, with the same draws for everything else.
#[test]
fn duplicates_arrive_twice_at_probability_one_and_never_at_zero() {
    let mut config = SimConfig::new(9);
    config.net.p_duplicate = 1.0;
    let (sim, count) = ping_and_count(config, |_, _, _| {});
    assert_eq!(count, 40);
    let dups = events(&sim)
        .iter()
        .filter(|e| matches!(e, TraceEvent::MessageDelivered { dup: true, .. }))
        .count();
    assert_eq!(dups, 20);
    let (sim, count) = ping_and_count(SimConfig::new(9), |_, _, _| {});
    assert_eq!(count, 20);
    assert!(
        !events(&sim)
            .iter()
            .any(|e| matches!(e, TraceEvent::MessageDelivered { dup: true, .. }))
    );
}

/// A duplicate takes its own delay, so it can overtake the original.
#[test]
fn a_duplicate_can_arrive_before_the_original() {
    let mut config = SimConfig::new(11);
    config.net.p_duplicate = 1.0;
    config.net.delay_min = ms(1);
    config.net.delay_max = ms(20);
    let (sim, count) = ping_and_count(config, |_, _, _| {});
    assert_eq!(count, 40);
    // For some message the copy's delivery precedes the original's.
    let mut first_seen = std::collections::BTreeMap::new();
    let mut overtook = false;
    for e in events(&sim) {
        if let TraceEvent::MessageDelivered { id, dup, .. } = e {
            let earlier = *first_seen.entry(id).or_insert(dup);
            if dup && earlier {
                overtook = true;
            }
        }
    }
    assert!(
        overtook,
        "over twenty messages with a wide delay range one copy overtakes"
    );
}

#[test]
fn unbound_destinations_are_unreachable() {
    let mut sim = Sim::new(SimConfig::new(1));
    let a = sim.add_node();
    let env = sim.env(a);
    env.clone().spawn("sender", async move {
        let sock = env.net().bind(addr(1)).await.unwrap();
        sock.send(addr(9), Bytes::from_static(b"void"))
            .await
            .unwrap();
    });
    sim.run_until(Instant::from_nanos(1_000_000_000));
    assert!(events(&sim).iter().any(|e| matches!(e, TraceEvent::MessageDropped { from, to, reason: DropReason::Unreachable, .. } if *from == addr(1) && *to == addr(9))));
}

#[test]
fn random_delays_reorder_messages() {
    let mut config = SimConfig::new(4);
    config.net.delay_min = ms(0);
    config.net.delay_max = ms(10);
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let got: Log<u32> = log();
    let g = got.clone();
    let env_b = sim.env(b);
    env_b.clone().spawn("receiver", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        loop {
            let (_, msg) = sock.recv().await.unwrap();
            g.lock()
                .unwrap()
                .push(u32::from_be_bytes(msg[..].try_into().unwrap()));
        }
    });
    let env_a = sim.env(a);
    env_a.clone().spawn("sender", async move {
        let sock = env_a.net().bind(addr(1)).await.unwrap();
        for n in 0..30u32 {
            sock.send(addr(2), Bytes::copy_from_slice(&n.to_be_bytes()))
                .await
                .unwrap();
        }
    });
    sim.run_until(Instant::from_nanos(1_000_000_000));
    let mut got = got.lock().unwrap().clone();
    assert_eq!(got.len(), 30);
    assert!(
        !got.is_sorted(),
        "thirty messages with 0..10ms delays did not reorder: {got:?}"
    );
    got.sort_unstable();
    assert_eq!(got, (0..30).collect::<Vec<_>>());
}

#[test]
fn bind_rejects_duplicate_addresses_and_assigns_ports() {
    let mut sim = Sim::new(SimConfig::new(1));
    let a = sim.add_node();
    let env = sim.env(a);
    let outcome: Log<String> = log();
    let o = outcome.clone();
    env.clone().spawn("binder", async move {
        let first = env.net().bind(addr(1)).await.unwrap();
        let err = env.net().bind(addr(1)).await.unwrap_err();
        o.lock().unwrap().push(format!("{:?}", err.kind()));
        drop(first);
        env.net().bind(addr(1)).await.unwrap();
        let any = env.net().bind(addr(0)).await.unwrap();
        o.lock().unwrap().push(any.local_addr().port().to_string());
    });
    sim.run_until(Instant::ZERO);
    assert_eq!(*outcome.lock().unwrap(), ["AddrInUse", "10000"]);
}

fn open_rw() -> OpenOptions {
    OpenOptions::new().read(true).write(true).create(true)
}

#[test]
fn filesystem_semantics() {
    let mut sim = Sim::new(SimConfig::new(1));
    let n = sim.add_node();
    let env = sim.env(n);
    let done: Log<()> = log();
    let d = done.clone();
    env.clone().spawn("fs", async move {
        let fs = env.fs();
        let dir = Path::new("/data/wal");
        fs.create_dir_all(dir).await.unwrap();
        let path = dir.join("000001.wal");
        assert_eq!(
            fs.open(&path, OpenOptions::new().read(true))
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.open(&path, OpenOptions::new().read(true).create(true))
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::InvalidInput
        );
        let f = fs.open(&path, open_rw()).await.unwrap();
        f.write_at(0, Bytes::from_static(b"hello ")).await.unwrap();
        f.write_at(6, Bytes::from_static(b"world")).await.unwrap();
        assert_eq!(f.size().await.unwrap(), 11);
        assert_eq!(
            f.read_at(0, 100).await.unwrap(),
            Bytes::from_static(b"hello world")
        );
        assert_eq!(f.read_at(6, 3).await.unwrap(), Bytes::from_static(b"wor"));
        assert!(f.read_at(50, 3).await.unwrap().is_empty());
        f.set_size(3).await.unwrap();
        f.set_size(5).await.unwrap();
        assert_eq!(
            f.read_at(0, 100).await.unwrap(),
            Bytes::from_static(b"hel\0\0")
        );
        assert_eq!(
            fs.open(&path, OpenOptions::new().write(true).create_new(true))
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::AlreadyExists
        );
        let ro = fs.open(&path, OpenOptions::new().read(true)).await.unwrap();
        assert_eq!(
            ro.write_at(0, Bytes::from_static(b"x"))
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            fs.open(dir, open_rw()).await.unwrap_err().kind(),
            std::io::ErrorKind::IsADirectory
        );

        fs.open(&dir.join("b"), open_rw()).await.unwrap();
        fs.create_dir_all(&dir.join("a")).await.unwrap();
        assert_eq!(
            fs.read_dir(dir).await.unwrap(),
            ["000001.wal", "a", "b"].map(std::path::PathBuf::from)
        );
        assert_eq!(
            fs.read_dir(Path::new("/data")).await.unwrap(),
            [std::path::PathBuf::from("wal")]
        );
        assert_eq!(
            fs.read_dir(Path::new("/nope")).await.unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );

        let renamed = dir.join("000001.wal.old");
        fs.rename(&path, &renamed).await.unwrap();
        fs.sync_dir(dir).await.unwrap();
        assert_eq!(
            fs.open(&path, OpenOptions::new().read(true))
                .await
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            f.read_at(0, 3).await.unwrap(),
            Bytes::from_static(b"hel"),
            "open handles survive a rename"
        );
        fs.remove_file(&renamed).await.unwrap();
        assert_eq!(
            fs.remove_file(&renamed).await.unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
        assert_eq!(
            fs.read_dir(dir).await.unwrap(),
            ["a", "b"].map(std::path::PathBuf::from)
        );
        d.lock().unwrap().push(());
    });
    sim.run_until(Instant::ZERO);
    assert_eq!(done.lock().unwrap().len(), 1);
}

fn write_three_then(config: SimConfig, sync: bool) -> Sim {
    let mut sim = Sim::new(config);
    let n = sim.add_node();
    let env = sim.env(n);
    env.clone().spawn("writer", async move {
        let f = env.fs().open(Path::new("/f"), open_rw()).await.unwrap();
        env.fs().sync_dir(Path::new("/")).await.unwrap(); // the entry is durable; only the writes are at risk
        f.write_at(0, Bytes::from_static(b"aaaa")).await.unwrap();
        f.write_at(4, Bytes::from_static(b"bbbb")).await.unwrap();
        f.write_at(8, Bytes::from_static(b"cccc")).await.unwrap();
        if sync {
            f.sync().await.unwrap();
        }
    });
    sim.run_until(Instant::ZERO);
    sim
}

#[test]
fn synced_data_survives_a_crash_in_strict_mode() {
    let mut sim = write_three_then(SimConfig::new(1), true);
    assert_eq!(
        sim.durable_contents(NodeId::new(1), Path::new("/f"))
            .unwrap(),
        b"aaaabbbbcccc"
    );
    sim.crash(NodeId::new(1));
    assert_eq!(
        sim.durable_contents(NodeId::new(1), Path::new("/f"))
            .unwrap(),
        b"aaaabbbbcccc"
    );
    assert!(events(&sim).contains(&TraceEvent::NodeCrashed {
        node: NodeId::new(1)
    }));
}

#[test]
fn unsynced_writes_survive_a_crash_only_as_a_prefix() {
    let mut torn_seen = false;
    let mut lengths = std::collections::BTreeSet::new();
    for seed in 0..64 {
        let mut sim = write_three_then(SimConfig::new(seed), false);
        assert!(
            sim.durable_contents(NodeId::new(1), Path::new("/f"))
                .unwrap()
                .is_empty(),
            "nothing is durable before the crash"
        );
        sim.crash(NodeId::new(1));
        let on_disk = sim
            .durable_contents(NodeId::new(1), Path::new("/f"))
            .unwrap();
        assert!(
            b"aaaabbbbcccc".starts_with(&on_disk),
            "seed {seed}: {on_disk:?} is not a prefix"
        );
        lengths.insert(on_disk.len());
        torn_seen |= events(&sim)
            .iter()
            .any(|e| matches!(e, TraceEvent::WriteTorn { .. }));
        // What the restarted node reads is exactly what is on disk.
        let env = sim.env(NodeId::new(1));
        let seen: Log<Bytes> = log();
        let s = seen.clone();
        env.clone().spawn("reader", async move {
            let f = env
                .fs()
                .open(Path::new("/f"), OpenOptions::new().read(true))
                .await
                .unwrap();
            let contents = f.read_at(0, 100).await.unwrap();
            s.lock().unwrap().push(contents);
        });
        sim.run_until(Instant::ZERO);
        assert_eq!(seen.lock().unwrap()[0], on_disk);
    }
    assert!(torn_seen, "64 seeds never tore a write");
    assert!(lengths.len() > 3, "64 seeds produced only {lengths:?}");
}

#[test]
fn lost_fsync_returns_ok_but_persists_nothing() {
    let mut config = SimConfig::new(1);
    config.fs.p_durable = 0.0;
    let mut sim = write_three_then(config, true);
    assert!(
        events(&sim)
            .iter()
            .any(|e| matches!(e, TraceEvent::FsyncLost { .. }))
    );
    assert!(
        sim.durable_contents(NodeId::new(1), Path::new("/f"))
            .unwrap()
            .is_empty()
    );
    sim.crash(NodeId::new(1));
    assert!(
        b"aaaabbbbcccc".starts_with(
            &sim.durable_contents(NodeId::new(1), Path::new("/f"))
                .unwrap()
        )
    );
}

#[test]
fn crash_kills_tasks_and_unbinds_sockets() {
    let mut sim = Sim::new(SimConfig::new(1));
    let (a, b) = (sim.add_node(), sim.add_node());
    let ticks: Log<()> = log();
    let t = ticks.clone();
    let env_a = sim.env(a);
    env_a.clone().spawn("ticker", async move {
        let _sock = env_a.net().bind(addr(1)).await.unwrap();
        loop {
            env_a.clock().sleep(ms(1)).await;
            t.lock().unwrap().push(());
        }
    });
    sim.run_until(Instant::from_nanos(5_500_000));
    assert_eq!(ticks.lock().unwrap().len(), 5);
    sim.crash(a);
    sim.run_until(Instant::from_nanos(50_000_000));
    assert_eq!(ticks.lock().unwrap().len(), 5, "no ticks after the crash");
    let env_b = sim.env(b);
    env_b.clone().spawn("prober", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        sock.send(addr(1), Bytes::from_static(b"anyone?"))
            .await
            .unwrap();
    });
    sim.run_until(Instant::from_nanos(100_000_000));
    assert!(events(&sim).iter().any(|e| matches!(e, TraceEvent::MessageDropped { from, to, reason: DropReason::Unreachable, .. } if *from == addr(2) && *to == addr(1))));
    // Restart: the address is free again.
    let env_a = sim.env(a);
    let bound: Log<bool> = log();
    let bd = bound.clone();
    env_a.clone().spawn("restarted", async move {
        let ok = env_a.net().bind(addr(1)).await.is_ok();
        bd.lock().unwrap().push(ok);
    });
    sim.run_until(Instant::from_nanos(100_000_001));
    assert_eq!(*bound.lock().unwrap(), [true]);
}

/// A node with a tick every 10 ms and a receiver, and a peer that sends it a frame every
/// 4 ms. `got` holds what the node saw: of each tick when it was due, of each frame when it was
/// sent, both in milliseconds, and of both when the node saw them.
// D-215
fn ticks_and_frames(got: &Log<(&'static str, u64, Instant)>) -> (Sim, NodeId) {
    let mut sim = Sim::new(SimConfig::new(11));
    let (a, b) = (sim.add_node(), sim.add_node());
    let (env, log) = (sim.env(a), got.clone());
    env.clone().spawn("ticker", async move {
        for due in (10..).step_by(10) {
            env.clock().sleep_until(at_ms(due)).await;
            log.lock().unwrap().push(("tick", due, env.clock().now()));
        }
    });
    let (env, log) = (sim.env(a), got.clone());
    env.clone().spawn("receiver", async move {
        let sock = env.net().bind(addr(1)).await.unwrap();
        loop {
            let (_, frame) = sock.recv().await.unwrap();
            log.lock()
                .unwrap()
                .push(("frame", u64::from(frame[0]), env.clock().now()));
        }
    });
    let env = sim.env(b);
    env.clone().spawn("sender", async move {
        let sock = env.net().bind(addr(2)).await.unwrap();
        for sent in (4u8..200).step_by(4) {
            env.clock().sleep_until(at_ms(u64::from(sent))).await;
            sock.send(addr(1), Bytes::from(vec![sent])).await.unwrap();
        }
    });
    (sim, a)
}

/// A call that stops a node: [`Sim::pause`] or [`Sim::suspend`].
type Stop = fn(&mut Sim, NodeId);

/// A process that stands still runs nothing, and it loses nothing. Its clock goes on, so when
/// it runs again it finds every tick that fell due and every frame that came, each kind in its
/// order, and all of them at once.
// D-215
#[test]
fn a_paused_node_runs_nothing_and_finds_what_waited_when_it_resumes() {
    let got = log();
    let (mut sim, node) = ticks_and_frames(&got);
    sim.run_until(at_ms(26));
    let before = got.lock().unwrap().clone();
    assert_eq!(
        before.iter().filter(|(kind, ..)| *kind == "tick").count(),
        2
    );
    let from = sim.trace_len();
    sim.pause(node);
    sim.pause(node);
    sim.run_until(at_ms(62));
    assert_eq!(*got.lock().unwrap(), before, "nothing ran");
    let paused = sim.trace_from(from);
    assert_eq!(paused[0].event, TraceEvent::NodePaused { node });
    assert_eq!(
        paused
            .iter()
            .filter(
                |r| r.node == Some(node) && !matches!(r.event, TraceEvent::MessageDelivered { .. })
            )
            .count(),
        1,
        "one pause is recorded, and besides it the node only has frames delivered to it"
    );
    sim.resume(node);
    sim.resume(node);
    sim.run_until(at_ms(62));
    let after = got.lock().unwrap()[before.len()..].to_vec();
    assert!(
        after.iter().all(|&(_, _, seen)| seen == at_ms(62)),
        "{after:?}"
    );
    let of = |kind: &str| -> Vec<u64> {
        let kinds = after.iter().filter(|(k, ..)| *k == kind);
        kinds.map(|&(_, due, _)| due).collect()
    };
    assert_eq!(of("tick"), [30, 40, 50, 60]);
    assert_eq!(of("frame"), [28, 32, 36, 40, 44, 48, 52, 56, 60]);
    let resumed = events(&sim)
        .iter()
        .filter(|e| matches!(e, TraceEvent::NodeResumed { .. }))
        .count();
    assert_eq!(resumed, 1);
    sim.run_until(at_ms(75));
    assert_eq!(
        got.lock().unwrap().last(),
        Some(&("frame", 72, at_ms_ns(73, 8))),
        "and it goes on as before: a frame takes the delay and the time to write its byte"
    );
}

/// A pause can come between two steps, while a task of the node is ready to run. The task waits,
/// and runs when the node goes on.
// D-215
#[test]
fn a_pause_keeps_what_was_ready_to_run() {
    let ran = log();
    let mut sim = Sim::new(SimConfig::new(11));
    let (still, other) = (sim.add_node(), sim.add_node());
    for (name, node) in [("still", still), ("other", other)] {
        let (env, log) = (sim.env(node), ran.clone());
        env.clone().spawn(name, async move {
            log.lock().unwrap().push((name, env.clock().now()));
        });
    }
    sim.pause(still);
    sim.run_until(at_ms(5));
    assert_eq!(*ran.lock().unwrap(), [("other", at_ms(0))]);
    sim.resume(still);
    sim.run_until(at_ms(9));
    assert_eq!(
        *ran.lock().unwrap(),
        [("other", at_ms(0)), ("still", at_ms(5))]
    );
}

/// A pause of a node that has nothing to run leaves the run as it is, record for record, so
/// neither a pause nor its end draws from a stream or moves another node's schedule. Nor does a
/// standstill of its clock.
// D-215, D-296
#[test]
fn a_pause_draws_nothing() {
    let run = |stop: Option<Stop>| {
        let got = log();
        let (mut sim, _) = ticks_and_frames(&got);
        let idle = sim.add_node();
        sim.run_until(at_ms(20));
        if let Some(stop) = stop {
            stop(&mut sim, idle);
        }
        sim.run_until(at_ms(40));
        if stop.is_some() {
            sim.resume(idle);
        }
        sim.run_until(at_ms(80));
        let mut trace = sim.trace();
        trace.retain(|r| {
            !matches!(
                r.event,
                TraceEvent::NodePaused { .. }
                    | TraceEvent::NodeResumed { .. }
                    | TraceEvent::ClockStopped { .. }
            )
        });
        trace
    };
    assert_eq!(run(Some(Sim::pause)), run(None));
    assert_eq!(run(Some(Sim::suspend)), run(None));
}

/// A machine that is suspended runs nothing, and its clock and its wall clock stand still with it.
/// They go on from what they read, and a timer that was set before fires when the node's clock
/// reads what it was set for, however often the machine stood still on the way. The process of a
/// machine whose clock runs on finds the same timers due. The run's header says what the clock read.
// D-296
#[test]
fn a_suspended_node_finds_its_clocks_where_they_stood() {
    let run = |stop: Stop| {
        let mut sim = Sim::new(SimConfig::new(9));
        // 7 ms ahead and a tenth fast. The other node's clock is the global one.
        let node = sim.add_node_with_clock(7_000_000, 100_000);
        let other = sim.add_node();
        let (env, peer) = (sim.env(node), sim.env(other));
        let woke = log();
        for deadlines in [&[29, 84, 106][..], &[139]] {
            let (env, global, woke) = (env.clone(), peer.clone(), woke.clone());
            env.clone().spawn("sleeper", async move {
                for &local in deadlines {
                    env.clock().sleep_until(at_ms(local)).await;
                    let now = [env.clock().now(), global.clock().now()];
                    woke.lock().unwrap().push(now);
                }
            });
        }
        let mut walls = Vec::new();
        for (from, to) in [(50, 80), (90, 130)] {
            sim.run_until(at_ms(from));
            let stopped = env.clock().wall();
            stop(&mut sim, node);
            sim.run_until(at_ms(to));
            walls.push(env.clock().wall() == stopped);
            sim.resume(node);
        }
        sim.run_until(at_ms(200));
        let read = |global| sim.run_header().node_time(node, at_ms(global)).unwrap();
        let reads = [50, 60, 80, 90, 110, 130, 200].map(read);
        assert_eq!(env.clock().now(), reads[6]);
        let stops = events(&sim)
            .iter()
            .filter(|e| **e == TraceEvent::ClockStopped { node })
            .count();
        let woke = woke.lock().unwrap().clone();
        (woke, reads, walls, stops)
    };
    let (woke, reads, walls, stops) = run(Sim::suspend);
    assert_eq!(
        woke,
        [[29, 20], [84, 140], [106, 160], [139, 190]].map(|both| both.map(at_ms)),
        "each timer fires at its own time by the node's clock"
    );
    assert_eq!(reads, [62, 62, 62, 73, 73, 73, 150].map(at_ms));
    assert_eq!((walls, stops), (vec![true, true], 2));
    let (woke, reads, walls, stops) = run(Sim::pause);
    assert_eq!(
        woke,
        [[29, 20], [95, 80], [106, 90], [150, 130]].map(|both| both.map(at_ms)),
    );
    assert_eq!(reads, [62, 73, 95, 106, 128, 150, 227].map(at_ms));
    assert_eq!((walls, stops), (vec![false, false], 0));
}

/// A crash ends the process, and its pause with it: what is started on the node afterwards
/// runs, and nothing of the process that stood still does.
// D-215
#[test]
fn a_crash_ends_a_pause() {
    let got = log();
    let (mut sim, node) = ticks_and_frames(&got);
    sim.run_until(at_ms(25));
    sim.pause(node);
    sim.run_until(at_ms(45));
    let before = got.lock().unwrap().len();
    sim.crash(node);
    sim.restart(node);
    let (env, log) = (sim.env(node), got.clone());
    env.clone().spawn("restarted", async move {
        log.lock().unwrap().push(("started", 0, env.clock().now()));
    });
    sim.run_until(at_ms(100));
    assert_eq!(got.lock().unwrap()[before..], [("started", 0, at_ms(45))]);
    assert!(
        !events(&sim)
            .iter()
            .any(|e| matches!(e, TraceEvent::NodeResumed { .. })),
        "the crash is what ended it"
    );
}

/// What a process that ends at once leaves on node 1: `/kept/f` with eight bytes of which a sync
/// covered the first four, in a directory that no sync covered.
// D-275
fn half_synced(config: SimConfig) -> (Sim, NodeId) {
    let mut sim = Sim::new(config);
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("writer", async move {
        env.fs().create_dir_all(Path::new("/kept")).await.unwrap();
        let f = env.fs().open(Path::new(LEFT), open_rw()).await.unwrap();
        f.write_at(0, Bytes::from_static(b"safe")).await.unwrap();
        f.sync().await.unwrap();
        f.write_at(4, Bytes::from_static(b"left")).await.unwrap();
        let _bound = env.net().bind(addr(1)).await.unwrap();
        env.clock().sleep(ms(1)).await;
        f.write_at(8, Bytes::from_static(b"never")).await.unwrap();
    });
    sim.run_until(Instant::from_nanos(500_000));
    (sim, node)
}

const LEFT: &str = "/kept/f";

/// What the next process on `node` reads at [`LEFT`], and whether the port of the last one is free.
fn next_process_reads(sim: &mut Sim, node: NodeId) -> (Option<Bytes>, bool) {
    let seen: Log<(Option<Bytes>, bool)> = log();
    let (env, log) = (sim.env(node), seen.clone());
    env.clone().spawn("next", async move {
        let free = env.net().bind(addr(1)).await.is_ok();
        let bytes = match env
            .fs()
            .open(Path::new(LEFT), OpenOptions::new().read(true))
            .await
        {
            Ok(f) => Some(f.read_at(0, 64).await.unwrap()),
            Err(_) => None,
        };
        log.lock().unwrap().push((bytes, free));
    });
    sim.run_for(ms(2));
    let seen = seen.lock().unwrap().pop();
    seen.expect("the next process ran")
}

/// A kill ends the tasks and frees the sockets, and leaves the disk as the process saw it: the
/// next one reads what no sync covered. Nothing of it is durable yet, and nothing is drawn.
// D-275
#[test]
fn a_kill_leaves_what_was_pending_to_the_next_process() {
    let (mut sim, node) = half_synced(SimConfig::new(3));
    let drawn = sim.shared.lock().fs_stream.clone();
    assert_eq!(sim.unsynced(node, Path::new(LEFT)), 1, "the second write");
    sim.kill(node);
    assert_eq!(sim.shared.lock().fs_stream, drawn, "a kill draws nothing");
    let ended = [
        TraceEvent::NodeKilled { node },
        TraceEvent::NodeCrashed { node },
    ];
    assert!(events(&sim).ends_with(&ended));
    sim.restart(node);
    let read = next_process_reads(&mut sim, node);
    assert_eq!(read, (Some(Bytes::from_static(b"safeleft")), true));
    assert_eq!(sim.durable_contents(node, Path::new(LEFT)), None);
    assert_eq!(
        sim.unsynced(node, Path::new(LEFT)),
        1,
        "and nobody synced it"
    );
}

/// A socket that ends gives its receiver an error, whether that waits already or asks later, and
/// what was sent to it meanwhile is lost. The task goes on, and its node can bind the address anew.
// D-294
#[test]
fn a_closed_socket_is_an_error_for_its_receiver_and_no_end_of_its_task() {
    let mut sim = Sim::new(SimConfig::new(5));
    let node = sim.add_node();
    let env = sim.env(node);
    let said: Arc<Mutex<Vec<String>>> = Arc::default();
    env.clone().spawn("receiver", {
        let said = said.clone();
        async move {
            for _ in 0..2 {
                let sock = env.net().bind(addr(1)).await.expect("the address is free");
                for _ in 0..2 {
                    let word = match sock.recv().await {
                        Ok(_) => "a message".to_owned(),
                        Err(error) => error.to_string(),
                    };
                    said.lock().unwrap().push(word);
                }
            }
        }
    });
    sim.run_for(Duration::from_millis(1));
    assert!(said.lock().unwrap().is_empty(), "it waits");
    sim.close_sockets(node);
    sim.run_for(Duration::from_millis(1));
    assert_eq!(*said.lock().unwrap(), ["socket closed", "socket closed"]);
    sim.close_sockets(node);
    sim.run_for(Duration::from_millis(1));
    assert_eq!(said.lock().unwrap().len(), 4, "the second socket was one");
}

/// A crash after the kill treats what the killed process left as it treats what is pending: the
/// file keeps its name or not, and with it the synced half or more of the other.
// D-275
#[test]
fn a_crash_after_a_kill_tears_what_the_killed_process_left() {
    let (mut gone, mut cut, mut whole) = (0, 0, 0);
    for seed in 0..64 {
        let (mut sim, node) = half_synced(SimConfig::new(seed));
        sim.kill(node);
        sim.crash(node);
        assert!(!events(&sim).ends_with(&[
            TraceEvent::NodeKilled { node },
            TraceEvent::NodeCrashed { node }
        ]));
        sim.restart(node);
        match next_process_reads(&mut sim, node).0 {
            None => gone += 1,
            Some(bytes) => {
                assert!(
                    bytes.len() >= 4 && b"safeleft".starts_with(&bytes),
                    "{bytes:?}"
                );
                if bytes.len() == 8 {
                    whole += 1
                } else {
                    cut += 1
                }
            }
        }
    }
    assert!(gone > 0 && cut > 0 && whole > 0, "{gone} {cut} {whole}");
}

/// Whoever asks for what an earlier process left has it on the disk, the file by its path and
/// the directory by its own. A path that is not there is an error, as for any sync.
// D-275
#[test]
fn what_a_killed_process_left_is_durable_once_somebody_asked_for_it() {
    for seed in 0..64 {
        let (mut sim, node) = half_synced(SimConfig::new(seed));
        sim.kill(node);
        sim.restart(node);
        let env = sim.env(node);
        env.clone().spawn("next", async move {
            let fs = env.fs();
            fs.sync_left_behind(Path::new("/kept")).await.unwrap();
            fs.sync_left_behind(Path::new(LEFT)).await.unwrap();
            let missing = fs.sync_left_behind(Path::new("/kept/g")).await;
            assert_eq!(missing.unwrap_err().kind(), std::io::ErrorKind::NotFound);
        });
        sim.run_for(ms(2));
        sim.crash(node);
        let kept = sim.durable_contents(node, Path::new(LEFT));
        assert_eq!(kept.as_deref(), Some(b"safeleft".as_slice()), "seed {seed}");
        assert_eq!(sim.unsynced(node, Path::new(LEFT)), 0);
    }
}

/// Where nothing is pending, as after every crash, the call is over at once and draws nothing,
/// also on a disk whose operations take time and lose syncs. Where something is, it is a sync
/// like any other: it takes its time, and such a disk can lose it.
// D-275
#[test]
fn a_sync_of_what_nobody_left_takes_no_time_and_draws_nothing() {
    let mut config = SimConfig::new(5);
    config.fs.p_durable = 0.5;
    let (mut sim, node) = half_synced(config.clone());
    sim.set_disk_delay(node, ms(1), ms(3));
    let ask = |sim: &mut Sim, long: Duration| {
        let (env, took) = (sim.env(node), log());
        let log = took.clone();
        env.clone().spawn("next", async move {
            let began = env.clock().now();
            for path in ["/kept", LEFT] {
                env.fs().sync_left_behind(Path::new(path)).await.unwrap();
            }
            log.lock().unwrap().push(env.clock().now() - began);
        });
        let drawn = sim.shared.lock().fs_stream.clone();
        sim.run_for(long);
        let took = took.lock().unwrap()[0];
        (took, sim.shared.lock().fs_stream == drawn)
    };
    sim.kill(node);
    let (took, silent) = ask(&mut sim, ms(10));
    assert!(
        took >= ms(2) && !silent,
        "two syncs of one to three milliseconds: {took:?}"
    );
    while sim.durable_contents(node, Path::new(LEFT)).as_deref() != Some(b"safeleft".as_slice()) {
        sim.kill(node);
        ask(&mut sim, ms(10));
    }
    sim.crash(node);
    assert_eq!(ask(&mut sim, ms(10)), (Duration::ZERO, true));
    // Nor where the running process has something pending itself, and the disk still holds the
    // name and the contents of before. This looks before that process writes again.
    let (mut sim, node) = half_synced(config);
    sim.set_disk_delay(node, ms(1), ms(3));
    let before = sim.durable_contents(node, Path::new(LEFT));
    let short = Duration::from_micros(400);
    assert_eq!(ask(&mut sim, short), (Duration::ZERO, true));
    assert_eq!(sim.durable_contents(node, Path::new(LEFT)), before);
}

/// The disk refuses one listing or one removal, on a path that is meant, and does the next one. The
/// file whose removal it refused is there until then, also after a loss of power.
// D-293
#[test]
fn a_disk_refuses_a_listing_or_a_removal_once() {
    const FILE: &str = "/dir/file";
    for refused in [Refused::ReadDir, Refused::Remove] {
        let mut sim = Sim::new(SimConfig::new(11));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("asker", async move {
            let (fs, dir) = (env.fs(), Path::new("/dir"));
            fs.create_dir_all(dir).await.unwrap();
            let created = OpenOptions::new().write(true).create_new(true);
            for name in [FILE, "/dir/other"] {
                fs.open(Path::new(name), created).await.unwrap();
            }
            fs.sync_dir(dir).await.unwrap();
            fs.refuse_next(refused, |path| {
                path == Path::new(FILE) || path == Path::new("/dir")
            });
            fs.read_dir(Path::new("/")).await.unwrap();
            fs.remove_file(Path::new("/dir/other")).await.unwrap();
            assert!(fs.refusal_is_due(), "no path of these is meant");
            let error = if refused == Refused::ReadDir {
                fs.read_dir(dir).await.map(drop)
            } else {
                fs.remove_file(Path::new(FILE)).await
            };
            let error = error.expect_err("the disk refuses it").to_string();
            assert!(error.starts_with("the disk refused the "), "{error}");
            assert!(!fs.refusal_is_due());
            assert_eq!(fs.read_dir(dir).await.unwrap(), [Path::new("file")]);
            fs.sync_dir(dir).await.unwrap();
            fs.remove_file(Path::new(FILE)).await.unwrap();
            assert_eq!(fs.read_dir(dir).await.unwrap().len(), 0);
        });
        sim.run_for(ms(1));
        assert_eq!(sim.durable_names(node, Path::new("/dir")).len(), 1);
    }
}

/// A disk refuses one read of the file that is meant, and gives its bytes to the next one.
// D-294
#[test]
fn a_disk_refuses_a_read_once() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("reads", async move {
        let fs = env.fs();
        let created = OpenOptions::new().read(true).write(true).create_new(true);
        let file = fs.open(Path::new("/file"), created).await.unwrap();
        let other = fs.open(Path::new("/other"), created).await.unwrap();
        file.write_at(0, Bytes::from_static(b"held")).await.unwrap();
        fs.refuse_next(Refused::Read, |path| path == Path::new("/file"));
        other.read_at(0, 4).await.unwrap();
        file.write_at(4, Bytes::from_static(b" on")).await.unwrap();
        assert!(fs.refusal_is_due(), "no read of the file has come");
        let error = file.read_at(0, 9).await.expect_err("the disk refuses it");
        assert_eq!(error.to_string(), "the disk refused the read");
        assert_eq!(&file.read_at(0, 9).await.unwrap()[..], b"held on");
    });
    sim.run_for(ms(1));
}

/// The disk does as many operations as it was told and refuses the next one, of whatever kind that is.
/// Nothing of it takes place, and the same one is done when it is asked for again. So a test that goes
/// through a course by [`SimFs::refuse_after`] passes over no operation.
// D-304
#[test]
fn a_disk_refuses_the_operation_behind_so_many_others_whatever_it_is() {
    const COURSE: [&str; 11] = [
        "creation of /dir",
        "opening of /dir/file",
        "write of /dir/file",
        "sync of /dir/file",
        "size of /dir/file",
        "read of /dir/file",
        "cut of /dir/file",
        "renaming of /dir/file",
        "listing of /dir",
        "sync of /dir",
        "removal of /dir/moved",
    ];
    for (skip, asked) in COURSE.into_iter().enumerate() {
        let mut sim = Sim::new(SimConfig::new(1));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("course", async move {
            let fs = env.fs();
            let (dir, path) = (Path::new("/dir"), Path::new("/dir/file"));
            let moved = Path::new("/dir/moved");
            let created = OpenOptions::new().read(true).write(true).create_new(true);
            let held = Bytes::from_static(b"held");
            let mut opened = None;
            fs.refuse_after(skip as u64, std::io::ErrorKind::PermissionDenied);
            for (at, what) in COURSE.into_iter().enumerate() {
                for refused in [true, false] {
                    if refused && at != skip {
                        continue;
                    }
                    let file = opened.as_ref();
                    let done = match at {
                        0 => fs.create_dir_all(dir).await,
                        1 => fs.open(path, created).await.map(|file| {
                            opened = Some(file);
                        }),
                        2 => file.unwrap().write_at(0, held.clone()).await,
                        3 => file.unwrap().sync().await,
                        4 => file.unwrap().size().await.map(|size| assert_eq!(size, 4)),
                        5 => file.unwrap().read_at(0, 9).await.map(|read| {
                            assert_eq!(read, held);
                        }),
                        6 => file.unwrap().set_size(2).await,
                        7 => fs.rename(path, moved).await,
                        8 => fs.read_dir(dir).await.map(|names| {
                            assert_eq!(names, [Path::new("moved")]);
                        }),
                        9 => fs.sync_dir(dir).await,
                        _ => fs.remove_file(moved).await,
                    };
                    if !refused {
                        done.unwrap();
                        continue;
                    }
                    let error = done.expect_err(what).to_string();
                    assert!(error.starts_with("the disk refused the "), "{error}");
                    assert_eq!(fs.refused().as_deref(), Some(what));
                    // What a second time does not show of the first one.
                    match at {
                        0 => assert!(fs.read_dir(dir).await.is_err()),
                        2 => assert_eq!(opened.as_ref().unwrap().size().await.unwrap(), 0),
                        6 => assert_eq!(opened.as_ref().unwrap().size().await.unwrap(), 4),
                        _ => {}
                    }
                }
            }
            assert_eq!(opened.unwrap().size().await.unwrap(), 2);
            assert_eq!(fs.read_dir(dir).await.unwrap().len(), 0);
        });
        sim.run_for(ms(1));
        assert_eq!(sim.env(node).fs().refused().as_deref(), Some(asked));
    }
}

/// The disk refuses one operation of the kind that it was told, on a path that is meant, and does
/// the next one. A write leaves as much in the file as it was told to, and a sync that is refused
/// gives up the rest: that is read, no later sync covers it, and a loss of power takes it. Where a
/// killed process left it, `sync_left_behind` puts it on the disk.
// D-275
#[test]
fn a_disk_refuses_one_operation_and_leaves_what_it_was_told() {
    const FILE: &str = "/dir/file";
    let refused_file: fn(&Path) -> bool = |path| path == Path::new(FILE);
    let started = |refused: Refused, means: fn(&Path) -> bool| {
        let mut sim = Sim::new(SimConfig::new(11));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("writer", async move {
            let fs = env.fs();
            fs.create_dir_all(Path::new("/dir")).await.unwrap();
            fs.refuse_next(refused, means);
            let created = OpenOptions::new().read(true).write(true).create_new(true);
            let other = fs.open(Path::new("/dir/other"), created).await.unwrap();
            other
                .write_at(0, Bytes::from_static(b"other"))
                .await
                .unwrap();
            other.sync().await.unwrap();
            fs.sync_dir(Path::new("/")).await.unwrap();
            assert!(fs.refusal_is_due(), "no path of these is meant");

            let says = |done: std::io::Result<()>| {
                let error = done.expect_err("the disk refuses it").to_string();
                assert!(error.starts_with("the disk refused the "), "{error}");
            };
            if refused == Refused::Create {
                says(fs.open(Path::new(FILE), created).await.map(drop));
                assert_eq!(fs.read_dir(Path::new("/dir")).await.unwrap().len(), 1);
            }
            let file = fs.open(Path::new(FILE), created).await.unwrap();
            let first = file.write_at(0, Bytes::from_static(b"aa")).await;
            if let Refused::Write { .. } = refused {
                says(first);
            }
            file.write_at(2, Bytes::from_static(b"bb")).await.unwrap();
            let sync = file.sync().await;
            if let Refused::Sync { .. } = refused {
                says(sync);
                assert_eq!(&file.read_at(0, 9).await.unwrap()[..], b"aabb");
            }
            file.write_at(4, Bytes::from_static(b"cc")).await.unwrap();
            file.sync().await.unwrap();
            if refused == Refused::SyncDir {
                says(fs.sync_dir(Path::new("/dir")).await);
            }
            assert!(!fs.refusal_is_due());
            if refused != Refused::SyncDir {
                fs.sync_dir(Path::new("/dir")).await.unwrap();
            }
        });
        sim.run_for(ms(1));
        (sim, node)
    };
    let on_disk = |refused| {
        let (sim, node) = started(refused, refused_file);
        sim.durable_contents(node, Path::new(FILE))
    };
    let whole = Some(b"aabbcc".to_vec());
    assert_eq!(on_disk(Refused::Create), whole);
    assert_eq!(
        on_disk(Refused::Write { kept: 0 }),
        Some(b"\0\0bbcc".to_vec())
    );
    assert_eq!(
        on_disk(Refused::Write { kept: 1 }),
        Some(b"a\0bbcc".to_vec())
    );
    assert_eq!(on_disk(Refused::Write { kept: 9 }), whole);
    assert_eq!(
        on_disk(Refused::Sync { kept: 0 }),
        Some(b"\0\0\0\0cc".to_vec())
    );
    assert_eq!(
        on_disk(Refused::Sync { kept: 1 }),
        Some(b"aa\0\0cc".to_vec())
    );
    assert_eq!(on_disk(Refused::Sync { kept: 2 }), whole);
    let (sim, node) = started(Refused::SyncDir, |path| path == Path::new("/dir"));
    assert!(sim.durable_names(node, Path::new("/dir")).is_empty());

    // After a sync that was refused: what the next process reads, and what is on the disk once it
    // has made that durable.
    for (power, read) in [(true, &b"\0\0\0\0cc"[..]), (false, b"aabbcc")] {
        let (mut sim, node) = started(Refused::Sync { kept: 0 }, refused_file);
        if power {
            sim.crash(node);
        } else {
            sim.kill(node);
        }
        let (env, held) = (sim.env(node), log());
        let log = held.clone();
        env.clone().spawn("next", async move {
            let fs = env.fs();
            fs.sync_left_behind(Path::new(FILE)).await.unwrap();
            let reads = OpenOptions::new().read(true);
            let file = fs.open(Path::new(FILE), reads).await.unwrap();
            let read = file.read_at(0, 9).await.unwrap();
            log.lock().unwrap().push(read);
        });
        sim.run_for(ms(1));
        assert_eq!(&held.lock().unwrap()[0][..], read);
        assert_eq!(
            sim.durable_contents(node, Path::new(FILE)).as_deref(),
            Some(read)
        );
    }
}

/// A sender with a frame every millisecond for `long`, and a receiver. `got` holds what came,
/// and when. A frame takes 1 ms and the 8 ns in which its byte is written.
// D-215
fn a_frame_every_millisecond(
    config: SimConfig,
    long: u8,
    got: &Log<(u8, Instant)>,
) -> (Sim, NodeId, NodeId) {
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let env = sim.env(a);
    env.clone().spawn("sender", async move {
        let sock = env.net().bind(addr(1)).await.unwrap();
        for sent in 0..long {
            env.clock().sleep_until(at_ms(u64::from(sent))).await;
            sock.send(addr(2), Bytes::from(vec![sent])).await.unwrap();
        }
    });
    let (env, got) = (sim.env(b), got.clone());
    env.clone().spawn("receiver", async move {
        let sock = env.net().bind(addr(2)).await.unwrap();
        loop {
            let (_, frame) = sock.recv().await.unwrap();
            got.lock().unwrap().push((frame[0], env.clock().now()));
        }
    });
    (sim, a, b)
}

/// A frame whose copy is kept arrives in its usual time, and a second time when the copy is
/// released.
// D-249
#[test]
fn a_frame_whose_copy_is_kept_arrives_twice() {
    let got = log();
    let (mut sim, a, b) = a_frame_every_millisecond(SimConfig::new(3), 4, &got);
    sim.run_until(at_ms(2) + Duration::from_micros(500));
    assert_eq!(sim.copy_frames(b, a), 0, "nothing goes that way");
    assert_eq!(sim.copy_frames(a, b), 1, "the frame of 2 ms");
    sim.run_until(at_ms(10));
    assert_eq!(sim.copy_frames(a, b), 0, "nothing is under way");
    assert_eq!(sim.release_frames(a, b), 1);
    assert_eq!(sim.release_frames(a, b), 0, "it is released once");
    sim.run_until(at_ms(20));
    let usual = |sent: u8| (sent, at_ms_ns(u64::from(sent) + 1, 8));
    assert_eq!(
        *got.lock().unwrap(),
        [usual(0), usual(1), usual(2), usual(3), (2, at_ms(10))]
    );
}

/// A frame that is held stays under way until it is released, and what is sent after it passes
/// it.
// D-215
#[test]
fn a_held_frame_waits_and_what_is_sent_later_passes_it() {
    let got = log();
    let (mut sim, a, b) = a_frame_every_millisecond(SimConfig::new(3), 6, &got);
    sim.run_until(at_ms(2) + Duration::from_micros(500));
    assert_eq!(sim.hold_frames(b, a), 0, "nothing goes that way");
    assert_eq!(sim.hold_frames(a, b), 1, "the frame of 2 ms");
    sim.run_until(at_ms(10));
    assert_eq!(sim.hold_frames(a, b), 0, "nothing else is under way");
    assert_eq!(sim.release_frames(b, a), 0);
    assert_eq!(sim.release_frames(a, b), 1);
    assert_eq!(sim.release_frames(a, b), 0, "it is released once");
    sim.run_until(at_ms(20));
    let usual = |sent: u8| (sent, at_ms_ns(u64::from(sent) + 1, 8));
    assert_eq!(
        *got.lock().unwrap(),
        [
            usual(0),
            usual(1),
            usual(3),
            usual(4),
            usual(5),
            (2, at_ms(10))
        ]
    );
    let (from, to, frames) = (a, b, 1);
    let mut told = events(&sim);
    told.retain(|e| {
        matches!(
            e,
            TraceEvent::FramesHeld { .. } | TraceEvent::FramesReleased { .. }
        )
    });
    assert_eq!(
        told,
        [
            TraceEvent::FramesHeld { from, to, frames },
            TraceEvent::FramesReleased { from, to, frames }
        ]
    );
}

/// Frames that were held together come in the order in which they were due.
// D-215
#[test]
fn held_frames_arrive_in_their_order() {
    let got = log();
    let mut config = SimConfig::new(3);
    (config.net.delay_min, config.net.delay_max) = (ms(4), ms(4));
    let (mut sim, a, b) = a_frame_every_millisecond(config, 6, &got);
    sim.run_until(at_ms(3) + Duration::from_micros(500));
    assert_eq!(sim.hold_frames(a, b), 4, "the frames of 0 to 3 ms");
    sim.run_until(at_ms(20));
    assert_eq!(sim.release_frames(a, b), 4);
    sim.run_until(at_ms(30));
    let came: Vec<u8> = got.lock().unwrap().iter().map(|&(sent, _)| sent).collect();
    assert_eq!(came, [4, 5, 0, 1, 2, 3]);
}

/// What is held is a frame like any other. It outlives the process that sent it, and a blocked
/// link or a receiver that is gone loses it when it is released.
// D-215
#[test]
fn a_held_frame_fares_as_any_frame_when_it_is_released() {
    let run = |fault: fn(&mut Sim, NodeId, NodeId)| {
        let got = log();
        let (mut sim, a, b) = a_frame_every_millisecond(SimConfig::new(3), 1, &got);
        sim.run_until(Instant::from_nanos(500_000));
        assert_eq!(sim.hold_frames(a, b), 1);
        fault(&mut sim, a, b);
        assert_eq!(sim.release_frames(a, b), 1);
        sim.run_until(at_ms(5));
        let lost = events(&sim).into_iter().find_map(|event| match event {
            TraceEvent::MessageDropped { reason, .. } => Some(reason),
            _ => None,
        });
        (got.lock().unwrap().len(), lost)
    };
    assert_eq!(run(|sim, a, _| sim.crash(a)), (1, None));
    let partitioned = (0, Some(DropReason::Partitioned));
    assert_eq!(run(|sim, a, b| sim.block(a, b)), partitioned);
    let unreachable = (0, Some(DropReason::Unreachable));
    assert_eq!(run(|sim, _, b| sim.crash(b)), unreachable);
}

/// Holding a frame draws from no stream: every other frame is lost or takes the time it would
/// have taken.
// D-215
#[test]
fn a_hold_draws_nothing() {
    let run = |holds: bool| {
        let mut config = SimConfig::new(12);
        config.net.p_drop = 0.3;
        config.net.delay_max = ms(10);
        let got = log();
        let (mut sim, a, b) = a_frame_every_millisecond(config, 40, &got);
        sim.run_until(at_ms(20));
        let held = if holds { sim.hold_frames(a, b) } else { 0 };
        sim.run_until(at_ms(100));
        (got.lock().unwrap().clone(), held)
    };
    let ((all, _), (rest, held)) = (run(false), run(true));
    assert!(held > 1, "several frames are under way");
    assert_eq!(rest.len() + held, all.len());
    assert!(rest.iter().all(|frame| all.contains(frame)));
}

/// A clock that starts again reads from zero, and what is spawned after that sets its timers by
/// it. The wall clock and the other nodes' clocks run on, and the run's header says what the
/// clock read before and after.
// D-215
#[test]
fn a_clock_that_starts_again_reads_from_zero_and_the_wall_clock_runs_on() {
    let mut sim = Sim::new(SimConfig::new(9));
    let node = sim.add_node_with_clock(7_000_000, 100_000);
    let other = sim.add_node();
    let (env, peer) = (sim.env(node), sim.env(other));
    sim.run_until(at_ms(100));
    assert_eq!(env.clock().now(), at_ms(117), "7 ms ahead and a tenth fast");
    let wall = env.clock().wall();
    sim.crash(node);
    sim.start_clock(node);
    assert_eq!(env.clock().now(), Instant::ZERO);
    assert_eq!(env.clock().wall(), wall);
    assert_eq!(peer.clock().now(), at_ms(100));
    let woke = log();
    let (clock, seen) = (env.clone(), woke.clone());
    env.clone().spawn("sleeper", async move {
        clock.clock().sleep(ms(11)).await;
        seen.lock().unwrap().push(clock.clock().now());
    });
    sim.run_until(at_ms(110));
    assert_eq!(*woke.lock().unwrap(), [at_ms(11)], "a tenth fast still");
    sim.run_until(at_ms(150));
    let read = |global| sim.run_header().node_time(node, at_ms(global));
    assert_eq!(read(50), Some(at_ms(62)), "before");
    assert_eq!(read(100), Some(Instant::ZERO));
    assert_eq!(read(150), Some(at_ms(55)), "after");
    let started = events(&sim)
        .iter()
        .filter(|e| **e == TraceEvent::ClockStarted { node })
        .count();
    assert_eq!(started, 1);
}

/// A crash of a machine that was suspended ends the standstill of its clock too, and the clock
/// goes on from there. So does what is spawned afterwards.
// D-296
#[test]
fn a_crash_ends_a_standstill_of_the_clock() {
    let mut sim = Sim::new(SimConfig::new(9));
    let node = sim.add_node();
    let env = sim.env(node);
    sim.run_until(at_ms(25));
    // It stood still before its machine did, and is suspended once however often it is asked for.
    sim.pause(node);
    sim.run_until(at_ms(30));
    sim.suspend(node);
    sim.suspend(node);
    sim.run_until(at_ms(45));
    assert_eq!(env.clock().now(), at_ms(30));
    sim.crash(node);
    sim.restart(node);
    let woke = log();
    let (clock, seen) = (env.clone(), woke.clone());
    env.clone().spawn("restarted", async move {
        clock.clock().sleep(ms(11)).await;
        seen.lock().unwrap().push(clock.clock().now());
    });
    sim.run_until(at_ms(55));
    let early = woke.lock().unwrap().len();
    assert_eq!(early, 0, "ten of its eleven milliseconds have passed");
    sim.run_until(at_ms(56));
    assert_eq!(*woke.lock().unwrap(), [at_ms(41)]);
    let told: Vec<TraceEvent> = events(&sim)
        .into_iter()
        .filter(|e| {
            matches!(
                e,
                TraceEvent::NodePaused { .. } | TraceEvent::ClockStopped { .. }
            )
        })
        .collect();
    assert_eq!(
        told,
        [
            TraceEvent::NodePaused { node },
            TraceEvent::ClockStopped { node }
        ]
    );
}

/// A machine stands still, its clock starts again at zero under a new process, and it stands still
/// a second time. The clock has counted neither standstill, and a timer that the new process set
/// waits for the second one alone.
// D-296
#[test]
fn a_clock_that_starts_again_after_a_standstill_and_stands_still_once_more_counts_neither() {
    let mut sim = Sim::new(SimConfig::new(9));
    let node = sim.add_node();
    let env = sim.env(node);
    sim.run_until(at_ms(10));
    sim.suspend(node);
    sim.run_until(at_ms(30));
    sim.resume(node);
    sim.run_until(at_ms(40));
    assert_eq!(env.clock().now(), at_ms(20));
    sim.crash(node);
    sim.start_clock(node);
    sim.restart(node);
    assert_eq!(env.clock().now(), Instant::ZERO);
    let woke = log();
    let (clock, seen) = (env.clone(), woke.clone());
    env.clone().spawn("restarted", async move {
        clock.clock().sleep(ms(11)).await;
        seen.lock().unwrap().push(clock.clock().now());
    });
    sim.run_until(at_ms(45));
    assert_eq!(env.clock().now(), at_ms(5));
    sim.suspend(node);
    sim.run_until(at_ms(65));
    assert_eq!(env.clock().now(), at_ms(5), "it stands still");
    sim.resume(node);
    sim.run_until(at_ms(70));
    let early = woke.lock().unwrap().len();
    assert_eq!(early, 0, "ten of its eleven milliseconds have passed");
    sim.run_until(at_ms(71));
    assert_eq!(*woke.lock().unwrap(), [at_ms(11)]);
}

// D-215
#[test]
#[should_panic(expected = "its timers are set by its clock")]
fn a_clock_does_not_start_again_under_a_process() {
    let mut sim = Sim::new(SimConfig::new(9));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("sleeper", async move {
        env.clock().sleep(ms(11)).await;
    });
    sim.start_clock(node);
}

#[test]
fn node_rng_is_seeded_and_independent_of_scheduling() {
    let draw = |seed| {
        let mut sim = Sim::new(SimConfig::new(seed));
        let n = sim.add_node();
        let rng = sim.env(n);
        (rng.rng().next_u64(), rng.rng().next_u64())
    };
    assert_eq!(draw(1), draw(1));
    assert_ne!(draw(1), draw(2));
    let mut sim = Sim::new(SimConfig::new(1));
    let (a, b) = (sim.add_node(), sim.add_node());
    assert_ne!(sim.env(a).rng().next_u64(), sim.env(b).rng().next_u64());
}

#[test]
fn equal_timestamps_fire_in_registration_order() {
    struct Recorder(Log<u8>, u8);
    impl std::task::Wake for Recorder {
        fn wake(self: Arc<Self>) {
            self.0.lock().unwrap().push(self.1);
        }
    }
    let mut sim = Sim::new(SimConfig::new(1));
    sim.add_node();
    let woken: Log<u8> = log();
    let at = Instant::from_nanos(50);
    {
        let mut st = sim.shared.lock();
        for id in [1u8, 2, 3] {
            st.register_timer(
                at,
                std::task::Waker::from(Arc::new(Recorder(woken.clone(), id))),
            );
        }
    }
    let mut wakers = Vec::new();
    sim.shared.lock().advance_to(at, &mut wakers);
    for waker in wakers {
        waker.wake();
    }
    assert_eq!(*woken.lock().unwrap(), [1, 2, 3]);
}

#[test]
fn equal_delivery_times_keep_send_order() {
    let mut config = SimConfig::new(6);
    config.net.delay_min = ms(5);
    config.net.delay_max = ms(5);
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let got: Log<u32> = log();
    let g = got.clone();
    let env_b = sim.env(b);
    env_b.clone().spawn("receiver", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        loop {
            let (_, msg) = sock.recv().await.unwrap();
            g.lock()
                .unwrap()
                .push(u32::from_be_bytes(msg[..].try_into().unwrap()));
        }
    });
    let env_a = sim.env(a);
    env_a.clone().spawn("sender", async move {
        let sock = env_a.net().bind(addr(1)).await.unwrap();
        for n in 0..10u32 {
            sock.send(addr(2), Bytes::copy_from_slice(&n.to_be_bytes()))
                .await
                .unwrap();
        }
    });
    sim.run_until(Instant::from_nanos(1_000_000_000));
    assert_eq!(*got.lock().unwrap(), (0..10).collect::<Vec<_>>());
}

/// `race` draws its poll order from the node's seeded stream, so a task with an
/// always-ready message source still fires its timer soon after it is due.
#[test]
fn race_lets_a_timer_fire_under_a_flood_of_ready_messages() {
    use std::pin::pin;

    use crate::{Either, race};

    const DEADLINE: Duration = Duration::from_millis(10);
    const PROCESSING: Duration = Duration::from_millis(1);
    // Ten polls reach the deadline; after that each poll fires the timer with
    // probability one half, so 64 more is a 2^-64 chance of failing per seed.
    const BOUND: u32 = 10 + 64;

    for seed in 0..100 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let n = sim.add_node();
        let env = sim.env(n);
        let polls: Log<u32> = log();
        let p = polls.clone();
        env.clone().spawn("flooded", async move {
            let deadline = env.clock().now() + DEADLINE;
            let mut count = 0u32;
            loop {
                count += 1;
                let message = pin!(std::future::ready(()));
                let timer = pin!(env.clock().sleep_until(deadline));
                match race(&env, message, timer).await {
                    // "Handle" the message; this is what lets virtual time move.
                    Either::Left(()) => env.clock().sleep(PROCESSING).await,
                    Either::Right(()) => break,
                }
            }
            p.lock().unwrap().push(count);
        });
        sim.run_until(Instant::from_nanos(10_000_000_000));
        let count = polls
            .lock()
            .unwrap()
            .first()
            .copied()
            .unwrap_or_else(|| panic!("seed {seed}: the timer never fired"));
        assert!(count <= BOUND, "seed {seed}: timer took {count} polls");
        assert!(
            count >= 10,
            "seed {seed}: timer fired before it was due after {count} polls"
        );
    }
}

#[test]
fn message_ids_correlate_send_delivery_and_drop() {
    let mut config = SimConfig::new(6);
    config.net.delay_min = ms(1);
    config.net.delay_max = ms(1);
    let mut sim = Sim::new(config);
    let (a, b) = (sim.add_node(), sim.add_node());
    let env_b = sim.env(b);
    env_b.clone().spawn("receiver", async move {
        let sock = env_b.net().bind(addr(2)).await.unwrap();
        loop {
            sock.recv().await.unwrap();
        }
    });
    let env_a = sim.env(a);
    env_a.clone().spawn("sender", async move {
        let sock = env_a.net().bind(addr(1)).await.unwrap();
        sock.send(addr(2), Bytes::from_static(b"one"))
            .await
            .unwrap();
        sock.send(addr(9), Bytes::from_static(b"nobody"))
            .await
            .unwrap();
    });
    sim.run_until(Instant::from_nanos(1_000_000_000));
    let ev = events(&sim);
    let ids: Vec<MessageId> = ev
        .iter()
        .filter_map(|e| match e {
            TraceEvent::MessageSent { id, .. } => Some(*id),
            _ => None,
        })
        .collect();
    assert_eq!(
        ids,
        [MessageId::new(0), MessageId::new(1)],
        "ids are sequential per simulation"
    );
    assert!(
        ev.iter()
            .any(|e| matches!(e, TraceEvent::MessageDelivered { id, .. } if *id == ids[0]))
    );
    assert!(ev.iter().any(|e| matches!(e, TraceEvent::MessageDropped { id, reason: DropReason::Unreachable, .. } if *id == ids[1])));
}

#[test]
fn partition_heal_block_and_restart_are_traced() {
    let mut sim = Sim::new(SimConfig::new(1));
    let (a, b, c) = (sim.add_node(), sim.add_node(), sim.add_node());
    sim.partition(&[a], &[c, b]);
    sim.heal();
    sim.partition(&[a], &[b]); // does not cover c: links, not a partition
    sim.block(b, c);
    sim.block(b, c); // already blocked: no second event
    sim.heal();
    sim.crash(b);
    sim.restart(b);
    let ev = events(&sim);
    let expected = vec![
        TraceEvent::PartitionStarted {
            groups: vec![vec![a], vec![b, c]],
        },
        TraceEvent::PartitionHealed {
            groups: vec![vec![a], vec![b, c]],
        },
        TraceEvent::LinkBlocked { from: a, to: b },
        TraceEvent::LinkBlocked { from: b, to: a },
        TraceEvent::LinkBlocked { from: b, to: c },
        TraceEvent::LinkUnblocked { from: a, to: b },
        TraceEvent::LinkUnblocked { from: b, to: a },
        TraceEvent::LinkUnblocked { from: b, to: c },
        TraceEvent::NodeCrashed { node: b },
        TraceEvent::NodeRestarted { node: b },
    ];
    assert_eq!(ev, expected);
    let started = sim
        .trace()
        .into_iter()
        .find(|r| matches!(r.event, TraceEvent::PartitionStarted { .. }))
        .unwrap();
    assert_eq!(
        started.node, None,
        "a symmetric partition belongs to the simulator, not a node"
    );
}

#[test]
fn every_env_handle_shares_the_node_stream() {
    let mut sim = Sim::new(SimConfig::new(1));
    let n = sim.add_node();
    let first = sim.env(n).rng().next_u64();
    let second = sim.env(n).rng().next_u64();
    let mut fresh = Sim::new(SimConfig::new(1));
    let m = fresh.add_node();
    let env = fresh.env(m);
    assert_eq!(
        (env.rng().next_u64(), env.rng().next_u64()),
        (first, second),
        "two handles continue one stream"
    );
}

/// Q13's stream per node and range (D-057): `n{id}/r{range}/protocol`, derived from
/// the seed and the name as every stream is (D-017). The same seed, node and range give
/// the same draws; another range, another node or another seed gives other draws; and
/// the draws are the ones moirae's derivation gives for that name, so the name is the
/// stream's identity and not an accident of the order streams were made in.
// PROPOSED(D-057): a named stream per node and range through the environment.
#[test]
fn a_range_stream_is_derived_from_the_seed_and_its_name() {
    let draws = |seed: u64, node: usize, range: u64| {
        let mut sim = Sim::new(SimConfig::new(seed));
        let nodes = [sim.add_node(), sim.add_node()];
        let rng = sim.env(nodes[node]).range_rng(range);
        [rng.next_u64(), rng.next_u64(), rng.next_u64()]
    };
    assert_eq!(draws(7, 0, 3), draws(7, 0, 3));
    assert_ne!(draws(7, 0, 3), draws(7, 0, 4));
    assert_ne!(draws(7, 0, 3), draws(7, 1, 3));
    assert_ne!(draws(7, 0, 3), draws(8, 0, 3));
    for (node, range, name) in [
        (0, 3, "n1/r3/protocol"),
        (1, 0, "n2/r0/protocol"),
        (1, u64::MAX, "n2/r18446744073709551615/protocol"),
    ] {
        let mut named = moirae_sched::stream(7, name);
        assert_eq!(
            draws(7, node, range),
            [named.next_u64(), named.next_u64(), named.next_u64()],
            "{name}"
        );
    }
}

/// Taking a range's stream and drawing from it perturbs no other stream (D-017,
/// D-057), node-wide or run-wide. The node's protocol and scheduling streams, another
/// node's, and another range's draw exactly what they draw when no such stream is
/// taken, however the takes and draws interleave with theirs; a node added after the
/// takes draws the same clock skew and drift from the run's `clock` stream; and a
/// scenario with drops, duplicates and random delays, whose task takes and draws range
/// streams in one run and not the other, records the same trace, so the `net` and
/// `sched` streams and the scheduler's choices did not move either.
// PROPOSED(D-057): a named stream per node and range through the environment.
#[test]
fn taking_a_range_stream_perturbs_no_other_stream() {
    let run = |take: bool| {
        let mut config = SimConfig::new(11);
        config.clock.max_skew = ms(50);
        config.clock.max_drift_ppm = 500;
        let mut sim = Sim::new(config);
        let (a, b) = (sim.add_node(), sim.add_node());
        let (env_a, env_b) = (sim.env(a), sim.env(b));
        let other = env_a.range_rng(2);
        let mut seen = Vec::new();
        for round in 0..4 {
            if take {
                let rng = env_a.range_rng(9);
                for _ in 0..=round {
                    rng.next_u64();
                }
                env_b.range_rng(9).next_u64();
                env_a.range_rng(100 + round).next_u64();
            }
            seen.push(env_a.rng().next_u64());
            seen.push(env_a.sched_rng().next_u64());
            seen.push(env_b.rng().next_u64());
            seen.push(env_b.sched_rng().next_u64());
            seen.push(other.next_u64());
        }
        let c = sim.add_node();
        let clock = {
            let st = sim.shared.lock();
            let node = &st.nodes[&c];
            (node.clock.skew_nanos, node.clock.drift_ppm)
        };
        (seen, clock)
    };
    let (quiet, taken) = (run(false), run(true));
    assert_ne!(quiet.1, (0, 0), "the clock faults drew nothing to compare");
    assert_eq!(quiet, taken);

    let trace = |take: bool| {
        let mut config = SimConfig::new(12);
        config.net.p_drop = 0.3;
        config.net.p_duplicate = 0.2;
        config.net.delay_min = ms(0);
        config.net.delay_max = ms(10);
        let mut sim = Sim::new(config);
        let (a, b) = (sim.add_node(), sim.add_node());
        let env_b = sim.env(b);
        env_b.clone().spawn("receiver", async move {
            let sock = env_b.net().bind(addr(2)).await.unwrap();
            loop {
                let (from, msg) = sock.recv().await.unwrap();
                sock.send(from, msg).await.unwrap();
            }
        });
        let env_a = sim.env(a);
        env_a.clone().spawn("sender", async move {
            let sock = env_a.net().bind(addr(1)).await.unwrap();
            for n in 0..30u32 {
                sock.send(addr(2), Bytes::copy_from_slice(&n.to_be_bytes()))
                    .await
                    .unwrap();
                env_a.clock().sleep(ms(1)).await;
            }
        });
        let env_r = sim.env(a);
        env_r.clone().spawn("ranges", async move {
            for range in 0..10 {
                if take {
                    env_r.range_rng(range).next_u64();
                    env_r.range_rng(7).next_u64();
                }
                env_r.clock().sleep(ms(2)).await;
            }
        });
        sim.run_until(Instant::from_nanos(200_000_000));
        sim.trace()
    };
    let (quiet, taken) = (trace(false), trace(true));
    assert!(
        quiet.iter().any(|r| matches!(
            r.event,
            TraceEvent::MessageDropped {
                reason: DropReason::Injected,
                ..
            }
        )),
        "the scenario dropped nothing, so the net stream was not exercised"
    );
    assert_eq!(quiet, taken);
}

/// A node's stream for a range is one stream however it is reached: every handle to
/// the node, and every call, continues the same sequence, as `rng` does (D-017).
// PROPOSED(D-057): a named stream per node and range through the environment.
#[test]
fn every_env_handle_continues_a_nodes_range_stream() {
    let mut sim = Sim::new(SimConfig::new(5));
    let n = sim.add_node();
    let first = sim.env(n).range_rng(4).next_u64();
    let second = sim.env(n).clone().range_rng(4).next_u64();
    let third = sim.env(n).range_rng(4).next_u64();
    let mut named = moirae_sched::stream(5, "n1/r4/protocol");
    assert_eq!(
        [first, second, third],
        [named.next_u64(), named.next_u64(), named.next_u64()]
    );
}

#[test]
fn fault_draws_do_not_move_when_the_policy_changes() {
    // D-017: the same seed under both policies produces the same drops and delays.
    let run = |policy: Policy| {
        let mut config = SimConfig::new(3);
        config.net.p_drop = 0.3;
        config.net.delay_min = ms(0);
        config.net.delay_max = ms(10);
        config.policy = Some(policy);
        let (sim, _) = ping_and_count(config, |_, _, _| {});
        sim.trace()
            .into_iter()
            .filter_map(|r| match r.event {
                TraceEvent::MessageDropped { id, reason, .. } => Some((id, reason)),
                _ => None,
            })
            .collect::<Vec<_>>()
    };
    let uniform = run(Policy::Uniform);
    let pct = run(Policy::Pct { depth: 3 });
    assert!(!uniform.is_empty());
    assert_eq!(uniform, pct);
}

#[test]
fn the_policy_comes_from_the_seed_unless_fixed() {
    assert_eq!(Sim::new(SimConfig::new(0)).policy(), Policy::Uniform);
    assert_eq!(
        Sim::new(SimConfig::new(2)).policy(),
        Policy::Pct { depth: 2 }
    );
    let mut config = SimConfig::new(2);
    config.policy = Some(Policy::Uniform);
    assert_eq!(Sim::new(config).policy(), Policy::Uniform);
    assert_eq!(
        SimConfig::run_length_hint_for(3, Duration::from_millis(1_400)),
        4_200
    );
}

#[test]
fn a_race_never_moves_a_protocol_draw() {
    // D-017: the protocol stream is untouched by however many times race polls.
    let draw_after = |races: u32| {
        let mut sim = Sim::new(SimConfig::new(5));
        let n = sim.add_node();
        let env = sim.env(n);
        let seen: Log<u64> = log();
        let s = seen.clone();
        env.clone().spawn("racer", async move {
            for _ in 0..races {
                let ready = std::pin::pin!(std::future::ready(()));
                let never = std::pin::pin!(std::future::pending::<()>());
                let _ = crate::race(&env, ready, never).await;
            }
            s.lock().unwrap().push(env.rng().next_u64());
        });
        sim.run_until(Instant::ZERO);
        seen.lock().unwrap()[0]
    };
    assert_eq!(draw_after(0), draw_after(50));
    let mut sim = Sim::new(SimConfig::new(5));
    let n = sim.add_node();
    let env = sim.env(n);
    assert_ne!(
        env.rng().next_u64(),
        env.sched_rng().next_u64(),
        "protocol and scheduling streams differ"
    );
}

/// A task that keeps itself runnable without letting virtual time move must fail the
/// run, not hang it.
#[test]
#[should_panic(expected = "busy loop")]
fn a_busy_loop_fails_the_run_instead_of_hanging() {
    let mut config = SimConfig::new(1);
    config.poll_budget = 500;
    let mut sim = Sim::new(config);
    let n = sim.add_node();
    sim.env(n).spawn("spinner", async {
        loop {
            YieldOnce(false).await;
        }
    });
    sim.run_until(Instant::from_nanos(1));
}

#[test]
#[should_panic(expected = "simulated task panic after await")]
fn a_detached_tasks_panic_reaches_the_simulator_caller() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    let timer = env.clone();
    env.spawn("panic-after-await", async move {
        timer.clock().sleep(ms(1)).await;
        panic!("simulated task panic after await");
    });
    sim.run_until(Instant::from_nanos(2_000_000));
}

/// With a latency range every operation takes time, and one in flight at a crash
/// never reaches the disk: the write below is issued and the node crashes while the
/// operation is still waiting, so nothing of it survives.
#[test]
fn filesystem_operations_take_time_and_one_in_flight_at_a_crash_is_lost() {
    let mut config = SimConfig::new(7);
    config.fs.latency_min = ms(2);
    config.fs.latency_max = ms(3);
    let mut sim = Sim::new(config);
    let n = sim.add_node();
    let env = sim.env(n);
    let done: Log<Instant> = log();
    let d = done.clone();
    env.clone().spawn("writer", async move {
        let fs = env.fs();
        let file = fs
            .open(Path::new("/f"), OpenOptions::new().write(true).create(true))
            .await
            .unwrap();
        fs.sync_dir(Path::new("/")).await.unwrap();
        file.write_at(0, Bytes::from_static(b"first"))
            .await
            .unwrap();
        file.sync().await.unwrap();
        d.lock().unwrap().push(env.clock().now());
        file.write_at(5, Bytes::from_static(b"second"))
            .await
            .unwrap();
        file.sync().await.unwrap();
        d.lock().unwrap().push(env.clock().now());
    });
    // Four operations of at least two milliseconds each precede the first mark.
    sim.run_for(ms(7));
    assert!(done.lock().unwrap().is_empty());
    while done.lock().unwrap().is_empty() {
        sim.run_for(ms(1));
    }
    assert!(done.lock().unwrap()[0] >= Instant::ZERO + ms(8));
    // Less than a millisecond has passed since the second write was issued, so it is
    // still in flight: crash now, and it never happened.
    sim.crash(n);
    assert_eq!(
        sim.durable_contents(n, Path::new("/f")).as_deref(),
        Some(&b"first"[..])
    );
    assert_eq!(done.lock().unwrap().len(), 1);
}

/// A scenario can make one node's disk slow for a while. The other node's disk keeps the
/// configuration's delay, an operation that is under way keeps the time it was given, and the
/// next call gives the node another delay.
// D-215
#[test]
fn a_disk_delay_is_one_nodes_and_holds_until_it_is_set_again() {
    let mut sim = Sim::new(SimConfig::new(7));
    let (a, b) = (sim.add_node(), sim.add_node());
    let synced: Log<(NodeId, u64, Instant)> = log();
    for node in [a, b] {
        let (env, synced) = (sim.env(node), synced.clone());
        env.clone().spawn("writer", async move {
            let fs = env.fs();
            let file = fs
                .open(Path::new("/f"), OpenOptions::new().write(true).create(true))
                .await
                .unwrap();
            for at in [10u64, 30, 60] {
                env.clock().sleep_until(at_ms(at)).await;
                file.sync().await.unwrap();
                synced.lock().unwrap().push((node, at, env.clock().now()));
            }
        });
    }
    sim.run_until(at_ms(20));
    sim.set_disk_delay(a, ms(7), ms(7));
    // The sync of 30 ms is under way when the delay goes back to nothing.
    sim.run_until(at_ms(35));
    sim.set_disk_delay(a, Duration::ZERO, Duration::ZERO);
    sim.run_until(at_ms(100));
    let mut synced = synced.lock().unwrap().clone();
    synced.sort_unstable();
    assert_eq!(
        synced,
        [
            (a, 10, at_ms(10)),
            (a, 30, at_ms(37)),
            (a, 60, at_ms(60)),
            (b, 10, at_ms(10)),
            (b, 30, at_ms(30)),
            (b, 60, at_ms(60)),
        ]
    );
    let set: Vec<TraceEvent> = events(&sim)
        .into_iter()
        .filter(|e| matches!(e, TraceEvent::DiskDelaySet { .. }))
        .collect();
    assert_eq!(
        set,
        [
            TraceEvent::DiskDelaySet {
                node: a,
                min: ms(7),
                max: ms(7),
            },
            TraceEvent::DiskDelaySet {
                node: a,
                min: Duration::ZERO,
                max: Duration::ZERO,
            },
        ]
    );
}

/// A scenario can make the writes of one node to some of its files slow. Its other writes, its syncs and
/// the other node's writes keep the configuration's delay, and a least time of zero ends it.
// D-331
#[test]
fn slow_writes_are_one_nodes_and_to_the_files_that_are_meant() {
    let mut sim = Sim::new(SimConfig::new(7));
    let (a, b) = (sim.add_node(), sim.add_node());
    let took: Log<(NodeId, &str, &str, Duration)> = log();
    for (node, at) in [(a, 0), (b, 0), (a, 50)] {
        let (env, took) = (sim.env(node), took.clone());
        env.clone().spawn("writer", async move {
            env.clock().sleep_until(at_ms(at)).await;
            let fs = env.fs();
            for path in ["/f", "/f.sst"] {
                let options = OpenOptions::new().write(true).create(true);
                let file = fs.open(Path::new(path), options).await.unwrap();
                let begin = env.clock().now();
                let bytes = Bytes::from_static(b"bytes");
                file.write_at(0, bytes).await.unwrap();
                let written = env.clock().now();
                file.sync().await.unwrap();
                let mut took = took.lock().unwrap();
                took.push((node, path, "write", written - begin));
                took.push((node, path, "sync", env.clock().now() - written));
            }
        });
    }
    let tables = |path: &Path| path.extension().is_some_and(|extension| extension == "sst");
    sim.slow_writes(a, tables, ms(7));
    sim.run_until(at_ms(30));
    let of_the_slow = vec![
        (a, "/f", "write", ms(0)),
        (a, "/f", "sync", ms(0)),
        (a, "/f.sst", "write", ms(7)),
        (a, "/f.sst", "sync", ms(0)),
    ];
    let taken = || std::mem::take(&mut *took.lock().unwrap());
    let (slow, other): (Vec<_>, Vec<_>) = taken().into_iter().partition(|one| one.0 == a);
    assert_eq!(slow, of_the_slow);
    assert_eq!(other.len(), 4);
    assert!(other.iter().all(|one| one.3.is_zero()), "{other:?}");
    sim.slow_writes(a, tables, Duration::ZERO);
    sim.run_until(at_ms(100));
    let after = taken();
    assert_eq!(after.len(), 4);
    assert!(after.iter().all(|one| one.3.is_zero()), "{after:?}");
}

/// A step is one poll, or one advance of time when nothing is runnable; a crash after
/// `run_steps` can therefore land between two tasks' polls at one instant.
#[test]
fn run_steps_takes_one_poll_at_a_time_and_advances_time_only_when_idle() {
    let mut sim = Sim::new(SimConfig::new(1));
    let n = sim.add_node();
    let env = sim.env(n);
    let done: Log<&'static str> = log();
    for name in ["a", "b", "c"] {
        let (env, d) = (env.clone(), done.clone());
        env.clone().spawn(name, async move {
            env.clock().sleep(ms(1)).await;
            d.lock().unwrap().push(name);
        });
    }
    // Three spawns are three runnable tasks: three polls register three timers.
    assert_eq!(sim.run_steps(3), 3);
    assert!(done.lock().unwrap().is_empty());
    assert_eq!(sim.now(), Instant::ZERO);
    // Nothing is runnable: the next step advances time to the timers, then one poll
    // completes one task, leaving the other two between polls at the same instant.
    assert_eq!(sim.run_steps(2), 2);
    assert_eq!(sim.now(), Instant::ZERO + ms(1));
    assert_eq!(done.lock().unwrap().len(), 1);
    assert_eq!(sim.run_steps(100), 2, "two polls remained, then nothing");
    assert_eq!(done.lock().unwrap().len(), 3);
}

#[test]
fn the_poll_budget_restarts_when_time_moves() {
    // 400 yields per millisecond for 10 ms is 4000 polls in total, but never more than
    // ~401 at one instant, so a budget of 500 is not exceeded.
    let mut config = SimConfig::new(1);
    config.poll_budget = 500;
    let mut sim = Sim::new(config);
    let n = sim.add_node();
    let env = sim.env(n);
    let done: Log<u32> = log();
    let d = done.clone();
    env.clone().spawn("bursty", async move {
        for _ in 0..10 {
            for _ in 0..400 {
                YieldOnce(false).await;
            }
            env.clock().sleep(ms(1)).await;
        }
        d.lock().unwrap().push(1);
    });
    sim.run_until(Instant::from_nanos(100_000_000));
    assert_eq!(*done.lock().unwrap(), [1]);
}

#[test]
fn bit_rot_flips_one_bit_per_block_at_crash_and_is_traced() {
    let mut config = SimConfig::new(3);
    config.fs.p_bitrot = 1.0;
    config.fs.block_size = 4;
    let mut sim = Sim::new(config);
    let n = sim.add_node();
    let env = sim.env(n);
    env.clone().spawn("writer", async move {
        let f = env.fs().open(Path::new("/f"), open_rw()).await.unwrap();
        f.write_at(0, Bytes::from_static(b"aaaabbbbcc"))
            .await
            .unwrap();
        f.sync().await.unwrap();
        env.fs().sync_dir(Path::new("/")).await.unwrap();
    });
    sim.run_until(Instant::ZERO);
    assert_eq!(
        sim.durable_contents(n, Path::new("/f")).unwrap(),
        b"aaaabbbbcc"
    );
    sim.crash(n);
    let rotted = sim.durable_contents(n, Path::new("/f")).unwrap();
    let original = b"aaaabbbbcc";
    let flipped: Vec<usize> = (0..original.len())
        .filter(|&i| rotted[i] != original[i])
        .collect();
    assert_eq!(
        flipped.len(),
        3,
        "one flipped byte per block, three blocks: {flipped:?}"
    );
    for i in flipped {
        assert_eq!(
            (rotted[i] ^ original[i]).count_ones(),
            1,
            "exactly one bit differs"
        );
    }
    let events: Vec<_> = events(&sim)
        .into_iter()
        .filter(|e| matches!(e, TraceEvent::BlockRotted { .. }))
        .collect();
    assert_eq!(events.len(), 3);
    assert!(
        matches!(&events[0], TraceEvent::BlockRotted { path, block: 0, offset, .. } if path == Path::new("/f") && *offset < 4)
    );
    // What the restarted node reads is the rotted content.
    let env = sim.env(n);
    let seen: Log<Bytes> = log();
    let s = seen.clone();
    env.clone().spawn("reader", async move {
        let f = env
            .fs()
            .open(Path::new("/f"), OpenOptions::new().read(true))
            .await
            .unwrap();
        let contents = f.read_at(0, 100).await.unwrap();
        s.lock().unwrap().push(contents);
    });
    sim.run_until(Instant::ZERO);
    assert_eq!(seen.lock().unwrap()[0][..], rotted[..]);
}

#[test]
fn no_bit_rot_by_default_and_none_on_empty_files() {
    let mut config = SimConfig::new(3);
    config.fs.p_bitrot = 1.0;
    let mut sim = Sim::new(config);
    let n = sim.add_node();
    let env = sim.env(n);
    env.clone().spawn("creator", async move {
        env.fs().open(Path::new("/empty"), open_rw()).await.unwrap();
        env.fs().sync_dir(Path::new("/")).await.unwrap();
    });
    sim.run_until(Instant::ZERO);
    sim.crash(n);
    assert!(
        sim.durable_contents(n, Path::new("/empty"))
            .unwrap()
            .is_empty()
    );
    assert!(
        !events(&sim)
            .iter()
            .any(|e| matches!(e, TraceEvent::BlockRotted { .. }))
    );
    let default = SimConfig::new(1);
    assert_eq!(default.fs.p_bitrot, 0.0);
    assert_eq!(default.fs.block_size, 4096);
}

#[test]
fn a_rename_without_sync_dir_may_be_lost_at_crash_but_never_both_or_neither() {
    let mut old_seen = 0;
    let mut new_seen = 0;
    for seed in 0..64 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let n = sim.add_node();
        let env = sim.env(n);
        env.clone().spawn("renamer", async move {
            let fs = env.fs();
            let f = fs.open(Path::new("/a"), open_rw()).await.unwrap();
            f.write_at(0, Bytes::from_static(b"data")).await.unwrap();
            f.sync().await.unwrap();
            fs.sync_dir(Path::new("/")).await.unwrap();
            fs.rename(Path::new("/a"), Path::new("/b")).await.unwrap();
            // no sync_dir: the rename may be lost
        });
        sim.run_until(Instant::ZERO);
        sim.crash(n);
        let a = sim.durable_contents(n, Path::new("/a"));
        let b = sim.durable_contents(n, Path::new("/b"));
        let old_name_kept = a.is_some();
        match (a, b) {
            (Some(bytes), None) => {
                old_seen += 1;
                assert_eq!(bytes, b"data");
                assert!(events(&sim).iter().any(|e| matches!(e, TraceEvent::DirectoryEntryLost { entry, op: DirEntryOp::Rename, .. } if entry == Path::new("/b"))));
            }
            (None, Some(bytes)) => {
                new_seen += 1;
                assert_eq!(bytes, b"data");
                assert!(
                    !events(&sim)
                        .iter()
                        .any(|e| matches!(e, TraceEvent::DirectoryEntryLost { .. }))
                );
            }
            other => {
                panic!("seed {seed}: the file must exist under exactly one name, got {other:?}")
            }
        }
        // The restarted node sees the same namespace.
        let env = sim.env(n);
        let listed: Log<Vec<std::path::PathBuf>> = log();
        let l = listed.clone();
        env.clone().spawn("lister", async move {
            let names = env.fs().read_dir(Path::new("/")).await.unwrap();
            l.lock().unwrap().push(names);
        });
        sim.run_until(Instant::ZERO);
        let names = listed.lock().unwrap()[0].clone();
        assert_eq!(names.len(), 1);
        assert_eq!(
            names[0].to_str().unwrap(),
            if old_name_kept { "a" } else { "b" }
        );
    }
    assert!(
        old_seen > 0 && new_seen > 0,
        "64 seeds: old {old_seen}, new {new_seen}"
    );
}

#[test]
fn sync_dir_makes_entries_durable_and_an_unsynced_create_may_vanish() {
    let mut vanished = 0;
    for seed in 0..32 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let n = sim.add_node();
        let env = sim.env(n);
        env.clone().spawn("creator", async move {
            let fs = env.fs();
            fs.open(Path::new("/synced"), open_rw()).await.unwrap();
            fs.sync_dir(Path::new("/")).await.unwrap();
            fs.open(Path::new("/unsynced"), open_rw()).await.unwrap();
        });
        sim.run_until(Instant::ZERO);
        sim.crash(n);
        assert!(
            sim.durable_contents(n, Path::new("/synced")).is_some(),
            "seed {seed}: a synced entry survives"
        );
        if sim.durable_contents(n, Path::new("/unsynced")).is_none() {
            vanished += 1;
            assert!(events(&sim).iter().any(|e| matches!(
                e,
                TraceEvent::DirectoryEntryLost {
                    op: DirEntryOp::Link,
                    ..
                }
            )));
        }
    }
    assert!(
        vanished > 0,
        "an unsynced create never vanished in 32 seeds"
    );
}

/// Two nodes on a lossy network, or three from 50 ms on, for 200 ms. Each sends its number to
/// both others every 5 ms. `change` is asked at 50 ms and at 100 ms, with the nodes so far.
fn chatter(
    seed: u64,
    mut change: impl FnMut(&mut Sim, u64, &mut dyn FnMut(&mut Sim)),
) -> (RunHeader, Trace) {
    let mut config = SimConfig::new(seed);
    config.net.p_drop = 0.05;
    config.net.delay_max = ms(4);
    config.clock.max_skew = ms(3);
    let mut sim = Sim::new(config);
    let mut join = |sim: &mut Sim| {
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("chatter", async move {
            let own = u16::try_from(node.get()).unwrap();
            let socket = env.net().bind(addr(own)).await.unwrap();
            loop {
                for to in (1..=3).filter(|to| *to != own) {
                    let said = Bytes::copy_from_slice(&own.to_be_bytes());
                    socket.send(addr(to), said).await.unwrap();
                }
                env.clock().sleep(ms(5)).await;
            }
        });
    };
    join(&mut sim);
    join(&mut sim);
    for at in [50, 100] {
        sim.run_until(Instant::ZERO + ms(at));
        change(&mut sim, at, &mut join);
    }
    sim.run_until(Instant::ZERO + ms(200));
    sim.finish()
}

/// How many messages `node` got before `until`, and how many from then on.
fn got(trace: &Trace, node: u32, until: Duration) -> (usize, usize) {
    let to_node = |record: &&TraceRecord| {
        record.node == Some(NodeId::new(node))
            && matches!(record.event, TraceEvent::MessageDelivered { .. })
    };
    let (before, after): (Vec<_>, Vec<_>) = trace
        .iter()
        .filter(to_node)
        .partition(|record| record.at < Instant::ZERO + until);
    (before.len(), after.len())
}

/// A simulation takes a node while it runs: what came before is a run's without it, it gets the
/// messages that were for nobody until then, and the run replays to the same records.
// D-264
#[test]
fn a_node_that_joins_a_running_simulation_replays() {
    for seed in 0..8 {
        let run = || {
            chatter(seed, |sim, at, join| {
                if at == 50 {
                    join(sim);
                }
            })
        };
        let (header, joined) = run();
        assert_eq!(joined, run().1, "seed {seed}");
        assert!(header.clock_of(NodeId::new(3)).is_some(), "seed {seed}");

        let (_, without) = chatter(seed, |_, _, _| {});
        let before = |trace: &Trace| -> Vec<TraceRecord> {
            let early = |record: &&TraceRecord| record.at < Instant::ZERO + ms(50);
            trace.iter().take_while(early).cloned().collect()
        };
        assert_eq!(before(&joined), before(&without), "seed {seed}");
        assert_eq!(got(&without, 3, ms(50)), (0, 0), "seed {seed}");
        let (early, late) = got(&joined, 3, ms(50));
        assert!(early == 0 && late > 20, "seed {seed}: {early}, {late}");
    }
}

/// A node leaves for good by a crash without a restart. It does nothing from then on, the
/// others go on without it, and the run replays to the same records.
// D-264
#[test]
fn a_node_that_leaves_a_running_simulation_for_good_replays() {
    let gone = NodeId::new(2);
    for seed in 0..8 {
        let run = || {
            chatter(seed, |sim, at, join| match at {
                50 => join(sim),
                _ => sim.crash(gone),
            })
        };
        let (_, trace) = run();
        assert_eq!(trace, run().1, "seed {seed}");

        let crashed = TraceEvent::NodeCrashed { node: gone };
        let left = trace.iter().position(|record| record.event == crashed);
        let (before, after) = trace.split_at(left.expect("the crash") + 1);
        let of = |records: &[TraceRecord]| records.iter().filter(|r| r.node == Some(gone)).count();
        assert!(of(before) > 0, "seed {seed}");
        assert_eq!(of(after), 0, "seed {seed}: a node that left did something");
        for stays in [1, 3] {
            let (_, late) = got(&trace, stays, ms(110));
            assert!(late > 10, "seed {seed}: node {stays} got {late}");
        }
    }
}

/// The length of a run is guessed from its nodes, its ranges and its time. With one range it is
/// the number that the scenarios with pinned traces were given, so none of them moves. With more
/// it is not below what was measured, so a run has at most depth - 1 change points on average.
// D-264
#[test]
fn the_hint_for_a_runs_length_counts_its_ranges() {
    let (ten, minute) = (Duration::from_secs(10), Duration::from_secs(60));
    assert_eq!(SimConfig::new(0).run_length_hint, 10_000);
    assert_eq!(SimConfig::run_length_hint_for(5, minute), 300_000);
    assert_eq!(SimConfig::run_length_hint_for(3, Duration::ZERO), 3);
    for ranges in [0, 1] {
        let hint = SimConfig::run_length_hint_with(5, ranges, minute);
        assert_eq!(hint, 300_000, "{ranges} ranges");
    }
    // Three nodes that stood still for ten seconds: their ranges, their polls and the hint.
    for (ranges, polls, expected) in [
        (1, 14_936, 30_000),
        (100, 26_972, 45_000),
        (300, 61_376, 75_000),
    ] {
        let hint = SimConfig::run_length_hint_with(3, ranges, ten);
        assert_eq!(hint, expected, "{ranges} ranges");
        assert!(hint >= polls, "{ranges} ranges: {hint} for {polls} polls");
    }
    // Whole polls: 3 and 3 x 299 / 200 make 7, and not 7.485.
    let short = SimConfig::run_length_hint_with(3, 299, Duration::from_millis(1));
    assert_eq!(short, 7);
    let thousand = SimConfig::run_length_hint_with(5, 1_000, minute);
    assert_eq!(thousand, 1_800_000);
    let endless = SimConfig::run_length_hint_with(5, u64::MAX, minute);
    assert_eq!(endless, u64::MAX);
}

/// A file with these bytes at `path` on `node`'s disk, synced with its name, and after it as many
/// writes of one byte to it as `more` says, which nobody syncs.
fn keeps(sim: &mut Sim, node: NodeId, path: &'static str, bytes: &'static [u8], more: u64) {
    let env = sim.env(node);
    env.clone().spawn("writer", async move {
        let (path, fs) = (Path::new(path), env.fs());
        let dir = path.parent().unwrap();
        fs.create_dir_all(dir).await.unwrap();
        let create = OpenOptions::new().write(true).create(true);
        let file = fs.open(path, create).await.unwrap();
        file.write_at(0, Bytes::from_static(bytes)).await.unwrap();
        file.sync().await.unwrap();
        fs.sync_dir(dir).await.unwrap();
        for i in 0..more {
            let at = bytes.len() as u64 + i;
            file.write_at(at, Bytes::from_static(b"?")).await.unwrap();
        }
    });
    sim.run_for(ms(1));
}

/// The names in `/d` on `node`'s disk that its next process finds, each with the file's bytes, and
/// none where it finds no `/d`.
fn finds(sim: &mut Sim, node: NodeId) -> Option<Vec<(String, Bytes)>> {
    let found: Log<Option<Vec<(String, Bytes)>>> = log();
    let (env, log) = (sim.env(node), found.clone());
    env.clone().spawn("next", async move {
        let mut files = None;
        if let Ok(names) = env.fs().read_dir(Path::new("/d")).await {
            let files = files.insert(Vec::new());
            for name in names {
                let (path, read) = (Path::new("/d").join(&name), OpenOptions::new().read(true));
                let file = env.fs().open(&path, read).await.unwrap();
                let bytes = file.read_at(0, 64).await.unwrap();
                files.push((name.display().to_string(), bytes));
            }
        }
        log.lock().unwrap().push(files);
    });
    sim.run_for(ms(1));
    let found = found.lock().unwrap().pop();
    found.expect("the next process ran")
}

/// Two nodes without power: the first with `/d/a` on its disk, the second with `/d/b`, and the first
/// disk has had more changes of its names.
fn two_disks() -> (Sim, NodeId, NodeId) {
    let mut sim = Sim::new(SimConfig::new(4));
    let (one, two) = (sim.add_node(), sim.add_node());
    for path in ["/d/x", "/d/y"] {
        keeps(&mut sim, one, path, b"gone", 0);
        let env = sim.env(one);
        env.clone().spawn("remover", async move {
            env.fs().remove_file(Path::new(path)).await.unwrap();
            env.fs().sync_dir(Path::new("/d")).await.unwrap();
        });
        sim.run_for(ms(1));
    }
    keeps(&mut sim, one, "/d/a", b"one", 0);
    keeps(&mut sim, two, "/d/b", b"two", 0);
    sim.crash(one);
    sim.crash(two);
    (sim, one, two)
}

/// A directory to which a person gives the name of another one has all of it from then on: what is on
/// it is there, also deeper down, nothing of the other one is, and its own name is free.
// D-309
#[test]
fn a_directory_that_is_moved_on_a_disk_has_all_of_the_other_ones_name() {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    let new = [("/d-g1/a", "new"), ("/d-g1/far/in/c", "new")];
    let old = [("/d/a", "old"), ("/d/in/b", "old"), ("/d-g10/a", "old")];
    for (path, bytes) in old.into_iter().chain(new) {
        keeps(&mut sim, node, path, bytes.as_bytes(), 0);
    }
    sim.crash(node);
    let mut disk = sim.take_disk(node);
    disk.move_dir(Path::new("/d-g1"), Path::new("/d"));
    sim.put_disk(node, disk);
    for (path, bytes) in [
        ("/d/a", Some("new")),
        ("/d/far/in/c", Some("new")),
        ("/d/in/b", None),
        ("/d-g1/a", None),
        ("/d-g10/a", Some("old")),
    ] {
        let there = sim.durable_contents(node, Path::new(path));
        assert_eq!(there, bytes.map(|b| b.as_bytes().to_vec()), "{path}");
    }
    let listed: Log<Vec<PathBuf>> = log();
    let (env, log) = (sim.env(node), listed.clone());
    env.clone().spawn("next", async move {
        for dir in ["/", "/d", "/d/far", "/d/far/in"] {
            let names = env.fs().read_dir(Path::new(dir)).await;
            log.lock().unwrap().push(names.expect("it is there"));
        }
        let gone = env.fs().read_dir(Path::new("/d-g1")).await;
        assert_eq!(gone.unwrap_err().kind(), std::io::ErrorKind::NotFound);
    });
    sim.run_for(ms(1));
    let names = |names: &[&str]| -> Vec<PathBuf> { names.iter().map(PathBuf::from).collect() };
    let expected = [&["d", "d-g10"][..], &["a", "far"], &["in"], &["c"]].map(names);
    assert_eq!(*listed.lock().unwrap(), expected);
}

/// A disk that goes into a node is all that the node has: nothing of the one before is left, and
/// what is on it is there under its old path, in a clone too. The node that it came from has an
/// empty one, on which the next process finds no directory.
// D-305
#[test]
fn a_disk_that_is_put_into_a_node_is_all_that_the_node_has() {
    let (mut sim, one, two) = two_disks();
    let file = |name: &str, bytes: &'static [u8]| (name.to_owned(), Bytes::from_static(bytes));
    let copy = {
        let disk = sim.take_disk(two);
        let copy = disk.clone();
        sim.put_disk(one, disk);
        copy
    };
    let moved = [
        TraceEvent::DiskTaken {
            node: two,
            files: 1,
        },
        TraceEvent::DiskPut {
            node: one,
            files: 1,
        },
    ];
    assert!(events(&sim).ends_with(&moved));
    let left = sim.durable_contents(two, Path::new("/d/b"));
    assert_eq!(left, None, "the file stayed behind without its directory");
    assert_eq!(sim.durable_contents(one, Path::new("/d/a")), None);
    assert_eq!(sim.durable_names(one, Path::new("/d")), [Path::new("b")]);
    assert_eq!(finds(&mut sim, one), Some(vec![file("b", b"two")]));
    assert_eq!(finds(&mut sim, two), None, "nothing is mounted there");

    // The older copy goes back after the node went on and wrote more.
    keeps(&mut sim, one, "/d/c", b"new", 0);
    let both = vec![file("b", b"two"), file("c", b"new")];
    assert_eq!(finds(&mut sim, one), Some(both));
    sim.crash(one);
    sim.put_disk(one, copy);
    assert_eq!(finds(&mut sim, one), Some(vec![file("b", b"two")]));
    sim.crash(one);
    sim.put_disk(one, Disk::empty());
    assert!(events(&sim).ends_with(&[TraceEvent::DiskPut {
        node: one,
        files: 0
    }]));
    assert_eq!(finds(&mut sim, one), None);
}

/// A harness reads the names on a disk again only when their number has moved. So each disk that is
/// taken out or put in moves the node's number up, whatever happened to that disk elsewhere.
// D-305
#[test]
fn a_disk_that_is_taken_or_put_moves_the_number_of_the_names_up() {
    let (mut sim, one, two) = two_disks();
    let (high, low) = (sim.durable_version(one), sim.durable_version(two));
    assert!(low < high, "the second disk's number is the lower one");
    let disk = sim.take_disk(two);
    let taken = sim.durable_version(two);
    assert!(taken > low, "taken: {low}, then {taken}");
    sim.put_disk(one, disk);
    let put = sim.durable_version(one);
    assert!(put > high, "put: {high}, then {put}");
}

/// A file that is made on a disk that was put in takes the place of none that came with it, also
/// where more files were made on that disk than its new node has ever made.
// D-305
#[test]
fn a_new_file_takes_the_place_of_none_on_a_disk_that_was_put_in() {
    let (mut sim, one, two) = two_disks();
    let disk = sim.take_disk(one);
    sim.put_disk(two, disk);
    let mut files = vec![("a".to_owned(), Bytes::from_static(b"one"))];
    for (path, name) in [("/d/e", "e"), ("/d/f", "f"), ("/d/g", "g")] {
        keeps(&mut sim, two, path, name.as_bytes(), 0);
        files.push((name.to_owned(), Bytes::from_static(name.as_bytes())));
        let found = finds(&mut sim, two);
        assert_eq!(found.as_ref(), Some(&files), "after {path} was made");
    }
}

/// A file that is still open from before its node's disk changed names none afterwards: not one
/// that came with the new disk, not one that is made on it later, and not itself once its own disk
/// is back.
// D-305
#[test]
fn a_file_that_is_open_from_before_names_none_on_the_next_disk() {
    let mut sim = Sim::new(SimConfig::new(5));
    let (one, two) = (sim.add_node(), sim.add_node());
    keeps(&mut sim, one, "/d/a", b"one", 0);
    keeps(&mut sim, two, "/d/b", b"two", 0);
    let (env, opened) = (sim.env(one), log());
    let out: Log<SimFile> = opened.clone();
    env.clone().spawn("opener", async move {
        let write = OpenOptions::new().write(true);
        let file = env.fs().open(Path::new("/d/a"), write).await.unwrap();
        out.lock().unwrap().push(file);
    });
    sim.run_for(ms(1));
    let open = opened.lock().unwrap().pop().unwrap();
    sim.crash(one);
    sim.crash(two);
    let (own, other) = (sim.take_disk(one), sim.take_disk(two));
    let file = |name: &str, bytes: &'static [u8]| (name.to_owned(), Bytes::from_static(bytes));
    let disks = [
        (Disk::empty(), None),
        (other, Some(file("b", b"two"))),
        (own, Some(file("a", b"one"))),
    ];
    for (disk, came) in disks {
        sim.put_disk(one, disk);
        keeps(&mut sim, one, "/d/new", b"new", 0);
        let (file_before, wrote) = (open.clone(), log());
        let done: Log<Option<std::io::ErrorKind>> = wrote.clone();
        sim.env(one).spawn("holder", async move {
            let written = file_before.write_at(0, Bytes::from_static(b"XX")).await;
            done.lock().unwrap().push(written.err().map(|e| e.kind()));
        });
        sim.run_for(ms(1));
        let wrote = wrote.lock().unwrap().pop().unwrap();
        let files: Vec<_> = came.into_iter().chain([file("new", b"new")]).collect();
        let found = (finds(&mut sim, one), wrote);
        assert_eq!(found, (Some(files), Some(std::io::ErrorKind::NotFound)));
        sim.crash(one);
    }
}

/// What a scenario has set for a node stays with the node when its disk goes: how long its
/// operations take, and what it refuses next, by the kind of the operation or by their count.
// D-305
#[test]
fn a_nodes_delay_and_its_refusals_do_not_go_with_its_disk() {
    let (mut sim, one, two) = two_disks();
    sim.set_disk_delay(one, ms(3), ms(3));
    let fs = sim.env(one).fs().clone();
    fs.refuse_next(Refused::SyncDir, |_| true);
    fs.refuse_after(3, std::io::ErrorKind::Other);
    let disk = sim.take_disk(one);
    sim.put_disk(two, disk);
    sim.put_disk(one, Disk::empty());
    assert!(fs.refusal_is_due());
    assert!(!sim.env(two).fs().refusal_is_due());
    let made = |sim: &mut Sim, node: NodeId| {
        let (env, times) = (sim.env(node), log());
        let done: Log<(Duration, bool)> = times.clone();
        env.clone().spawn("maker", async move {
            let began = env.clock().now();
            env.fs().create_dir_all(Path::new("/d")).await.unwrap();
            let refused = env.fs().sync_dir(Path::new("/d")).await.is_err();
            let took = env.clock().now().duration_since(began);
            done.lock().unwrap().push((took, refused));
        });
        sim.run_for(ms(20));
        times.lock().unwrap().pop().unwrap()
    };
    let (took, refused) = made(&mut sim, one);
    assert!(refused && ms(5) < took && took < ms(7), "{took:?}");
    let (_, refused) = made(&mut sim, one);
    assert!(refused, "the refusal of the fourth operation is gone");
    assert_eq!(made(&mut sim, two), (Duration::ZERO, false));
}

/// A disk that is taken out and put back leaves the run as it was, but for the two events: nothing
/// is drawn for it, and the next loss of power draws for each file what it would have drawn, also
/// for one that has lost its name.
// D-305
#[test]
fn a_disk_that_comes_back_whole_leaves_the_run_as_it_was() {
    for seed in 0..20 {
        let run = |away: bool| {
            let mut config = SimConfig::new(seed);
            config.fs.p_bitrot = 0.3;
            config.fs.block_size = 2;
            let mut sim = Sim::new(config);
            let node = sim.add_node();
            // The one that loses its name was made between the two others, and their names are
            // not in the order in which they were made: a loss of power draws in that order.
            keeps(&mut sim, node, "/d/z", b"zeroth", 3);
            keeps(&mut sim, node, "/d/a", b"first", 3);
            keeps(&mut sim, node, "/d/b", b"second", 3);
            let env = sim.env(node);
            env.clone().spawn("remover", async move {
                env.fs().remove_file(Path::new("/d/a")).await.unwrap();
                env.fs().sync_dir(Path::new("/d")).await.unwrap();
            });
            sim.run_for(ms(1));
            sim.crash(node);
            if away {
                let drawn = sim.shared.lock().fs_stream.clone();
                let disk = sim.take_disk(node);
                sim.put_disk(node, disk);
                assert_eq!(sim.shared.lock().fs_stream, drawn, "seed {seed}: drawn");
            }
            sim.restart(node);
            keeps(&mut sim, node, "/d/c", b"third", 3);
            sim.crash(node);
            let found = finds(&mut sim, node);
            let mut trace = sim.trace();
            let whole = trace.len();
            trace.retain(|r| {
                !matches!(
                    r.event,
                    TraceEvent::DiskTaken { .. } | TraceEvent::DiskPut { .. }
                )
            });
            (whole - trace.len(), found, trace)
        };
        let (taken, stayed) = (run(true), run(false));
        assert_eq!((taken.0, stayed.0), (2, 0), "seed {seed}");
        assert_eq!(taken.1, stayed.1, "seed {seed}: what the node finds");
        assert!(taken.2 == stayed.2, "seed {seed}: the traces differ");
    }
}

const TAKES: fn(&mut Sim, NodeId) = |sim, node| drop(sim.take_disk(node));
const PUTS: fn(&mut Sim, NodeId) = |sim, node| sim.put_disk(node, Disk::empty());

/// What `call` on the disk of `node` says, which has to refuse.
fn refused(sim: &mut Sim, node: NodeId, call: fn(&mut Sim, NodeId)) -> String {
    let tried = std::panic::AssertUnwindSafe(|| call(sim, node));
    let refused = std::panic::catch_unwind(tried).expect_err("the disk moved");
    let said = refused.downcast_ref::<String>().expect("a text");
    assert!(said.contains("only after a crash"), "{said}");
    said.clone()
}

/// Only a node that has lost its power gives its disk or takes one in place of one with files.
/// While a process runs, after a kill, and once the node starts again, what waits for a sync has no
/// place in a [`Disk`], and the call says to crash the node first. After the crash a disk holds what
/// is durable and no more.
// D-305, D-306
#[test]
fn a_disk_moves_only_while_its_node_is_without_power() {
    let refusal = |sim: &mut Sim, node: NodeId| {
        for call in [TAKES, PUTS] {
            refused(sim, node, call);
        }
    };
    let path = Path::new("/d/a");
    let mut sim = Sim::new(SimConfig::new(6));
    let node = sim.add_node();
    // Nothing is on this one yet, so another could be mounted there.
    refused(&mut sim, node, TAKES);
    keeps(&mut sim, node, "/d/a", b"safe", 2);
    refusal(&mut sim, node);
    sim.kill(node);
    assert_eq!(sim.unsynced(node, path), 2, "the kill left them");
    refusal(&mut sim, node);
    sim.crash(node);
    let kept = sim
        .durable_contents(node, path)
        .expect("its name is durable");
    let disk = sim.take_disk(node);
    sim.put_disk(node, disk);
    assert_eq!(
        finds(&mut sim, node),
        Some(vec![("a".to_owned(), kept.into())])
    );
    refusal(&mut sim, node);
    sim.crash(node);
    sim.restart(node);
    refusal(&mut sim, node);
    sim.crash(node);
    sim.kill(node);
    refusal(&mut sim, node);
}

/// A disk is mounted under a process that runs and has nothing on its own: the process finds what
/// is on it at its next look, nothing is drawn for that, and from then on it is the node's disk.
// D-306
#[test]
fn a_disk_can_be_mounted_under_a_process_that_has_nothing_on_its_own() {
    let (mut sim, _, node) = two_disks();
    let own = sim.take_disk(node);
    sim.restart(node);
    let looks: Log<usize> = log();
    let (env, seen) = (sim.env(node), looks.clone());
    env.clone().spawn("waits", async move {
        // The directory that the disk is mounted over.
        env.fs().create_dir_all(Path::new("/d")).await.unwrap();
        loop {
            let names = env.fs().read_dir(Path::new("/d")).await.unwrap();
            seen.lock().unwrap().push(names.len());
            env.clock().sleep(ms(10)).await;
        }
    });
    sim.run_for(ms(15));
    let drawn = sim.shared.lock().fs_stream.clone();
    sim.put_disk(node, own);
    assert_eq!(sim.shared.lock().fs_stream, drawn, "drawn");
    let put = TraceEvent::DiskPut { node, files: 1 };
    assert_eq!(events(&sim).last(), Some(&put));
    sim.run_for(ms(10));
    assert_eq!(*looks.lock().unwrap(), [0, 0, 1]);
    refused(&mut sim, node, PUTS);
    sim.crash(node);
    let kept = ("b".to_owned(), Bytes::from_static(b"two"));
    assert_eq!(finds(&mut sim, node), Some(vec![kept]));
}

/// A node with `/d` on its disk, whose process does `uses` and then runs on for as long as the
/// test does.
fn runs<F>(uses: impl FnOnce(SimEnv) -> F) -> (Sim, NodeId)
where
    F: Future<Output = ()> + Send + 'static,
{
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    let (env, uses) = (sim.env(node), uses(sim.env(node)));
    env.clone().spawn("runs", async move {
        env.fs().create_dir_all(Path::new("/d")).await.unwrap();
        uses.await;
        std::future::pending::<()>().await;
    });
    sim.run_for(ms(1));
    (sim, node)
}

/// `/d/a`, new and with one byte in it.
async fn makes(env: &SimEnv) -> SimFile {
    let create = OpenOptions::new().write(true).create_new(true);
    let file = env.fs().open(Path::new("/d/a"), create).await.unwrap();
    file.write_at(0, Bytes::from_static(b"a")).await.unwrap();
    file
}

/// No disk is mounted over one with a file on it, also where everything on that is synced.
// D-306
#[test]
fn no_disk_is_mounted_over_a_file() {
    let (mut sim, node) = runs(|env| async move {
        makes(&env).await.sync().await.unwrap();
        env.fs().sync_dir(Path::new("/d")).await.unwrap();
        env.clock().sleep(ms(5)).await;
        env.fs().remove_file(Path::new("/d/a")).await.unwrap();
        env.fs().sync_dir(Path::new("/d")).await.unwrap();
    });
    let said = refused(&mut sim, node, PUTS);
    assert!(said.ends_with("has a file"), "{said}");
    // Once the file is gone, one is.
    sim.run_for(ms(10));
    PUTS(&mut sim, node);
}

/// No disk is mounted over one on which something waits for a sync, though no file has a name
/// there: the changes of the names, or the bytes of the file that had one.
// D-306
#[test]
fn no_disk_is_mounted_over_what_waits_for_a_sync() {
    let (mut sim, node) = runs(|env| async move {
        makes(&env).await.sync().await.unwrap();
        env.fs().remove_file(Path::new("/d/a")).await.unwrap();
        env.clock().sleep(ms(5)).await;
        env.fs().sync_dir(Path::new("/d")).await.unwrap();
    });
    let said = refused(&mut sim, node, PUTS);
    assert!(said.ends_with("waits for a sync"), "the names: {said}");
    sim.run_for(ms(10));
    PUTS(&mut sim, node);

    let (mut sim, node) = runs(|env| async move {
        drop(makes(&env).await);
        env.fs().remove_file(Path::new("/d/a")).await.unwrap();
        env.fs().sync_dir(Path::new("/d")).await.unwrap();
    });
    let said = refused(&mut sim, node, PUTS);
    assert!(said.ends_with("waits for a sync"), "the bytes: {said}");
}

/// No disk is mounted over one of which the process has a file open, though that has no name and
/// nothing waits for a sync: the process would go on with it, or with a clone, under a real mount,
/// and here each use of it would be an error.
// D-306
#[test]
fn no_disk_is_mounted_under_an_open_file() {
    let (mut sim, node) = runs(|env| async move {
        let file = makes(&env).await;
        file.sync().await.unwrap();
        env.fs().remove_file(Path::new("/d/a")).await.unwrap();
        env.fs().sync_dir(Path::new("/d")).await.unwrap();
        let clone = file.clone();
        env.clock().sleep(ms(5)).await;
        drop(file);
        env.clock().sleep(ms(5)).await;
        drop(clone);
    });
    let said = refused(&mut sim, node, PUTS);
    assert!(said.ends_with("still open"), "{said}");
    sim.run_for(ms(6));
    let said = refused(&mut sim, node, PUTS);
    assert!(said.ends_with("still open"), "its clone: {said}");
    sim.run_for(ms(5));
    PUTS(&mut sim, node);
}
