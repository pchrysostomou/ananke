//! Who keeps a receive slot on a real `snapshot` task, and who loses it (RAFT.md §1, D-238).

use super::*;

/// Three more ranges that the node has no replica of, beside the one that [`Fed`] streams.
const OTHERS: [RangeId; 3] = [RangeId(6), RangeId(7), RangeId(8)];
/// The leader of these ranges. The node has no route to it, and nobody listens where its chunks
/// come from.
const DEAF: ServerId = ServerId(4);

/// A receiver with `cap` slots that has a placeholder of each range, under `variants`.
async fn capped<E: Environment>(
    env: &E,
    cap: usize,
    variants: NodeVariants,
) -> (Task<E>, Follower<E>) {
    capped_with(env, Has::Placeholder, cap, variants).await
}

/// The same, and `has` says what it has of the range that [`Fed`] streams.
async fn capped_with<E: Environment>(
    env: &E,
    has: Has,
    cap: usize,
    variants: NodeVariants,
) -> (Task<E>, Follower<E>) {
    let (mut receiver, _, _, answered) = receiver_at(env, EngineVariant::Correct, 7000, has).await;
    lock(&receiver.placeholders).extend(OTHERS);
    receiver.variants = variants;
    receiver.plan = Snapshots::new("/n1", ServerId(1), cap, variants);
    if matches!(has, Has::Replica) {
        let spans = vec![
            KeyPrefix::group(R2.get()).span(),
            range().start..range().end,
        ];
        receiver.plan.host(R2, spans);
    }
    (receiver, answered)
}

/// `range`'s leader sends the first chunk of its stream. How many slots are taken then, and
/// how many streams wait for one.
async fn first_chunk<E: Environment>(receiver: &mut Task<E>, range: RangeId) -> (usize, usize) {
    let chunk = first_of(3, 1, "000001.sst");
    receiver.chunk(range, asker(DEAF), chunk).await;
    let meters = receiver.plan.meters();
    (meters.receiving, meters.waiting)
}

/// The slots that went from one stream to another in `trace`: whose it was, and whose it is.
fn passed(trace: &[ananke_env::sim::TraceRecord]) -> Vec<((u64, u64), (u64, u64))> {
    let slot = |record: &ananke_env::sim::TraceRecord| match record.event {
        TraceEvent::RaftSnapshotSlotPassed {
            server: 1,
            range,
            from,
            by_range,
            by,
        } => Some(((range, from), (by_range, by))),
        _ => None,
    };
    trace.iter().filter_map(slot).collect()
}

/// A leader whose address does not lead back hears no answer. It sends its first chunk again and
/// again, gives its stream up and begins it anew, for as long as it leads. So its slot is never
/// silent, and its stream never gets further. The next stream gets the slot as soon as that has
/// lasted longer than it may, and the leader then waits as one that never had a slot. On the
/// node before, the next stream waits for as long as the other one leads.
// D-238: a slot whose stream stands still goes to one that asks.
#[test]
fn a_leader_that_hears_no_answer_loses_its_slot_to_the_next_stream_that_asks() {
    for variants in [
        NodeVariants::correct(),
        NodeVariants::of(&[NodeVariant::StuckSlotIsKept]),
    ] {
        let ((got_it, patience, timeout, meters), trace) = on_a_node(move |env| async move {
            let (mut receiver, answered) = capped(&env, 1, variants).await;
            let (patience, timeout) = (receiver.slot_patience(), receiver.chunk_timeout());
            let began = env.clock().now();
            assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, 0));
            let mut got_it = None;
            for _ in 0..40 {
                // The leader that hears nothing goes on at every timeout, and so does the other.
                env.clock().sleep(timeout).await;
                first_chunk(&mut receiver, OTHERS[0]).await;
                let asked = env.clock().now().duration_since(began);
                let chunk = first_of(2, TAKES[0], "000001.sst");
                receiver.chunk(R2, asker(FOLLOWER), chunk).await;
                let answers = arriving(&env, &answered).await;
                let [Message::InstallSnapshotResponse { status, .. }] = answers[..] else {
                    panic!("one answer: {answers:?}");
                };
                if status != SnapshotStatus::Waiting {
                    assert_eq!(status, SnapshotStatus::More);
                    got_it = Some(asked);
                    break;
                }
            }
            first_chunk(&mut receiver, OTHERS[0]).await;
            (got_it, patience, timeout, receiver.plan.meters())
        });
        assert_eq!(
            patience,
            timeout * 10,
            "five times one chunk, and as long again"
        );
        let slots = (meters.receiving, meters.waiting, meters.passed_on);
        if variants == NodeVariants::correct() {
            let at = got_it.expect("the next stream gets the slot");
            // One round of the loop is a timeout and what an answer takes to arrive.
            assert!(at > patience && at < patience + timeout * 2, "after {at:?}");
            assert_eq!(slots, (1, 1, 1));
            let lost = (OTHERS[0].get(), DEAF.0);
            assert_eq!(passed(&trace), [(lost, (R2.get(), FOLLOWER.0))]);
        } else {
            assert_eq!((got_it, slots), (None, (1, 1, 0)));
            assert_eq!(passed(&trace), []);
        }
    }
}

/// The leader of a range that the node has a replica of begins a stream and is gone. The next
/// leader's log goes back to where the replica is, so the range goes on by appends, and this task
/// hears nothing of it any more: neither a chunk of the next leader nor the range's removal. Its
/// slot goes to the next stream that asks, as soon as it has stood still for longer than it may.
/// On the node before it is taken for as long as the process runs.
// D-238: a slot whose stream stands still goes to one that asks (#394).
#[test]
fn a_slot_whose_range_goes_on_by_the_next_leaders_log_goes_to_a_stream_that_asks() {
    for (variants, kept) in [
        (NodeVariants::correct(), None),
        (
            NodeVariants::of(&[NodeVariant::StuckSlotIsKept]),
            Some(Duration::from_secs(5)),
        ),
    ] {
        let (_, trace) = on_a_node(move |env| async move {
            let (mut receiver, _answered) = capped_with(&env, Has::Replica, 1, variants).await;
            assert_eq!(first_chunk(&mut receiver, R2).await, (1, 0));
            env.clock().sleep(receiver.slot_patience()).await;
            assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, 1));
            let longer = kept.unwrap_or(Duration::from_millis(1));
            env.clock().sleep(longer).await;
            let waiting = usize::from(kept.is_some());
            assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, waiting));
        });
        let handed_on = ((R2.get(), DEAF.0), (OTHERS[0].get(), DEAF.0));
        let expected = if kept.is_none() {
            vec![handed_on]
        } else {
            vec![]
        };
        assert_eq!(passed(&trace), expected);
    }
}

/// A leader begins its stream again before the end, as after a cut that lasted longer than it goes
/// on unanswered. It hears an answer to every chunk of its second pass, and what it sends has been
/// in the slot before, so the stream stands still. Its slot goes to one that asks as if no chunk had
/// come. If the second pass comes one chunk further than the first, the stream has all its time
/// again. A leader whose link goes down again and again would keep the slot otherwise, and never end.
// D-238: a slot whose stream stands still goes to one that asks.
#[test]
fn a_stream_that_is_begun_again_has_to_come_further_than_before() {
    for further in [false, true] {
        let (_, trace) = on_a_node(move |env| async move {
            let (mut receiver, answered) = capped(&env, 1, NodeVariants::correct()).await;
            let patience = receiver.slot_patience();
            let mut fed = Fed::open(&env).await;
            // The first pass ends with the second file, which comes in more than one chunk.
            let mut chunks = 0;
            while fed.sender.acknowledged() != (2, 0) {
                let (_, step) = fed.step(&env, (&mut receiver, &answered), false).await;
                assert_eq!(step, Step::Resume);
                chunks += 1;
            }
            assert!(chunks > 2, "a file in several chunks: {chunks}");
            let since = env.clock().now();
            env.clock().sleep(patience / 2).await;
            fed.sender.restart();
            for _ in 0..chunks + usize::from(further) {
                let (_, step) = fed.step(&env, (&mut receiver, &answered), false).await;
                assert_eq!(step, Step::Resume);
            }
            assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, 1));
            let gone = env.clock().now().duration_since(since);
            assert!(gone < patience, "asked too late: {gone:?}");
            let rest = patience - gone + Duration::from_millis(1);
            env.clock().sleep(rest).await;
            let waiting = usize::from(further);
            assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, waiting));
        });
        let handed_on = ((R2.get(), FOLLOWER.0), (OTHERS[0].get(), DEAF.0));
        let expected = if further { vec![] } else { vec![handed_on] };
        assert_eq!(passed(&trace), expected, "one chunk further: {further}");
    }
}

/// The node was too busy to take a stream's next chunk, and it waits in the node's queue. Its
/// stream did not stand still. If the chunk is a step on, the stream has all its time again.
// D-238: a slot whose stream stands still goes to one that asks.
#[test]
fn a_chunk_in_the_nodes_queue_keeps_the_slot_of_its_stream() {
    let (_, trace) = on_a_node(|env| async move {
        let (mut receiver, _answered) = capped(&env, 1, NodeVariants::correct()).await;
        let longer = receiver.slot_patience() + Duration::from_millis(1);
        assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, 0));
        env.clock().sleep(longer).await;
        let mut message = first_of(3, 1, "000001.sst");
        if let Message::InstallSnapshot { offset, .. } = &mut message {
            *offset = 700;
        }
        let Asker { id: from, sender } = asker(DEAF);
        receiver.snaps.push(SnapJob::Chunk {
            range: OTHERS[0],
            from,
            sender,
            message,
        });
        assert_eq!(first_chunk(&mut receiver, OTHERS[1]).await, (1, 1));
        let job = receiver.snaps.pop().await.expect("the chunk");
        receiver.job(job).await;
        assert_eq!(first_chunk(&mut receiver, OTHERS[1]).await, (1, 1));
        assert_eq!(receiver.plan.meters().passed_on, 0, "it got further");
        env.clock().sleep(longer).await;
        // Another stream's chunk keeps nothing, be it of the same leader or of the same range.
        for (range, from) in [(OTHERS[2], from), (OTHERS[0], FOLLOWER)] {
            let message = first_of(3, 1, "000001.sst");
            receiver.snaps.push(SnapJob::Chunk {
                range,
                from,
                sender,
                message,
            });
        }
        assert_eq!(first_chunk(&mut receiver, OTHERS[1]).await, (1, 0));
    });
    let [lost, next] = [OTHERS[0], OTHERS[1]].map(|range| (range.get(), DEAF.0));
    assert_eq!(passed(&trace), [(lost, next)]);
}

/// The task makes an install that takes longer than a stream may stand still. It takes in nothing
/// meanwhile, and another stream was in the middle. That one keeps its slot behind the install,
/// whoever asks first, and has as much time left as it had. So it is behind an install that makes
/// a replica, and behind one onto a replica, which the task makes once the `raft` task has given
/// it the repair.
// D-238: a slot whose stream stands still goes to one that asks.
#[test]
fn a_long_install_costs_no_other_stream_its_slot() {
    for has in [Has::Placeholder, Has::Replica] {
        behind_a_long_install(has);
    }
}

fn behind_a_long_install(has: Has) {
    let (_, trace) = on_a_node(move |env| async move {
        let correct = NodeVariants::correct();
        let (mut receiver, answered) = capped_with(&env, has, 2, correct).await;
        let patience = receiver.slot_patience();
        let mut fed = Fed::open(&env).await;
        let clock = env.clone();
        let slow = async move { clock.clock().sleep(patience * 2).await };
        *lock(&receiver.at_the_switch) = Some(Box::pin(slow));
        // The other stream begins behind the chunks before the last one of the stream that is
        // installed, and half of its time is gone when the install begins.
        while !matches!(
            fed.sender.chunk(&env, 700).await.expect("a chunk"),
            Message::InstallSnapshot { done: true, .. }
        ) {
            let (_, step) = fed.step(&env, (&mut receiver, &answered), false).await;
            assert_eq!(step, Step::Resume);
        }
        assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (2, 0));
        env.clock().sleep(patience / 2).await;
        let began = env.clock().now();
        let last = fed.sender.chunk(&env, 700).await.expect("the last chunk");
        receiver.chunk(R2, asker(FOLLOWER), last).await;
        if matches!(has, Has::Replica) {
            let finish = SnapJob::Finish {
                range: R2,
                from: FOLLOWER,
                repair: Box::new(r2_repair()),
                held: env.decision(),
            };
            receiver.job(finish).await;
        }
        assert_eq!(installed(&receiver).await, Some((AT.0, KEYS)));
        let took = env.clock().now().duration_since(began);
        assert!(took >= patience * 2, "{has:?}: the install took {took:?}");
        // One stream takes the slot that the install gave back, and the next one asks for more.
        assert_eq!(first_chunk(&mut receiver, OTHERS[1]).await, (2, 0));
        assert_eq!(first_chunk(&mut receiver, OTHERS[2]).await, (2, 1));
        // The other half of its time is left to it, and no more.
        env.clock().sleep(patience / 2).await;
        assert_eq!(first_chunk(&mut receiver, OTHERS[2]).await, (2, 1));
        assert_eq!(receiver.plan.meters().passed_on, 0);
        env.clock().sleep(Duration::from_millis(1)).await;
        assert_eq!(first_chunk(&mut receiver, OTHERS[2]).await, (2, 0));
    });
    let [lost, next] = [OTHERS[0], OTHERS[2]].map(|range| (range.get(), DEAF.0));
    assert_eq!(passed(&trace), [(lost, next)]);
}

/// A stream that loses its slot goes on asking. It waits as long as every slot is taken, which
/// counts toward no bound of its leader. Once it has a slot again it starts over one time, at its
/// next chunk or, if that begins a file, when its install is refused for what is missing. Then it
/// installs. So its leader is one start-over from the bound at which it takes a new snapshot, and
/// takes none. It is so wherever in the stream the slot was lost, but for one place. The first
/// chunk is the whole of the first file, the record of the store's format, and no install on a
/// node reads that. A stream that had come no further has lost nothing that is missed, and goes on.
// D-238: a slot whose stream stands still goes to one that asks.
#[test]
fn a_stream_that_lost_its_slot_starts_over_once_and_installs() {
    let places = (1..ROUNDS)
        .take_while(|&behind| lost_behind(behind))
        .count();
    assert!(places > 4, "a stream of several chunks: {places}");
}

/// The stream loses its slot behind its chunk number `behind`, and gets another one later. `false`
/// if that chunk is its last one.
fn lost_behind(behind: usize) -> bool {
    let (lost, trace) = on_a_node(move |env| async move {
        let (mut receiver, answered) = capped(&env, 1, NodeVariants::correct()).await;
        let longer = receiver.slot_patience() + Duration::from_millis(1);
        let mut fed = Fed::open(&env).await;
        for _ in 0..behind {
            let (last, step) = fed.step(&env, (&mut receiver, &answered), false).await;
            if last {
                return false;
            }
            assert_eq!(step, Step::Resume);
        }
        // Behind the first chunk the next one begins the second file.
        let only_the_record = fed.sender.acknowledged() == (1, 0);
        assert_eq!(only_the_record, behind == 1);
        env.clock().sleep(longer).await;
        assert_eq!(first_chunk(&mut receiver, OTHERS[0]).await, (1, 0));
        for _ in 0..5 {
            let (_, step) = fed.step(&env, (&mut receiver, &answered), false).await;
            assert_eq!((step, fed.counted), (Step::Wait, Counted::default()));
        }
        env.clock().sleep(longer).await;
        let mut ended = false;
        for _ in 0..ROUNDS {
            let (_, step) = fed.step(&env, (&mut receiver, &answered), false).await;
            ended = step == Step::Done;
            if ended {
                break;
            }
            assert!(matches!(step, Step::Resume | Step::Restart), "{step:?}");
        }
        assert!(ended, "behind chunk {behind} the stream has no end");
        let start_overs = u32::from(!only_the_record);
        assert_eq!(fed.counted.restarts, start_overs, "behind chunk {behind}");
        assert_eq!(installed(&receiver).await, Some((AT.0, KEYS)));
        true
    });
    if lost {
        let [one, other] = [(R2.get(), FOLLOWER.0), (OTHERS[0].get(), DEAF.0)];
        assert_eq!(passed(&trace), [(one, other), (other, one)]);
    }
    lost
}
