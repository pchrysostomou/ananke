//! Never committed: the reviewer's tests.
use super::*;

/// One chunk of `fed`'s stream from `who`, and what the leader does with the answer.
async fn step_of<E: Environment>(
    env: &E,
    fed: &mut Fed,
    who: ServerId,
    (receiver, answered): (&mut Task<E>, &Follower<E>),
) -> Step {
    let chunk = fed.sender.chunk(env, 4096).await.expect("a chunk");
    receiver.chunk(R2, asker(who), chunk).await;
    let answers = arriving(env, answered).await;
    let [Message::InstallSnapshotResponse { status, file, offset, .. }] = &answers[..] else {
        panic!("one answer: {answers:?}");
    };
    let step = step_for(*status, fed.counted.restarts, NodeVariants::correct());
    fed.counted = booked(step, fed.counted);
    match step {
        Step::Resume => {
            fed.sender.on_more(file, *offset);
        }
        Step::Restart => fed.sender.restart(),
        Step::Unusable => {
            fed.sender.restart();
            fed.counted = Counted::default();
        }
        _ => {}
    }
    step
}

/// Two streams at one slot, each leader taking `pause` and an answer's way between two chunks, in
/// turn. When each of them is over, how often the slot changed hands, and the steps.
fn in_turn(pause: u64, variants: NodeVariants) -> ([Option<u128>; 2], u64, [String; 2]) {
    let (out, _) = on_a_node(move |env| async move {
        let (mut receiver, answered) = capped(&env, 1, variants).await;
        receiver
            .addrs
            .insert(DEAF, SocketAddr::from(([10, 0, 0, 1], 7003)));
        let mut one = Fed::open(&env).await;
        let dir = Path::new(LEADER_DIR).join(crate::snapshot::version_name(R2, AT.0, TAKES[0]));
        let sender = Sender::open(&env, &dir, ServerId(1), AT.0, AT.1, 2).await;
        let mut other = Fed {
            sender: sender.expect("the take opens").of_take(TAKES[0]),
            counted: Counted::default(),
        };
        let began = env.clock().now();
        let (mut ends, mut steps) = ([None; 2], [String::new(), String::new()]);
        while env.clock().now().duration_since(began) < Duration::from_millis(8400) {
            for (i, (fed, who)) in [(&mut one, FOLLOWER), (&mut other, DEAF)]
                .into_iter()
                .enumerate()
            {
                env.clock().sleep(Duration::from_millis(pause)).await;
                if ends[i].is_some() {
                    continue;
                }
                let step = step_of(&env, fed, who, (&mut receiver, &answered)).await;
                steps[i].push(match step {
                    Step::Resume => 'm',
                    Step::Restart => 'R',
                    Step::Wait => 'w',
                    Step::Done => 'D',
                    Step::Unusable => 'U',
                    _ => '?',
                });
                if step == Step::Done {
                    ends[i] = Some(env.clock().now().duration_since(began).as_millis());
                }
            }
        }
        (ends, receiver.plan.meters().passed_on as u64, steps)
    });
    out
}

/// What the entry does not say: leaders whose chunks come further apart than a slot may stand
/// still take the slot from each other, and neither stream ends. The node before ends them both.
#[test]
fn rslots_two_leaders_with_long_pauses() {
    let kept = NodeVariants::of(&[NodeVariant::StuckSlotIsKept]);
    let mut seen = Vec::new();
    for pause in [100, 490] {
        for (which, variants) in [("rule", NodeVariants::correct()), ("kept", kept)] {
            let (ends, passed_on, steps) = in_turn(pause, variants);
            println!("RSLOTS pause {pause} {which}: over at {ends:?} ms, passed on {passed_on}, {steps:?}");
            seen.push((ends, passed_on));
        }
    }
    let [quick, quick_kept, slow, slow_kept] = &seen[..] else {
        unreachable!("four");
    };
    assert!(quick.0[0].is_some() && quick.1 == 0, "{seen:?}");
    assert_eq!(quick, quick_kept, "nothing stands still: {seen:?}");
    assert_eq!(slow.0, [None, None], "each takes the slot of the other: {seen:?}");
    assert!(slow_kept.0[0].is_some(), "{seen:?}");
}
