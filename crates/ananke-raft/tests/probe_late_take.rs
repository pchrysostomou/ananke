//! A verifier's probe: which snapshot a leader restored by an install asks to stream once the
//! take that was in flight under the replaced core answers.

use ananke_raft::core::{Input, Output, Raft, RaftConfig, Role, SnapshotAction};
use ananke_raft::message::Message;
use ananke_raft::types::{Configuration, ServerId};

fn asks(outputs: &[Output]) -> Vec<SnapshotAction> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Snapshot(action) => Some(action.clone()),
            _ => None,
        })
        .collect()
}

#[test]
fn probe_a_late_take_after_an_install() {
    let members = Configuration::of(&[ServerId(1), ServerId(2)]);
    let config = RaftConfig::default();
    // The core that an install at 60 leaves: its snapshot is the install's.
    let mut leader = Raft::restore_compacted(
        ServerId(1),
        members.clone(),
        config.clone(),
        11,
        1,
        None,
        60,
        1,
        None,
        Vec::new(),
        false,
    );
    let mut follower = Raft::new(ServerId(2), members, config, 13);
    for _ in 0..leader.config().election_ticks.0 {
        let _ = follower.step(Input::Tick);
    }
    let mut asked = Vec::new();
    let mut run = |leader: &mut Raft, input: Input, asked: &mut Vec<SnapshotAction>| {
        let mut inflight: Vec<(ServerId, ServerId, Message)> = Vec::new();
        let take = |from: ServerId, outputs: Vec<Output>, asked: &mut Vec<SnapshotAction>| {
            let mut sent = Vec::new();
            if from == ServerId(1) {
                asked.extend(asks(&outputs));
            }
            for output in outputs {
                if let Output::Send { to, message } = output {
                    sent.push((from, to, message));
                }
            }
            sent
        };
        inflight.extend(take(ServerId(1), leader.step(input), asked));
        while let Some((from, to, message)) = inflight.pop() {
            let input = Input::Message {
                from,
                message,
                now: 0,
            };
            let outputs = if to == ServerId(1) {
                leader.step(input)
            } else {
                follower.step(input)
            };
            inflight.extend(take(to, outputs, asked));
        }
    };
    for _ in 0..200 {
        run(&mut leader, Input::Tick, &mut asked);
        if leader.role() == Role::Leader {
            break;
        }
    }
    println!("PROBE once it leads the restored core asks {asked:?}");
    // No version of 60 lies on this node, so the stream's open fails and asks for a take.
    asked.clear();
    let failed = Input::SnapshotFailed {
        to: ServerId(2),
        retake: true,
    };
    run(&mut leader, failed, &mut asked);
    // The take that was in flight before the install ends now.
    run(
        &mut leader,
        Input::SnapshotTaken { index: 55, term: 1 },
        &mut asked,
    );
    for _ in 0..20 {
        run(&mut leader, Input::Tick, &mut asked);
    }
    println!("PROBE after the late take at 55 it asks {asked:?}");
}
