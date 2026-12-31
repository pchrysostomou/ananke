//! Stage E against the core and the store, no sweep (RAFT.md §1, §3): the
//! compacted log answers at its boundary, a leader feeds the snapshot when a
//! follower falls below the prefix and compacts only when every follower is past
//! the checkpoint or designated, a quarantined server grants nothing, and a whole
//! stream assembles, verifies, installs with the receiver's identity repaired
//! before `CURRENT`, and is adopted at the next open. The
//! `SnapshotWithoutCurrentLast` variant is shown leaving a complete-looking store
//! that carries the leader's identity when the install never finished — the state
//! the sweep's crash-mid-install seeds must catch.

mod support;

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use support::on_node;

use ananke_env::sim::{Refused, Sim, SimConfig, SimEnv};
use ananke_env::{Environment, File, FileSystem, OpenOptions, TraceEvent};
use ananke_raft::apply::{Command, apply_command, user_key};
use ananke_raft::core::{
    Input, Output, Persist, Raft, RaftConfig, Role, STREAM_ROOM, SnapshotAction, Variant, Variants,
};
use ananke_raft::format::{FORMAT_FILE, Verdict, check_format, record_format};
use ananke_raft::message::Message;
use ananke_raft::node::{SINGLE_GROUP, Start, StartOrder, start_store};
use ananke_raft::snapshot::{
    Assembler, Feed, Repair, Sender, adopt_staged, adopt_staged_under, staging_dir, take,
};
use ananke_raft::store::{
    Damage, KeyPrefix, LostState, PURPOSE_CONFIG, RaftStore, STORE_MARKER, mark_store,
    mark_store_lost, marker_path, refuse_lost_store,
};
use ananke_raft::types::{Configuration, Entry, Index, Payload, ServerId, Term};
use ananke_storage::sst::{SstReader, SstWriter};
use ananke_storage::{Engine, EngineConfig, ikey, manifest};
use bytes::Bytes;

fn s(n: u64) -> ServerId {
    ServerId(n)
}

fn members(ids: &[u64]) -> Configuration {
    let ids: Vec<ServerId> = ids.iter().copied().map(ServerId).collect();
    Configuration::of(&ids)
}

fn entry(term: Term, index: Index, command: &str) -> Entry {
    Entry {
        term,
        index,
        payload: Payload::Command(Bytes::from(command.to_owned())),
    }
}

/// Steps `core`, collecting sends and keeping everything else.
fn sends(outputs: &[Output]) -> Vec<(ServerId, Message)> {
    outputs
        .iter()
        .filter_map(|output| match output {
            Output::Send { to, message } => Some((*to, message.clone())),
            _ => None,
        })
        .collect()
}

/// Delivers every message between two cores until nothing is in flight,
/// collecting the snapshot actions the cores emit along the way.
fn settle(
    a: &mut Raft,
    b: &mut Raft,
    mut inflight: Vec<(ServerId, ServerId, Message)>,
    actions: &mut Vec<SnapshotAction>,
) {
    while let Some((from, to, message)) = inflight.pop() {
        if matches!(
            message,
            Message::InstallSnapshot { .. } | Message::InstallSnapshotResponse { .. }
        ) {
            continue;
        }
        let core = if to == a.id() {
            &mut *a
        } else if to == b.id() {
            &mut *b
        } else {
            // A member with no core here: its messages fall on the floor.
            continue;
        };
        let outputs = core.step(Input::Message {
            from,
            message,
            now: 0,
        });
        for output in &outputs {
            if let Output::Snapshot(action) = output {
                actions.push(action.clone());
            }
        }
        for (peer, message) in sends(&outputs) {
            inflight.push((to, peer, message));
        }
    }
}

/// Elects `leader` against `follower`: the follower's timer ages first, its own
/// campaigning discarded, then the leader is ticked until it leads. Returns the
/// snapshot actions the election's replication asked for.
fn elect(leader: &mut Raft, follower: &mut Raft) -> Vec<SnapshotAction> {
    let min = leader.config().election_ticks.0;
    for _ in 0..min {
        let _ = follower.step(Input::Tick);
    }
    let mut actions = Vec::new();
    for _ in 0..200 {
        let outputs = leader.step(Input::Tick);
        let from = leader.id();
        let outbound: Vec<(ServerId, ServerId, Message)> = sends(&outputs)
            .into_iter()
            .map(|(to, message)| (from, to, message))
            .collect();
        settle(leader, follower, outbound, &mut actions);
        if leader.role() == Role::Leader {
            return actions;
        }
    }
    panic!("no election");
}

#[test]
fn the_compacted_log_answers_at_its_boundary() {
    let core = Raft::restore_compacted(
        s(1),
        members(&[1, 2, 3]),
        RaftConfig::default(),
        7,
        3,
        None,
        10,
        2,
        None,
        vec![entry(3, 11, "a"), entry(3, 12, "b")],
        false,
    );
    assert_eq!(core.snapshot(), (10, 2));
    assert_eq!(core.first_index(), 11);
    assert_eq!(core.last_index(), 12);
    assert_eq!(core.last_term(), 3);
    assert_eq!(core.term_at(9), None, "below the prefix");
    assert_eq!(core.term_at(10), Some(2), "the boundary is the snapshot's");
    assert_eq!(core.term_at(11), Some(3));
    assert!(core.entry(10).is_none());
    assert!(core.entry(11).is_some());
    // Empty tail: the election restriction reads the snapshot itself.
    let bare = Raft::restore_compacted(
        s(1),
        members(&[1, 2, 3]),
        RaftConfig::default(),
        7,
        3,
        None,
        10,
        2,
        None,
        Vec::new(),
        false,
    );
    assert_eq!((bare.last_index(), bare.last_term()), (10, 2));
}

#[test]
fn a_leader_feeds_the_snapshot_when_a_follower_falls_below_the_prefix() {
    let config = RaftConfig::default();
    let mut leader = Raft::restore_compacted(
        s(1),
        members(&[1, 2]),
        config.clone(),
        11,
        1,
        None,
        10,
        1,
        None,
        Vec::new(),
        false,
    );
    let mut follower = Raft::new(s(2), members(&[1, 2]), config, 13);
    let actions = elect(&mut leader, &mut follower);
    // The election's replication probed below the follower's empty log, whose
    // hint asked from index 1: at or below the compacted prefix, so the core
    // asked the snapshot task to install.
    assert!(
        actions.iter().any(|action| matches!(
            action,
            SnapshotAction::Install {
                to: ServerId(2),
                index: 10,
                term: 1
            }
        )),
        "the install ask: {actions:?}"
    );
    // Complete the install: replication resumes past the prefix.
    let outputs = leader.step(Input::SnapshotInstalled {
        to: s(2),
        index: 10,
        incarnation: 0,
    });
    let resumed = sends(&outputs);
    assert!(
        resumed.iter().any(|(to, message)| *to == s(2)
            && matches!(message, Message::AppendEntries { prev_index: 10, .. })),
        "replication resumes after the prefix: {resumed:?}"
    );
}

#[test]
fn a_leader_compacts_only_when_every_follower_is_past_the_checkpoint() {
    let config = RaftConfig {
        snapshot_threshold: 4,
        ..RaftConfig::default()
    };
    let mut leader = Raft::new(s(1), members(&[1, 2]), config.clone(), 17);
    let mut follower = Raft::new(s(2), members(&[1, 2]), config.clone(), 19);
    elect(&mut leader, &mut follower);
    for n in 0..5 {
        let outputs = leader.step(Input::Propose(Bytes::from(format!("c{n}"))));
        let from = leader.id();
        let outbound: Vec<_> = sends(&outputs)
            .into_iter()
            .map(|(to, message)| (from, to, message))
            .collect();
        settle(&mut leader, &mut follower, outbound, &mut Vec::new());
    }
    assert_eq!(leader.last_index(), 6, "a no-op and five commands");
    assert_eq!(leader.commit(), 6);
    // The log has outgrown the threshold, but nothing is applied yet: however
    // long the leader leads, no take. The follower keeps answering, so neither
    // check quorum nor the designation fires meanwhile.
    for _ in 0..3 * config.election_ticks.0 {
        let outputs = leader.step(Input::Tick);
        assert!(
            !outputs
                .iter()
                .any(|o| matches!(o, Output::Snapshot(SnapshotAction::Take))),
            "a take before anything applied"
        );
        let from = leader.id();
        let outbound: Vec<_> = sends(&outputs)
            .into_iter()
            .map(|(to, message)| (from, to, message))
            .collect();
        settle(&mut leader, &mut follower, outbound, &mut Vec::new());
    }
    // Applied past the threshold, and the leader has led long enough (a fresh
    // leader defers its first take): the next tick asks for exactly one take.
    let _ = leader.step(Input::Applied(5));
    let outputs = leader.step(Input::Tick);
    assert_eq!(
        outputs
            .iter()
            .filter(|o| matches!(o, Output::Snapshot(SnapshotAction::Take)))
            .count(),
        1,
        "the tick past the threshold asks for a take: {outputs:?}"
    );
    let outputs = leader.step(Input::Tick);
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, Output::Snapshot(SnapshotAction::Take))),
        "one take at a time"
    );
    // The checkpoint lands; the follower has matched everything, so the log
    // compacts to it in the same step's persist.
    let outputs = leader.step(Input::SnapshotTaken { index: 5, term: 2 });
    let compacted = outputs.iter().find_map(|o| match o {
        Output::Persist(Persist { compact_to, .. }) => *compact_to,
        _ => None,
    });
    assert_eq!(compacted, Some(5), "{outputs:?}");
    assert!(outputs.iter().any(|o| matches!(
        o,
        Output::Trace(TraceEvent::RaftCompacted {
            server: 1,
            through: 5,
            ..
        })
    )));
    assert_eq!(leader.snapshot(), (5, 2));
    assert_eq!(leader.first_index(), 6);
    assert_eq!(leader.term_at(5), Some(2));
    assert_eq!(leader.last_index(), 6);
}

/// D-065's trigger, directly: a replica that is not leading asks for a *record* —
/// not a take — once its log has outgrown its prefix by the threshold, and only
/// once it has applied something to record.
///
/// The sweep sees the consequence of this rule, not the rule. Both of its clauses
/// are load-bearing and neither shows in a trace: a server that asked at
/// `applied == snap_index` would record a prefix it has not applied, and one that
/// asked at exactly the threshold would ask a tick early. Each is asserted here,
/// against a replica built to sit on that boundary.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
#[test]
fn a_replica_that_is_not_leading_records_at_its_applied_index() {
    let config = RaftConfig {
        snapshot_threshold: 2,
        ..RaftConfig::default()
    };
    let records = |outputs: &[Output]| {
        outputs
            .iter()
            .filter(|o| matches!(o, Output::Snapshot(SnapshotAction::Record)))
            .count()
    };
    // A follower of a leader that has proposed `commands`, plus the no-op of the
    // term: its log runs to `commands + 1` and its prefix is empty.
    let replica = |commands: usize| -> Raft {
        let mut leader = Raft::new(s(1), members(&[1, 2, 3]), config.clone(), 23);
        let mut follower = Raft::new(s(2), members(&[1, 2, 3]), config.clone(), 29);
        elect(&mut leader, &mut follower);
        for n in 0..commands {
            let outputs = leader.step(Input::Propose(Bytes::from(format!("c{n}"))));
            let from = leader.id();
            let outbound: Vec<_> = sends(&outputs)
                .into_iter()
                .map(|(to, message)| (from, to, message))
                .collect();
            settle(&mut leader, &mut follower, outbound, &mut Vec::new());
        }
        assert_ne!(
            follower.role(),
            Role::Leader,
            "the trigger is the follower's"
        );
        assert_eq!(follower.snapshot(), (0, 0));
        follower
    };

    // Exactly the threshold past the prefix is not past it.
    let mut at_threshold = replica(1);
    assert_eq!(at_threshold.last_index(), 2, "a no-op and one command");
    let _ = at_threshold.step(Input::Applied(2));
    assert_eq!(
        records(&at_threshold.step(Input::Tick)),
        0,
        "a log exactly the threshold past its prefix has not outgrown it"
    );

    // Past the threshold, but with nothing applied there is no index to record.
    let mut unapplied = replica(3);
    assert_eq!(unapplied.last_index(), 4);
    assert_eq!(
        records(&unapplied.step(Input::Tick)),
        0,
        "a replica that has applied nothing records nothing, whatever its log"
    );

    // Past the threshold and applied: the record is asked for, once.
    let mut behind = replica(3);
    let _ = behind.step(Input::Applied(3));
    let outputs = behind.step(Input::Tick);
    assert_eq!(
        records(&outputs),
        1,
        "the tick past the threshold asks for a record: {outputs:?}"
    );
    assert!(
        !outputs
            .iter()
            .any(|o| matches!(o, Output::Snapshot(SnapshotAction::Take))),
        "a replica that is not leading asks for a record, never a take: {outputs:?}"
    );
    assert_eq!(
        records(&behind.step(Input::Tick)),
        0,
        "one record at a time"
    );

    // The record lands. A replica that is not leading has no follower to wait
    // for, so the same step compacts to it: D-037's condition is the leader's
    // alone (D-065).
    let outputs = behind.step(Input::SnapshotTaken { index: 3, term: 2 });
    let compacted = outputs.iter().find_map(|o| match o {
        Output::Persist(Persist { compact_to, .. }) => *compact_to,
        _ => None,
    });
    assert_eq!(compacted, Some(3), "{outputs:?}");
    assert_eq!(behind.snapshot(), (3, 2));
    assert_eq!(behind.first_index(), 4);
}

/// D-078's settled point 3, directly: a record naming an index the log no longer
/// holds compacts nothing.
///
/// It cannot happen on the correct system — a record is written at the applied
/// index, which never passes the commit index, and a committed entry is never
/// truncated — and it does happen under [`Variant::ApplyBeforeCommit`]. What the
/// guard buys is that the broken server is then caught by the checks it is there
/// to be caught by rather than by a panic in `drain`, and nothing else in the tree
/// reaches the branch: at a thousand seeds the variant never gets there, so
/// dropping the guard changes no sweep. This is what holds it.
///
/// A leader compacts nothing either. It can have such a snapshot where its group lost committed
/// entries, and with no follower to wait for it went on to the same panic.
// PROPOSED(D-078): a follower compacts its log to its own applied index.
// D-254: nor does a leader, whose group lost committed entries.
#[test]
fn a_record_past_the_log_compacts_nothing() {
    let follower = Raft::new(s(2), members(&[1, 2, 3]), RaftConfig::default(), 29);
    assert_eq!(
        (follower.role(), follower.last_index()),
        (Role::Follower, 0)
    );
    // The only server of its group, so it waits for nobody. Its log holds its first entry.
    let mut leader = Raft::new(s(1), members(&[1]), RaftConfig::default(), 29);
    for _ in 0..200 {
        let _ = leader.step(Input::Tick);
    }
    assert_eq!((leader.role(), leader.last_index()), (Role::Leader, 1));
    for mut core in [follower, leader] {
        let (role, last) = (core.role(), core.last_index());
        // A record past the log's end: `drain` would panic.
        let outputs = core.step(Input::SnapshotTaken { index: 5, term: 1 });
        assert!(
            !outputs.iter().any(|o| matches!(
                o,
                Output::Persist(Persist {
                    compact_to: Some(_),
                    ..
                })
            )),
            "{role:?}: a record past the log's end compacts nothing: {outputs:?}"
        );
        assert!(
            !outputs
                .iter()
                .any(|o| matches!(o, Output::Trace(TraceEvent::RaftCompacted { .. }))),
            "{role:?}: and traces no compaction: {outputs:?}"
        );
        assert_eq!(
            core.snapshot(),
            (0, 0),
            "{role:?}: the prefix is where it was"
        );
        assert_eq!(core.last_index(), last);
    }
}

#[test]
fn a_lagging_follower_blocks_compaction_until_it_is_designated() {
    let config = RaftConfig {
        snapshot_threshold: 2,
        ..RaftConfig::default()
    };
    // Three members: server 2 runs and acknowledges everything, server 3 is down
    // and silent, so commits go through while its match stays at zero.
    let mut leader = Raft::new(s(1), members(&[1, 2, 3]), config.clone(), 23);
    let mut follower = Raft::new(s(2), members(&[1, 2, 3]), config.clone(), 29);
    elect(&mut leader, &mut follower);
    for n in 0..4 {
        let outputs = leader.step(Input::Propose(Bytes::from(format!("c{n}"))));
        let from = leader.id();
        let outbound: Vec<_> = sends(&outputs)
            .into_iter()
            .map(|(to, message)| (from, to, message))
            .collect();
        settle(&mut leader, &mut follower, outbound, &mut Vec::new());
    }
    assert_eq!(leader.commit(), 5, "a no-op and four commands, on {{1, 2}}");
    let _ = leader.step(Input::Applied(5));
    // A checkpoint at the applied index: server 3's match of zero blocks the
    // compaction, undesignated as it still is.
    let outputs = leader.step(Input::SnapshotTaken { index: 5, term: 2 });
    assert!(
        !outputs.iter().any(|o| matches!(
            o,
            Output::Persist(Persist {
                compact_to: Some(_),
                ..
            })
        )),
        "a follower behind and undesignated blocks compaction: {outputs:?}"
    );
    // Two minimum election timeouts of silence while it lags by more than the
    // threshold designate it snapshot-fed, and compaction goes ahead.
    let quiet = 2 * config.election_ticks.0 + 2;
    let mut compacted = None;
    for _ in 0..quiet {
        let outputs = leader.step(Input::Tick);
        if let Some(to) = outputs.iter().find_map(|o| match o {
            Output::Persist(Persist { compact_to, .. }) => *compact_to,
            _ => None,
        }) {
            compacted = Some(to);
            break;
        }
    }
    assert_eq!(compacted, Some(5), "designation unblocks");
    assert_eq!(leader.snapshot(), (5, 2));
}

/// A follower that acknowledges more than the leader's log holds stops no leader, and its answer
/// commits nothing. No correct cluster has one. Two groups that go by one range id bring it about,
/// as `IdBlockResumed` makes them, and so does a follower that acknowledges more than it was sent.
/// The checks name both faults, and they can only if the run goes on.
// D-251, D-253
#[test]
fn an_answer_that_says_more_than_the_log_holds_stops_no_leader() {
    let config = RaftConfig::default();
    let mut leader = Raft::new(s(1), members(&[1, 2, 3]), config.clone(), 23);
    let mut follower = Raft::new(s(2), members(&[1, 2, 3]), config.clone(), 29);
    elect(&mut leader, &mut follower);
    let last = leader.last_index();
    let outputs = leader.step(Input::Propose(Bytes::from_static(b"c")));
    let sent = sends(&outputs).into_iter().find(|(to, _)| *to == s(2));
    let outputs = follower.step(Input::Message {
        from: s(1),
        message: sent.expect("an append").1,
        now: 0,
    });
    let answered = sends(&outputs).into_iter().find(|(to, _)| *to == s(1));
    let mut answer = answered.expect("an answer").1;
    let Message::AppendEntriesResponse { match_index, .. } = &mut answer else {
        panic!("not an answer to an append: {answer:?}");
    };
    assert_eq!(*match_index, last + 1);
    *match_index = last + 100;
    let _ = leader.step(Input::Message {
        from: s(2),
        message: answer,
        now: 0,
    });
    assert_eq!(leader.commit(), last, "nothing commits by it");
    let _ = leader.step(Input::Tick);
    assert_eq!(leader.role(), Role::Leader);
}

/// A leader whose log ends before its own last snapshot goes on leading, and takes no snapshot by
/// the distance between the two. No correct group has one. A server takes a snapshot of what it
/// has applied. Here a later leader lacks those entries, though they were committed, and makes the
/// server cut them off. Then the server leads again. The checks name what lost the entries, and
/// they can only if the run goes on.
// D-254: a leader's distance from its last snapshot does not go below zero.
#[test]
fn a_leader_whose_log_ends_before_its_last_snapshot_goes_on_leading() {
    /// Steps server 1, delivers what it says to server 2 and back, and returns what it asks of
    /// its snapshot task.
    fn step(leader: &mut Raft, follower: &mut Raft, input: Input) -> Vec<SnapshotAction> {
        let outputs = leader.step(input);
        let sent = sends(&outputs).into_iter();
        let sent = sent.map(|(to, message)| (s(1), to, message)).collect();
        let mut actions = Vec::new();
        settle(leader, follower, sent, &mut actions);
        actions.extend(outputs.into_iter().filter_map(|output| match output {
            Output::Snapshot(action) => Some(action),
            _ => None,
        }));
        actions
    }
    let config = RaftConfig {
        snapshot_threshold: 2,
        ..RaftConfig::default()
    };
    let mut leader = Raft::new(s(1), members(&[1, 2, 3]), config.clone(), 23);
    let mut follower = Raft::new(s(2), members(&[1, 2, 3]), config.clone(), 29);
    elect(&mut leader, &mut follower);
    for n in 0..5 {
        let write = Input::Propose(Bytes::from(format!("c{n}")));
        step(&mut leader, &mut follower, write);
    }
    // A snapshot of the first five of six applied entries. Server 3 has none of them, so the log
    // stays whole behind it.
    let term = leader.term();
    assert_eq!((leader.commit(), leader.last_index()), (6, 6));
    step(&mut leader, &mut follower, Input::Applied(6));
    let taken = Input::SnapshotTaken { index: 5, term };
    step(&mut leader, &mut follower, taken);
    assert_eq!(leader.snapshot(), (0, 0), "nothing is compacted");
    // Server 3 leads the next term without them.
    let append = Message::AppendEntries {
        term: term + 1,
        prev_index: 1,
        prev_term: term,
        entries: vec![entry(term + 1, 2, "another")],
        commit: 0,
        sent: 0,
        settled: false,
    };
    let _ = leader.step(Input::Message {
        from: s(3),
        message: append,
        now: 0,
    });
    assert_eq!((leader.role(), leader.last_index()), (Role::Follower, 2));
    elect(&mut leader, &mut follower);
    assert!(leader.last_index() < 5, "its log ends before its snapshot");
    // Long enough for a leader to look at the distance: two minimum election timeouts.
    for _ in 0..3 * config.election_ticks.0 {
        let asked = step(&mut leader, &mut follower, Input::Tick);
        assert!(!asked.contains(&SnapshotAction::Take), "it takes another");
    }
    assert_eq!(leader.role(), Role::Leader);
}

#[test]
fn a_quarantined_server_grants_nothing_campaigns_never_and_promises_nothing() {
    let config = RaftConfig::default();
    let mut core = Raft::restore_compacted(
        s(2),
        members(&[1, 2, 3]),
        config.clone(),
        31,
        1,
        None,
        5,
        1,
        None,
        Vec::new(),
        true,
    );
    assert!(core.quarantined());
    // No campaign, however long the timer runs.
    for _ in 0..10 * config.election_ticks.1 {
        let outputs = core.step(Input::Tick);
        assert!(
            sends(&outputs).is_empty(),
            "a quarantined server campaigned"
        );
    }
    assert_eq!(core.role(), Role::Follower);
    // No pre-vote and no vote, however worthy the candidate.
    let outputs = core.step(Input::Message {
        from: s(3),
        message: Message::PreVote {
            term: 2,
            last_index: 100,
            last_term: 1,
        },
        now: 0,
    });
    for (_, message) in sends(&outputs) {
        assert!(
            matches!(message, Message::PreVoteResponse { granted: false, .. }),
            "granted a pre-vote: {message:?}"
        );
    }
    let outputs = core.step(Input::Message {
        from: s(3),
        message: Message::RequestVote {
            term: 2,
            last_index: 100,
            last_term: 1,
            transfer: false,
            asker: None,
        },
        now: 0,
    });
    for (_, message) in sends(&outputs) {
        assert!(
            matches!(message, Message::RequestVoteResponse { granted: false, .. }),
            "granted a vote: {message:?}"
        );
    }
    // An append is answered — it still replicates — but with an echo of zero:
    // no lease is ever measured from it.
    let outputs = core.step(Input::Message {
        from: s(1),
        message: Message::AppendEntries {
            term: 2,
            prev_index: 5,
            prev_term: 1,
            entries: vec![entry(2, 6, "x")],
            commit: 5,
            sent: 987_654,
            settled: false,
        },
        now: 0,
    });
    let answered = sends(&outputs);
    let response = answered
        .iter()
        .find_map(|(_, m)| match m {
            Message::AppendEntriesResponse { success, echo, .. } => Some((*success, *echo)),
            _ => None,
        })
        .expect("an answer");
    assert_eq!(response, (true, 0), "replicates, promises nothing");
}

#[test]
fn an_append_reaching_below_the_prefix_is_answered_for_its_suffix() {
    let mut core = Raft::restore_compacted(
        s(2),
        members(&[1, 2, 3]),
        RaftConfig::default(),
        37,
        1,
        None,
        10,
        1,
        None,
        Vec::new(),
        false,
    );
    // Entirely covered: already held, by definition of the snapshot.
    let outputs = core.step(Input::Message {
        from: s(1),
        message: Message::AppendEntries {
            term: 1,
            prev_index: 4,
            prev_term: 1,
            entries: vec![entry(1, 5, "e5"), entry(1, 6, "e6")],
            commit: 6,
            sent: 0,
            settled: false,
        },
        now: 0,
    });
    let response = sends(&outputs)
        .into_iter()
        .find_map(|(_, m)| match m {
            Message::AppendEntriesResponse {
                success,
                match_index,
                prev_index,
                ..
            } => Some((success, match_index, prev_index)),
            _ => None,
        })
        .expect("an answer");
    assert_eq!(
        response,
        (true, 6, 4),
        "covered entries match by definition"
    );
    assert_eq!(core.last_index(), 10, "nothing appended");
    // Straddling: the suffix past the prefix is appended.
    let outputs = core.step(Input::Message {
        from: s(1),
        message: Message::AppendEntries {
            term: 1,
            prev_index: 8,
            prev_term: 1,
            entries: vec![entry(1, 9, "e9"), entry(1, 10, "e10"), entry(1, 11, "e11")],
            commit: 11,
            sent: 0,
            settled: false,
        },
        now: 0,
    });
    let response = sends(&outputs)
        .into_iter()
        .find_map(|(_, m)| match m {
            Message::AppendEntriesResponse {
                success,
                match_index,
                ..
            } => Some((success, match_index)),
            _ => None,
        })
        .expect("an answer");
    assert_eq!(response, (true, 11));
    assert_eq!(core.last_index(), 11);
    assert_eq!(core.entry(11).map(|e| e.term), Some(1));
    assert!(
        core.entry(10).is_none(),
        "the boundary stays the snapshot's"
    );
}

/// Log matching applies at the last included index, whose term survives compaction.
#[test]
fn an_append_must_agree_with_the_last_included_term() {
    for with_suffix in [false, true] {
        let config = members(&[1, 2, 3]);
        let mut core = Raft::restore_compacted(
            s(2),
            config.clone(),
            RaftConfig::default(),
            37,
            4,
            None,
            10,
            3,
            Some(config),
            vec![entry(3, 11, "kept")],
            false,
        );
        let mut entries = vec![entry(2, 10, "e10")];
        if with_suffix {
            entries.push(entry(4, 11, "incoming"));
        }
        let outputs = core.step(Input::Message {
            from: s(1),
            message: Message::AppendEntries {
                term: 4,
                prev_index: 9,
                prev_term: 2,
                entries,
                commit: 10,
                sent: 123,
                settled: false,
            },
            now: 0,
        });
        assert!(
            matches!(
                sends(&outputs).as_slice(),
                [(to, Message::AppendEntriesResponse {
                    success: false,
                    prev_index: 9,
                    match_index: 0,
                    hint: 10,
                    echo: 123,
                    ..
                })] if *to == s(1)
            ),
            "reject the conflicting last included term, suffix present: {with_suffix}"
        );
        assert_eq!(core.entry(11), Some(&entry(3, 11, "kept")));
        assert_eq!(core.snapshot(), (10, 3));
        assert_eq!(core.commit(), 10);
    }
}

fn engine_config(dir: &str) -> EngineConfig {
    let mut config = EngineConfig::new(PathBuf::from(dir));
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.allow_manifest_fallback = false;
    config.allow_head_gap = false;
    config.refuse_log_damage = true;
    config.background_compaction = true;
    config
}

/// Today's one group, whose Raft state a store keeps (PROPOSED D-060).
fn prefix() -> KeyPrefix {
    KeyPrefix::group(SINGLE_GROUP)
}

/// Records `dir`'s format as a fresh directory's first start does, for a test
/// that stages an install into a directory before any store of it exists: the
/// server records the format before anything else of the directory is written
/// (PROPOSED D-060), and the adoption of a directory with no record would
/// otherwise be refused as 0.3.0's.
async fn record_fresh_format(env: &SimEnv, dir: &str) {
    match check_format(env, Path::new(dir)).await.unwrap() {
        Verdict::Fresh(fresh) => {
            record_format(env, fresh).await.unwrap();
        }
        Verdict::Recorded { .. } => {}
        Verdict::Damaged => panic!("the record cannot be read"),
    }
}

/// Builds a leader-like store at `/leader` with five applied puts and a
/// configuration entry at index 6, past the checkpoint, whose `<prefix> / 2 / config`
/// key rides in the checkpoint the way a real leader's does (D-029) — so an
/// install that failed to rewrite the key would open a store whose key names an
/// entry its log does not hold, and be refused. Takes a checkpoint at index 5
/// and returns the checkpoint directory.
async fn build_leader(env: &SimEnv) -> (Arc<RaftStore<SimEnv>>, PathBuf) {
    let (store, _) = RaftStore::open_dir(env.clone(), engine_config("/leader"), prefix())
        .await
        .unwrap();
    let store = Arc::new(store);
    let mut entries = Vec::new();
    for index in 1..=5u64 {
        entries.push(entry(1, index, &format!("ignored{index}")));
    }
    let grown = members(&[1, 2, 3, 4]);
    entries.push(Entry {
        term: 4,
        index: 6,
        payload: Payload::Config(grown.clone()),
    });
    store
        .persist(&Persist {
            term: 4,
            vote: Some(ServerId(1)),
            truncate_from: None,
            append: entries,
            config: Some((6, grown)),
            compact_to: None,
            settled: false,
            votes_again: false,
        })
        .await
        .unwrap();
    for index in 1..=5u64 {
        let command = Command::Put {
            key: Bytes::from(format!("k{index}")),
            value: Bytes::from(format!("v{index}")),
        };
        apply_command(&store, index, Some(&command)).await.unwrap();
    }
    let dir = PathBuf::from("/leader/snap-5");
    take(env, &store, &dir, 5, 1, &members(&[1, 2, 3]))
        .await
        .unwrap();
    (store, dir)
}

/// Streams the checkpoint into an assembler chunk by chunk, duplicating one chunk
/// to show the acknowledgement is idempotent, and returns the verified stage.
async fn stream(
    env: &SimEnv,
    dir: &Path,
    assembler: &mut Assembler<SimEnv>,
) -> ananke_raft::snapshot::Staged {
    let mut sender = Sender::open(env, dir, ServerId(2), 5, 1, 4).await.unwrap();
    let mut duplicated = false;
    loop {
        let chunk = sender.chunk(env, 64).await.unwrap();
        let Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            open: _,
            file,
            offset,
            total,
            done,
            data,
        } = chunk
        else {
            panic!("a chunk")
        };
        let feed = assembler
            .on_chunk(
                ServerId(1),
                term,
                last_index,
                last_term,
                take,
                file.clone(),
                offset,
                total,
                done,
                data.clone(),
            )
            .await
            .unwrap();
        match feed {
            Feed::Ack {
                file: ack_file,
                offset: ack_offset,
            } => {
                if !duplicated {
                    // The network duplicated the chunk: the second copy moves
                    // nothing and the acknowledgement names the same next byte.
                    duplicated = true;
                    let again = assembler
                        .on_chunk(
                            ServerId(1),
                            term,
                            last_index,
                            last_term,
                            take,
                            file,
                            offset,
                            total,
                            done,
                            data,
                        )
                        .await
                        .unwrap();
                    let Feed::Ack {
                        file: dup_file,
                        offset: dup_offset,
                    } = again
                    else {
                        panic!("an ack")
                    };
                    assert_eq!((&dup_file, dup_offset), (&ack_file, ack_offset));
                }
                let rewound = sender.on_more(&ack_file, ack_offset);
                assert!(!rewound, "nothing was lost in this stream");
            }
            Feed::Restart => panic!("the stream restarted"),
            Feed::Staged(staged) => return staged,
        }
    }
}

/// The whole receiver's path: assemble, verify, repair with the receiver's own
/// identity, `CURRENT` last, adopt at the next open — and no adoption before the
/// repair exists.
#[test]
fn an_install_carries_the_receivers_identity_and_is_adopted_at_open() {
    let mut sim = Sim::new(SimConfig::new(77));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            // The follower's directory as its first start leaves it: its format
            // recorded, before anything else of it (PROPOSED D-060).
            record_fresh_format(&env, "/follower").await;
            // First stream: assembled and verified, but the server "crashes"
            // before the repair — nothing to adopt, the debris is swept.
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let _staged = stream(&env, &dir, &mut assembler).await;
            assert!(
                !adopt_staged(&env, Path::new("/follower")).await.unwrap(),
                "an unrepaired staging directory must not win"
            );
            // Second stream: repaired with the receiver's identity, CURRENT last.
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let staged = stream(&env, &dir, &mut assembler).await;
            let repair = Repair {
                term: 7,
                vote: Some(ServerId(3)),
                tail: vec![entry(1, 6, "tail6"), entry(1, 7, "tail7")],
                quarantined: true,
                incarnation: 9,
                settled: true,
                votes_again: false,
            };
            assembler.finish(&staged, &repair).await.unwrap();
            assert!(adopt_staged(&env, Path::new("/follower")).await.unwrap());
            // Idempotent: a second look finds nothing left to adopt.
            assert!(!adopt_staged(&env, Path::new("/follower")).await.unwrap());
            // The adopted store: the leader's data at the snapshot, under the
            // receiver's own hard state, applied index, record and quarantine.
            let (store, recovered) =
                RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
                    .await
                    .unwrap();
            let engine = store.engine().clone();
            assert_eq!(store.term(), 7);
            assert_eq!(store.vote(), Some(ServerId(3)));
            assert_eq!(
                store.incarnation(),
                9,
                "the repair's incarnation, not the leader's (D-042)"
            );
            assert_eq!(store.applied(), 5);
            assert_eq!((store.first_index(), store.last_index()), (6, 7));
            assert_eq!(
                recovered.log,
                vec![entry(1, 6, "tail6"), entry(1, 7, "tail7")]
            );
            let record = recovered.snapshot.expect("a record");
            assert_eq!(
                (record.last_index, record.last_term, record.taken),
                (5, 1, false)
            );
            assert!(record.dir.is_empty(), "an installed snapshot has no dir");
            assert!(recovered.quarantined, "the quarantine survives the switch");
            assert!(
                recovered.settled,
                "and so does the word that its loss is settled (D-212)"
            );
            // The open above is itself the config-key check (RAFT.md §3, D-029):
            // the leader's checkpoint carried a `<prefix> / 2 / config` naming its
            // entry 6, which this store's log does not hold — had the repair not
            // rewritten the key consistent with the snapshot's configuration,
            // the open would have refused the store as out of step.
            assert!(
                engine
                    .get(&prefix().key(PURPOSE_CONFIG, b"config"))
                    .await
                    .unwrap()
                    .is_some(),
                "the repair writes the configuration key"
            );
            for index in 1..=5u64 {
                let value = engine
                    .get(&user_key(format!("k{index}").as_bytes()))
                    .await
                    .unwrap();
                assert_eq!(
                    value,
                    Some(Bytes::from(format!("v{index}"))),
                    "the leader's state at the snapshot"
                );
            }
        })
    });
}

/// A streamed table that is intact and is not the one its manifest lists is refused when the
/// stream ends, before the install begins and while the old store is whole (D-233). Here it
/// is the checkpoint's own table, written again without its last write.
#[test]
fn a_streamed_table_that_is_not_the_one_listed_is_refused_before_the_install() {
    let mut sim = Sim::new(SimConfig::new(77));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            record_fresh_format(&env, "/follower").await;
            let path = manifest::sst_path(&dir, 1);
            let file = env.fs().open(&path, OpenOptions::new().read(true)).await;
            let table = Arc::new(SstReader::open(file.unwrap()).await.unwrap());
            let mut walk = table.iter();
            let mut writer = SstWriter::new();
            for _ in 1..table.entries() {
                let (key, value) = walk.next().await.unwrap().expect("a write");
                let (user, seq) = ikey::decode(&key).unwrap();
                writer.add(&user, seq, &value);
            }
            assert!(writer.entries() > 0, "the table has a write left");
            let emptied = OpenOptions::new().write(true).truncate(true);
            let file = env.fs().open(&path, emptied).await.unwrap();
            file.write_at(0, writer.finish()).await.unwrap();
            file.sync().await.unwrap();

            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let mut sender = Sender::open(&env, &dir, ServerId(2), 5, 1, 4)
                .await
                .unwrap();
            let refused = loop {
                let Message::InstallSnapshot {
                    term,
                    last_index,
                    last_term,
                    take,
                    open: _,
                    file,
                    offset,
                    total,
                    done,
                    data,
                } = sender.chunk(&env, 64).await.unwrap()
                else {
                    panic!("a chunk")
                };
                let from = ServerId(1);
                let feed = assembler
                    .on_chunk(
                        from, term, last_index, last_term, take, file, offset, total, done, data,
                    )
                    .await;
                match feed {
                    Ok(Feed::Ack { file, offset }) => {
                        assert!(!done, "the last chunk ends the stream");
                        assert!(!sender.on_more(&file, offset), "nothing was lost");
                    }
                    Ok(_) => panic!("the table was taken for the one listed"),
                    Err(error) => break error,
                }
            };
            assert_eq!(refused.to_string(), "size differs from the manifest");
            assert!(
                !adopt_staged(&env, Path::new("/follower")).await.unwrap(),
                "nothing was installed"
            );
        })
    });
}

/// The buggy install (RAFT.md §5): the streamed `CURRENT` written the moment it
/// arrives. A crash mid-install then leaves a staging directory that looks like a
/// complete store and wins the adoption — carrying the *leader's* tenant 0, a
/// state this server never held. The sweep's crash-mid-install seeds turn this
/// into a state machine safety violation; here the wrong identity is asserted
/// directly.
#[test]
fn the_variant_that_writes_current_early_adopts_the_leaders_state_on_a_crash() {
    let mut sim = Sim::new(SimConfig::new(78));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            record_fresh_format(&env, "/follower").await;
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::SnapshotWithoutCurrentLast,
                prefix(),
            );
            let _staged = stream(&env, &dir, &mut assembler).await;
            // The server crashes here: the repair never runs. The staging
            // directory should not be a store yet — under the variant it is.
            assert!(
                adopt_staged(&env, Path::new("/follower")).await.unwrap(),
                "the variant's CURRENT made an unrepaired install win"
            );
            let (store, recovered) =
                RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
                    .await
                    .unwrap();
            // The leader's identity, not this server's: the state that never
            // existed here.
            assert_eq!(store.term(), 4, "the leader's term");
            assert_eq!(store.vote(), Some(ServerId(1)), "the leader's vote");
            let record = recovered.snapshot.expect("the leader's record");
            assert!(record.taken, "the leader's own record, not an install's");
            assert!(!recovered.quarantined, "no repair, no quarantine");
        })
    });
}

/// A follower store at `/follower` with an identity of its own — term 3, a vote
/// for server 2, three entries of term 1 with two applied — marked as a store,
/// so an adoption's effect on both is visible.
async fn build_follower(env: &SimEnv) {
    let (store, _) = RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
        .await
        .unwrap();
    store
        .persist(&Persist {
            term: 3,
            vote: Some(ServerId(2)),
            truncate_from: None,
            append: (1..=3u64)
                .map(|index| entry(1, index, &format!("own{index}")))
                .collect(),
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        })
        .await
        .unwrap();
    for index in 1..=2u64 {
        let command = Command::Put {
            key: Bytes::from(format!("own{index}")),
            value: Bytes::from(format!("mine{index}")),
        };
        apply_command(&store, index, Some(&command)).await.unwrap();
    }
    mark_store(env, Path::new("/follower"), None).await.unwrap();
}

/// Opens `/follower` the way the server does — the adoption first, then the
/// marker check, then the engine — and returns whether a store was adopted with
/// the store's term and vote, or the refusal's reason.
async fn open_follower(env: &SimEnv) -> Result<(bool, Term, Option<ServerId>), String> {
    match start_store(
        env,
        1,
        &engine_config("/follower"),
        Variants::correct(),
        &prefix(),
        StartOrder::Correct,
    )
    .await
    {
        Start::Opened { store, adopted, .. } => Ok((adopted, store.term(), store.vote())),
        Start::Refused(error) | Start::Failed(error) => Err(error.to_string()),
    }
}

/// The crash-safe adoption (D-041): a completed install at `/follower`
/// is adopted while the disk takes its time, and the node crashes partway — at a
/// different point on every seed. Whatever the point, what is durable afterwards
/// is a store: either the old store's `CURRENT` still naming the old manifest
/// with that manifest on disk, or the adopted store's, never neither; the start
/// that follows adopts (again, on the same staged bytes) or finds the adoption
/// already retired, and opens the receiver's identity — never a fresh store, and
/// never the old one, since the staged install outlives every crash before its
/// `CURRENT` is retired. The marker survives it all.
#[test]
fn a_crash_inside_the_adoption_leaves_a_store_and_the_next_start_adopts() {
    let mut outcomes = BTreeSet::new();
    // How many seeds landed in each window, printed so D-061's table of fixed seed
    // sets can be checked at any tier rather than re-measured with a probe.
    let mut counts: std::collections::BTreeMap<(bool, bool), usize> =
        std::collections::BTreeMap::new();
    let seeds = 24u64;
    for seed in 0..seeds {
        let mut sim = Sim::new({
            let mut c = SimConfig::new(300 + seed);
            c.fs.latency_min = Duration::from_micros(100);
            c.fs.latency_max = Duration::from_millis(2);
            c
        });
        let node = sim.add_node();
        on_node(&mut sim, node, |env| {
            Box::pin(async move {
                let (_leader, dir) = build_leader(&env).await;
                build_follower(&env).await;
                let mut assembler = Assembler::new(
                    env.clone(),
                    Path::new("/follower"),
                    Variant::Correct,
                    prefix(),
                );
                let staged = stream(&env, &dir, &mut assembler).await;
                let repair = Repair {
                    term: 7,
                    vote: Some(ServerId(3)),
                    tail: Vec::new(),
                    quarantined: false,
                    // The receiver's own, as an install into a live store carries
                    // (D-042).
                    incarnation: 1,
                    settled: false,
                    votes_again: false,
                };
                assembler.finish(&staged, &repair).await.unwrap();
            })
        });
        // The adoption runs as the server would run it, and the crash lands
        // after a seed-dependent slice of it.
        let env = sim.env(node);
        let inner = env.clone();
        env.spawn("adopt", async move {
            let _ = adopt_staged(&inner, Path::new("/follower")).await;
        });
        sim.run_for(Duration::from_millis(1 + seed * 3));
        sim.crash(node);
        sim.restart(node);
        // What is durable is a store, whole: a CURRENT that parses and whose
        // manifest is on disk, and the marker.
        let current = sim
            .durable_contents(node, Path::new("/follower/CURRENT"))
            .expect("seed {seed}: a CURRENT survives every crash");
        let named = manifest::parse_current(&current).expect("a CURRENT that parses");
        assert!(
            sim.durable_contents(
                node,
                &manifest::manifest_path(Path::new("/follower"), named)
            )
            .is_some(),
            "seed {seed}: the manifest CURRENT names is on disk"
        );
        assert!(
            sim.durable_contents(node, &marker_path(Path::new("/follower")))
                .is_some(),
            "seed {seed}: the marker survives the adoption"
        );
        let staging_current = sim
            .durable_contents(
                node,
                &manifest::current_path(&staging_dir(Path::new("/follower"))),
            )
            .is_some();
        outcomes.insert((named == 1, staging_current));
        *counts.entry((named == 1, staging_current)).or_default() += 1;
        // The next start: the receiver's identity, adopted now or already.
        let (adopted, term, vote) = on_node(&mut sim, node, |env| {
            Box::pin(async move { open_follower(&env).await })
        })
        .unwrap_or_else(|why| panic!("seed {seed}: refused: {why}"));
        assert_eq!(
            (term, vote),
            (7, Some(ServerId(3))),
            "seed {seed}: the receiver's identity, never fresh and never the old store"
        );
        assert_eq!(
            adopted, staging_current,
            "seed {seed}: the start adopts exactly when the staging CURRENT survived"
        );
        // The marker is still there after the adoption's file deletions.
        let names = on_node(&mut sim, node, |env| {
            Box::pin(async move {
                FileSystem::read_dir(env.fs(), Path::new("/follower"))
                    .await
                    .unwrap()
            })
        });
        assert!(
            names.iter().any(|n| n.to_str() == Some(STORE_MARKER)),
            "seed {seed}: the marker is not a store file"
        );
    }
    // The crashes landed on both sides of the switch: some seeds kept the old
    // store's CURRENT (manifest 1) and re-ran the adoption, some crashed after
    // the switch with the adoption still to be retired, and some after all of it.
    assert!(
        outcomes.contains(&(true, true)),
        "no crash before the switch: {outcomes:?}"
    );
    assert!(
        outcomes.contains(&(false, true)) || outcomes.contains(&(false, false)),
        "no crash after the switch: {outcomes:?}"
    );
    println!(
        "the adoption's crash windows over {seeds} seeds, (the old CURRENT still named, the \
         staging still there): {counts:?}"
    );
}

/// What a store says of its server: the term, the vote and the last index of the log.
type Held = (Term, Option<ServerId>, Index);

/// The follower's own store in the courses below, the install that replaces it, and what the server
/// acknowledges on top of that: a newer term, a vote in it and an entry.
const OLD: Held = (20, Some(ServerId(2)), 3);
const INSTALLED: Held = (21, Some(ServerId(3)), 5);
const NEWER: Held = (22, Some(ServerId(2)), 6);

fn held(store: &RaftStore<SimEnv>) -> Held {
    (store.term(), store.vote(), store.last_index())
}

/// A follower with a complete install that no start has adopted yet. Its own store has written more
/// than the leader's had at the snapshot: seventeen terms, in the second segment of its log. An
/// earlier start was killed before a switch of its `CURRENT`, whose `CURRENT.tmp` is still there.
async fn install_staged(env: &SimEnv) {
    let (_leader, checkpoint) = build_leader(env).await;
    build_follower(env).await;
    let (store, _) = RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
        .await
        .unwrap();
    for term in 4..=OLD.0 {
        let voted = Persist {
            term,
            vote: OLD.1,
            truncate_from: None,
            append: Vec::new(),
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        };
        store.persist(&voted).await.unwrap();
    }
    assert_eq!(held(&store), OLD);
    drop(store);
    let follower = Path::new("/follower");
    // No stream has come yet, so there is no staging directory, and that is no error.
    assert!(!adopt_staged(env, follower).await.unwrap());
    let tmp = manifest::current_tmp_path(follower);
    let created = OpenOptions::new().write(true).create(true);
    let left = env.fs().open(&tmp, created).await.unwrap();
    left.sync().await.unwrap();
    env.fs().sync_dir(follower).await.unwrap();
    let mut assembler = Assembler::new(env.clone(), follower, Variant::Correct, prefix());
    let staged = stream(env, &checkpoint, &mut assembler).await;
    let repair = Repair {
        term: INSTALLED.0,
        vote: INSTALLED.1,
        tail: Vec::new(),
        quarantined: false,
        incarnation: 1,
        settled: false,
        votes_again: false,
    };
    assembler.finish(&staged, &repair).await.unwrap();
}

/// A start of the follower: the adoption under `variant`, and then its store.
async fn start_under(env: &SimEnv, variant: Variant) -> std::io::Result<RaftStore<SimEnv>> {
    adopt_staged_under(env, Path::new("/follower"), variant).await?;
    let store = RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix());
    Ok(store.await?.0)
}

/// What came of a start to which the disk refused something.
struct Course {
    /// What that start said, where it failed. Its process ends then, and the next one finds a disk
    /// that refuses nothing.
    error: Option<String>,
    /// What the server held once a start had got through.
    served: Held,
    /// What it held at the start after the next. In between it had acknowledged a term, a vote and
    /// an entry as in [`NEWER`], and the power had gone.
    after: Held,
}

fn in_the_staging(path: &Path) -> bool {
    path == staging_dir(Path::new("/follower"))
}

fn the_second_segment(path: &Path) -> bool {
    path == Path::new("/follower/000002.wal")
}

/// Runs one course under `variant`: the disk refuses `refused` to the start. `retired` says that a
/// process had adopted the install before that, and was killed once it had removed the staging
/// `CURRENT` and before the sync of that removal had reached the disk.
fn start_on_a_refusal(
    seed: u64,
    variant: Variant,
    retired: bool,
    refused: Refused,
    means: fn(&Path) -> bool,
) -> Course {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    on_node(
        &mut sim,
        node,
        |env| async move { install_staged(&env).await },
    );
    let staging = staging_dir(Path::new("/follower"));
    if retired {
        // The refusal marks the moment of the kill, and leaves the names as the kill does: the
        // `CURRENT` is gone for the next process, and still on the disk.
        let error = on_node(&mut sim, node, |env| async move {
            env.fs().refuse_next(Refused::SyncDir, in_the_staging);
            let adopted = adopt_staged(&env, Path::new("/follower")).await;
            adopted
                .expect_err("the sync did not come through")
                .to_string()
        });
        assert_eq!(error, "the disk refused the sync of the directory");
        let on_disk = sim.durable_names(node, &staging);
        assert!(on_disk.iter().any(|name| name.ends_with("CURRENT")));
        sim.kill(node);
        sim.restart(node);
    }
    let start = move |env: SimEnv, refuses: bool| async move {
        if refuses {
            env.fs().refuse_next(refused, means);
        }
        let started = start_under(&env, variant).await;
        assert!(!env.fs().refusal_is_due(), "the start came to it");
        started.map(|store| held(&store)).map_err(|e| e.to_string())
    };
    let first = on_node(&mut sim, node, |env| start(env, true));
    let error = first.clone().err();
    let served = first.unwrap_or_else(|_| {
        sim.kill(node);
        sim.restart(node);
        on_node(&mut sim, node, |env| start(env, false)).expect("the disk refuses nothing")
    });
    on_node(&mut sim, node, |env| async move {
        let store = RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix());
        let (store, _) = store.await.unwrap();
        let newer = Persist {
            term: NEWER.0,
            vote: NEWER.1,
            truncate_from: None,
            append: vec![entry(NEWER.0, store.last_index() + 1, "newer")],
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        };
        store.persist(&newer).await.unwrap();
    });
    sim.crash(node);
    sim.restart(node);
    let after = on_node(&mut sim, node, |env| start(env, false)).expect("the disk refuses nothing");
    Course {
        error,
        served,
        after,
    }
}

/// On how many seeds each course of the test below runs, both ways.
const COURSES: u64 = 100;

/// The start as it is now, on every seed: it says what the disk refused and ends, the next one
/// serves the install, and what is acknowledged on that survives the loss of power.
fn ends_and_the_next_start_is_right(
    retired: bool,
    refused: Refused,
    means: fn(&Path) -> bool,
    says: &str,
) {
    for seed in 0..COURSES {
        let course = start_on_a_refusal(seed, Variant::Correct, retired, refused, means);
        assert_eq!(course.error.as_deref(), Some(says), "seed {seed}");
        assert_eq!(course.served, INSTALLED, "seed {seed}");
        assert_eq!(course.after, NEWER, "seed {seed}");
    }
}

/// An install that was adopted and retired does not come back over what the server acknowledged
/// after it (#435). A process was killed between the removal of the staging `CURRENT` and the sync
/// of that, and the disk refuses that sync to the next start too.
///
/// The pair is `StagingSyncErrorIgnored`, the start as it was: it goes on, and where the loss of
/// power takes the removal, the install is put over a newer term, vote and entry. The removal is
/// the first of the names that the directory has pending, so that is one seed in about as many as
/// the install has files.
// D-293: a start does not ignore an error of the disk.
#[test]
fn a_retired_install_does_not_come_back_over_newer_writes() {
    let sync = Refused::SyncDir;
    let says = "the disk refused the sync of the directory";
    ends_and_the_next_start_is_right(true, sync, in_the_staging, says);
    let mut back = Vec::new();
    for seed in 0..COURSES {
        let as_it_was = Variant::StagingSyncErrorIgnored;
        let course = start_on_a_refusal(seed, as_it_was, true, sync, in_the_staging);
        assert_eq!((course.error, course.served), (None, INSTALLED));
        if course.after != NEWER {
            assert_eq!(course.after, INSTALLED, "seed {seed}");
            back.push(seed);
        }
    }
    println!(
        "StagingSyncErrorIgnored: the old install is back on {} of {COURSES} seeds: {back:?}",
        back.len()
    );
    assert!(!back.is_empty(), "the variant is caught");
}

/// A complete install that cannot be listed once is not taken for none (#435).
///
/// The pair is `StagingListErrorIgnored`, the start as it was: the store that the install replaced
/// opens and takes a newer term, vote and entry, and the next start puts the install over them.
// D-293: a start does not ignore an error of the disk.
#[test]
fn an_install_that_cannot_be_listed_is_not_taken_for_none() {
    let (list, says) = (Refused::ReadDir, "the disk refused the listing");
    ends_and_the_next_start_is_right(false, list, in_the_staging, says);
    for seed in 0..COURSES {
        let as_it_was = Variant::StagingListErrorIgnored;
        let course = start_on_a_refusal(seed, as_it_was, false, list, in_the_staging);
        assert_eq!(course.error, None, "seed {seed}");
        assert_eq!(
            (course.served, course.after),
            (OLD, INSTALLED),
            "seed {seed}"
        );
    }
}

/// A segment of the old store's log that cannot be removed does not stay beside the installed
/// store.
///
/// The pair is `OldLogRemovalErrorIgnored`, the adoption as it was: the open replays that segment
/// over the installed tables, and the server is back in the term of its old store with the vote
/// that it had there.
// D-293: a start does not ignore an error of the disk.
#[test]
fn a_segment_of_the_old_log_does_not_stay_beside_the_installed_store() {
    let (remove, says) = (Refused::Remove, "the disk refused the removal");
    ends_and_the_next_start_is_right(false, remove, the_second_segment, says);
    for seed in 0..COURSES {
        let as_it_was = Variant::OldLogRemovalErrorIgnored;
        let course = start_on_a_refusal(seed, as_it_was, false, remove, the_second_segment);
        assert_eq!(course.error, None, "seed {seed}");
        assert_eq!(course.served, (OLD.0, OLD.1, INSTALLED.2), "seed {seed}");
    }
}

/// A staging directory whose `CURRENT` exists but does not parse is damage, not
/// debris (D-041): the adoption refuses it with `LostState`, sweeps
/// nothing, and the old store is untouched; the same for a `CURRENT` naming a
/// manifest that is not there. Only a staging directory with no `CURRENT` at
/// all is swept.
#[test]
fn a_damaged_staging_current_is_refused_and_not_swept() {
    let mut sim = Sim::new(SimConfig::new(80));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            build_follower(&env).await;
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let staged = stream(&env, &dir, &mut assembler).await;
            let repair = Repair {
                term: 7,
                vote: Some(ServerId(3)),
                tail: Vec::new(),
                quarantined: false,
                // The receiver's own, as an install into a live store carries
                // (D-042).
                incarnation: 1,
                settled: false,
                votes_again: false,
            };
            assembler.finish(&staged, &repair).await.unwrap();
            let staging = staging_dir(Path::new("/follower"));
            let fs = env.fs();
            // Bit rot on the staging CURRENT: it exists and does not parse.
            let current = fs
                .open(
                    &manifest::current_path(&staging),
                    OpenOptions::new().write(true),
                )
                .await
                .unwrap();
            current
                .write_at(0, Bytes::from_static(b"MANIFEST-0000x1 00000000\n"))
                .await
                .unwrap();
            current.sync().await.unwrap();
            let before = fs.read_dir(&staging).await.unwrap();
            let refused = adopt_staged(&env, Path::new("/follower"))
                .await
                .expect_err("a damaged staging CURRENT is refused");
            let lost = LostState::from_io(&refused).expect("carries LostState");
            assert_eq!(lost.damaged, Some(Damage::StagingCurrentUnreadable));
            assert_eq!(
                fs.read_dir(&staging).await.unwrap(),
                before,
                "nothing was swept"
            );
            // The old store is whole: it opens with its own identity.
            let (store, _) = RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
                .await
                .unwrap();
            assert_eq!((store.term(), store.vote()), (3, Some(ServerId(2))));
            drop(store);
            // A CURRENT that parses but names a manifest that is not there: the
            // repaired manifest, the newest in the staging directory, removed.
            let named = fs
                .read_dir(&staging)
                .await
                .unwrap()
                .iter()
                .filter_map(|n| manifest::manifest_of(n))
                .max()
                .expect("the repaired manifest");
            fs.remove_file(&manifest::manifest_path(&staging, named))
                .await
                .unwrap();
            let current = fs
                .open(
                    &manifest::current_path(&staging),
                    OpenOptions::new().write(true).truncate(true),
                )
                .await
                .unwrap();
            current
                .write_at(0, manifest::encode_current(named))
                .await
                .unwrap();
            current.sync().await.unwrap();
            let refused = adopt_staged(&env, Path::new("/follower"))
                .await
                .expect_err("a missing staged manifest is refused");
            assert_eq!(
                LostState::from_io(&refused).map(|l| l.damaged),
                Some(Some(Damage::StagingManifestUnreadable))
            );
            // No CURRENT at all: an install that never finished, swept.
            fs.remove_file(&manifest::current_path(&staging))
                .await
                .unwrap();
            assert!(!adopt_staged(&env, Path::new("/follower")).await.unwrap());
            assert!(
                fs.read_dir(&staging).await.unwrap().is_empty(),
                "the unfinished install is swept"
            );
        })
    });
}

/// The assembler's own sweep never removes a `CURRENT` (D-041): a
/// completed install abandoned before its adoption — a chunk of another stream
/// arriving first, or the re-seed stream that follows a refusal of a damaged
/// one — loses its files but keeps its commit point, so the next start refuses
/// rather than finding an unfinished install, sweeping it, and opening the old
/// store the acknowledged install superseded; the next completed install
/// replaces it and is adopted.
#[test]
fn an_abandoned_staging_keeps_its_current_so_no_start_opens_the_old_store() {
    let mut sim = Sim::new(SimConfig::new(82));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            build_follower(&env).await;
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let staged = stream(&env, &dir, &mut assembler).await;
            let repair = Repair {
                term: 7,
                vote: Some(ServerId(3)),
                tail: Vec::new(),
                quarantined: false,
                // The receiver's own, as an install into a live store carries
                // (D-042).
                incarnation: 1,
                settled: false,
                votes_again: false,
            };
            assembler.finish(&staged, &repair).await.unwrap();
            let staging = staging_dir(Path::new("/follower"));
            let fs = env.fs();
            // Abandoned complete: the files go, CURRENT stays, and the next
            // start refuses for the manifest it names rather than falling back.
            assembler.abandon().await;
            let names = fs.read_dir(&staging).await.unwrap();
            assert_eq!(
                names,
                vec![PathBuf::from("CURRENT")],
                "only CURRENT survives"
            );
            let refused = open_follower(&env)
                .await
                .expect_err("an abandoned install's CURRENT still refuses the old store");
            assert!(
                refused.contains("the staging directory's CURRENT names"),
                "{refused}"
            );
            // Abandoned damaged: the same.
            let current = fs
                .open(
                    &manifest::current_path(&staging),
                    OpenOptions::new().write(true).truncate(true),
                )
                .await
                .unwrap();
            current
                .write_at(0, Bytes::from_static(b"not a current\n"))
                .await
                .unwrap();
            current.sync().await.unwrap();
            assembler.abandon().await;
            assert_eq!(
                fs.read_dir(&staging).await.unwrap(),
                vec![PathBuf::from("CURRENT")],
                "a damaged CURRENT survives the sweep too"
            );
            let refused = open_follower(&env)
                .await
                .expect_err("a damaged CURRENT still refuses the old store");
            assert!(refused.contains("exists but cannot be read"), "{refused}");
            // The next completed install replaces it, and is adopted with the
            // receiver's identity.
            let staged = stream(&env, &dir, &mut assembler).await;
            assembler.finish(&staged, &repair).await.unwrap();
            let (adopted, term, vote) = open_follower(&env).await.unwrap();
            assert!(adopted, "the completed install is adopted");
            assert_eq!((term, vote), (7, Some(ServerId(3))));
        })
    });
}

/// The store marker (D-041): a fresh directory opens as a fresh store
/// and is marked at its first open; a marked directory that has lost its
/// `CURRENT` — even one the engine alone would open fresh again, nothing else
/// remaining — is refused as a lost store, and so is one whose `CURRENT` does
/// not parse.
#[test]
fn a_marked_directory_without_a_valid_current_is_a_lost_store_never_a_fresh_one() {
    let mut sim = Sim::new(SimConfig::new(81));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let fs = env.fs();
            let dir = Path::new("/fresh");
            // Fresh: no marker, so the check passes and the engine opens fresh.
            refuse_lost_store(&env, dir).await.unwrap();
            let (store, _) = RaftStore::open_dir(env.clone(), engine_config("/fresh"), prefix())
                .await
                .unwrap();
            assert_eq!((store.term(), store.applied()), (0, 0));
            assert!(
                !fs.read_dir(dir)
                    .await
                    .unwrap()
                    .iter()
                    .any(|n| n.to_str() == Some(STORE_MARKER)),
                "not marked before the first open completes"
            );
            mark_store(&env, dir, None).await.unwrap();
            mark_store(&env, dir, None).await.unwrap();
            assert!(
                fs.read_dir(dir)
                    .await
                    .unwrap()
                    .iter()
                    .any(|n| n.to_str() == Some(STORE_MARKER)),
                "marked after the first open"
            );
            refuse_lost_store(&env, dir).await.unwrap();
            drop(store);
            // The directory loses everything but the marker: the engine's own
            // rule would open it fresh, since no manifest or table remains
            // (D-024); the marker says it was a store.
            // The record stays with the marker: what is left is a directory of
            // this build's format that lost its store, not a directory of
            // another format (PROPOSED D-060).
            for name in fs.read_dir(dir).await.unwrap() {
                if name.to_str() != Some(STORE_MARKER) && name.to_str() != Some(FORMAT_FILE) {
                    fs.remove_file(&dir.join(name)).await.unwrap();
                }
            }
            fs.sync_dir(dir).await.unwrap();
            let refused = refuse_lost_store(&env, dir)
                .await
                .expect_err("a marked directory without CURRENT is refused");
            assert_eq!(
                LostState::from_io(&refused).map(|l| l.damaged),
                Some(Some(Damage::MarkedCurrentMissing))
            );
            assert!(
                Engine::open(env.clone(), engine_config("/fresh"))
                    .await
                    .is_ok(),
                "the engine alone would have opened the emptied directory fresh"
            );
            // A CURRENT that does not parse, with the marker.
            let current = fs
                .open(
                    &manifest::current_path(dir),
                    OpenOptions::new().write(true).create(true).truncate(true),
                )
                .await
                .unwrap();
            current
                .write_at(0, Bytes::from_static(b"not a current\n"))
                .await
                .unwrap();
            current.sync().await.unwrap();
            let refused = refuse_lost_store(&env, dir)
                .await
                .expect_err("a marked directory with an unreadable CURRENT is refused");
            assert_eq!(
                LostState::from_io(&refused).map(|l| l.damaged),
                Some(Some(Damage::MarkedCurrentUnreadable))
            );
        })
    });
}

/// The staging directory never holds a valid `CURRENT` while a correct stream
/// runs, and an identity change starts it over.
#[test]
fn an_identity_change_restarts_the_staging() {
    let mut sim = Sim::new(SimConfig::new(79));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            record_fresh_format(&env, "/follower").await;
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let sender = Sender::open(&env, &dir, ServerId(2), 5, 1, 4)
                .await
                .unwrap();
            let chunk = sender.chunk(&env, 64).await.unwrap();
            let Message::InstallSnapshot {
                file,
                offset,
                total,
                data,
                ..
            } = chunk
            else {
                panic!("a chunk")
            };
            let fed = assembler
                .on_chunk(
                    ServerId(1),
                    4,
                    5,
                    1,
                    0,
                    file.clone(),
                    offset,
                    total,
                    false,
                    data.clone(),
                )
                .await
                .unwrap();
            assert!(matches!(fed, Feed::Ack { .. }));
            // A mid-stream chunk of a different identity (a new leader's term):
            // not a start, so the receiver asks for a restart.
            let fed = assembler
                .on_chunk(
                    ServerId(1),
                    9,
                    5,
                    1,
                    0,
                    file.clone(),
                    64,
                    total,
                    false,
                    data.clone(),
                )
                .await
                .unwrap();
            assert!(matches!(fed, Feed::Restart), "resuming across identities");
            // The same new identity starting at offset 0 begins a fresh stream.
            let fed = assembler
                .on_chunk(ServerId(1), 9, 5, 1, 0, file, 0, total, false, data)
                .await
                .unwrap();
            assert!(matches!(fed, Feed::Ack { .. }));
            assert!(
                !adopt_staged(&env, Path::new("/follower")).await.unwrap(),
                "no install completed"
            );
            // Sweeping the debris left nothing behind at the staging path.
            let staging = staging_dir(Path::new("/follower"));
            let names = ananke_env::FileSystem::read_dir(env.fs(), &staging)
                .await
                .unwrap_or_default();
            assert!(
                !names.iter().any(|n| n.to_str() == Some("CURRENT")),
                "no CURRENT while nothing is installed"
            );
        })
    });
}

// --- D-043: versioned takes, pinned streams, the sweep, and a stream per follower ---

use std::collections::BTreeMap;
use std::net::SocketAddr;

use ananke_env::{Clock, Network, NodeId, Socket};
use ananke_raft::apply::Outcome;
use ananke_raft::client::{Reply, Request, Response};
use ananke_raft::snapshot::{
    checkpoint_complete, find_version, parse_version, sweep_versions, take_version, version_dir,
};
use ananke_raft::{NodeConfig, invariants, run};

/// Two takes at one index are two directories, numbered by the record's counter,
/// each a complete checkpoint; the record names the newest, and so does the
/// version lookup a stream opens.
#[test]
fn two_takes_at_one_index_are_two_directories() {
    let mut sim = Sim::new(SimConfig::new(81));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            // The first take went to an explicit directory, the way the server
            // as built takes: the counter advanced all the same.
            let (store, shared) = build_leader(&env).await;
            let leader = Path::new("/leader");
            let config = members(&[1, 2, 3]);
            let second = take_version(&env, &store, leader, 5, 1, &config)
                .await
                .unwrap();
            let third = take_version(&env, &store, leader, 5, 1, &config)
                .await
                .unwrap();
            assert_eq!(second, version_dir(leader, 5, 2));
            assert_eq!(third, version_dir(leader, 5, 3));
            assert_ne!(second, third, "two takes, two directories");
            for dir in [&shared, &second, &third] {
                assert!(
                    checkpoint_complete(&env, dir).await.unwrap(),
                    "{} is a complete checkpoint",
                    dir.display()
                );
            }
            let record = store.snapshot_record().await.unwrap().expect("a record");
            assert_eq!(
                (record.last_index, record.take, record.dir.as_str()),
                (5, 3, "/leader/snap-5-3"),
                "the record names the newest version and its count"
            );
            assert_eq!(
                find_version(&env, leader, 5).await.unwrap(),
                Some((third, 3)),
                "a stream opens the newest complete version"
            );
            assert_eq!(find_version(&env, leader, 7).await.unwrap(), None);
            assert_eq!(parse_version("snap-5-3"), Some((5, 3)));
            assert_eq!(parse_version("snap-5"), Some((5, 0)));
            assert_eq!(parse_version("000001.sst"), None);
            assert_eq!(parse_version("snap-x-1"), None);
        })
    });
}

/// Feeds `sender`'s chunks into `assembler` until the stream completes or breaks:
/// the stage on completion, `None` when a chunk could not be read, the receiver
/// refused what it got, or the stream asked to start over.
async fn stream_to_end(
    env: &SimEnv,
    sender: &mut Sender,
    assembler: &mut Assembler<SimEnv>,
) -> Option<ananke_raft::snapshot::Staged> {
    for _ in 0..10_000 {
        let Ok(Message::InstallSnapshot {
            term,
            last_index,
            last_term,
            take,
            open: _,
            file,
            offset,
            total,
            done,
            data,
        }) = sender.chunk(env, 64).await
        else {
            return None;
        };
        let fed = assembler
            .on_chunk(
                ServerId(1),
                term,
                last_index,
                last_term,
                take,
                file,
                offset,
                total,
                done,
                data,
            )
            .await;
        match fed {
            Ok(Feed::Ack { file, offset }) => {
                sender.on_more(&file, offset);
            }
            Ok(Feed::Staged(staged)) => return Some(staged),
            Ok(Feed::Restart) | Err(_) => return None,
        }
    }
    panic!("the stream never ended");
}

/// A stream pinned to a version reads it untouched while newer takes land, at
/// the same index and a later one, and completes; the shared directory the
/// server as built streams from is rewritten under its stream by a take at the
/// same index, and that stream does not complete.
#[test]
fn a_stream_survives_a_newer_take_and_the_shared_directory_does_not() {
    let mut sim = Sim::new(SimConfig::new(82));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, shared) = build_leader(&env).await;
            let leader = Path::new("/leader");
            let config = members(&[1, 2, 3]);
            let pinned = take_version(&env, &store, leader, 5, 1, &config)
                .await
                .unwrap();
            let mut sender = Sender::open(&env, &pinned, ServerId(2), 5, 1, 4)
                .await
                .unwrap();
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            // The stream is under way when two newer takes land: a fresh version
            // at the same index, then one at the next index, once it applies.
            let first = sender.chunk(&env, 64).await.unwrap();
            let Message::InstallSnapshot {
                file,
                offset,
                total,
                data,
                ..
            } = first
            else {
                panic!("a chunk")
            };
            let fed = assembler
                .on_chunk(ServerId(1), 4, 5, 1, 0, file, offset, total, false, data)
                .await
                .unwrap();
            let Feed::Ack { file, offset } = fed else {
                panic!("an ack")
            };
            sender.on_more(&file, offset);
            let newer = take_version(&env, &store, leader, 5, 1, &config)
                .await
                .unwrap();
            apply_command(&store, 6, None).await.unwrap();
            let later = take_version(&env, &store, leader, 6, 4, &members(&[1, 2, 3, 4]))
                .await
                .unwrap();
            assert_ne!(newer, pinned);
            assert_ne!(later, pinned);
            let staged = stream_to_end(&env, &mut sender, &mut assembler)
                .await
                .expect("the pinned version streams to completion");
            assert_eq!((staged.last_index, staged.last_term), (5, 1));
            assembler.abandon().await;

            // As built: the stream reads the one directory of its index, and a
            // take at that index sweeps and rewrites it under the stream.
            let mut sender = Sender::open(&env, &shared, ServerId(3), 5, 1, 4)
                .await
                .unwrap();
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let first = sender.chunk(&env, 64).await.unwrap();
            let Message::InstallSnapshot {
                file,
                offset,
                total,
                data,
                ..
            } = first
            else {
                panic!("a chunk")
            };
            let fed = assembler
                .on_chunk(ServerId(1), 4, 5, 1, 0, file, offset, total, false, data)
                .await
                .unwrap();
            let Feed::Ack { file, offset } = fed else {
                panic!("an ack")
            };
            sender.on_more(&file, offset);
            take(&env, &store, &shared, 5, 1, &config).await.unwrap();
            assert!(
                stream_to_end(&env, &mut sender, &mut assembler)
                    .await
                    .is_none(),
                "a stream of a directory rewritten under it does not complete"
            );
        })
    });
}

/// The sweep deletes the versions that are neither the record's nor pinned by
/// a stream, and nothing else; a version is deleted once its last reader lets
/// go; the record's is never deleted.
#[test]
fn the_sweep_deletes_only_unpinned_versions() {
    let mut sim = Sim::new(SimConfig::new(83));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, shared) = build_leader(&env).await;
            let leader = Path::new("/leader");
            let config = members(&[1, 2, 3]);
            let second = take_version(&env, &store, leader, 5, 1, &config)
                .await
                .unwrap();
            let third = take_version(&env, &store, leader, 5, 1, &config)
                .await
                .unwrap();
            // A stream reads the second version; the first is nobody's.
            let mut pinned: BTreeMap<PathBuf, usize> = BTreeMap::new();
            pinned.insert(second.clone(), 1);
            let deleted = sweep_versions(&env, &store, leader, &pinned).await.unwrap();
            assert_eq!(deleted, vec![(5, 0)], "the shared directory, by its name");
            assert!(!checkpoint_complete(&env, &shared).await.unwrap());
            assert!(checkpoint_complete(&env, &second).await.unwrap());
            assert!(checkpoint_complete(&env, &third).await.unwrap());
            // The stream ends: the second version goes; the record's never does.
            pinned.clear();
            let deleted = sweep_versions(&env, &store, leader, &pinned).await.unwrap();
            assert_eq!(deleted, vec![(5, 2)]);
            assert!(!checkpoint_complete(&env, &second).await.unwrap());
            assert!(checkpoint_complete(&env, &third).await.unwrap());
            assert_eq!(
                find_version(&env, leader, 5).await.unwrap(),
                Some((third.clone(), 3))
            );
            // Nothing left to sweep, and the store's own files were never touched.
            assert!(
                sweep_versions(&env, &store, leader, &pinned)
                    .await
                    .unwrap()
                    .is_empty()
            );
            let (reopened, _) =
                RaftStore::open_dir(env.clone(), engine_config("/leader"), prefix())
                    .await
                    .unwrap();
            assert_eq!(reopened.applied(), 5);
        })
    });
}

fn addr(n: u64) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, u8::try_from(n).expect("small")], 7000))
}

/// A server of a five-voter cluster with a small snapshot threshold, so a
/// follower cut off for a moment falls behind it.
fn cluster_config(id: u64, variants: impl Into<Variants>) -> NodeConfig {
    let mut engine = EngineConfig::new(PathBuf::from("/raft"));
    engine.memtable_bytes = 4096;
    engine.segment_bytes = 4096;
    engine.background_compaction = true;
    NodeConfig {
        id: ServerId(id),
        listen: addr(id),
        servers: (1..=5).map(|s| (ServerId(s), addr(s))).collect(),
        initial_voters: (1..=5).map(ServerId).collect(),
        raft: RaftConfig {
            snapshot_threshold: 4,
            snapshot_chunk: 512,
            variants: variants.into(),
            ..RaftConfig::default()
        },
        engine,
        inbox_capacity: 64,
        lease_reads: true,
    }
}

/// Puts `count` keys through whichever server leads, following NotLeader hints.
async fn put_many(env: SimEnv, count: u64) {
    let sock = env.net().bind(addr(9)).await.unwrap();
    let mut target = ServerId(1);
    for seq in 0..count {
        loop {
            let request = Request {
                client: 1,
                seq,
                command: Command::Put {
                    key: Bytes::from(format!("k{seq}")),
                    value: Bytes::from(format!("v{seq}")),
                },
            };
            sock.send(addr(target.0), request.encode()).await.unwrap();
            let deadline = env.clock().now() + Duration::from_millis(100);
            let recv = std::pin::pin!(sock.recv());
            let timer = std::pin::pin!(env.clock().sleep_until(deadline));
            let got = match ananke_env::race(&env, recv, timer).await {
                ananke_env::Either::Left(Ok((_, bytes))) => Response::decode(bytes).ok(),
                _ => None,
            };
            match got {
                Some(response) if response.seq == seq => match response.reply {
                    Reply::Outcome(Outcome::Done) => break,
                    Reply::NotLeader { leader: Some(l) } => target = l,
                    _ => {
                        env.clock().sleep(Duration::from_millis(20)).await;
                        target = ServerId(target.0 % 3 + 1);
                    }
                },
                _ => target = ServerId(target.0 % 3 + 1),
            }
        }
    }
}

/// Runs five servers with 4 and 5 cut off until the leader has compacted past
/// them, then heals and returns the trace: both are designated snapshot-fed and
/// both must be streamed to.
fn two_designated_followers(seed: u64, variant: Variant) -> Vec<TraceEvent> {
    two_cut_off(seed, |id| cluster_config(id, variant)).0
}

/// The same with the configuration of each server, and how many events came before the heal.
fn two_cut_off(seed: u64, config: impl Fn(u64) -> NodeConfig) -> (Vec<TraceEvent>, usize) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let servers: Vec<NodeId> = (0..5).map(|_| sim.add_node()).collect();
    sim.partition(&servers[..3], &servers[3..]);
    for (i, &node) in servers.iter().enumerate() {
        let env = sim.env(node);
        let inner = env.clone();
        let config = config(i as u64 + 1);
        env.spawn("raft", async move {
            let _ = run(inner, config).await;
        });
    }
    let client = sim.add_node();
    sim.run_for(Duration::from_millis(500));
    on_node(&mut sim, client, |env| Box::pin(put_many(env, 40)));
    // The leader takes once its log outgrows the threshold, designates the two
    // quiet followers, and compacts; then they come back.
    for _ in 0..40 {
        sim.run_for(Duration::from_millis(50));
        if sim
            .trace()
            .iter()
            .any(|r| matches!(r.event, TraceEvent::RaftCompacted { .. }))
        {
            break;
        }
    }
    let before = sim.trace().len();
    sim.heal();
    sim.run_for(Duration::from_millis(3000));
    let events = sim.trace().into_iter().map(|r| r.event).collect();
    (events, before)
}

/// Two designated followers are streamed to at once and both install
/// (D-043); the server as built streams to one at a time, so its
/// second follower waits behind the first, and at this scale still completes —
/// the sweep's seed 5909 is where the first stream never ends.
#[test]
fn two_designated_followers_are_streamed_at_once_and_both_install() {
    let events = two_designated_followers(84, Variant::Correct);
    invariants::all(&events).unwrap();
    for server in [4, 5] {
        assert!(
            events.iter().any(|e| matches!(e,
                TraceEvent::RaftSnapshot { server: s, taken: false, .. } if *s == server)),
            "server {server} installed nothing: {events:?}"
        );
    }
    let most_at_once = events
        .iter()
        .filter_map(|e| match e {
            TraceEvent::RaftSnapshotStreams { streams, .. } => Some(*streams),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    assert_eq!(most_at_once, 2, "both followers streamed to at once");

    let events = two_designated_followers(84, Variant::SharedSnapshotDir);
    let most_at_once = events
        .iter()
        .filter_map(|e| match e {
            TraceEvent::RaftSnapshotStreams { streams, .. } => Some(*streams),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    assert_eq!(most_at_once, 1, "as built, one stream at a time");
}

/// With [`RaftConfig::copies_on_demand`] the server cuts its log past two followers that are away
/// and copies nothing for them. When they answer again it takes one copy, and both install it and
/// have everything. A server that takes none leaves both behind, and today's server copies its
/// store again and again while nobody is there to read it.
// D-301: a copy is taken when one has to be sent.
#[test]
fn a_server_copies_its_store_only_for_a_follower_that_answers() {
    // The copies taken before the heal and after it, how far the log was cut before it, how far
    // the leader applied, and who of 4 and 5 installed a copy and applied as much.
    let run = |seed, on_demand, variant: Variant| {
        let (events, heal) = two_cut_off(seed, |id| {
            let mut config = cluster_config(id, variant);
            config.raft.copies_on_demand = on_demand;
            config
        });
        invariants::all(&events).unwrap();
        let takes = |events: &[TraceEvent]| {
            let taken = |e: &&TraceEvent| matches!(e, TraceEvent::RaftSnapshot { taken: true, .. });
            events.iter().filter(taken).count()
        };
        let cut = events[..heal].iter().filter_map(|e| match e {
            TraceEvent::RaftCompacted { through, .. } => Some(*through),
            _ => None,
        });
        let cut = cut.max().unwrap_or(0);
        // A copy that was taken last of all leaves nothing to apply behind it.
        let reached = |id: u64| {
            let has = events.iter().filter_map(|e| match e {
                TraceEvent::RaftApply { server, index, .. }
                | TraceEvent::RaftSnapshot {
                    server,
                    last_index: index,
                    ..
                } if *server == id => Some(*index),
                _ => None,
            });
            has.max().unwrap_or(0)
        };
        let most = (1..=3).map(reached).max().unwrap();
        let back = |id: &u64| {
            let installed = |e: &TraceEvent| matches!(e, TraceEvent::RaftSnapshot { server, taken: false, .. } if server == id);
            events[heal..].iter().any(installed) && reached(*id) == most
        };
        let back = [4, 5].iter().filter(|&id| back(id)).count();
        (takes(&events[..heal]), takes(&events[heal..]), cut, back)
    };
    for seed in 84..104 {
        let (while_away, then, cut, back) = run(seed, true, Variant::Correct);
        println!("seed {seed}: {while_away} copies, cut through {cut}, then {then}, {back} back");
        assert_eq!((while_away, back), (0, 2), "seed {seed}");
        assert!(cut > 0 && then > 0, "seed {seed}: {cut}, {then}");
        let (while_away, then, _, back) = run(seed, true, Variant::CutsAndHasNothingToSend);
        assert_eq!((while_away, then, back), (0, 0, 0), "seed {seed}");
        let (while_away, _, _, _) = run(seed, false, Variant::Correct);
        println!("seed {seed}, the server of today: {while_away} copies");
        assert!(while_away >= 5, "seed {seed}: {while_away} copies");
    }
}

/// A refusal is durable (D-044): the store directory's marker records
/// that this store lost state, with the reason, and every open after it refuses
/// on the mark alone — across the restart, and however whole the store on disk
/// looks by then. The engine is shown opening the same directory happily, which
/// is what the refused server's own engine had made of it by flushing the
/// memtable its recovery replayed (the thousand-seed premerge, seed 687): the
/// mark is the only thing that remembers.
#[test]
fn a_refusal_is_recorded_in_the_store_and_refuses_every_later_open() {
    let mut sim = Sim::new(SimConfig::new(91));
    let node = sim.add_node();
    let reason = "the engine's recovery lost state: dropped tables [1]";
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            build_follower(&env).await;
            // Whole: the marker says so and the open goes ahead.
            open_follower(&env).await.expect("a whole store opens");
            mark_store_lost(&env, Path::new("/follower"), reason)
                .await
                .unwrap();
        })
    });
    // The process that refused is gone; the mark is not.
    sim.crash(node);
    sim.restart(node);
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let dir = Path::new("/follower");
            for attempt in 1..=3 {
                let refused = refuse_lost_store(&env, dir)
                    .await
                    .expect_err("a marked-lost store is refused at every open");
                let lost = LostState::from_io(&refused).expect("a LostState");
                assert_eq!(lost.damaged, Some(Damage::MarkedLost), "attempt {attempt}");
                assert_eq!(
                    lost.lost_mark.as_deref(),
                    Some(reason),
                    "attempt {attempt}: the reason the refusal recorded"
                );
                assert!(
                    refused.to_string().contains(reason),
                    "attempt {attempt}: {refused}"
                );
            }
            // Nothing else refuses it: the store on disk is whole, CURRENT and
            // all, and the engine alone would open it and let the server vote.
            let (store, _) = RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
                .await
                .unwrap();
            assert_eq!((store.term(), store.vote()), (3, Some(ServerId(2))));
            // And the server's own open path refuses all the same.
            let refused = open_follower(&env)
                .await
                .expect_err("the server refuses the marked store");
            assert!(refused.contains(STORE_MARKER), "{refused}");
        })
    });
}

/// An install clears the lost mark (D-044): the adoption writes the
/// marker fresh the moment the installed store is the one in force, so the store
/// that lost state is refused until an install replaces it and not one open
/// after.
#[test]
fn an_install_clears_the_lost_mark() {
    let mut sim = Sim::new(SimConfig::new(92));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_leader, dir) = build_leader(&env).await;
            build_follower(&env).await;
            mark_store_lost(
                &env,
                Path::new("/follower"),
                "the engine's recovery lost state: dropped tables [1]",
            )
            .await
            .unwrap();
            open_follower(&env)
                .await
                .expect_err("the marked store is refused");
            // The leader's stream, completed: the next open adopts it.
            let mut assembler = Assembler::new(
                env.clone(),
                Path::new("/follower"),
                Variant::Correct,
                prefix(),
            );
            let staged = stream(&env, &dir, &mut assembler).await;
            let repair = Repair {
                term: 7,
                vote: Some(ServerId(3)),
                tail: Vec::new(),
                quarantined: true,
                incarnation: 9,
                settled: false,
                votes_again: false,
            };
            assembler.finish(&staged, &repair).await.unwrap();
            let (adopted, term, vote) = open_follower(&env)
                .await
                .expect("the adopted store opens, the mark cleared");
            assert!(adopted, "the install was adopted");
            assert_eq!((term, vote), (7, Some(ServerId(3))));
            // The mark is gone for good, not just for the open that adopted.
            refuse_lost_store(&env, Path::new("/follower"))
                .await
                .expect("the adopted store is whole");
            open_follower(&env).await.expect("and stays whole");
            // The repair held no word that the loss is settled, so the store has none.
            let (_store, recovered) =
                RaftStore::open_dir(env.clone(), engine_config("/follower"), prefix())
                    .await
                    .unwrap();
            assert!(recovered.quarantined && !recovered.settled, "D-212");
        })
    });
}

/// Where the snapshot ends that [`Feeding`]'s leader starts with.
const FIRST_SNAPSHOT: Index = 10;

/// The threshold of [`Feeding`]'s servers.
const FED_THRESHOLD: u64 = 4;

/// A leader, server 1, that feeds its last snapshot to servers whose logs are empty. The other
/// servers have all that it has, and they are a majority. Nothing here streams: a test says when
/// a stream has ended and how.
struct Feeding {
    servers: BTreeMap<u64, Raft>,
    /// The servers that hear nothing and answer nothing.
    silent: BTreeSet<u64>,
    /// The snapshot work that the leader has asked for.
    asked: Vec<SnapshotAction>,
}

impl Feeding {
    fn new(leader: Variant, fed: &[u64]) -> Self {
        let have_all: &[u64] = if fed.len() > 1 { &[1, 2, 5] } else { &[1, 2] };
        let voters = members(&[have_all, fed].concat());
        let servers = have_all
            .iter()
            .chain(fed)
            .map(|&id| {
                let config = RaftConfig {
                    snapshot_threshold: FED_THRESHOLD,
                    variants: if id == 1 { leader } else { Variant::Correct }.into(),
                    ..RaftConfig::default()
                };
                let server = if fed.contains(&id) {
                    Raft::new(s(id), voters.clone(), config, 40 + id)
                } else {
                    at_a_snapshot(id, voters.clone(), config, FIRST_SNAPSHOT, 1)
                };
                (id, server)
            })
            .collect();
        let mut feeding = Self {
            servers,
            silent: BTreeSet::new(),
            asked: Vec::new(),
        };
        // The others' timers age first, so that none of them holds server 1 back.
        for id in feeding.servers.keys().copied().collect::<Vec<_>>() {
            for _ in 0..10 * u64::from(id != 1) {
                let _ = feeding.servers.get_mut(&id).unwrap().step(Input::Tick);
            }
        }
        for _ in 0..200 {
            feeding.leader_steps(Input::Tick);
            if feeding.leader().role() == Role::Leader {
                break;
            }
        }
        // A fresh leader takes no snapshot of its own accord for two election timeouts.
        for _ in 0..30 {
            feeding.leader_steps(Input::Tick);
        }
        assert_eq!(feeding.leader().role(), Role::Leader);
        assert_eq!(feeding.streams(), fed.len(), "each of them is being fed");
        assert_eq!(feeding.takes(), 0);
        feeding
    }

    fn leader(&self) -> &Raft {
        &self.servers[&1]
    }

    /// Steps the leader and delivers every message until none is left. The leader applies what
    /// it commits.
    fn leader_steps(&mut self, input: Input) {
        let mut inflight = Vec::new();
        self.step(1, input, &mut inflight);
        while !inflight.is_empty() {
            let (from, to, message) = inflight.remove(0);
            if !self.silent.contains(&from.0) && !self.silent.contains(&to.0) {
                let input = Input::Message {
                    from,
                    message,
                    now: 0,
                };
                self.step(to.0, input, &mut inflight);
            }
            let commit = self.leader().commit();
            if commit > self.leader().applied() {
                self.step(1, Input::Applied(commit), &mut inflight);
            }
        }
    }

    fn step(&mut self, id: u64, input: Input, inflight: &mut Vec<(ServerId, ServerId, Message)>) {
        let outputs = self.servers.get_mut(&id).unwrap().step(input);
        for (to, message) in sends(&outputs) {
            inflight.push((s(id), to, message));
        }
        self.asked
            .extend(outputs.into_iter().filter_map(|output| match output {
                Output::Snapshot(action) if id == 1 => Some(action),
                _ => None,
            }));
    }

    /// The leader gets one write after another, each with a tick behind it, until its log ends
    /// at `last` or it asks for a snapshot. No write waits for a server that is being fed.
    fn grows_to(&mut self, last: Index) {
        let takes = self.takes();
        while self.leader().last_index() < last && self.takes() == takes {
            self.leader_steps(Input::Propose(Bytes::from("w")));
            assert_eq!(self.leader().commit(), self.leader().last_index());
            self.leader_steps(Input::Tick);
        }
    }

    /// The take that the leader has asked for is done, at all that it has applied.
    fn taken(&mut self) {
        let (index, term) = (self.leader().applied(), self.leader().term());
        self.leader_steps(Input::SnapshotTaken { index, term });
    }

    /// Server `id` has installed the snapshot that ends at `index`.
    fn installed(&mut self, id: u64, index: Index, term: Term) {
        let old = &self.servers[&id];
        let (voters, config) = (old.membership().clone(), old.config().clone());
        self.servers
            .insert(id, at_a_snapshot(id, voters, config, index, term));
        self.leader_steps(Input::SnapshotInstalled {
            to: s(id),
            index,
            incarnation: 0,
        });
    }

    fn given_up(&mut self, id: u64) {
        let retake = false;
        self.leader_steps(Input::SnapshotFailed { to: s(id), retake });
    }

    fn takes(&self) -> usize {
        let take = |action: &&SnapshotAction| matches!(action, SnapshotAction::Take);
        self.asked.iter().filter(take).count()
    }

    fn streams(&self) -> usize {
        self.asked.len() - self.takes()
    }
}

/// Server `id` in term 1 with nothing in its log behind a snapshot that ends at `index`.
fn at_a_snapshot(
    id: u64,
    voters: Configuration,
    config: RaftConfig,
    index: Index,
    term: Term,
) -> Raft {
    let (seed, log) = (40 + id, Vec::new());
    Raft::restore_compacted(
        s(id),
        voters,
        config,
        seed,
        1,
        None,
        index,
        term,
        None,
        log,
        false,
    )
}

/// Where the leader's log ends when it takes its next snapshot while it streams the last one.
/// The two servers that are fed have to be through, or the log four thresholds past the
/// snapshot. The core as built before D-250 waits for neither.
// D-250
#[test]
fn a_leader_takes_no_snapshot_while_it_streams_the_last_one() {
    let ends = |leader, installed: &[u64]| {
        let mut feeding = Feeding::new(leader, &[3, 4]);
        for &id in installed {
            feeding.installed(id, FIRST_SNAPSHOT, 1);
        }
        feeding.grows_to(FIRST_SNAPSHOT + 100);
        assert_eq!(feeding.takes(), 1, "it takes one in the end");
        feeding.leader().last_index() - FIRST_SNAPSHOT
    };
    let (one, room) = (FED_THRESHOLD + 1, STREAM_ROOM * FED_THRESHOLD + 1);
    assert_eq!(ends(Variant::Correct, &[]), room);
    assert_eq!(ends(Variant::Correct, &[3]), room, "it waits for the last");
    assert_eq!(ends(Variant::Correct, &[3, 4]), one, "nothing is streamed");
    assert_eq!(ends(Variant::TakesWhileItStreams, &[]), one);
}

/// A server has installed a snapshot and has been silent meanwhile, for longer than the leader
/// waits before it takes a server for one that is gone. The leader's log has grown by three
/// thresholds. What the server needs next is there, and stays until the server has it, though the
/// leader takes its next snapshot at once. So the server is fed by appends from then on.
// D-250
#[test]
fn a_fed_server_finds_what_it_needs_next_in_the_leaders_log() {
    let mut feeding = Feeding::new(Variant::Correct, &[3]);
    feeding.silent.insert(3);
    feeding.grows_to(FIRST_SNAPSHOT + 3 * FED_THRESHOLD);
    for _ in 0..30 {
        feeding.leader_steps(Input::Tick);
    }
    assert_eq!((feeding.takes(), feeding.streams()), (0, 1));
    feeding.installed(3, FIRST_SNAPSHOT, 1);
    for _ in 0..10 {
        feeding.leader_steps(Input::Tick);
    }
    assert_eq!(feeding.takes(), 1, "nothing is streamed any more");
    feeding.taken();
    assert_eq!(feeding.leader().first_index(), FIRST_SNAPSHOT + 1);
    feeding.silent.clear();
    for _ in 0..4 {
        feeding.leader_steps(Input::Tick);
    }
    let last = feeding.leader().last_index();
    assert_eq!(feeding.servers[&3].last_index(), last);
    assert_eq!(feeding.leader().first_index(), last + 1, "now it is cut");
    assert_eq!(feeding.streams(), 1, "one snapshot was enough");
}

/// A take is under way when a stream begins. Once it is done it cuts nothing that the server at
/// the other end needs next, until the log is four thresholds past the snapshot that is streamed.
/// Without the rule it cuts the log at once, and the server is fed again.
// D-250
#[test]
fn a_take_that_was_under_way_does_not_cut_the_log_past_a_stream() {
    for (leader, streams) in [(Variant::Correct, 2), (Variant::TakesWhileItStreams, 3)] {
        let mut feeding = Feeding::new(leader, &[3]);
        feeding.silent.insert(3);
        feeding.given_up(3);
        feeding.grows_to(FIRST_SNAPSHOT + 100);
        assert_eq!((feeding.takes(), feeding.streams()), (1, 2));
        feeding.silent.clear();
        feeding.leader_steps(Input::Tick);
        feeding.leader_steps(Input::Tick);
        feeding.taken();
        feeding.installed(3, FIRST_SNAPSHOT, 1);
        assert_eq!(feeding.streams(), streams, "{leader:?}");
        let all = feeding.leader().last_index();
        assert_eq!(feeding.servers[&3].last_index() == all, streams == 2);
    }
    // The bound: once the log is past it, it is cut to the last snapshot that is done.
    let mut feeding = Feeding::new(Variant::Correct, &[3]);
    feeding.given_up(3);
    feeding.silent.insert(3);
    feeding.grows_to(FIRST_SNAPSHOT + 100);
    feeding.silent.clear();
    feeding.leader_steps(Input::Tick);
    feeding.leader_steps(Input::Tick);
    let (mut done, mut longest) = (0, 0);
    while feeding.leader().first_index() == FIRST_SNAPSHOT + 1 {
        let last = feeding.leader().last_index();
        longest = last - FIRST_SNAPSHOT;
        assert!(longest <= STREAM_ROOM * FED_THRESHOLD, "past the bound");
        if feeding.takes() > done {
            feeding.taken();
            done += 1;
        }
        feeding.grows_to(last + 1);
    }
    assert_eq!(longest, STREAM_ROOM * FED_THRESHOLD);
}

/// A server that is gone holds nothing back. Its stream is given up in the end, and the leader
/// begins the next one at once, but that one counts only from the server's first answer on.
// D-250
#[test]
fn a_stream_to_a_server_that_is_gone_holds_no_snapshot_back() {
    for (gone, ends) in [(true, 1), (false, STREAM_ROOM)] {
        let mut feeding = Feeding::new(Variant::Correct, &[3]);
        if gone {
            feeding.silent.insert(3);
        }
        feeding.given_up(3);
        for _ in 0..4 {
            feeding.leader_steps(Input::Tick);
        }
        assert_eq!(feeding.streams(), 2, "the next stream is under way");
        feeding.grows_to(FIRST_SNAPSHOT + 100);
        let last = feeding.leader().last_index();
        assert_eq!(last - FIRST_SNAPSHOT, ends * FED_THRESHOLD + 1);
    }
}

/// Each operation of a start that adopts an install, refused once. The start ends with the disk's error,
/// or it has the installed store where only the sweep of the staged files is left. The next one has it in
/// any case, also after a loss of power: no start opens the old store, none takes the directory for a
/// fresh one, and none gives the installed store up. The old store is a whole one, or one that was marked
/// lost: then the adoption alone writes over that mark. [`start_on_a_refusal`] has three of the places.
// D-304
#[test]
fn an_operation_that_is_refused_to_an_adoption_costs_the_start_and_not_the_install() {
    let start = |env: SimEnv, refuse: Option<u64>| async move {
        if let Some(skip) = refuse {
            let kind = std::io::ErrorKind::InvalidData;
            env.fs().refuse_after(skip, kind);
        }
        let config = engine_config("/follower");
        let (variants, order) = (Variants::correct(), StartOrder::Correct);
        let started = start_store(&env, 2, &config, variants, &prefix(), order).await;
        let refused = env.fs().refused();
        let ended = match started {
            Start::Opened { store, .. } => Ok(held(&store)),
            Start::Failed(error) => Err(error.to_string()),
            Start::Refused(error) => panic!("given up after the {refused:?}: {error}"),
        };
        (ended, refused)
    };
    for lost in [false, true] {
        let mut went_on = BTreeSet::new();
        let mut operations = 0;
        'each: for skip in 0.. {
            for power in [false, true] {
                let mut sim = Sim::new(SimConfig::new(30_409));
                let node = sim.add_node();
                on_node(&mut sim, node, move |env| async move {
                    install_staged(&env).await;
                    if lost {
                        let marked = mark_store_lost(&env, Path::new("/follower"), "a hole");
                        marked.await.unwrap();
                    }
                });
                let (first, refused) = on_node(&mut sim, node, move |env| start(env, Some(skip)));
                let Some(what) = refused else {
                    assert_eq!(first, Ok(INSTALLED));
                    break 'each;
                };
                match first {
                    Ok(held) => {
                        assert_eq!(held, INSTALLED, "the {what}");
                        went_on.insert(what.clone());
                    }
                    Err(error) => {
                        assert!(error.contains("the disk refused the"), "{what}: {error}")
                    }
                }
                if power {
                    sim.crash(node);
                } else {
                    sim.kill(node);
                }
                sim.restart(node);
                let (next, _) = on_node(&mut sim, node, move |env| start(env, None));
                assert_eq!(next, Ok(INSTALLED), "after the {what}, power {power}");
            }
            operations += 1;
        }
        println!("lost {lost}: {operations} operations of a start that adopts an install");
        println!("it goes on without: {went_on:?}");
        assert!(operations >= 40, "{operations}");
        // The staged files, once the adoption has no more use for them.
        let staged = |what: &String| what.contains("/follower/install");
        assert!(went_on.iter().all(staged), "{went_on:?}");
        assert!(!went_on.is_empty());
    }
}
