//! The persistent state in the engine, on the simulated disk: what a persist writes
//! comes back at the next open, truncation removes what it should, and an entry's
//! writes and the applied index are durable together or not at all, across crashes
//! with every fault on. A disk that lied about a sync shows as a refusal, never as
//! a state with a hole.

mod support;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use support::on_node;

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, FileSystem};
use ananke_raft::apply::{Command, Outcome, apply_command, user_key};
use ananke_raft::core::Persist;
use ananke_raft::node::SINGLE_GROUP;
use ananke_raft::store::{KeyPrefix, LostState, RaftStore};
use ananke_raft::types::{Entry, Payload, ServerId};
use ananke_storage::{Engine, EngineConfig};
use bytes::Bytes;

fn config() -> EngineConfig {
    let mut config = EngineConfig::new(PathBuf::from("/raft"));
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.allow_head_gap = false;
    config.allow_manifest_fallback = false;
    config.background_compaction = true;
    config
}

/// Today's one group, whose Raft state this store keeps (PROPOSED D-060).
fn prefix() -> KeyPrefix {
    KeyPrefix::group(SINGLE_GROUP)
}

fn entry(term: u64, index: u64, command: &str) -> Entry {
    Entry {
        term,
        index,
        payload: Payload::Command(Bytes::from(command.to_owned())),
    }
}

type Out<T> = Arc<Mutex<Option<T>>>;

#[test]
fn a_persist_comes_back_at_the_next_open_and_a_truncation_removes_the_tail() {
    let mut sim = Sim::new(SimConfig::new(21));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, recovered) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            assert!(recovered.log.is_empty());
            assert_eq!((store.term(), store.vote(), store.applied()), (0, None, 0));
            store
                .persist(&Persist {
                    term: 3,
                    vote: Some(ServerId(2)),
                    truncate_from: None,
                    append: vec![entry(1, 1, "a"), entry(3, 2, "b"), entry(3, 3, "c")],
                    config: None,
                    compact_to: None,
                    settled: false,
                    votes_again: None,
                })
                .await
                .unwrap();
            store
                .persist(&Persist {
                    term: 4,
                    vote: None,
                    truncate_from: Some(3),
                    append: vec![entry(4, 3, "c'"), entry(4, 4, "d")],
                    config: None,
                    compact_to: None,
                    settled: false,
                    votes_again: None,
                })
                .await
                .unwrap();
            assert_eq!(store.last_index(), 4);
        })
    });
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, recovered) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            assert_eq!(
                store.engine().ssts(),
                0,
                "the writes came back from the log, not from a table"
            );
            assert_eq!((store.term(), store.vote(), store.applied()), (4, None, 0));
            assert_eq!(
                recovered.log,
                vec![
                    entry(1, 1, "a"),
                    entry(3, 2, "b"),
                    entry(4, 3, "c'"),
                    entry(4, 4, "d")
                ]
            );
            assert!(recovered.snapshot.is_none());
            assert!(!recovered.quarantined);
            assert_eq!(store.last_index(), 4);
        })
    });
}

/// Applying is one batch with the applied index: after a crash the engine holds the
/// command's effect exactly when its index counts as applied, on every seed, with
/// lost syncs, bit rot and torn writes on. A put is followed by a compare-and-set on
/// the same key, so an entry applied twice would show as a swap that should have
/// failed. A seed whose disk lost a flushed table or the log's head is refused at
/// open, by the engine or by the store; it never comes back as a state with a hole.
///
/// The store's directory and its format record are made before the crash phase and
/// forced durable, so what the crashes sweep is the applies: a fresh store's first
/// write, whose own crash test is `tests/format.rs`, is not this test's subject
/// (PROPOSED D-060).
#[test]
fn an_entrys_writes_and_the_applied_index_are_durable_together() {
    use ananke_raft::format::{STORE_FORMAT, encode_record, format_path};

    let mut verified = 0;
    let mut refused = Vec::new();
    for seed in 0..40u64 {
        let mut sim = Sim::new({
            let mut c = SimConfig::new(seed);
            c.fs.p_durable = 0.7;
            c.fs.p_bitrot = 0.02;
            c
        });
        let node = sim.add_node();
        // The store exists before the crash phase, and its record is durable: a
        // disk that lies about a sync must not leave the record itself owed.
        on_node(&mut sim, node, |env| {
            Box::pin(async move {
                RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            })
        });
        let mut durable = false;
        for _ in 0..50 {
            if sim.durable_contents(node, &format_path(Path::new("/raft")))
                == Some(encode_record(STORE_FORMAT).to_vec())
            {
                durable = true;
                break;
            }
            on_node(&mut sim, node, |env| {
                Box::pin(async move {
                    let file = env
                        .fs()
                        .open(
                            &format_path(Path::new("/raft")),
                            ananke_env::OpenOptions::new().write(true),
                        )
                        .await
                        .unwrap();
                    ananke_env::File::write_at(&file, 0, encode_record(STORE_FORMAT))
                        .await
                        .unwrap();
                    ananke_env::File::sync(&file).await.unwrap();
                })
            });
        }
        assert!(
            durable,
            "seed {seed}: the format record never became durable"
        );
        // Apply a run of entries, crashing at a random point inside.
        let crash_after = Duration::from_micros(200 + (seed * 7919) % 3000);
        let env = sim.env(node);
        let applied_by_task: Out<Vec<(u64, Outcome)>> = Arc::default();
        let a = applied_by_task.clone();
        env.clone().spawn("applier", async move {
            let (store, _) = RaftStore::open_dir(env.clone(), config(), prefix())
                .await
                .unwrap();
            let mut done = Vec::new();
            // Entries 3k+1 and 3k+2 put key k; entry 3k+3 swaps it.
            for index in 1..=30u64 {
                let key = Bytes::from(format!("k{}", (index - 1) / 3));
                let command = if index % 3 == 0 {
                    Command::Cas {
                        key,
                        expect: Some(Bytes::from(format!("v{}", index - 1))),
                        value: Bytes::from(format!("swapped{index}")),
                    }
                } else {
                    Command::Put {
                        key,
                        value: Bytes::from(format!("v{index}")),
                    }
                };
                let outcome = apply_command(&store, index, Some(&command)).await.unwrap();
                done.push((index, outcome.clone()));
                *a.lock().unwrap() = Some(done.clone());
                env.clock().sleep(Duration::from_micros(50)).await;
            }
        });
        sim.run_for(crash_after);
        sim.crash(node);
        sim.restart(node);
        let acknowledged = applied_by_task.lock().unwrap().clone().unwrap_or_default();
        // After the crash: the applied index on disk and the keys agree exactly, or
        // the open is refused because the disk lost state.
        let opened = on_node(&mut sim, node, |env| {
            Box::pin(async move {
                let (store, _) = match RaftStore::open_dir(env, config(), prefix()).await {
                    Ok(opened) => opened,
                    Err(e) => {
                        assert!(
                            LostState::from_io(&e).is_some()
                                || ananke_storage::OpenRefused::from_io(&e).is_some(),
                            "seed {seed}: {e}"
                        );
                        return Err(e.to_string());
                    }
                };
                let engine = store.engine().clone();
                let mut state = Vec::new();
                for k in 0..=10u64 {
                    state.push(
                        engine
                            .get(&user_key(format!("k{k}").as_bytes()))
                            .await
                            .unwrap(),
                    );
                }
                Ok((store.applied(), state))
            })
        });
        let (applied, state) = match opened {
            Ok(opened) => opened,
            Err(why) => {
                refused.push((seed, why));
                continue;
            }
        };
        verified += 1;
        // The model: the state after applying entries 1..=applied, exactly once each.
        // Every swap succeeds, since each follows its put.
        let mut model: Vec<Option<Bytes>> = vec![None; 11];
        for index in 1..=applied {
            let k = ((index - 1) / 3) as usize;
            if index % 3 == 0 {
                assert_eq!(
                    model[k],
                    Some(Bytes::from(format!("v{}", index - 1))),
                    "the model's swap at {index}"
                );
                model[k] = Some(Bytes::from(format!("swapped{index}")));
            } else {
                model[k] = Some(Bytes::from(format!("v{index}")));
            }
        }
        assert_eq!(
            state, model,
            "seed {seed}: the state at applied index {applied}"
        );
        // Every acknowledged apply at or below the applied index had the outcome the
        // model gives.
        for (index, outcome) in &acknowledged {
            if *index <= applied {
                let expected = if index % 3 == 0 {
                    Outcome::Swapped(true)
                } else {
                    Outcome::Done
                };
                assert_eq!(*outcome, expected, "seed {seed} index {index}");
            }
        }
        assert!(
            applied <= acknowledged.len() as u64 + 1,
            "seed {seed}: at most the apply in flight can be durable beyond what was acknowledged"
        );
    }
    // Printed so D-061's table of fixed seed sets can be checked at any tier rather
    // than re-measured with a probe: the margin over the floor is what that row is
    // for.
    println!(
        "an entry's writes and the applied index: {verified} of 40 seeds came back as a \
         state, {} refused",
        refused.len()
    );
    assert!(
        verified >= 20,
        "only {verified} of 40 seeds came back as a state; refused: {refused:?}"
    );
}

/// The `<prefix> / 2 / config` key (RAFT.md §3): a persist that carries the
/// configuration in force writes it in the same synced batch, the next open
/// reads it back consistent with the log, and a store whose key disagrees with
/// its log — something else wrote it — is refused.
#[test]
fn the_config_key_comes_back_consistent_and_a_mismatch_is_refused() {
    use ananke_raft::store::PURPOSE_CONFIG;
    use ananke_raft::types::Configuration;
    use ananke_storage::WriteBatch;

    let mut sim = Sim::new(SimConfig::new(23));
    let node = sim.add_node();
    let joint = Configuration {
        voters: vec![ServerId(1), ServerId(2), ServerId(3)],
        new_voters: Some(vec![ServerId(1), ServerId(2), ServerId(3), ServerId(4)]),
        ..Configuration::default()
    };
    let config_entry = Entry {
        term: 1,
        index: 2,
        payload: Payload::Config(joint.clone()),
    };
    on_node(&mut sim, node, |env| {
        let joint = joint.clone();
        let config_entry = config_entry.clone();
        Box::pin(async move {
            let (store, _) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            store
                .persist(&Persist {
                    term: 1,
                    vote: None,
                    truncate_from: None,
                    append: vec![entry(1, 1, "a"), config_entry],
                    config: Some((2, joint)),
                    compact_to: None,
                    settled: false,
                    votes_again: None,
                })
                .await
                .unwrap();
        })
    });
    // The next open finds the key and the log in step.
    on_node(&mut sim, node, |env| {
        let config_entry = config_entry.clone();
        Box::pin(async move {
            let (_, recovered) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            assert_eq!(recovered.log, vec![entry(1, 1, "a"), config_entry]);
        })
    });
    // Something else rewrites the key: the store is refused.
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (engine, _) = Engine::open(env, config()).await.unwrap();
            let mut batch = WriteBatch::new();
            batch.put(
                prefix().key(PURPOSE_CONFIG, b"config"),
                Bytes::from_static(b"\x09\x00\x00\x00\x00\x00\x00\x00\x00"),
            );
            engine.write(batch, true).await.unwrap();
        })
    });
    let refused = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            RaftStore::open_dir(env, config(), prefix())
                .await
                .err()
                .map(|e| e.to_string())
        })
    });
    let refused = refused.expect("the mismatched key refuses the store");
    assert!(refused.contains("config"), "{refused}");
}

/// Two groups' stores share one engine and nothing else (Q40, PROPOSED D-060):
/// each key of a group lies inside its own prefix's interval, so a persist, an
/// apply and a snapshot record on one group are invisible to the other's open,
/// and the stale-log cleanup one group's snapshot triggers deletes none of the
/// other's keys.
#[test]
fn two_group_prefixes_share_one_engine_and_nothing_else() {
    use ananke_raft::format::{FormatChecked, Verdict, check_format, record_format};
    use ananke_raft::store::SnapshotRecord;
    use ananke_raft::types::Configuration;
    use ananke_storage::WriteBatch;

    /// The directory's format, gated as the server gates it.
    async fn gate(env: &SimEnv, dir: &std::path::Path) -> FormatChecked {
        match check_format(env, dir).await.unwrap() {
            Verdict::Fresh(fresh) => record_format(env, fresh).await.unwrap(),
            Verdict::Recorded { checked, .. } => checked,
            Verdict::Damaged => panic!("the record cannot be read"),
        }
    }

    let mut sim = Sim::new(SimConfig::new(24));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let dir = config().dir.clone();
            let checked = gate(&env, &dir).await;
            let (engine, recovery) = Engine::open(env.clone(), config()).await.unwrap();
            let engine = Arc::new(engine);
            let (two, _) = RaftStore::open(
                engine.clone(),
                &recovery,
                KeyPrefix::group(2),
                checked.clone(),
            )
            .await
            .unwrap();
            let (three, _) =
                RaftStore::open(engine.clone(), &recovery, KeyPrefix::group(3), checked)
                    .await
                    .unwrap();
            two.persist(&Persist {
                term: 5,
                vote: Some(ServerId(1)),
                truncate_from: None,
                append: vec![entry(5, 1, "two"), entry(5, 2, "two")],
                config: None,
                compact_to: None,
                settled: false,
                votes_again: None,
            })
            .await
            .unwrap();
            two.apply(1, WriteBatch::new()).await.unwrap();
            two.record_snapshot(&SnapshotRecord {
                last_index: 1,
                last_term: 5,
                config: Configuration::of(&[ServerId(1)]),
                dir: String::new(),
                taken: false,
                take: 0,
            })
            .await
            .unwrap();
            // Group 3's own state, with a snapshot past its whole log, so its
            // open deletes the log keys the snapshot covers — its own only.
            three
                .persist(&Persist {
                    term: 9,
                    vote: None,
                    truncate_from: None,
                    append: vec![entry(9, 1, "three"), entry(9, 2, "three")],
                    config: None,
                    compact_to: None,
                    settled: false,
                    votes_again: None,
                })
                .await
                .unwrap();
            three
                .record_snapshot(&SnapshotRecord {
                    last_index: 2,
                    last_term: 9,
                    config: Configuration::of(&[ServerId(1)]),
                    dir: String::new(),
                    taken: false,
                    take: 0,
                })
                .await
                .unwrap();
            let checked = gate(&env, &dir).await;
            let (three, recovered) = RaftStore::open(
                engine.clone(),
                &recovery,
                KeyPrefix::group(3),
                checked.clone(),
            )
            .await
            .unwrap();
            assert_eq!((three.term(), three.vote()), (9, None));
            assert_eq!(three.applied(), 2, "the snapshot's index counts as applied");
            assert!(
                recovered.log.is_empty(),
                "group 3's snapshot covers group 3's log"
            );
            // Group 2 is untouched by all of it: its own term, vote, applied
            // index and log tail past its own snapshot.
            let (two, recovered) =
                RaftStore::open(engine.clone(), &recovery, KeyPrefix::group(2), checked)
                    .await
                    .unwrap();
            assert_eq!((two.term(), two.vote()), (5, Some(ServerId(1))));
            assert_eq!(two.applied(), 1);
            assert_eq!(
                recovered.log,
                vec![entry(5, 2, "two")],
                "group 2 keeps its own tail past its own snapshot"
            );
        })
    });
}

/// A key of another length under the log purpose is not a log key: the open
/// refuses the store rather than read it as an entry (PROPOSED D-060).
#[test]
fn a_log_key_of_another_length_under_the_log_purpose_refuses_the_open() {
    use ananke_raft::store::PURPOSE_LOG;
    use ananke_storage::WriteBatch;

    let mut sim = Sim::new(SimConfig::new(25));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, _) = RaftStore::open_dir(env.clone(), config(), prefix())
                .await
                .unwrap();
            let mut batch = WriteBatch::new();
            batch.put(
                prefix().key(PURPOSE_LOG, b"xy"),
                Bytes::from_static(b"not an entry"),
            );
            store.engine().write(batch, true).await.unwrap();
            drop(store);
            let refused = RaftStore::open_dir(env, config(), prefix())
                .await
                .err()
                .expect("a key that is not a log key refuses the open")
                .to_string();
            assert!(refused.contains("log key"), "{refused}");
        })
    });
}

/// User data is tenant 2 and the system tenant stays empty (SHARD.md §1,
/// PROPOSED D-060): every key a store this build writes is either under the
/// group's prefix in tenant 0 or under tenant 2, and nothing is in tenant 1.
#[test]
fn user_keys_are_tenant_2_and_tenant_1_stays_empty() {
    use ananke_raft::apply::{SYSTEM_TENANT, USER_TENANT};

    assert_eq!(SYSTEM_TENANT, 1);
    assert_eq!(USER_TENANT, 2);
    let mut key = 2u64.to_be_bytes().to_vec();
    key.extend_from_slice(&0u64.to_be_bytes());
    key.extend_from_slice(b"k");
    assert_eq!(user_key(b"k"), Bytes::from(key));

    let mut sim = Sim::new(SimConfig::new(26));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, _) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            store
                .persist(&Persist {
                    term: 1,
                    vote: Some(ServerId(1)),
                    truncate_from: None,
                    append: vec![entry(1, 1, "a")],
                    config: None,
                    compact_to: None,
                    settled: false,
                    votes_again: None,
                })
                .await
                .unwrap();
            apply_command(
                &store,
                1,
                Some(&Command::Put {
                    key: Bytes::from_static(b"k"),
                    value: Bytes::from_static(b"v"),
                }),
            )
            .await
            .unwrap();
            let engine = store.engine();
            let every = engine
                .scan(&[][..]..&[0xff; 32][..], &engine.snapshot())
                .await
                .unwrap();
            assert!(!every.is_empty());
            let span = prefix().span();
            for (k, _) in &every {
                let tenant = u64::from_be_bytes(k[..8].try_into().unwrap());
                match tenant {
                    0 => assert!(
                        k[..] >= span.start[..] && k[..] < span.end[..],
                        "a tenant-0 key outside the group's interval: {k:?}"
                    ),
                    2 => {}
                    other => panic!("a key under tenant {other}: {k:?}"),
                }
            }
            assert!(
                every
                    .iter()
                    .any(|(k, _)| u64::from_be_bytes(k[..8].try_into().unwrap()) == USER_TENANT),
                "the user's key is under tenant 2"
            );
        })
    });
}

/// How a split's apply on a node that is not a voter of the parent at the split
/// writes its batch and removes the right span (SHARD.md §5, issue #139).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Removal {
    /// One step: the batch rides as the repair of the range delete
    /// (`RaftStore::apply_removing`, D-107).
    OneStep,
    /// The known-buggy shape the node ran until D-107: the synced batch, then
    /// the range delete as a second engine call.
    BatchThenDelete,
}

/// What a crash left of the split's apply: the applied index, whether the parent's
/// shrunk descriptor is there, how many of the right span's keys are, and whether
/// everything outside the step's reach — the left span's keys and their values, the
/// hard state and the log — is as it was.
type Left = (u64, bool, usize, bool);

/// One seed of the non-voter's apply under the disk's faults, crashed at a point the
/// seed draws inside the step: eight puts applied and synced, then the ninth entry, a
/// split whose batch writes the parent's descriptor and removes the right span
/// `[k4, k8)`, with the crash `offset` after the step began.
fn non_voter_split_crashed(seed: u64, removal: Removal) -> Result<Left, String> {
    use ananke_raft::format::{STORE_FORMAT, encode_record, format_path};

    // An honest disk whose every operation takes a tenth of a millisecond to two, as
    // the node sweep's does: a crash then lands inside the step, between its writes
    // and its syncs, and what it leaves is the step's answer and never a sync that
    // lied, which the store would refuse whatever the step did.
    let mut sim = Sim::new({
        let mut c = SimConfig::new(seed);
        c.fs.latency_min = Duration::from_micros(100);
        c.fs.latency_max = Duration::from_millis(2);
        c
    });
    let node = sim.add_node();
    let descriptor = Bytes::from_static(b"the parent's shrunk descriptor");
    let span = user_key(b"k4")..user_key(b"k8");
    // The store exists before the crash phase and its format record is durable, as
    // in the apply's own crash test above.
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            RaftStore::open_dir(env, config(), prefix()).await.unwrap();
        })
    });
    for _ in 0..50 {
        if sim.durable_contents(node, &format_path(Path::new("/raft")))
            == Some(encode_record(STORE_FORMAT).to_vec())
        {
            break;
        }
        on_node(&mut sim, node, |env| {
            Box::pin(async move {
                let file = env
                    .fs()
                    .open(
                        &format_path(Path::new("/raft")),
                        ananke_env::OpenOptions::new().write(true),
                    )
                    .await
                    .unwrap();
                ananke_env::File::write_at(&file, 0, encode_record(STORE_FORMAT))
                    .await
                    .unwrap();
                ananke_env::File::sync(&file).await.unwrap();
            })
        });
    }
    // Eight puts, each synced with its applied index, and then the split's apply,
    // crashed `offset` after it began.
    let offset = Duration::from_micros((seed * 7919) % 60_000);
    let began: Out<()> = Arc::default();
    let env = sim.env(node);
    {
        let (descriptor, span, began) = (descriptor.clone(), span.clone(), began.clone());
        env.clone().spawn("applier", async move {
            let (store, _) = RaftStore::open_dir(env.clone(), config(), prefix())
                .await
                .unwrap();
            // A hard state and a log for the step to leave alone (#166's review, N8).
            store
                .persist(&Persist {
                    term: 3,
                    vote: Some(ServerId(2)),
                    truncate_from: None,
                    append: (1..=9).map(|index| entry(3, index, "e")).collect(),
                    config: None,
                    compact_to: None,
                    settled: false,
                    votes_again: None,
                })
                .await
                .unwrap();
            for index in 1..=8u64 {
                let command = Command::Put {
                    key: Bytes::from(format!("k{}", index - 1)),
                    value: Bytes::from(format!("v{index}")),
                };
                apply_command(&store, index, Some(&command)).await.unwrap();
            }
            *began.lock().unwrap() = Some(());
            let mut batch = ananke_storage::WriteBatch::new();
            batch.put(prefix().descriptor_key(), descriptor);
            match removal {
                Removal::OneStep => store
                    .apply_removing(9, batch, span)
                    .await
                    .expect("the split's apply on an engine nothing else installs on"),
                Removal::BatchThenDelete => {
                    store.apply(9, batch).await.expect("the split's batch");
                    store
                        .engine()
                        .delete_range(span)
                        .await
                        .expect("the right span's removal");
                }
            }
        });
    }
    for _ in 0..100_000 {
        if began.lock().unwrap().is_some() {
            break;
        }
        sim.run_for(Duration::from_micros(10));
    }
    assert!(
        began.lock().unwrap().is_some(),
        "seed {seed}: the eight puts never applied"
    );
    sim.run_for(offset);
    sim.crash(node);
    sim.restart(node);
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (store, recovered) = RaftStore::open_dir(env, config(), prefix())
                .await
                .map_err(|e| e.to_string())?;
            let engine = store.engine().clone();
            let mut untouched = (store.term(), store.vote()) == (3, Some(ServerId(2)))
                && recovered.log.iter().map(|e| e.index).eq(1..=9);
            for k in 0..4u64 {
                untouched &= engine
                    .get(&user_key(format!("k{k}").as_bytes()))
                    .await
                    .unwrap()
                    == Some(Bytes::from(format!("v{}", k + 1)));
            }
            let shrunk = engine
                .get(&prefix().descriptor_key())
                .await
                .unwrap()
                .is_some();
            let mut right = 0;
            for k in 4..8 {
                if engine
                    .get(&user_key(format!("k{k}").as_bytes()))
                    .await
                    .unwrap()
                    .is_some()
                {
                    right += 1;
                }
            }
            Ok((store.applied(), shrunk, right, untouched))
        })
    })
}

/// A right half made on a quarantined replica of its parent takes the quarantine in the
/// split's own batch, where one made on a replica with no quarantine takes none
/// (D-130). `RaftStore::quarantined` reads the flag with no I/O, as the store opened or as
/// the re-seed's mark set it, and both halves' flags are the disk's at the next open, which
/// is what a restart restates.
///
/// The parent has been told that its loss is settled, and the right half does not take that
/// with the quarantine: the fence that the word speaks of is in the parent's log (D-212).
// D-130
#[test]
fn a_right_half_takes_its_parents_quarantine_in_the_splits_batch() {
    use ananke_raft::store::split_state_into;
    use ananke_raft::types::Configuration;
    use ananke_storage::WriteBatch;

    const PARENT: u64 = 2;
    const RIGHT: u64 = 19;
    let voters = Configuration::of(&[ServerId(1), ServerId(2), ServerId(3)]);
    for (seed, reseeded) in [(31, false), (32, true)] {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        let voters = voters.clone();
        on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let (mut parent, recovered) =
                    RaftStore::open_dir(env, config(), KeyPrefix::group(PARENT))
                        .await
                        .unwrap();
                assert!(!parent.quarantined() && !recovered.quarantined);
                if reseeded {
                    parent.mark_reseeded(7, true).await.unwrap();
                    parent.persist(&told(4)).await.unwrap();
                }
                assert_eq!(parent.quarantined(), reseeded, "the mark sets the flag");
                let mut batch = WriteBatch::new();
                split_state_into(
                    &KeyPrefix::group(RIGHT),
                    &voters,
                    40,
                    (1, None),
                    9,
                    parent.quarantined(),
                    &mut batch,
                );
                parent.engine().write(batch, true).await.unwrap();
                let (right, recovered) =
                    parent.open_sibling(KeyPrefix::group(RIGHT)).await.unwrap();
                assert_eq!(recovered.quarantined, reseeded, "the batch's key");
                assert!(!recovered.settled, "the word is the parent's alone");
                assert_eq!(right.quarantined(), reseeded, "and the store's own read");
                assert_eq!(right.incarnation(), 9);
            })
        });
        on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let (parent, recovered) =
                    RaftStore::open_dir(env, config(), KeyPrefix::group(PARENT))
                        .await
                        .unwrap();
                assert_eq!(recovered.quarantined, reseeded, "the parent, reopened");
                assert_eq!(recovered.settled, reseeded, "and its word");
                assert_eq!(parent.quarantined(), reseeded);
                let (right, recovered) =
                    parent.open_sibling(KeyPrefix::group(RIGHT)).await.unwrap();
                assert_eq!(recovered.quarantined, reseeded, "the right half, reopened");
                assert!(!recovered.settled, "still without a word of its own");
                assert_eq!(right.quarantined(), reseeded);
            })
        });
    }
}

/// Voters 1, 4 and 5, with the addresses of 4 and 5.
// D-223: a configuration carries its voters' addresses.
fn voters_with_addresses() -> ananke_raft::types::Configuration {
    let known = [(4, "10.0.0.4:7000"), (5, "10.0.0.5:7000")]
        .map(|(id, at)| (ServerId(id), Bytes::from_static(at.as_bytes())));
    let voters = ananke_raft::types::Configuration::of(&[ServerId(1), ServerId(4), ServerId(5)])
        .with_addresses(&known.into_iter().collect());
    assert_eq!(voters.addresses.len(), 2);
    voters
}

/// Group `range` begins with `writes`, on a node that holds another group. Its store gives back
/// [`voters_with_addresses`] in the run that writes them and after a restart. The open holds the
/// configuration's key against the snapshot record, so both have the addresses.
// D-223: a configuration carries its voters' addresses.
fn opens_with_the_addresses(range: u64, writes: ananke_storage::WriteBatch) {
    let mut sim = Sim::new(SimConfig::new(33));
    let node = sim.add_node();
    for writes in [Some(writes), None] {
        on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let (beside, _) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
                let first = writes.is_some();
                if let Some(writes) = writes {
                    beside.engine().write(writes, true).await.unwrap();
                }
                let (_, opened) = beside.open_sibling(KeyPrefix::group(range)).await.unwrap();
                let floor = opened.snapshot.expect("the group's floor");
                let voters = voters_with_addresses();
                assert_eq!(
                    floor.config, voters,
                    "opened in the run that writes: {first}"
                );
            })
        });
    }
}

/// A right half's store gives back the addresses of its voters as the split wrote them.
// D-223: a configuration carries its voters' addresses.
#[test]
fn a_right_half_is_opened_with_its_voters_addresses() {
    let mut writes = ananke_storage::WriteBatch::new();
    let (right, voters) = (KeyPrefix::group(19), voters_with_addresses());
    ananke_raft::store::split_state_into(&right, &voters, 40, (1, None), 9, false, &mut writes);
    opens_with_the_addresses(19, writes);
}

/// And an installed replica's store as the install wrote them, whether a snapshot made the
/// replica or replaced it. The core that an install hands the node reads the snapshot itself,
/// so only a node that starts again reads these.
// D-223: a configuration carries its voters' addresses.
#[test]
fn an_installed_replica_is_opened_with_its_voters_addresses() {
    use ananke_raft::snapshot::{Repair, repair_writes};
    use std::collections::BTreeSet;

    let repair = Repair {
        term: 9,
        vote: None,
        tail: Vec::new(),
        quarantined: false,
        incarnation: 5,
        settled: false,
        votes_again: None,
    };
    let (installed, voters) = (KeyPrefix::group(20), voters_with_addresses());
    let writes = repair_writes(&installed, &repair, 40, 9, &voters, &BTreeSet::new());
    opens_with_the_addresses(20, writes);
}

/// The persist of a step that took a leader's word in `term` (D-212).
fn told(term: u64) -> Persist {
    Persist {
        term,
        vote: None,
        truncate_from: None,
        append: Vec::new(),
        config: None,
        compact_to: None,
        settled: true,
        votes_again: None,
    }
}

/// The word that a re-seeded store's loss is settled is one batch with the term it came in
/// (D-212): a crash at any point of that write leaves both or neither. A store that kept the
/// word and an older term would answer a leader of that older term without the mark, and
/// that leader has no fence for it. The next loss ends the word, whatever the store before
/// it was told.
// D-212: a re-seeded follower counts behind a fence.
#[test]
fn the_word_and_its_term_are_durable_together_and_the_next_mark_ends_the_word() {
    let (mut neither, mut both) = (0, 0);
    for seed in 0..60u64 {
        // An honest disk on which every operation takes time, so a crash can land inside
        // the write.
        let mut sim = Sim::new({
            let mut c = SimConfig::new(seed);
            c.fs.latency_min = Duration::from_micros(100);
            c.fs.latency_max = Duration::from_millis(2);
            c
        });
        let node = sim.add_node();
        on_node(&mut sim, node, |env| {
            Box::pin(async move {
                let (mut store, _) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
                store.mark_reseeded(7, true).await.unwrap();
                let mut before = told(3);
                before.settled = false;
                store.persist(&before).await.unwrap();
            })
        });
        let began: Out<()> = Arc::default();
        let env = sim.env(node);
        env.clone().spawn("told", {
            let began = began.clone();
            async move {
                let (store, recovered) =
                    RaftStore::open_dir(env, config(), prefix()).await.unwrap();
                assert!(recovered.quarantined && !recovered.settled);
                *began.lock().unwrap() = Some(());
                store.persist(&told(6)).await.unwrap();
            }
        });
        while began.lock().unwrap().is_none() {
            sim.run_for(Duration::from_micros(10));
        }
        sim.run_for(Duration::from_micros((seed * 7919) % 6_000));
        sim.crash(node);
        sim.restart(node);
        let (term, settled, next) = on_node(&mut sim, node, |env| {
            Box::pin(async move {
                let (mut store, recovered) =
                    RaftStore::open_dir(env, config(), prefix()).await.unwrap();
                assert!(recovered.quarantined);
                let term = store.term();
                // The next loss: the store a re-seed builds then is marked anew.
                store.persist(&told(6)).await.unwrap();
                store.mark_reseeded(8, true).await.unwrap();
                let (_, next) = store.open_sibling(prefix()).await.unwrap();
                (term, recovered.settled, next.settled)
            })
        });
        match (term, settled) {
            (3, false) => neither += 1,
            (6, true) => both += 1,
            split => panic!("seed {seed}: one without the other: {split:?}"),
        }
        assert!(
            !next,
            "seed {seed}: the word outlived the store it was given to"
        );
    }
    assert!(
        neither > 0 && both > 0,
        "{neither} crashes before the batch was durable and {both} after"
    );
}

/// The quarantine is the presence of its key, and one value of the key alone says that the loss
/// is settled (D-212). A store that holds a value no build writes opens quarantined and with
/// the mark on. That costs its next leader one entry. The other reading could cost a commit.
// D-212: a re-seeded follower counts behind a fence.
#[test]
fn a_quarantine_value_that_no_build_writes_is_not_the_word() {
    use ananke_raft::store::PURPOSE_META;
    use ananke_storage::WriteBatch;

    let mut sim = Sim::new(SimConfig::new(33));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (mut store, _) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            store.mark_reseeded(7, true).await.unwrap();
            store.persist(&told(4)).await.unwrap();
            let key = prefix().key(PURPOSE_META, b"reseeded");
            let (_, recovered) = store.open_sibling(prefix()).await.unwrap();
            assert!(recovered.quarantined && recovered.settled);
            let word = store.engine().get(&key).await.unwrap();
            assert_eq!(word.as_deref(), Some(&[2][..]), "the word's value");

            let mut batch = WriteBatch::new();
            // 3 is a word since D-315, so a value that still nobody writes stands here.
            batch.put(key, Bytes::from_static(&[4]));
            store.engine().write(batch, true).await.unwrap();
            let (_, recovered) = store.open_sibling(prefix()).await.unwrap();
            assert!(recovered.quarantined && !recovered.settled && recovered.votes_again.is_none());
        })
    });
}

/// The word that a re-seeded store votes again is kept with the index at which its log ended then (D-316). A start reads
/// both, and a later word never lowers the index. A word without a whole index is none: the store gives its mark again
/// and is told anew. The next loss ends the word and its index.
// D-316: the word keeps an index.
#[test]
fn the_word_that_a_store_votes_again_keeps_the_highest_index_until_the_next_loss() {
    use ananke_raft::store::PURPOSE_META;
    use ananke_storage::WriteBatch;

    let mut sim = Sim::new(SimConfig::new(34));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (mut store, _) = RaftStore::open_dir(env, config(), prefix()).await.unwrap();
            store.mark_reseeded(7, true).await.unwrap();
            assert_eq!(store.told_at(), None, "a store that was built just now");
            for (said, kept) in [(20, 20), (12, 20), (31, 31)] {
                let mut word = told(4);
                word.votes_again = Some(said);
                store.persist(&word).await.unwrap();
                let (next, recovered) = store.open_sibling(prefix()).await.unwrap();
                assert!(recovered.quarantined && recovered.settled);
                let read = (store.told_at(), recovered.votes_again, next.told_at());
                let kept = Some(kept);
                assert_eq!(read, (kept, kept, kept), "after the word at {said}");
            }
            let key = prefix().key(PURPOSE_META, b"reseeded");
            let whole = store.engine().get(&key).await.unwrap().unwrap();
            assert_eq!(whole[..], [3, 31, 0, 0, 0, 0, 0, 0, 0]);
            for length in [1, 8] {
                let mut batch = WriteBatch::new();
                batch.put(key.clone(), whole.slice(..length));
                store.engine().write(batch, true).await.unwrap();
                let (_, recovered) = store.open_sibling(prefix()).await.unwrap();
                let read = (recovered.settled, recovered.votes_again);
                assert_eq!(read, (false, None), "{length} bytes of the word");
            }
            store.mark_reseeded(8, true).await.unwrap();
            let (_, recovered) = store.open_sibling(prefix()).await.unwrap();
            let read = (store.told_at(), recovered.settled, recovered.votes_again);
            assert_eq!(read, (None, false, None), "the store after the next loss");
        })
    });
}

/// **Issue #139**: a split's apply on a node that is not a voter of the parent at the
/// split writes the parent's shrunk descriptor and removes the right span's keys in
/// **one** atomic step (SHARD.md §5): after a crash at any point the store holds the
/// split applied, the descriptor shrunk and the right span empty, or none of the
/// three. The known-buggy half is the node as it was — the synced batch, then the
/// range delete as a second engine call — which a crash between the two leaves with
/// the split applied and the right span's keys still on a node whose parent no longer
/// covers them and which holds no right half.
///
/// The node sweep never runs this path (every replica votes every range there), so
/// this directed test is its evidence until Stage D's move after a split reaches it.
// D-107: issue #139.
#[test]
fn a_non_voters_split_writes_its_batch_and_removes_the_right_span_in_one_step() {
    let seeds = 60u64;
    let mut whole = 0;
    let mut neither = 0;
    let mut refused = 0;
    let mut mixed_buggy = Vec::new();
    for seed in 0..seeds {
        match non_voter_split_crashed(seed, Removal::OneStep) {
            Ok((9, true, 0, true)) => whole += 1,
            Ok((8, false, 4, true)) => neither += 1,
            Ok(left) => panic!(
                "seed {seed}: the one-step apply left (applied, shrunk, right keys, the rest \
                 untouched) = {left:?}, neither the split whole nor none of it with the left \
                 span, the hard state and the log as they were"
            ),
            Err(why) => {
                println!("seed {seed}: the store refused at its open: {why}");
                refused += 1;
            }
        }
        if let Ok(left @ (9, true, right, _)) =
            non_voter_split_crashed(seed, Removal::BatchThenDelete)
            && right > 0
        {
            mixed_buggy.push((seed, left));
        }
    }
    println!(
        "a non-voter's split: one step left the split whole on {whole} seeds and none of it \
         on {neither}, {refused} refused at the open; the batch then the delete left the \
         split applied over the right span's keys on {} of {seeds}, the first {:?}",
        mixed_buggy.len(),
        mixed_buggy.first()
    );
    assert_eq!(refused, 0, "an honest disk refused a store");
    assert!(
        whole > 0 && neither > 0,
        "the crash landed on one side of the step on every seed ({whole} whole, {neither} \
         none), so the step's atomicity was not exercised"
    );
    assert!(
        !mixed_buggy.is_empty(),
        "the two-step apply was never crashed between its batch and its delete, so this \
         test cannot tell it from the one-step apply"
    );
}
