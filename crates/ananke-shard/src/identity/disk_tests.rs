//! The making and the removal of a joining node's engine, cut at every operation of the disk. The
//! next start goes on by itself, and an engine of another store is never touched.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use ananke_env::NodeId;
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_raft::store::{joining_mark, mark_store_lost};

use super::super::{Configured, Order, Run};
use super::*;

const ENGINE: &str = "/data/engine";
const STORE: u64 = 0x91ab_03c2_d4e5_f607;
const OTHER: u64 = 0x77e0_a1b2_c3d4_e5f6;
const KIND: io::ErrorKind = io::ErrorKind::Other;

/// What `run` ends with on `node`.
fn on<T, F>(sim: &mut Sim, node: NodeId, run: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let env = sim.env(node);
    let ended = Arc::new(Mutex::new(None));
    let (result, run) = (ended.clone(), run(env.clone()));
    env.spawn("disk", async move {
        let value = run.await;
        *result.lock().unwrap() = Some(value);
    });
    sim.run_for(Duration::from_secs(5));
    let value = ended.lock().unwrap().take();
    value.expect("it ends")
}

fn joining(store: u64) -> NodeFile {
    NodeFile {
        node: 3,
        cluster: 0x5f3a_9c0d_11e2_b7a4,
        store,
        count: 1,
        run: Run::default(),
        standing: Standing::Joining(Order::Init),
        founding: 0x1a2b_3c4d,
        peers: BTreeMap::new(),
        gave_up: Vec::new(),
    }
}

fn disk(env: &SimEnv, variant: Variant) -> Disk<SimEnv> {
    let mut first = WriteBatch::new();
    first.put(Bytes::from_static(b"first"), Bytes::from_static(b"state"));
    let engine = EngineConfig::new(PathBuf::from(ENGINE));
    Disk::new(env.clone(), engine, Some(first), variant)
}

fn state(variant: Variant) -> State {
    let is = Configured {
        node: 3,
        founding: 0x1a2b_3c4d,
    };
    State::new(is, 7, variant)
}

/// A machine whose `NODE` says that it joins with [`STORE`], and whose engine has begun.
fn machine(seed: u64) -> (Sim, NodeId) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    on(&mut sim, node, |env| async move {
        env.fs().create_dir_all(Path::new(ENGINE)).await.unwrap();
        disk(&env, Variant::Correct)
            .write(None, &joining(STORE))
            .await
            .unwrap();
    });
    (sim, node)
}

/// Starts the node and gives it ten seconds. How it ended, or `None` where it waits.
fn start(sim: &mut Sim, node: NodeId, variant: Variant, refuse: Option<u64>) -> Option<Began> {
    let env = sim.env(node);
    if let Some(skip) = refuse {
        env.fs().refuse_after(skip, KIND);
    }
    let ended = Arc::new(Mutex::new(None));
    let result = ended.clone();
    env.clone().spawn("start", async move {
        let began = disk(&env, variant).begin(&mut state(variant)).await;
        *result.lock().unwrap() = Some(began);
    });
    sim.run_for(Duration::from_secs(10));
    ended.lock().unwrap().take()
}

/// A loss of power, or the end of the process alone, and the machine is there again.
fn cut(sim: &mut Sim, node: NodeId, power: bool) {
    if power {
        sim.crash(node);
    } else {
        sim.kill(node);
    }
    sim.restart(node);
}

/// Puts `bytes` into the engine's directory, as they are.
async fn put(env: &SimEnv, name: &str, bytes: Vec<u8>) {
    let dir = Path::new(ENGINE);
    let options = OpenOptions::new().write(true).create(true).truncate(true);
    let file = env.fs().open(&dir.join(name), options).await.unwrap();
    file.write_at(0, Bytes::from(bytes)).await.unwrap();
    file.sync().await.unwrap();
    env.fs().sync_dir(dir).await.unwrap();
}

/// Whose engine stands there.
fn own(sim: &mut Sim, node: NodeId, store: u64) -> Own {
    on(sim, node, move |env| async move {
        match disk(&env, Variant::Correct).look().await {
            Found::There { engine, .. } => engine.own(store, Variant::Correct),
            found => panic!("{found:?}"),
        }
    })
}

/// Every operation of a start that makes the engine is refused once, and the machine loses power
/// there. The start behind it goes on by itself, to the whole engine.
#[test]
fn an_engine_that_was_cut_at_any_step_is_made_anew_by_the_next_start() {
    let mut foreign = 0;
    let mut steps = 0;
    for skip in 0.. {
        let mut ended = false;
        for power in [true, false] {
            for variant in [Variant::Correct, Variant::CutEngineIsForeign] {
                let (mut sim, node) = machine(306 + skip);
                start(&mut sim, node, Variant::Correct, Some(skip));
                ended |= sim.env(node).fs().refused().is_none();
                cut(&mut sim, node, power);
                let next = start(&mut sim, node, variant, None);
                if variant == Variant::Correct {
                    assert_eq!(next, None, "operation {skip}");
                    assert_eq!(own(&mut sim, node, STORE), Own::Whole, "operation {skip}");
                    // The one behind that makes nothing anew.
                    cut(&mut sim, node, power);
                    let from = sim.trace_len();
                    assert_eq!(start(&mut sim, node, variant, None), None);
                    // Its engine is not even opened.
                    let opened = sim
                        .trace_from(from)
                        .iter()
                        .any(|record| matches!(record.event, TraceEvent::WalSegmentOpened { .. }));
                    assert!(!opened, "operation {skip}");
                } else if next == Some(Began::Ends(End::AnotherEngine)) {
                    foreign += 1;
                }
            }
        }
        if ended {
            break;
        }
        steps += 1;
    }
    assert!(steps > 20, "only {steps} operations were cut");
    assert!(
        foreign > 0,
        "the broken node took no cut engine for a foreign one"
    );
}

/// Who takes a new store removes the engine of the old one first and writes `NODE` after it. A cut
/// at any operation leaves an engine that the next start knows for its own.
#[test]
fn an_engine_goes_before_the_new_number_is_written() {
    for whole in [true, false] {
        for skip in 0.. {
            let (mut sim, node) = machine(3_060 + skip);
            let made = if whole { None } else { Some(24) };
            start(&mut sim, node, Variant::Correct, made);
            cut(&mut sim, node, false);
            let refused = on(&mut sim, node, move |env| async move {
                let disk = disk(&env, Variant::Correct);
                let Some(Read::Whole(there)) = disk.node().await.unwrap() else {
                    panic!("NODE is whole");
                };
                env.fs().refuse_after(skip, KIND);
                let actions = vec![Action::RemoveEngine(STORE), Action::Write(joining(OTHER))];
                disk.perform(Some(there), actions).await;
                env.fs().refused()
            });
            cut(&mut sim, node, true);
            let next = start(&mut sim, node, Variant::Correct, None);
            assert_eq!(next, None, "whole {whole}, {refused:?}");
            if refused.is_none() {
                assert!(skip > 10, "only {skip} operations");
                break;
            }
        }
    }
}

/// The engine of another store, wherever its own node was with it, is left as it is.
#[test]
fn an_engine_of_another_store_is_left_alone() {
    let whole = |store| ananke_raft::store::whole_mark(Some(store), Default::default());
    let lost = b"ananke raft store lost\na hole\n".to_vec();
    for (mark, broken) in [
        (joining_mark(OTHER), Variant::EngineNotCompared),
        (joining_mark(OTHER), Variant::RemovesByPath),
        (whole(OTHER), Variant::RemovesByPath),
        (lost, Variant::RemovesByPath),
    ] {
        for variant in [Variant::Correct, broken] {
            let (mut sim, node) = machine(30_600);
            let bytes = mark.clone();
            on(&mut sim, node, |env| async move {
                let dir = Path::new(ENGINE);
                mark_store_lost(&env, dir, "to be written over")
                    .await
                    .unwrap();
                put(&env, "RAFT-STORE", bytes).await;
                put(&env, "000001.sst", b"rows".to_vec()).await;
            });
            let began = start(&mut sim, node, variant, None);
            let table = sim.durable_contents(node, &Path::new(ENGINE).join("000001.sst"));
            if variant == Variant::Correct {
                assert_eq!(began, Some(Began::Ends(End::AnotherEngine)));
                assert_eq!(table.as_deref(), Some(b"rows".as_slice()));
            } else {
                assert_eq!(table, None, "{broken:?} did not touch it");
            }
        }
    }
}

/// A byte that the disk has changed in a member's marker is a loss, which the server mends by a
/// re-seed. Without the sum the engine seems to be another store's, and the node ends for nothing.
#[test]
fn a_changed_digit_in_the_marker_is_a_loss_and_makes_no_other_store() {
    for (variant, expected) in [
        (Variant::Correct, Began::Runs(Some(STORE))),
        (
            Variant::MarkerSumNotCompared,
            Began::Ends(End::AnotherEngine),
        ),
    ] {
        let (mut sim, node) = machine(30_602);
        assert_eq!(start(&mut sim, node, Variant::Correct, None), None);
        cut(&mut sim, node, false);
        on(&mut sim, node, |env| async move {
            let (disk, dir) = (disk(&env, Variant::Correct), Path::new(ENGINE));
            let Some(Read::Whole(there)) = disk.node().await.unwrap() else {
                panic!("NODE is whole");
            };
            let mut member = there.clone();
            member.standing = Standing::Member;
            disk.write(Some(&there), &member).await.unwrap();
            let mark = marker_bytes(&env, dir).await.unwrap().unwrap();
            let mut mark = mark.to_vec();
            let digit = "ananke raft store ".len();
            assert_eq!(mark[digit], b'9');
            mark[digit] = b'8';
            put(&env, "RAFT-STORE", mark).await;
        });
        assert_eq!(start(&mut sim, node, variant, None), Some(expected));
    }
}

/// `NODE` is written over nothing but what this process last saw there.
#[test]
fn a_disk_that_was_mounted_over_the_directory_is_not_written_to() {
    let (mut sim, node) = machine(30_601);
    let (written, removed, left) = on(&mut sim, node, |env| async move {
        let disk = disk(&env, Variant::Correct);
        let mine = joining(OTHER);
        let written = disk.write(Some(&mine), &mine).await;
        let removed = disk.remove_engine(Some(&mine), OTHER).await;
        (written, removed, disk.node().await.unwrap())
    });
    let not_mine = Err(Failure::NotMine);
    assert_eq!((written, removed), (not_mine.clone(), not_mine));
    assert_eq!(left, Some(Read::Whole(joining(STORE))));
}

/// A new `NODE` that was reported written outlives a loss of power.
#[test]
fn a_written_file_outlives_a_loss_of_power() {
    for seed in 0..50 {
        let (mut sim, node) = machine(seed);
        cut(&mut sim, node, true);
        let left = on(&mut sim, node, |env| async move {
            disk(&env, Variant::Correct).node().await.unwrap()
        });
        assert_eq!(left, Some(Read::Whole(joining(STORE))), "seed {seed}");
    }
}
