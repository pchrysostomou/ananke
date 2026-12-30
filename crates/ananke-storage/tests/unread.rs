//! An operation of an open that the disk refuses says nothing of what the store holds (D-304,
//! ananke#467). The open ends with the disk's error, and the next one has every key.
//!
//! `UnreadTableIsDropped` is the engine as it was. It takes a table that it could not read once for a
//! damaged one, opens without it, and the next flush makes that last.

use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Clock, Environment, File, FileSystem, NodeId, OpenOptions};
use ananke_storage::engine::Variant;
use ananke_storage::{Engine, EngineConfig, is_damage};
use bytes::Bytes;

const DIR: &str = "/engine";
const KEYS: u64 = 150;
const KINDS: [io::ErrorKind; 3] = [
    io::ErrorKind::Other,
    io::ErrorKind::PermissionDenied,
    io::ErrorKind::InvalidData,
];

fn on_node<T, F>(sim: &mut Sim, node: NodeId, task: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let result = Arc::new(Mutex::new(None));
    let finished = result.clone();
    let env = sim.env(node);
    let future = task(env.clone());
    env.spawn("test", async move {
        *finished.lock().unwrap() = Some(future.await);
    });
    while result.lock().unwrap().is_none() {
        sim.run_for(Duration::from_millis(1));
    }
    let taken = result.lock().unwrap().take();
    taken.unwrap()
}

fn config(variant: Variant) -> EngineConfig {
    let mut config = EngineConfig::new(PathBuf::from(DIR));
    config.memtable_bytes = 4096;
    config.segment_bytes = 4096;
    config.background_compaction = false;
    config.allow_manifest_fallback = true;
    config.allow_head_gap = false;
    config.variant = variant;
    config
}

fn key(n: u64) -> Bytes {
    Bytes::from(format!("k{n:04}"))
}

/// A machine whose engine has several tables, each made by a manifest of its own, and a log. The process
/// has ended. With `torn`, one byte of `CURRENT` is another one.
fn machine(torn: bool) -> (Sim, NodeId) {
    let mut sim = Sim::new(SimConfig::new(30_410));
    let node = sim.add_node();
    on_node(&mut sim, node, move |env| async move {
        let (engine, _) = Engine::open(env.clone(), config(Variant::Correct))
            .await
            .unwrap();
        for n in 0..KEYS {
            engine
                .put(key(n), Bytes::from(vec![b'v'; 120]))
                .await
                .unwrap();
        }
        env.clock().sleep(Duration::from_secs(1)).await;
        assert!(engine.ssts() >= 3, "{} tables", engine.ssts());
        if torn {
            let path = Path::new(DIR).join("CURRENT");
            let options = OpenOptions::new().read(true).write(true);
            let file = env.fs().open(&path, options).await.unwrap();
            file.write_at(3, Bytes::from_static(b"?")).await.unwrap();
            file.sync().await.unwrap();
        }
    });
    sim.kill(node);
    sim.restart(node);
    (sim, node)
}

/// What an open says: how many keys are missing, and whether it said that it lost writes.
type Opened = Result<(usize, bool), String>;

/// One open, with the operation behind `skip` others refused; then more writes and a flush. Says which
/// operation that was.
fn one_open(
    sim: &mut Sim,
    node: NodeId,
    variant: Variant,
    refuse: Option<(u64, io::ErrorKind)>,
) -> (Option<String>, Opened) {
    let ended = on_node(sim, node, move |env| async move {
        if let Some((skip, kind)) = refuse {
            env.fs().refuse_after(skip, kind);
        }
        let opened = Engine::open(env.clone(), config(variant)).await;
        let refused = env.fs().refused();
        let (engine, recovery) = match opened {
            Ok(opened) => opened,
            Err(error) => {
                assert!(!is_damage(&error), "the disk's error is no damage: {error}");
                return (refused, Err(error.to_string()));
            }
        };
        let mut missing = 0;
        for n in 0..KEYS {
            missing += usize::from(engine.get(&key(n)).await.unwrap().is_none());
        }
        for n in KEYS..KEYS + 40 {
            engine
                .put(key(n), Bytes::from(vec![b'w'; 120]))
                .await
                .unwrap();
        }
        env.clock().sleep(Duration::from_secs(1)).await;
        (refused, Ok((missing, recovery.lost_writes())))
    });
    sim.kill(node);
    sim.restart(node);
    ended
}

/// Each operation of an open, refused once, on a store that is whole and on one whose `CURRENT` is damaged.
#[test]
fn an_operation_that_the_disk_refuses_costs_the_open_and_no_key() {
    for torn in [false, true] {
        let mut refused = BTreeSet::new();
        let (mut silent, mut said) = (BTreeSet::new(), BTreeSet::new());
        let mut skip = 0;
        loop {
            let refuse = Some((skip, KINDS[skip as usize % KINDS.len()]));
            let (mut sim, node) = machine(torn);
            let (what, ended) = one_open(&mut sim, node, Variant::Correct, refuse);
            let Some(what) = what else {
                assert_eq!(ended, Ok((0, torn)), "an open without a refusal");
                break;
            };
            let reason = ended.expect_err("the open ends with the disk's error");
            assert!(reason.contains("the disk refused the"), "{what}: {reason}");
            let (_, next) = one_open(&mut sim, node, Variant::Correct, None);
            let (missing, _) = next.expect("the next open");
            assert_eq!(missing, 0, "torn {torn}, after the {what}");

            // The engine as it was, at the same operation of the same store.
            let as_it_was = Variant::UnreadTableIsDropped;
            let (mut sim, node) = machine(torn);
            let (same, first) = one_open(&mut sim, node, as_it_was, refuse);
            assert_eq!(same.as_ref(), Some(&what), "the same operation");
            let (_, next) = one_open(&mut sim, node, as_it_was, None);
            let (missing, says) = next.expect("the next open");
            if missing > 0 {
                assert!(first.is_ok(), "{what}: the open that lost them had gone on");
                let kind = if says { &mut said } else { &mut silent };
                kind.insert(format!("{what}: {missing} keys"));
            }
            refused.insert(what);
            skip += 1;
        }
        println!("torn {torn}: {skip} operations of an open, each refused once");
        println!("keys gone for good as it was, and the next open says nothing: {silent:#?}");
        println!("keys gone for good as it was, and the next open says so: {said:#?}");
        let tables = refused
            .iter()
            .filter(|what| what.starts_with("read of ") && what.ends_with(".sst"));
        assert!(tables.count() >= 3, "{refused:?}");
        assert!(
            !silent.is_empty(),
            "the engine as it was loses keys without a word"
        );
    }
}
