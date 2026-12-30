//! An operation of an open that the disk refuses says nothing of what the store holds (D-304,
//! ananke#467). The open ends with the disk's error, and the next one has every key.
//!
//! `UnreadTableIsDropped` is the engine as it was. It takes a table that it could not read once for a
//! damaged one and opens without it. The next flush makes that last, and the open after that says
//! nothing. Where `CURRENT` is damaged and an older manifest may take its place, it goes back behind
//! the whole one that lists the table, removes that one's files, and never opens again.

use std::collections::BTreeSet;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Refused, Sim, SimConfig, SimEnv};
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

/// How an open ended.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Ended {
    /// It opened. So many keys are missing, and it says or does not say that it lost writes.
    Opened { missing: usize, says: bool },
    /// It ended with an error that the engine takes for damage.
    Damaged(String),
    /// It ended with another error.
    Failed(String),
}

/// One open, with the operation behind `skip` others refused; then more writes and a flush. Says which
/// operation that was.
fn one_open(
    sim: &mut Sim,
    node: NodeId,
    variant: Variant,
    refuse: Option<(u64, io::ErrorKind)>,
) -> (Option<String>, Ended) {
    let ended = on_node(sim, node, move |env| async move {
        if let Some((skip, kind)) = refuse {
            env.fs().refuse_after(skip, kind);
        }
        let opened = Engine::open(env.clone(), config(variant)).await;
        let refused = env.fs().refused();
        let (engine, recovery) = match opened {
            Ok(opened) => opened,
            Err(error) if is_damage(&error) => {
                return (refused, Ended::Damaged(error.to_string()));
            }
            Err(error) => return (refused, Ended::Failed(error.to_string())),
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
        let says = recovery.lost_writes();
        (refused, Ended::Opened { missing, says })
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
        // What the engine as it was has done to the store for good, at which operations.
        let (mut silent, mut said) = (BTreeSet::new(), BTreeSet::new());
        let mut shut = BTreeSet::new();
        let mut skip = 0;
        loop {
            let refuse = Some((skip, KINDS[skip as usize % KINDS.len()]));
            let (mut sim, node) = machine(torn);
            let (what, ended) = one_open(&mut sim, node, Variant::Correct, refuse);
            let Some(what) = what else {
                let whole = Ended::Opened {
                    missing: 0,
                    says: torn,
                };
                assert_eq!(ended, whole, "an open without a refusal");
                break;
            };
            let Ended::Failed(reason) = &ended else {
                panic!("torn {torn}, the {what}: {ended:?}");
            };
            assert!(reason.contains("the disk refused the"), "{what}: {reason}");
            let (_, next) = one_open(&mut sim, node, Variant::Correct, None);
            assert!(
                matches!(next, Ended::Opened { missing: 0, .. }),
                "torn {torn}, after the {what}: {next:?}"
            );

            // The engine as it was, at the same operation of the same store.
            let as_it_was = Variant::UnreadTableIsDropped;
            let (mut sim, node) = machine(torn);
            let (same, first) = one_open(&mut sim, node, as_it_was, refuse);
            assert_eq!(same.as_ref(), Some(&what), "the same operation");
            for time in ["next", "one after that"] {
                match one_open(&mut sim, node, as_it_was, None).1 {
                    Ended::Opened { missing: 0, .. } => {}
                    Ended::Opened { missing, says } => {
                        // The open that dropped the table is the only one that says so.
                        assert!(
                            matches!(first, Ended::Opened { says: true, .. }),
                            "{what}: {first:?}"
                        );
                        let kind = if says { &mut said } else { &mut silent };
                        kind.insert(format!("{what}: {missing} keys, says the {time}"));
                    }
                    Ended::Damaged(reason) => {
                        shut.insert(format!("{what}: {reason}, says the {time}"));
                    }
                    Ended::Failed(reason) => panic!("{what}, the {time}: {reason}"),
                }
            }
            refused.insert(what);
            skip += 1;
        }
        println!("torn {torn}: {skip} operations of an open, each refused once");
        println!("as it was, keys gone for good and nothing says so: {silent:#?}");
        println!("as it was, keys gone for good and an open says so: {said:#?}");
        println!("as it was, the store never opens again: {shut:#?}");
        let of_tables = |what: &str| {
            let mut files = BTreeSet::new();
            files.extend(refused.iter().filter_map(|refused| {
                let path = refused.strip_prefix(what)?;
                path.ends_with(".sst").then_some(path)
            }));
            files.len()
        };
        let tables = of_tables("read of ");
        assert!(tables >= 3, "{refused:?}");
        // Whichever table it could not ask or read, and whether an older manifest took over or not.
        let harmed = if torn { &shut } else { &silent };
        assert_eq!(harmed.len(), 2 * (tables + of_tables("size of ")));
    }
}

/// What is left to whoever still has the engine as it was. An open that names a dropped table has not
/// lost it yet: it is back at the next open, if nothing was flushed in between. But an open flushes by
/// itself where the log that it replays fills a memtable, and then the table is gone though nobody wrote.
#[test]
fn a_dropped_table_is_back_at_the_next_open_unless_something_was_flushed() {
    let as_it_was = Variant::UnreadTableIsDropped;
    for (memtable_bytes, gone) in [(4096, 0), (512, 25)] {
        let (mut sim, node) = machine(false);
        on_node(&mut sim, node, move |env| async move {
            let (engine, _) = Engine::open(env, config(as_it_was)).await.unwrap();
            for n in KEYS..KEYS + 10 {
                let value = Bytes::from(vec![b'w'; 120]);
                engine.put(key(n), value).await.unwrap();
            }
        });
        sim.kill(node);
        sim.restart(node);
        let dropped = on_node(&mut sim, node, move |env| async move {
            let of_a_table = |path: &Path| path.extension() == Some("sst".as_ref());
            env.fs().refuse_next(Refused::Read, of_a_table);
            let mut config = config(as_it_was);
            config.memtable_bytes = memtable_bytes;
            let (_engine, recovery) = Engine::open(env.clone(), config).await.unwrap();
            env.clock().sleep(Duration::from_secs(1)).await;
            recovery.dropped.len()
        });
        assert_eq!(dropped, 1, "the open names the table");
        sim.kill(node);
        sim.restart(node);
        let (_, next) = one_open(&mut sim, node, as_it_was, None);
        let expected = Ended::Opened {
            missing: gone,
            says: false,
        };
        assert_eq!(next, expected, "a memtable of {memtable_bytes} bytes");
    }
}
