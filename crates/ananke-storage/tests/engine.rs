//! The engine under the simulator without faults: visibility, tombstones across
//! memtables, the flush pipeline, and replay on reopen. The crash sweep with every
//! fault on is `sim/engine.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Refused, Sim, SimConfig, SimEnv, TraceRecord};
use std::path::Path;

use ananke_env::{
    Clock, Environment, File, FileSystem, OpenOptions, RangeRemovedCause, TraceEvent,
};
use ananke_storage::engine::{self, Variant, WalkVariant};
use ananke_storage::manifest::{self, Manifest, current_path, sst_path};
use ananke_storage::sst::{BLOCK_BYTES, SstWriter};
use ananke_storage::{Engine, EngineConfig, EngineRecovery, OpenRefused, Rejected, Value, wal};
use bytes::Bytes;

fn config(memtable_bytes: u64) -> EngineConfig {
    EngineConfig {
        dir: "/db".into(),
        memtable_bytes,
        full_memtables: 4,
        segment_bytes: 4096,
        variant: Variant::Correct,
        wal_variant: wal::Variant::Correct,
        walk_variant: WalkVariant::Correct,
        refuse_log_damage: false,
        allow_head_gap: false,
        allow_manifest_fallback: false,
        l0_trigger: 4,
        l0_after_installs: Some(16),
        level_base_bytes: 8192,
        sst_bytes: 2048,
        background_compaction: false,
        quiesce_on_loss: false,
    }
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

type Out<T> = Arc<Mutex<Option<T>>>;

fn take<T>(out: &Out<T>) -> T {
    out.lock().unwrap().take().expect("the task finished")
}

/// Runs `f` on a fresh node of `sim` until it finishes and returns what it produced.
fn on_node<T: Send + 'static>(
    sim: &mut Sim,
    node: ananke_env::NodeId,
    f: impl FnOnce(SimEnv) -> std::pin::Pin<Box<dyn Future<Output = T> + Send>>,
) -> T {
    on_node_for(sim, node, Duration::from_millis(10), f)
}

/// [`on_node`] with the run's length spelled out, for a task that sleeps longer
/// than the ten milliseconds most tests need.
fn on_node_for<T: Send + 'static>(
    sim: &mut Sim,
    node: ananke_env::NodeId,
    budget: Duration,
    f: impl FnOnce(SimEnv) -> std::pin::Pin<Box<dyn Future<Output = T> + Send>>,
) -> T {
    let out: Out<T> = Arc::default();
    let o = out.clone();
    let env = sim.env(node);
    let fut = f(env.clone());
    env.spawn("test", async move {
        *o.lock().unwrap() = Some(fut.await);
    });
    sim.run_for(budget);
    take(&out)
}

use std::future::Future;

#[test]
fn puts_are_visible_once_acknowledged_and_deletes_shadow_older_memtables() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let events = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            // A tiny memtable: two or three writes fill it, so the same key spans
            // several memtables and the flushed stand-in.
            let (db, recovery) = Engine::open(env, config(100)).await.unwrap();
            assert_eq!(recovery.replayed, 0);
            assert_eq!(db.get(b"a").await.unwrap(), None);
            let seq = db.put(b("a"), b("1")).await.unwrap();
            assert_eq!(seq, 1);
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("1")));
            for i in 0..20 {
                db.put(
                    Bytes::from(format!("filler-{i}")),
                    Bytes::from(vec![b'x'; 40]),
                )
                .await
                .unwrap();
            }
            // "a" now lives in an old memtable; a newer write shadows it, and a
            // tombstone shadows that.
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("1")));
            db.put(b("a"), b("2")).await.unwrap();
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("2")));
            db.delete(b("a")).await.unwrap();
            assert_eq!(db.get(b"a").await.unwrap(), None);
            for i in 20..30 {
                db.put(
                    Bytes::from(format!("filler-{i}")),
                    Bytes::from(vec![b'x'; 40]),
                )
                .await
                .unwrap();
            }
            assert_eq!(
                db.get(b"a").await.unwrap(),
                None,
                "the tombstone outlives its memtable"
            );
            assert_eq!(
                db.get(b"filler-3").await.unwrap(),
                Some(Bytes::from(vec![b'x'; 40]))
            );
            (db.immutable_memtables(), db.ssts())
        })
    });
    let (immutable, flushed) = events;
    assert!(
        flushed > 3,
        "several memtables were flushed to the stand-in: {flushed}"
    );
    assert_eq!(immutable, 0, "the flusher caught up");
    let trace = sim.trace();
    let rotated = trace
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::MemtableRotated { .. }))
        .count();
    let flushed_events = trace
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::MemtableFlushed { .. }))
        .count();
    assert_eq!((rotated, flushed_events), (flushed, flushed));
}

#[test]
fn reopening_replays_the_log_into_the_same_state() {
    let mut sim = Sim::new(SimConfig::new(2));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(200)).await.unwrap();
            for i in 0..50u32 {
                db.put(
                    Bytes::from(format!("k{}", i % 10)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
            }
            db.delete(b("k3")).await.unwrap();
            db.put(b("k4"), b("final")).await.unwrap();
        })
    });
    let recovery: EngineRecovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env, config(200)).await.unwrap();
            assert_eq!(db.get(b"k0").await.unwrap(), Some(b("v40")));
            assert_eq!(db.get(b"k9").await.unwrap(), Some(b("v49")));
            assert_eq!(db.get(b"k3").await.unwrap(), None);
            assert_eq!(db.get(b"k4").await.unwrap(), Some(b("final")));
            assert_eq!(db.get(b"k10").await.unwrap(), None);
            recovery
        })
    });
    // Most of the log was flushed to tables and deleted; only the tail replays.
    assert!(recovery.replayed < 52, "{recovery:?}");
    assert_eq!(recovery.wal.next_seq, 53);
}

#[test]
fn records_round_trip_through_the_op_encoding() {
    for (key, value) in [
        (b(""), Value::Live(b(""))),
        (b("k"), Value::Live(b("v"))),
        (b("key"), Value::Tombstone),
        (
            Bytes::from(vec![0u8; 300]),
            Value::Live(Bytes::from(vec![1u8; 5000])),
        ),
    ] {
        let record = engine::encode_op(&key, &value);
        assert_eq!(engine::decode_op(record).unwrap(), (key, value));
    }
    assert!(engine::decode_op(Bytes::from_static(b"\x02\x00\x00\x00\x00")).is_err());
    assert!(engine::decode_op(Bytes::from_static(b"\x00\x05\x00\x00\x00ab")).is_err());
    assert!(engine::decode_op(Bytes::from_static(b"\x01\x01\x00\x00\x00kx")).is_err());
}

/// The bug the sweep must catch, seen up close: in the buggy variant the write is
/// visible before the log has synced it; in the correct one, only after. The moment
/// of visibility is marked by spawning a task, which the trace records in order.
#[test]
fn the_buggy_variant_acknowledges_before_the_log_syncs() {
    for variant in [Variant::Correct, Variant::NoWalBeforeMemtable] {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("test", async move {
            let mut config = config(1 << 20);
            config.variant = variant;
            let (db, _) = Engine::open(env.clone(), config).await.unwrap();
            db.put(b("a"), b("1")).await.unwrap();
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("1")));
            env.spawn("visible", async {});
            // Keep the engine alive.
            std::future::pending::<()>().await;
        });
        sim.run_for(Duration::from_millis(1));
        let trace = sim.trace();
        let visible = trace
            .iter()
            .position(|r| {
                matches!(
                    r.event,
                    TraceEvent::TaskSpawned {
                        name: "visible",
                        ..
                    }
                )
            })
            .expect("the write became visible");
        let synced = trace
            .iter()
            .position(|r| matches!(r.event, TraceEvent::WalSynced { .. }))
            .expect("the log synced");
        match variant {
            Variant::Correct => assert!(synced < visible, "correct: visible only after the sync"),
            _ => {
                assert!(visible < synced, "buggy: visible before the sync");
            }
        }
    }
}

/// A flush writes a table, a manifest and CURRENT, then deletes the log segments the
/// table made redundant; a reopen serves the flushed keys from the table and the
/// rest from the log's tail, and never replays what the table holds.
#[test]
fn a_flush_lands_in_a_table_under_a_manifest_and_frees_the_log() {
    let mut sim = Sim::new(SimConfig::new(9));
    let node = sim.add_node();
    let (manifest, segments, names) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut config = config(600);
            config.segment_bytes = 512;
            let (db, _) = Engine::open(env.clone(), config).await.unwrap();
            for i in 0..80u32 {
                db.put(
                    Bytes::from(format!("k{:03}", i % 30)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
            }
            db.delete(b("k005")).await.unwrap();
            // Let the flusher catch up.
            env.clock().sleep(Duration::from_millis(1)).await;
            let mut names = env.fs().read_dir(Path::new("/db")).await.unwrap();
            names.sort();
            (db.manifest(), db.wal_segments(), names)
        })
    });
    assert!(manifest.number >= 4, "several flushes: {manifest:?}");
    // Manifest 1 is the empty state written at the first open; each flush wrote one.
    assert_eq!(manifest.ssts.len() as u64, manifest.number - 1);
    assert!(manifest.flushed_seq > 40);
    assert!(
        segments.len() < 4,
        "flushed segments were deleted, only the tail remains: {segments:?}"
    );
    let listed: Vec<String> = names.iter().map(|n| n.display().to_string()).collect();
    assert!(listed.iter().any(|n| n == "CURRENT"), "{listed:?}");
    assert!(!listed.iter().any(|n| n == "CURRENT.tmp"), "{listed:?}");
    assert!(
        listed.iter().any(|n| n.starts_with("MANIFEST-")),
        "{listed:?}"
    );
    assert!(listed.iter().filter(|n| n.ends_with(".sst")).count() as u64 == manifest.number - 1);

    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env, config(600)).await.unwrap();
            assert_eq!(db.get(b"k000").await.unwrap(), Some(b("v60")));
            assert_eq!(db.get(b"k029").await.unwrap(), Some(b("v59")));
            assert_eq!(db.get(b"k005").await.unwrap(), None, "the tombstone");
            assert_eq!(db.get(b"k030").await.unwrap(), None);
            recovery
        })
    });
    assert_eq!(recovery.manifest, manifest.number);
    assert_eq!(recovery.flushed_seq, manifest.flushed_seq);
    assert_eq!(
        (recovery.ssts, recovery.dropped.len(), recovery.orphans),
        (manifest.ssts.len(), 0, 0)
    );
    assert!(recovery.fallback_from.is_none());
    assert!(recovery.wal.head_gap.is_none());
    assert_eq!(recovery.replayed as u64, 81 - manifest.flushed_seq);
}

/// A log whose first record is past the manifest's `flushed_seq + 1` is missing its
/// head. The open fails and touches nothing unless `allow_head_gap` is set; then the
/// log is discarded and the tables are the state, a clean prefix (D-022).
#[test]
fn a_missing_log_head_is_refused_unless_allowed_and_then_the_tables_are_the_state() {
    let mut sim = Sim::new(SimConfig::new(11));
    let node = sim.add_node();
    // Segments of two records, so the tail of the log past the last flush spans
    // several whatever the flushes did.
    let config = || {
        let mut c = config(600);
        c.segment_bytes = 64;
        c
    };
    let (flushed_seq, names) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config()).await.unwrap();
            for i in 0..80u32 {
                db.put(
                    Bytes::from(format!("k{:03}", i % 30)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
            }
            env.clock().sleep(Duration::from_millis(1)).await;
            // More writes until the tail past the last flush spans several segments
            // and the flushes have settled, wherever a flush falls.
            let mut i = 80u32;
            loop {
                db.put(
                    Bytes::from(format!("k{:03}", i % 30)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
                i += 1;
                if db.wal_segments().len() >= 5 {
                    env.clock().sleep(Duration::from_millis(1)).await;
                    if db.wal_segments().len() >= 5 && db.immutable_memtables() == 0 {
                        break;
                    }
                }
            }
            let flushed_seq = db.manifest().flushed_seq;
            assert!(flushed_seq > 30, "{flushed_seq}");
            let segments = db.wal_segments();
            drop(db);
            // The head is in one of the two oldest segments left (the older may hold
            // only flushed records); without both, the log starts past the head.
            let fs = env.fs();
            for &segment in &segments[..2] {
                fs.remove_file(&ananke_storage::wal::segment_path(
                    Path::new("/db"),
                    segment,
                ))
                .await
                .unwrap();
            }
            fs.sync_dir(Path::new("/db")).await.unwrap();
            let mut names = fs.read_dir(Path::new("/db")).await.unwrap();
            names.sort();
            (flushed_seq, names)
        })
    });
    let (gap, names_after) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let err = match Engine::open(env.clone(), config()).await {
                Err(e) => e,
                Ok((db, recovery)) => {
                    panic!("opened with {recovery:?}, segments {:?}", db.wal_segments())
                }
            };
            let gap = ananke_storage::HeadGap::from_io(&err).unwrap();
            let mut names = env.fs().read_dir(Path::new("/db")).await.unwrap();
            names.sort();
            (gap, names)
        })
    });
    assert_eq!(gap.expected, flushed_seq + 1);
    assert!(gap.found > gap.expected);
    assert_eq!(names_after, names, "a refused open touches nothing");
    let value = |i: u32| Some(Bytes::from(format!("v{i}")));
    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut allowed = config();
            allowed.allow_head_gap = true;
            let (db, recovery) = Engine::open(env, allowed).await.unwrap();
            // k000 was written at every thirtieth op; the state is the manifest's
            // prefix, so the newest write at or below flushed_seq is what shows.
            let newest = (flushed_seq - 1) / 30 * 30;
            assert_eq!(db.get(b"k000").await.unwrap(), value(newest as u32));
            // The log starts fresh at the head.
            let seq = db.put(b("k000"), b("fresh")).await.unwrap();
            assert_eq!(seq, flushed_seq + 1);
            recovery
        })
    });
    assert_eq!(recovery.wal.head_gap, Some((gap.expected, gap.found)));
    assert_eq!((recovery.replayed, recovery.wal.records.len()), (0, 0));
    assert!(recovery.wal.discarded >= 1);
    assert!(sim.trace().iter().any(|r| r.event
        == TraceEvent::HeadGap {
            expected: gap.expected,
            found: gap.found,
            discarded: true
        }));
}

/// A snapshot sees what was written at or before it and nothing after, across the
/// active memtable, older memtables and tables; a scan at it is the newest write
/// per key in key order, tombstones hiding older values.
#[test]
fn a_snapshot_pins_what_a_read_or_scan_sees() {
    let mut sim = Sim::new(SimConfig::new(12));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(300)).await.unwrap();
            for i in 0..40u32 {
                db.put(
                    Bytes::from(format!("k{:02}", i % 10)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
            }
            db.delete(b("k03")).await.unwrap();
            env.clock().sleep(Duration::from_millis(1)).await;
            assert!(db.ssts() >= 2, "several memtables were flushed");
            let before = db.snapshot();
            assert_eq!(before.version(), 41);
            // Newer writes, one of them a tombstone, and a flush of some of them.
            for i in 40..60u32 {
                db.put(
                    Bytes::from(format!("k{:02}", i % 10)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
            }
            db.delete(b("k05")).await.unwrap();
            env.clock().sleep(Duration::from_millis(1)).await;
            let after = db.snapshot();
            assert_eq!(after.version(), 62);
            // Reads at the older snapshot see the older writes.
            assert_eq!(db.get_at(b"k00", &before).await.unwrap(), Some(b("v30")));
            assert_eq!(db.get_at(b"k03", &before).await.unwrap(), None);
            assert_eq!(db.get_at(b"k05", &before).await.unwrap(), Some(b("v35")));
            assert_eq!(db.get_at(b"k00", &after).await.unwrap(), Some(b("v50")));
            assert_eq!(db.get_at(b"k03", &after).await.unwrap(), Some(b("v53")));
            assert_eq!(db.get_at(b"k05", &after).await.unwrap(), None);
            assert_eq!(db.get(b"k05").await.unwrap(), None);
            // A scan can say the number of each write it reads: the first was write 1.
            for (at, k00, k01) in [
                (&before, (31, "v30"), (32, "v31")),
                (&after, (52, "v50"), (53, "v51")),
            ] {
                let found = db.scan_numbered(b"k00"..b"k02", at).await.unwrap();
                let read = [("k00", k00), ("k01", k01)];
                assert_eq!(
                    found,
                    read.map(|(key, (number, value))| (b(key), number, b(value)))
                );
            }
            // Scans likewise, in key order, without the deleted key.
            let keys = |scan: Vec<(Bytes, Bytes)>| -> Vec<String> {
                scan.into_iter()
                    .map(|(k, v)| {
                        format!(
                            "{}={}",
                            String::from_utf8_lossy(&k),
                            String::from_utf8_lossy(&v)
                        )
                    })
                    .collect()
            };
            let all = db.scan(&b"k"[..]..&b"l"[..], &before).await.unwrap();
            assert_eq!(
                keys(all),
                [
                    "k00=v30", "k01=v31", "k02=v32", "k04=v34", "k05=v35", "k06=v36", "k07=v37",
                    "k08=v38", "k09=v39"
                ]
            );
            let some = db.scan(&b"k02"[..]..&b"k06"[..], &after).await.unwrap();
            assert_eq!(keys(some), ["k02=v52", "k03=v53", "k04=v54"]);
            assert!(
                db.scan(&b"x"[..]..&b"y"[..], &after)
                    .await
                    .unwrap()
                    .is_empty()
            );
        })
    });
}

/// Writes keys with overwrites and deletes until several memtables have flushed.
async fn fill(db: &Engine<SimEnv>, ops: std::ops::Range<u32>, keys: u32) {
    for i in ops {
        let key = Bytes::from(format!("k{:03}", i % keys));
        if i % 11 == 7 {
            db.delete(key).await.unwrap();
        } else {
            db.put(key, Bytes::from(format!("v{i}"))).await.unwrap();
        }
    }
}

/// The value key `k` should hold after `fill(0..n)`: its newest write, or none if
/// that was a delete.
fn expected(k: u32, n: u32, keys: u32) -> Option<Bytes> {
    let last = (0..n).rev().find(|i| i % keys == k)?;
    (last % 11 != 7).then(|| Bytes::from(format!("v{last}")))
}

/// Level 0 fills with flushed memtables; a round of compaction merges them into
/// level 1, keeping the newest write per key and dropping what a newer write hides,
/// and the inputs are deleted once the manifest no longer names them. Reads and
/// scans see the same state before and after, and after a reopen.
#[test]
fn compaction_merges_level_0_into_level_1_and_deletes_its_inputs() {
    let mut sim = Sim::new(SimConfig::new(13));
    let node = sim.add_node();
    let (rounds, levels, names) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..120, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let before = db.levels();
            assert!(before[0].len() >= 4, "level 0 filled: {before:?}");
            assert!(before[1..].iter().all(Vec::is_empty));
            let mut rounds = Vec::new();
            while let Some(round) = db.compact_once().await.unwrap() {
                rounds.push(round);
            }
            for k in 0..20 {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expected(k, 120, 20),
                    "k{k:03}"
                );
            }
            let snapshot = db.snapshot();
            let scanned: Vec<(Bytes, Bytes)> =
                db.scan(&b"k"[..]..&b"l"[..], &snapshot).await.unwrap();
            let want: Vec<(Bytes, Bytes)> = (0..20)
                .filter_map(|k| expected(k, 120, 20).map(|v| (Bytes::from(format!("k{k:03}")), v)))
                .collect();
            assert_eq!(scanned, want);
            let levels = db.levels();
            drop(db);
            let mut names = env.fs().read_dir(Path::new("/db")).await.unwrap();
            names.sort();
            (rounds, levels, names)
        })
    });
    assert!(!rounds.is_empty());
    assert_eq!(rounds[0].level, 0);
    assert!(rounds[0].dropped_versions > 0, "{:?}", rounds[0]);
    assert!(levels[0].is_empty(), "{levels:?}");
    assert!(!levels[1].is_empty(), "{levels:?}");
    // Level 1 is a run: tables in key order that do not overlap.
    for pair in levels[1].windows(2) {
        assert!(pair[0].last_key < pair[1].first_key, "{levels:?}");
    }
    let on_disk: Vec<String> = names.iter().map(|n| n.display().to_string()).collect();
    for round in &rounds {
        for input in &round.inputs {
            assert!(
                !on_disk.contains(&format!("{input:06}.sst")),
                "input {input} deleted: {on_disk:?}"
            );
        }
        for output in &round.outputs {
            assert!(on_disk.contains(&format!("{output:06}.sst")), "{on_disk:?}");
        }
    }
    // After a reopen the manifest's levels are what was installed.
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env, config(400)).await.unwrap();
            assert_eq!((recovery.dropped.len(), recovery.orphans), (0, 0));
            for k in 0..20 {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expected(k, 120, 20)
                );
            }
            db.levels()
        })
    });
    assert_eq!(reopened, levels);
}

/// A live snapshot keeps the versions it can see through compaction; once it is
/// dropped, the next round drops them.
#[test]
fn a_snapshot_keeps_its_versions_through_compaction() {
    let mut sim = Sim::new(SimConfig::new(14));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..40, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let old = db.snapshot();
            fill(&db, 40..120, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let mut kept = 0;
            while let Some(round) = db.compact_once().await.unwrap() {
                kept += round.dropped_versions;
            }
            let _ = kept;
            for k in 0..20 {
                assert_eq!(
                    db.get_at(format!("k{k:03}").as_bytes(), &old)
                        .await
                        .unwrap(),
                    expected(k, 40, 20),
                    "k{k:03} at the old snapshot"
                );
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expected(k, 120, 20),
                    "k{k:03} now"
                );
            }
            // Once the snapshot is gone, more writes and a round drop what it saw.
            drop(old);
            fill(&db, 120..200, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let mut dropped = 0;
            while let Some(round) = db.compact_once().await.unwrap() {
                dropped += round.dropped_versions;
            }
            assert!(dropped > 0);
            let entries: u64 = db.levels().iter().flatten().map(|m| m.entries).sum();
            assert!(
                entries <= 20 + 20,
                "one or two versions per key remain: {entries}"
            );
        })
    });
}

/// A tombstone survives compaction while an older write of its key lies deeper,
/// and goes once nothing does; the older write goes with it, never resurfacing.
#[test]
fn tombstones_survive_until_no_older_write_lies_below() {
    let mut sim = Sim::new(SimConfig::new(15));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            // A tiny level 1, so every round pushes tables to the level below and
            // older writes end up deep.
            let mut c = config(400);
            c.level_base_bytes = 1;
            let (db, _) = Engine::open(env.clone(), c).await.unwrap();
            for i in 0..60u32 {
                db.put(
                    Bytes::from(format!("k{:03}", i % 20)),
                    Bytes::from(format!("v{i}")),
                )
                .await
                .unwrap();
            }
            env.clock().sleep(Duration::from_millis(1)).await;
            while db.compact_once().await.unwrap().is_some() {}
            let levels = db.levels();
            let deepest = levels.iter().rposition(|l| !l.is_empty()).unwrap();
            assert!(deepest >= 2, "writes went deep: {levels:?}");
            // Delete every key, flush, and compact the tombstones down one level at
            // a time: they survive as long as the values lie deeper.
            for k in 0..20u32 {
                db.delete(Bytes::from(format!("k{k:03}"))).await.unwrap();
            }
            for i in 60..80u32 {
                db.put(Bytes::from(format!("x{i}")), Bytes::from("filler"))
                    .await
                    .unwrap();
            }
            env.clock().sleep(Duration::from_millis(1)).await;
            let mut tombstones_dropped = 0;
            let mut rounds = 0;
            while let Some(round) = db.compact_once().await.unwrap() {
                rounds += 1;
                tombstones_dropped += round.dropped_tombstones;
                for k in 0..20u32 {
                    assert_eq!(
                        db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                        None,
                        "k{k:03} stays deleted after round {rounds}"
                    );
                }
            }
            assert_eq!(tombstones_dropped, 20, "every tombstone reached its values");
            // The tables hold fillers and nothing else; some fillers may still sit
            // in the active memtable.
            let entries: u64 = db.levels().iter().flatten().map(|m| m.entries).sum();
            assert!(entries <= 20, "only fillers remain: {entries}");
        })
    });
}

/// A CURRENT that cannot be read refuses the store; with fallback allowed, the newest
/// older manifest whose every table is intact is used and CURRENT rewritten. With
/// every table gone, the only intact manifest is the first, the empty one, and the
/// log's head is then missing, which is refused in its turn (D-022).
#[test]
fn an_unreadable_current_refuses_the_store_or_falls_back_only_to_an_intact_manifest() {
    let mut sim = Sim::new(SimConfig::new(16));
    let node = sim.add_node();
    let current = Path::new("/db/CURRENT");
    let manifest = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..60, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let manifest = db.manifest();
            assert!(manifest.number >= 2);
            drop(db);
            // Flip a byte of CURRENT.
            let fs = env.fs();
            let file = fs
                .open(current, OpenOptions::new().read(true).write(true))
                .await
                .unwrap();
            let mut bytes = file.read_at(0, 64).await.unwrap().to_vec();
            bytes[3] ^= 0x10;
            file.write_at(0, Bytes::from(bytes)).await.unwrap();
            file.sync().await.unwrap();
            manifest
        })
    });
    let refused = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let err = Engine::open(env, config(400)).await.err().unwrap();
            ananke_storage::OpenRefused::from_io(&err)
        })
    });
    assert_eq!(
        refused,
        Some(ananke_storage::OpenRefused::CurrentUnreadable)
    );
    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut allowed = config(400);
            allowed.allow_manifest_fallback = true;
            let (db, recovery) = Engine::open(env.clone(), allowed).await.unwrap();
            for k in 0..20 {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expected(k, 60, 20)
                );
            }
            drop(db);
            // CURRENT was rewritten to name the manifest used.
            let bytes = env
                .fs()
                .open(current, OpenOptions::new().read(true))
                .await
                .unwrap()
                .read_at(0, 64)
                .await
                .unwrap();
            assert_eq!(
                ananke_storage::manifest::parse_current(&bytes),
                Some(recovery.manifest)
            );
            recovery
        })
    });
    assert_eq!(recovery.fallback_from, Some(0));
    assert_eq!(
        recovery.manifest, manifest.number,
        "the newest manifest was intact"
    );
    assert!(recovery.dropped.is_empty());
    // Now every table is gone. Fallback passes over every manifest that lists one
    // and lands on the first, which lists none and is intact. The log still holds
    // every write, since its one segment was never deleted, so the store opens on
    // the true state: everything replayed, nothing missing.
    let recovered = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let fs = env.fs();
            for name in fs.read_dir(Path::new("/db")).await.unwrap() {
                if name.extension().is_some_and(|e| e == "sst") {
                    fs.remove_file(&Path::new("/db").join(name)).await.unwrap();
                }
            }
            let file = fs
                .open(current, OpenOptions::new().read(true).write(true))
                .await
                .unwrap();
            let mut bytes = file.read_at(0, 64).await.unwrap().to_vec();
            bytes[3] ^= 0x10;
            file.write_at(0, Bytes::from(bytes)).await.unwrap();
            file.sync().await.unwrap();
            fs.sync_dir(Path::new("/db")).await.unwrap();
            let mut allowed = config(400);
            allowed.allow_manifest_fallback = true;
            let (db, recovery) = Engine::open(env, allowed).await.unwrap();
            for k in 0..20 {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expected(k, 60, 20),
                    "k{k:03}"
                );
            }
            recovery
        })
    });
    assert_eq!((recovered.manifest, recovered.fallback_from), (1, Some(0)));
    assert_eq!(
        (recovered.ssts, recovered.flushed_seq, recovered.replayed),
        (0, 0, 60)
    );
    assert!(
        recovered
            .rejected
            .iter()
            .all(|(_, why)| matches!(why, ananke_storage::Rejected::TableMissing(_))),
        "{:?}",
        recovered.rejected
    );
    assert!(recovered.wal.head_gap.is_none());
}

/// The first manifest lists no table and is a valid fallback: with the writes still
/// in the log and CURRENT damaged, the store opens on it and replays every write.
#[test]
fn a_fallback_onto_the_first_manifest_replays_the_log() {
    let mut sim = Sim::new(SimConfig::new(20));
    let node = sim.add_node();
    let current = Path::new("/db/CURRENT");
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            // A memtable nothing fills, so no flush and every write stays in the log.
            let (db, _) = Engine::open(env.clone(), config(1 << 20)).await.unwrap();
            fill(&db, 0..60, 20).await;
            assert_eq!(db.manifest().number, 1);
            drop(db);
            let fs = env.fs();
            let file = fs
                .open(current, OpenOptions::new().read(true).write(true))
                .await
                .unwrap();
            let mut bytes = file.read_at(0, 64).await.unwrap().to_vec();
            bytes[3] ^= 0x10;
            file.write_at(0, Bytes::from(bytes)).await.unwrap();
            file.sync().await.unwrap();
        })
    });
    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let err = Engine::open(env.clone(), config(1 << 20))
                .await
                .err()
                .unwrap();
            assert_eq!(
                ananke_storage::OpenRefused::from_io(&err),
                Some(ananke_storage::OpenRefused::CurrentUnreadable)
            );
            let mut allowed = config(1 << 20);
            allowed.allow_manifest_fallback = true;
            let (db, recovery) = Engine::open(env, allowed).await.unwrap();
            for k in 0..20 {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expected(k, 60, 20),
                    "k{k:03}"
                );
            }
            recovery
        })
    });
    assert_eq!((recovery.manifest, recovery.fallback_from), (1, Some(0)));
    assert_eq!(
        (recovery.ssts, recovery.flushed_seq, recovery.replayed),
        (0, 0, 60)
    );
    assert!(recovery.wal.head_gap.is_none());
}

/// Files a crash left behind are removed at open: a table no manifest lists, a
/// manifest never switched to, a CURRENT.tmp.
#[test]
fn orphans_are_removed_at_open() {
    let mut sim = Sim::new(SimConfig::new(10));
    let node = sim.add_node();
    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            // A store exists: its first open wrote the empty manifest and CURRENT.
            let (db, _) = Engine::open(env.clone(), config(1 << 20)).await.unwrap();
            drop(db);
            let fs = env.fs();
            for name in ["000007.sst", "MANIFEST-000009", "CURRENT.tmp"] {
                let file = fs
                    .open(
                        &Path::new("/db").join(name),
                        OpenOptions::new().write(true).create_new(true),
                    )
                    .await
                    .unwrap();
                file.write_at(0, b("junk")).await.unwrap();
                file.sync().await.unwrap();
            }
            fs.sync_dir(Path::new("/db")).await.unwrap();
            let (db, recovery) = Engine::open(env.clone(), config(1 << 20)).await.unwrap();
            db.put(b("a"), b("1")).await.unwrap();
            let mut names = fs.read_dir(Path::new("/db")).await.unwrap();
            names.sort();
            (recovery, names)
        })
    });
    let (recovery, names) = recovery;
    assert_eq!(
        (recovery.manifest, recovery.orphans, recovery.ssts),
        (1, 3, 0)
    );
    let listed: Vec<String> = names.iter().map(|n| n.display().to_string()).collect();
    assert_eq!(
        listed,
        vec!["000001.wal", "000002.wal", "CURRENT", "MANIFEST-000001"]
    );
}

/// A batch is one log record: its writes become visible together under one number,
/// a later write to a key in it replaces an earlier one, and a reopen replays it
/// whole. Files without a CURRENT are a store past recognition, refused.
#[test]
fn a_batch_is_applied_and_replayed_as_one() {
    let mut sim = Sim::new(SimConfig::new(17));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(1 << 20)).await.unwrap();
            db.put(b("a"), b("old")).await.unwrap();
            let before = db.snapshot();
            let mut batch = ananke_storage::WriteBatch::new();
            batch
                .put(b("a"), b("first"))
                .put(b("b"), b("2"))
                .delete(b("c"))
                .put(b("a"), b("last"));
            assert_eq!(batch.len(), 4);
            let seq = db.write(batch, true).await.unwrap();
            assert_eq!(seq, 2);
            assert_eq!(db.snapshot().version(), 2);
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("last")));
            assert_eq!(db.get(b"b").await.unwrap(), Some(b("2")));
            assert_eq!(db.get_at(b"a", &before).await.unwrap(), Some(b("old")));
            assert_eq!(db.get_at(b"b", &before).await.unwrap(), None);
            // An empty batch takes a number and changes nothing.
            assert_eq!(
                db.write(ananke_storage::WriteBatch::new(), true)
                    .await
                    .unwrap(),
                3
            );
        })
    });
    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env, config(1 << 20)).await.unwrap();
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("last")));
            assert_eq!(db.get(b"b").await.unwrap(), Some(b("2")));
            assert_eq!(db.get(b"c").await.unwrap(), None);
            recovery
        })
    });
    assert_eq!(recovery.replayed, 3);
    // Round trips of the record encoding, batches of one included.
    let ops = vec![
        (b("k"), Value::Live(b("v"))),
        (b(""), Value::Tombstone),
        (b("k"), Value::Live(Bytes::from(vec![7u8; 5000]))),
    ];
    assert_eq!(
        engine::decode_record(engine::encode_batch(&ops)).unwrap(),
        ops
    );
    assert_eq!(
        engine::decode_record(engine::encode_batch(&ops[..1])).unwrap(),
        ops[..1]
    );
    assert_eq!(
        engine::decode_record(engine::encode_batch(&[])).unwrap(),
        vec![]
    );
    let mut torn = engine::encode_batch(&ops).to_vec();
    torn.truncate(torn.len() - 1);
    assert!(engine::decode_record(Bytes::from(torn)).is_err());
}

/// A write without sync is acknowledged once written and visible at once; the next
/// synced write makes it durable, and so does closing the engine.
#[test]
fn an_unsynced_write_is_durable_once_a_later_sync_or_the_close_covers_it() {
    let mut sim = Sim::new(SimConfig::new(18));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(1 << 20)).await.unwrap();
            let mut batch = ananke_storage::WriteBatch::new();
            batch.put(b("a"), b("1"));
            let seq = db.write(batch, false).await.unwrap();
            assert_eq!(seq, 1);
            assert_eq!(db.get(b"a").await.unwrap(), Some(b("1")), "visible at once");
            db.put(b("b"), b("2")).await.unwrap();
            let mut batch = ananke_storage::WriteBatch::new();
            batch.put(b("c"), b("3"));
            db.write(batch, false).await.unwrap();
            drop(db);
            env.clock().sleep(Duration::from_millis(1)).await;
        })
    });
    // No sync was forced for record 1; the put's sync covered it, and the close's
    // covered record 3.
    let synced: Vec<u64> = sim
        .trace()
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::WalSynced { up_to, .. } => Some(up_to),
            _ => None,
        })
        .collect();
    assert_eq!(synced, vec![2, 3], "one sync for the put, one at the close");
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env, config(1 << 20)).await.unwrap();
            assert_eq!(recovery.replayed, 3);
            assert_eq!(db.get(b"c").await.unwrap(), Some(b("3")));
        })
    });
}

/// Writes `bytes` bytes under `key`, and asks for a sync or for none.
async fn write_one<E: Environment>(db: &Engine<E>, key: &str, bytes: usize, sync: bool) {
    let mut batch = ananke_storage::WriteBatch::new();
    batch.put(b(key), Bytes::from(vec![b'x'; bytes]));
    db.write(batch, sync).await.unwrap();
}

/// A manifest names a write as flushed only once the log has synced it, also where the write
/// asked for no sync: a crash would tear its record, and the next open would take that for
/// damage. Where each write had its sync, a flush adds none.
#[test]
fn a_flush_syncs_the_log_through_its_memtable_before_its_manifest() {
    let run = |variant: Variant, sync: bool| {
        let mut sim = Sim::new(SimConfig::new(36));
        let node = sim.add_node();
        // Kept to the end of the run, for its close syncs too.
        let _db = on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let mut c = config(200);
                c.variant = variant;
                let (db, _) = Engine::open(env.clone(), c).await.unwrap();
                // Every few of them fill a memtable.
                for i in 0..12 {
                    write_one(&db, &format!("k{i}"), 40, sync).await;
                }
                env.clock().sleep(Duration::from_millis(1)).await;
                db
            })
        });
        // The syncs, and of each manifest that names a write what the log had synced by then.
        let (mut syncs, mut synced, mut manifests) = (0, 0, Vec::new());
        for record in sim.trace() {
            match record.event {
                TraceEvent::WalSynced { up_to, .. } => (syncs, synced) = (syncs + 1, up_to),
                TraceEvent::ManifestWritten { flushed_seq, .. } if flushed_seq > 0 => {
                    manifests.push((flushed_seq, synced));
                }
                _ => {}
            }
        }
        assert!(manifests.len() > 2, "{manifests:?}");
        (syncs, manifests)
    };
    let (syncs, manifests) = run(Variant::Correct, true);
    assert_eq!(syncs, 12, "each write's own, and none for a flush");
    assert!(manifests.iter().all(|(flushed, synced)| flushed <= synced));
    let (syncs, manifests) = run(Variant::Correct, false);
    assert!(syncs <= manifests.len(), "one for a flush, or fewer");
    assert!(manifests.iter().all(|(flushed, synced)| flushed <= synced));
    let (syncs, manifests) = run(Variant::FlushAheadOfTheLog, false);
    assert_eq!(syncs, 0);
    assert!(manifests.iter().all(|(flushed, synced)| flushed > synced));
}

/// A deletion and an install of spans raise the manifest's number to records of their own, which
/// hold no write. No flush asks for these, so each is appended with a sync and waited for. Here
/// every write had its sync already, and nothing else would bring one.
#[test]
fn a_deletion_and_an_install_of_a_span_sync_their_records_before_their_manifest() {
    use ananke_storage::{SpanSource, WriteBatch};
    let mut sim = Sim::new(SimConfig::new(38));
    let node = sim.add_node();
    // Kept to the end of the run, for its close syncs too.
    let _db = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(1 << 20)).await.unwrap();
            for key in ["a", "b", "c", "d"] {
                write_one(&db, key, 40, true).await;
            }
            let deleted = db.delete_range(b("a")..b("b")).await.unwrap();
            assert_eq!(deleted.seq, 5);
            // An install that carries a repair takes two records.
            let mut repair = WriteBatch::new();
            repair.put(b("c"), b("repaired"));
            let installed = db.install_spans(vec![b("b")..b("d")], SpanSource::empty(), repair);
            assert_eq!(
                (installed.seq(), installed.repair_seq()),
                (Some(6), Some(7))
            );
            installed.await.unwrap();
            db
        })
    });
    // Of each manifest that names a record, what the log had synced by then.
    let (mut synced, mut manifests) = (0, Vec::new());
    for record in sim.trace() {
        match record.event {
            TraceEvent::WalSynced { up_to, .. } => synced = up_to,
            TraceEvent::ManifestWritten { flushed_seq, .. } if flushed_seq > 0 => {
                manifests.push((flushed_seq, synced));
            }
            _ => {}
        }
    }
    for own in [5, 7] {
        assert!(
            manifests.iter().any(|(flushed, _)| *flushed == own),
            "{manifests:?}"
        );
    }
    let synced_first = |(flushed, synced): &(u64, u64)| flushed <= synced;
    assert!(manifests.iter().all(synced_first), "{manifests:?}");
}

/// A sync of the log that fails is the end of the flush, as a manifest is that cannot be written:
/// the flusher stops, no manifest names the table, and the memtables serve on.
#[test]
fn a_flush_whose_sync_of_the_log_fails_writes_no_manifest() {
    let mut sim = Sim::new(SimConfig::new(37));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(200)).await.unwrap();
            env.fs().refuse_next(Refused::Sync { kept: 0 }, of_the_log);
            // The second fills the memtable, and nothing is written after it.
            for (key, bytes) in [("a", 40), ("b", 400)] {
                write_one(&db, key, bytes, false).await;
            }
            env.clock().sleep(Duration::from_millis(1)).await;
            for (key, bytes) in [("a", 40), ("b", 400)] {
                let read = db.get(key.as_bytes()).await.unwrap();
                assert_eq!(read, Some(Bytes::from(vec![b'x'; bytes])));
            }
            assert_eq!(db.manifest().flushed_seq, 0);
        })
    });
    let (mut errors, mut manifests) = (Vec::new(), 0);
    for record in sim.trace() {
        match record.event {
            TraceEvent::FlusherFailed { error } => errors.push(error),
            TraceEvent::ManifestWritten { .. } => manifests += 1,
            _ => {}
        }
    }
    assert_eq!(errors, ["the disk refused the sync"]);
    assert_eq!(manifests, 1, "the empty store's own");
}

fn of_the_log(path: &Path) -> bool {
    path.extension() == Some("wal".as_ref())
}

fn of_the_store(path: &Path) -> bool {
    path == Path::new("/db")
}

/// One operation of the log that the disk refuses, and what a process writes around it.
#[derive(Clone, Copy)]
struct Refusal {
    place: &'static str,
    refused: &'static [Refused],
    of: fn(&Path) -> bool,
    memtable_bytes: u64,
    /// The writes before the disk is told to refuse: the bytes of the value, and whether the write
    /// asks for a sync.
    before: &'static [(usize, bool)],
    /// The writes after it.
    after: &'static [(usize, bool)],
}

const REFUSED_WRITES: &[Refused] = &[
    Refused::Write { kept: 0 },
    Refused::Write { kept: 30 },
    Refused::Write { kept: usize::MAX },
];
const REFUSED_SYNCS: &[Refused] = &[Refused::Sync { kept: 0 }, Refused::Sync { kept: 1 }];
const LATER: &[(usize, bool)] = &[(40, true), (40, false), (40, true), (600, true), (40, true)];

/// A segment is full with 600 bytes, so the write after a value of that size begins the next one.
const REFUSALS: &[Refusal] = &[
    Refusal {
        place: "the log's first record",
        refused: REFUSED_WRITES,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[],
        after: LATER,
    },
    Refusal {
        place: "the sync of the log's first record",
        refused: REFUSED_SYNCS,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[],
        after: LATER,
    },
    Refusal {
        place: "a record in the middle of a segment",
        refused: REFUSED_WRITES,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (40, false)],
        after: LATER,
    },
    Refusal {
        place: "a sync in the middle of a segment",
        refused: REFUSED_SYNCS,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (40, false)],
        after: LATER,
    },
    Refusal {
        place: "a segment's first record",
        refused: REFUSED_WRITES,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (600, true)],
        after: LATER,
    },
    Refusal {
        place: "the sync of a segment's first record",
        refused: REFUSED_SYNCS,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (600, true)],
        after: LATER,
    },
    Refusal {
        place: "the sync of a segment that is left",
        refused: REFUSED_SYNCS,
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (600, false)],
        after: LATER,
    },
    Refusal {
        place: "a new segment",
        refused: &[Refused::Create],
        of: of_the_log,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (600, true)],
        after: LATER,
    },
    Refusal {
        place: "the name of a new segment",
        refused: &[Refused::SyncDir],
        of: of_the_store,
        memtable_bytes: 1 << 20,
        before: &[(40, true), (600, true)],
        after: LATER,
    },
    Refusal {
        place: "the sync that a flush waits for",
        refused: REFUSED_SYNCS,
        of: of_the_log,
        memtable_bytes: 700,
        before: &[(40, true), (40, false)],
        // The first of these fills the memtable, and a later one is asked for once the flush is over.
        after: &[(700, false), (40, true), (40, false), (40, true)],
    },
];

/// How a process ends after the disk has refused it something.
#[derive(Clone, Copy, Debug)]
enum End {
    /// It closes its store first.
    ByItself,
    Killed,
    /// With a loss of power.
    LosesPower,
}

fn refusing_config(memtable_bytes: u64, log: wal::Variant) -> EngineConfig {
    EngineConfig {
        segment_bytes: 600,
        wal_variant: log,
        // D-294: an engine whose flusher fails ends its log, which would hide what a log does that
        // goes on by itself. So that log runs in the engine as it was.
        variant: match log {
            wal::Variant::GoesOnAfterAFailure => Variant::FlusherEndsAlone,
            _ => Variant::Correct,
        },
        // As a server opens its store.
        refuse_log_damage: true,
        ..config(memtable_bytes)
    }
}

/// Which of the writes `from..to` a read finds. Each has a key of its own.
async fn there(db: &Engine<SimEnv>, from: usize, to: usize) -> Vec<usize> {
    let mut there = Vec::new();
    for write in from..to {
        let read = db.get(format!("k{write}").as_bytes()).await.unwrap();
        if read.is_some() {
            there.push(write);
        }
    }
    there
}

async fn ask(db: &Engine<SimEnv>, write: usize, bytes: usize, sync: bool) -> std::io::Result<u64> {
    let mut batch = ananke_storage::WriteBatch::new();
    batch.put(b(&format!("k{write}")), Bytes::from(vec![b'x'; bytes]));
    db.write(batch, sync).await
}

/// What goes wrong around one refusal: with the process that meets it, with the next one, and with
/// the one after that and a loss of power. Each fault begins with words of its own.
fn faults(
    refusal: Refusal,
    refused: Refused,
    end: End,
    log: wal::Variant,
    seed: u64,
) -> Vec<String> {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    let store = refusing_config(refusal.memtable_bytes, log);
    let writes = refusal.before.len() + refusal.after.len();
    let first = store.clone();
    let (db, acknowledged, mut faults) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), first).await.unwrap();
            let (mut acknowledged, mut faults) = (Vec::new(), Vec::new());
            let asked = refusal.before.iter().chain(refusal.after);
            for (write, &(bytes, sync)) in asked.enumerate() {
                if write == refusal.before.len() {
                    env.fs().refuse_next(refused, refusal.of);
                }
                match ask(&db, write, bytes, sync).await {
                    Ok(_) => acknowledged.push((write, sync)),
                    Err(error) => {
                        let ended = error.to_string().starts_with("the disk refused the ");
                        assert!(ended || log != wal::Variant::Correct, "{error}");
                    }
                }
                // What a flush waits for is refused before the next write is asked for.
                env.clock().sleep(Duration::from_micros(10)).await;
                for read in there(&db, 0, write + 1).await {
                    if !acknowledged.iter().any(|&(write, _)| write == read) {
                        faults.push(format!("read though refused: write {read}"));
                    }
                }
            }
            assert!(!env.fs().refusal_is_due(), "{} was not met", refusal.place);
            (db, acknowledged, faults)
        })
    });
    match end {
        End::ByItself => {
            drop(db);
            sim.run_for(Duration::from_millis(1));
            sim.kill(node);
        }
        End::Killed => {
            sim.kill(node);
            drop(db);
        }
        End::LosesPower => {
            sim.crash(node);
            drop(db);
        }
    }

    sim.restart(node);
    let second = store.clone();
    let next = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, second)
                .await
                .map_err(|error| format!("the next open fails: {error}"))?;
            let found = there(&db, 0, writes).await;
            for write in writes..writes + 3 {
                ask(&db, write, 40, true).await.unwrap();
            }
            Ok::<_, String>((db, found))
        })
    });
    let (db, found) = match next {
        Ok(next) => next,
        Err(fault) => return [faults, vec![fault]].concat(),
    };
    for &(write, sync) in &acknowledged {
        // Without a sync it is safe from the end of the process, and not from the loss of power.
        let safe = sync || !matches!(end, End::LosesPower);
        if safe && !found.contains(&write) {
            faults.push(format!("lost though acknowledged: write {write}"));
        }
    }
    if found.iter().enumerate().any(|(at, &write)| at != write) {
        faults.push(format!("there without an earlier one: {found:?}"));
    }

    sim.crash(node);
    drop(db);
    sim.restart(node);
    let last = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, store)
                .await
                .map_err(|error| format!("the last open fails: {error}"))?;
            Ok::<_, String>(there(&db, 0, writes + 3).await)
        })
    });
    match last {
        Ok(last) => {
            for write in found.into_iter().chain(writes..writes + 3) {
                if !last.contains(&write) {
                    faults.push(format!("lost by the next process: write {write}"));
                }
            }
        }
        Err(fault) => faults.push(fault),
    }
    faults
}

/// The faults of 16 seeds at each place, for each refusal there and each end of the process, by
/// their words without the number of the write.
fn faults_by_place(log: wal::Variant) -> BTreeMap<(&'static str, String), BTreeMap<String, usize>> {
    let mut by_place = BTreeMap::new();
    for &refusal in REFUSALS {
        for &refused in refusal.refused {
            for end in [End::ByItself, End::Killed, End::LosesPower] {
                let mut words = BTreeMap::new();
                for seed in 0..16 {
                    let mut found = faults(refusal, refused, end, log, seed);
                    for fault in &mut found {
                        fault.truncate(fault.find(':').unwrap_or(fault.len()));
                    }
                    found.sort();
                    found.dedup();
                    for word in found {
                        *words.entry(word).or_default() += 1;
                    }
                }
                by_place.insert((refusal.place, format!("{refused:?}, {end:?}")), words);
            }
        }
    }
    by_place
}

/// The disk refuses one operation of the log, and the process goes on asking for writes. None of
/// them is read, whatever comes after it. The process ends, and the next one opens the store: it
/// has every write that was acknowledged, and of the refused ones none without those before it. What
/// it finds, and what it acknowledges itself, stays when the power is lost then.
// D-275
#[test]
fn a_log_that_the_disk_refused_costs_no_acknowledged_write() {
    for (place, faults) in faults_by_place(wal::Variant::Correct) {
        assert!(faults.is_empty(), "{place:?}: {faults:?}");
    }
}

/// A log that goes on after a failure has a hole there, or records that the disk gave up. Reads see
/// a refused write as soon as a later one is acknowledged, and an open after that, at the latest the
/// one after a loss of power, takes the place for damage and refuses the store. It is right at one
/// place only: where the name of a new segment fails, every later rotation finds the file and fails
/// too. Behind the sync that a flush waits for no record is refused, so none is read.
// D-275
#[test]
fn a_log_that_goes_on_after_a_refusal_costs_the_store() {
    let mut found: BTreeMap<&str, (bool, bool)> = BTreeMap::new();
    for ((place, _), faults) in faults_by_place(wal::Variant::GoesOnAfterAFailure) {
        let (read, refused) = found.entry(place).or_default();
        *read |= faults.contains_key("read though refused");
        *refused |= faults.keys().any(|fault| fault.ends_with("open fails"));
    }
    for refusal in REFUSALS {
        let expected = match refusal.place {
            "the name of a new segment" => (false, false),
            "the sync that a flush waits for" => (false, true),
            _ => (true, true),
        };
        assert_eq!(found[refusal.place], expected, "{}", refusal.place);
    }
}

/// A checkpoint is a store of its own at the version it was taken: a fresh open on
/// its directory sees exactly what a snapshot at that version sees, whatever was
/// written since, and one without its CURRENT is refused.
#[test]
fn a_checkpoint_opens_fresh_at_its_version() {
    let mut sim = Sim::new(SimConfig::new(19));
    let node = sim.add_node();
    let (version, expected) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut c = config(400);
            c.background_compaction = true;
            let (db, _) = Engine::open(env.clone(), c).await.unwrap();
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let info = db.checkpoint(Path::new("/ckpt/one")).await.unwrap();
            assert_eq!(info.version, 90);
            assert!(info.tables >= 2, "{info:?}");
            let expected: Vec<Option<Bytes>> = (0..20).map(|k| expected(k, 90, 20)).collect();
            // Writes after the checkpoint do not reach it.
            fill(&db, 90..130, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            // The directory must be empty.
            assert_eq!(
                db.checkpoint(Path::new("/ckpt/one"))
                    .await
                    .err()
                    .map(|e| e.kind()),
                Some(std::io::ErrorKind::AlreadyExists)
            );
            (info.version, expected)
        })
    });
    let recovery = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut c = config(400);
            c.dir = "/ckpt/one".into();
            let (db, recovery) = Engine::open(env.clone(), c).await.unwrap();
            for (k, want) in expected.iter().enumerate() {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    *want,
                    "k{k:03} in the checkpoint"
                );
            }
            assert_eq!(db.snapshot().version(), version);
            // A write to the checkpoint continues its numbering.
            assert_eq!(db.put(b("k000"), b("x")).await.unwrap(), version + 1);
            drop(db);
            // Without its CURRENT the checkpoint is refused, never opened empty.
            let fs = env.fs();
            fs.remove_file(Path::new("/ckpt/one/CURRENT"))
                .await
                .unwrap();
            fs.sync_dir(Path::new("/ckpt/one")).await.unwrap();
            let mut c = config(400);
            c.dir = "/ckpt/one".into();
            let err = Engine::open(env, c).await.err().unwrap();
            assert_eq!(
                ananke_storage::OpenRefused::from_io(&err),
                Some(ananke_storage::OpenRefused::CurrentMissing)
            );
            recovery
        })
    });
    assert_eq!((recovery.manifest, recovery.flushed_seq), (1, version));
    assert_eq!(
        (recovery.dropped.len(), recovery.orphans, recovery.replayed),
        (0, 0, 0)
    );
}

/// A quiesced engine does no work (D-044). An open whose recovery lost
/// writes in the middle of the state — here a table the manifest lists that
/// cannot be read, with records past it in the log — starts quiesced when the
/// caller asked for it: the flusher is never spawned, so the memtable the
/// recovery replayed is never written into a table, no manifest is written and
/// no log segment is deleted, and the next open sees the same loss. With the
/// flag off, the engine as built, the flush happens within milliseconds: the
/// manifest is rewritten without the dropped table and the segments that held
/// its records are deleted, after which the store is self-consistent and the
/// next open reports no loss at all. That laundering is what let a refused
/// server come back clean at its next start (the thousand-seed premerge, seed
/// 687).
#[test]
fn an_engine_whose_recovery_lost_writes_starts_quiesced_and_launders_nothing() {
    let mut sim = Sim::new(SimConfig::new(44));
    let node = sim.add_node();
    // A store with tables and a tail of records in the log past them, then one
    // table damaged so recovery must drop it.
    on_node_for(&mut sim, node, Duration::from_millis(50), |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..60, 20).await;
            env.clock().sleep(Duration::from_millis(5)).await;
            assert!(!db.manifest().ssts.is_empty(), "a table was flushed");
            drop(db);
            env.clock().sleep(Duration::from_millis(5)).await;
            let fs = env.fs();
            let table = fs
                .read_dir(Path::new("/db"))
                .await
                .unwrap()
                .into_iter()
                .find(|n| n.extension().is_some_and(|e| e == "sst"))
                .expect("a table on disk");
            let path = Path::new("/db").join(table);
            let file = fs
                .open(&path, OpenOptions::new().read(true).write(true))
                .await
                .unwrap();
            let mut bytes = file.read_at(0, 64).await.unwrap().to_vec();
            bytes[20] ^= 0x40;
            file.write_at(0, Bytes::from(bytes)).await.unwrap();
            file.sync().await.unwrap();
        })
    });
    // Quiesced: the loss is reported, nothing is written over it, and the open
    // after it sees the very same loss.
    let from = sim.trace().len();
    let (lost, quiesced) = on_node_for(&mut sim, node, Duration::from_millis(100), |env| {
        Box::pin(async move {
            let mut quiet = config(100);
            quiet.quiesce_on_loss = true;
            let (db, recovery) = Engine::open(env.clone(), quiet).await.unwrap();
            assert!(!recovery.dropped.is_empty(), "a table was dropped");
            assert!(recovery.replayed > 0, "records past the tables in the log");
            env.clock().sleep(Duration::from_millis(50)).await;
            (recovery.lost_writes(), db.quiesced())
        })
    });
    assert!(lost, "the recovery lost writes");
    assert!(quiesced, "the engine started quiesced");
    let wrote = |from: usize, sim: &Sim| {
        sim.trace()[from..]
            .iter()
            .filter(|r| {
                matches!(
                    r.event,
                    TraceEvent::SstWritten { .. }
                        | TraceEvent::ManifestWritten { .. }
                        | TraceEvent::CurrentSwitched { .. }
                        | TraceEvent::WalSegmentDeleted { .. }
                )
            })
            .count()
    };
    assert_eq!(
        wrote(from, &sim),
        0,
        "a quiesced engine wrote no table, no manifest and deleted no segment"
    );
    assert!(
        sim.trace()[from..]
            .iter()
            .any(|r| matches!(r.event, TraceEvent::EngineQuiesced { .. })),
        "the quiesce is in the trace"
    );
    let still_lost = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut quiet = config(100);
            quiet.quiesce_on_loss = true;
            let (_db, recovery) = Engine::open(env, quiet).await.unwrap();
            recovery.lost_writes()
        })
    });
    assert!(still_lost, "the loss is still there for the next open");
    // As built: the flush of the replayed memtable rewrites the manifest without
    // the dropped table and deletes the segments that held its records, and the
    // next open reports a whole store.
    let from = sim.trace().len();
    on_node_for(&mut sim, node, Duration::from_millis(100), |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env.clone(), config(100)).await.unwrap();
            assert!(recovery.lost_writes(), "the same loss, unquiesced");
            assert!(!db.quiesced());
            env.clock().sleep(Duration::from_millis(50)).await;
        })
    });
    assert!(
        wrote(from, &sim) > 0,
        "the engine as built wrote over the loss"
    );
    let laundered = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (_db, recovery) = Engine::open(env, config(100)).await.unwrap();
            recovery.lost_writes()
        })
    });
    assert!(
        !laundered,
        "the store as built opens clean, the loss laundered away"
    );
}

/// The live install (D-054, SHARD.md §11 storage 5): a checkpoint of a span holds
/// the newest live write of each of its keys at its version and nothing outside
/// it; installed over the span while the engine runs, it replaces the span's keys
/// and leaves every other key as it was, with one manifest switch, and a write to
/// the span after the install is read over it. A reopen sees the same.
// PROPOSED(D-054): the live install of a span, in one manifest switch.
#[test]
fn a_span_checkpoint_installs_over_its_span_in_one_switch() {
    let mut sim = Sim::new(SimConfig::new(23));
    let node = sim.add_node();
    let expected = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let mut c = config(400);
            c.background_compaction = true;
            let (db, _) = Engine::open(env.clone(), c).await.unwrap();
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let span = b("k005")..b("k012");
            let info = db
                .checkpoint_span(&span.start[..]..&span.end[..], Path::new("/stage/one"))
                .await
                .unwrap();
            assert_eq!(info.version, 90);
            // What the span held at the checkpoint, and the state after writes
            // that follow it.
            let at_checkpoint: Vec<Option<Bytes>> = (0..20).map(|k| expected(k, 90, 20)).collect();
            fill(&db, 90..150, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let source = db.open_span_source(Path::new("/stage/one")).await.unwrap();
            let live_in_span = (5..12).filter(|&k| at_checkpoint[k].is_some()).count();
            let (first, last) = source.key_range().expect("the span held keys");
            assert!(
                first >= span.start && last < span.end,
                "{first:?}..{last:?}"
            );
            let install = db.install_span(span.clone(), source);
            assert_eq!(install.seq(), Some(151), "numbered above every write taken");
            let done = install.await.unwrap();
            assert_eq!(done.seq, 151);
            assert_eq!(done.keys, live_in_span as u64);
            let mut want: Vec<Option<Bytes>> = (0..20).map(|k| expected(k, 150, 20)).collect();
            want[5..12].clone_from_slice(&at_checkpoint[5..12]);
            for (k, w) in want.iter().enumerate() {
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    *w,
                    "k{k:03} after the install"
                );
            }
            // A write to the span after the install is read over it.
            let seq = db.put(b("k007"), b("after")).await.unwrap();
            assert!(seq > done.seq);
            want[7] = Some(b("after"));
            assert_eq!(db.get(b"k007").await.unwrap(), Some(b("after")));
            want
        })
    });
    let trace = sim.trace();
    let installed = trace
        .iter()
        .position(|r| matches!(r.event, TraceEvent::SpanInstalled { .. }))
        .expect("the install is traced");
    let manifest = match &trace[installed].event {
        TraceEvent::SpanInstalled { manifest, seq, .. } => {
            assert_eq!(*seq, 151);
            *manifest
        }
        _ => unreachable!(),
    };
    // One switch after the replacement is written, and it is to the manifest the
    // install named.
    let switches: Vec<u64> = trace[installed..]
        .iter()
        .take_while(|r| {
            !matches!(
                r.event,
                TraceEvent::WalSegmentOpened { .. } | TraceEvent::MemtableRotated { .. }
            )
        })
        .filter_map(|r| match r.event {
            TraceEvent::CurrentSwitched { manifest } => Some(manifest),
            _ => None,
        })
        .collect();
    assert_eq!(switches.first(), Some(&manifest), "{switches:?}");
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            let mut got = Vec::new();
            for k in 0..20 {
                got.push(db.get(format!("k{k:03}").as_bytes()).await.unwrap());
            }
            got
        })
    });
    assert_eq!(reopened, expected, "a reopen sees the install");
}

/// A table an install writes again without the span's keys gets a new, higher
/// file number while keeping its writes' sequence numbers. Level 0 is read newest
/// sequence number first, so an older write of a key outside the span, in the
/// rewritten table, never hides a newer one in a table flushed after it but
/// numbered below the rewrite (D-054). Read newest file number first, `j` would
/// come back as its old value.
// PROPOSED(D-054): level 0 is read newest sequence number first.
#[test]
fn a_rewritten_level_0_table_does_not_hide_a_newer_write() {
    let mut sim = Sim::new(SimConfig::new(29));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(100)).await.unwrap();
            let pad = |s: &str| Bytes::from(format!("{s:<40}"));
            // Table one: j and k. Table two, flushed after it: a newer j.
            db.put(b("j"), pad("old")).await.unwrap();
            db.put(b("k"), pad("k")).await.unwrap();
            env.clock().sleep(Duration::from_millis(1)).await;
            db.put(b("j"), pad("new")).await.unwrap();
            db.put(b("x"), pad("x")).await.unwrap();
            env.clock().sleep(Duration::from_millis(1)).await;
            assert_eq!(db.levels()[0].len(), 2, "{:?}", db.levels());
            // Take k out: table one is written again, holding only the old j.
            let done = db
                .install_span(b("k")..b("l"), ananke_storage::SpanSource::empty())
                .await
                .unwrap();
            assert_eq!((done.removed, done.rewritten, done.added), (1, 1, 0));
            let level_0 = db.levels()[0].clone();
            assert_eq!(level_0.len(), 2);
            assert!(
                level_0[1].max_seq < level_0[0].max_seq,
                "the rewrite is numbered after the newer table: {level_0:?}"
            );
            assert_eq!(db.get(b"k").await.unwrap(), None);
            assert_eq!(db.get(b"j").await.unwrap(), Some(pad("new")));
        })
    });
}

/// An install is refused, and the store left as it was, for a span with no key,
/// a source holding a key outside the span, a source that is not a whole store,
/// and while another install has not switched (D-054).
// PROPOSED(D-054): the live install of a span, in one manifest switch.
#[test]
fn an_install_is_refused_when_it_cannot_be_made() {
    use ananke_storage::{InstallRefused, SpanSource};
    let mut sim = Sim::new(SimConfig::new(31));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..40, 20).await;
            let refusal = |e: std::io::Error| InstallRefused::from_io(&e);
            let empty = db.install_span(b("k")..b("k"), SpanSource::empty());
            assert_eq!(empty.seq(), None);
            assert_eq!(
                empty.await.err().and_then(refusal),
                Some(InstallRefused::EmptySpan)
            );
            db.checkpoint_span(b"k000"..b"k010", Path::new("/stage/wide"))
                .await
                .unwrap();
            let source = db.open_span_source(Path::new("/stage/wide")).await.unwrap();
            let outside = db.install_span(b("k002")..b("k005"), source);
            assert_eq!(outside.seq(), None);
            assert!(matches!(
                outside.await.err().and_then(refusal),
                Some(InstallRefused::OutsideSpan { .. })
            ));
            let missing = db.open_span_source(Path::new("/stage/none")).await;
            assert!(matches!(
                missing.err().and_then(refusal),
                Some(InstallRefused::SourceDamaged(_))
            ));
            let first = db.install_span(b("k000")..b("k001"), SpanSource::empty());
            assert!(first.seq().is_some());
            let second = db.install_span(b("k002")..b("k003"), SpanSource::empty());
            assert_eq!(second.seq(), None);
            assert_eq!(
                second.await.err().and_then(refusal),
                Some(InstallRefused::InProgress)
            );
            first.await.unwrap();
            assert_eq!(db.get(b"k000").await.unwrap(), None);
            assert_eq!(db.get(b"k002").await.unwrap(), expected(2, 40, 20));
            db.quiesce();
            let quiesced = db.install_span(b("k002")..b("k003"), SpanSource::empty());
            assert_eq!(
                quiesced.await.err().and_then(refusal),
                Some(InstallRefused::Quiesced)
            );
        })
    });
}

/// Ranges to walk over a store with three tables of one block each, which hold the keys `a0` and
/// `a9`, `b0` and `b9`, `c0` and `c9`. With each go the blocks that a walk over it reads, which is
/// how many of the tables can hold a key of it, and those of a walk that ends with its first key.
// D-282
const RANGES: [(&str, &str, u64, u64); 6] = [
    // It ends where the third table begins, and holds no key of that.
    ("b0", "c0", 1, 1),
    // It begins with the last key of the second.
    ("b9", "c", 1, 1),
    // Between the keys of the second: only a read can say that there is none.
    ("b1", "b9", 1, 1),
    ("a9", "b00", 2, 1),
    // Past every table.
    ("c91", "d", 0, 0),
    // The tables lie behind one another, and the first key is of the first.
    ("a", "d", 3, 1),
];

const MILLISECOND: Duration = Duration::from_millis(1);

/// A simulator whose disk takes a millisecond for each operation. Nothing else that a read of the
/// engine does takes time, so its length is its count of blocks.
// D-282
fn slow_disk() -> Sim {
    let mut simulation = SimConfig::new(38);
    simulation.fs.latency_min = MILLISECOND;
    simulation.fs.latency_max = MILLISECOND;
    Sim::new(simulation)
}

/// What `work` gives, and the milliseconds that it took.
async fn timed<T>(env: &SimEnv, work: impl Future<Output = T>) -> (T, u64) {
    let began = env.clock().now();
    let done = work.await;
    let long = env.clock().now().duration_since(began);
    (done, u64::try_from(long.as_millis()).unwrap())
}

/// How many blocks a scan and a seek over each of [`RANGES`] read, with the keys that the scan
/// found, and how many operations of the disk a checkpoint of the second table's span takes.
fn disk_reads(walk_variant: WalkVariant) -> (Vec<(Vec<Bytes>, u64, u64)>, u64) {
    let mut sim = slow_disk();
    let node = sim.add_node();
    on_node_for(&mut sim, node, Duration::from_secs(2), move |env| {
        Box::pin(async move {
            let store = EngineConfig {
                walk_variant,
                ..config(200)
            };
            let (db, _) = Engine::open(env.clone(), store).await.unwrap();
            for of in ["a", "b", "c"] {
                // The second fills the memtable, which is a table before the next is written.
                write_one(&db, &format!("{of}0"), 40, false).await;
                write_one(&db, &format!("{of}9"), 400, false).await;
                env.clock().sleep(100 * MILLISECOND).await;
            }
            assert_eq!((db.ssts(), db.immutable_memtables()), (3, 0));
            let snapshot = db.snapshot();
            let mut walked = Vec::new();
            for (from, to, ..) in RANGES {
                let (from, to) = (from.as_bytes(), to.as_bytes());
                let (found, scan) = timed(&env, db.scan(from..to, &snapshot)).await;
                let (first, seek) = timed(&env, db.seek(from..to, 1, &snapshot)).await;
                let found = found.unwrap();
                assert_eq!(first.unwrap()[..], found[..found.len().min(1)]);
                let keys = found.into_iter().map(|(key, _)| key).collect();
                walked.push((keys, scan, seek));
            }
            let copy = db.checkpoint_span(b"b"..b"c", Path::new("/taken"));
            let (taken, copied) = timed(&env, copy).await;
            assert_eq!(taken.unwrap().tables, 1);
            (walked, copied)
        })
    })
}

/// A walk over a range enters only the tables whose first and last keys leave room for a key of
/// it, each when it comes to its first key, and reads no block of the others. There is no cache of blocks, so a store with fifty tables
/// paid fifty reads for one record. Before D-282 every walk entered every table: the same answers,
/// and a read for each table.
// D-282
#[test]
fn a_walk_reads_no_block_of_a_table_outside_its_range() {
    let (now, taken_now) = disk_reads(WalkVariant::Correct);
    let (before, taken_before) = disk_reads(WalkVariant::EntersEveryTable);
    for ((from, to, scan, seek), (now, before)) in RANGES.iter().zip(now.iter().zip(&before)) {
        assert_eq!(now.0, before.0, "the keys from {from} to {to}");
        assert_eq!((now.1, now.2), (*scan, *seek), "from {from} to {to}");
        assert_eq!((before.1, before.2), (3, 3), "from {from} to {to}, before");
    }
    let keys: Vec<usize> = now.iter().map(|(keys, ..)| keys.len()).collect();
    assert_eq!(keys, [2, 1, 0, 2, 0, 6]);
    // The copy of a span leaves out the same two.
    assert_eq!(taken_before - taken_now, 2);
}

/// How many blocks the reads of single keys read, over three tables of level 0 with twenty keys
/// each, `a00` to `a19`, `b00` to `b19` and `c00` to `c19`: those of a thousand keys past every
/// table, of a thousand between the first two keys of the second, and of the sixty.
// D-282
fn blocks_of_single_reads(walk_variant: WalkVariant) -> Vec<u64> {
    let mut sim = slow_disk();
    let node = sim.add_node();
    on_node_for(&mut sim, node, Duration::from_secs(2), move |env| {
        Box::pin(async move {
            let store = EngineConfig {
                walk_variant,
                ..config(200)
            };
            let (db, _) = Engine::open(env.clone(), store).await.unwrap();
            let value = Bytes::from(vec![b'x'; 40]);
            let mut there = Vec::new();
            for of in ["a", "b", "c"] {
                let mut table = ananke_storage::WriteBatch::new();
                for n in 0..20 {
                    let key = Bytes::from(format!("{of}{n:02}"));
                    table.put(key.clone(), value.clone());
                    there.push(key);
                }
                db.write(table, false).await.unwrap();
                env.clock().sleep(100 * MILLISECOND).await;
            }
            assert_eq!((db.ssts(), db.immutable_memtables()), (3, 0));
            let absent = |of| {
                (0..1000)
                    .map(|n| Bytes::from(format!("{of}{n:03}")))
                    .collect()
            };
            let mut blocks = Vec::new();
            for (keys, held) in [
                (absent("d"), None),
                (absent("b00"), None),
                (there, Some(value)),
            ] {
                let reads = async {
                    for key in &keys {
                        assert_eq!(db.get(key).await.unwrap(), held, "{key:?}");
                    }
                };
                blocks.push(timed(&env, reads).await.1);
            }
            blocks
        })
    })
}

/// The read of one key enters only the tables of level 0 whose first and last keys leave room for
/// it, as it always did at the deeper levels. Before D-282 it asked every table of level 0. The
/// filter of a table turns most keys away that the table does not hold, and lets about one in a
/// hundred through, which costs the read of a block: a store with a hundred such tables paid one
/// for each key.
// D-282
#[test]
fn a_point_read_reads_no_block_of_a_table_outside_whose_keys_its_own_lies() {
    let now = blocks_of_single_reads(WalkVariant::Correct);
    let before = blocks_of_single_reads(WalkVariant::EntersEveryTable);
    // Past every table there is nothing to read, and between two keys of one that table's filter is
    // still asked. A key that is there costs its own block.
    assert_eq!((now[0], now[2]), (0, 60), "{now:?}");
    assert!(
        (1..before[1]).contains(&now[1]),
        "{now:?}, before {before:?}"
    );
    // Of 3,000 questions the filters let fewer than one in fifty through, and not none.
    assert!((1..60).contains(&before[0]), "before {before:?}");
    assert!(before[2] > 60, "before {before:?}");
}

/// The bounded, ordered seek (D-055, SHARD.md §11 storage 2): the first `limit`
/// present keys at or after a start and below an end, at a snapshot, in key order.
/// A deleted key is passed over and does not count; a write after the snapshot is
/// not seen; a limit of one is the first key at or after the start.
// PROPOSED(D-055): the bounded, ordered seek.
#[test]
fn a_bounded_seek_returns_the_first_live_keys_from_its_start() {
    let mut sim = Sim::new(SimConfig::new(37));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..120, 20).await;
            // Some keys deleted outright, in the memtable over older tables.
            for k in [4, 5, 6, 9] {
                db.delete(Bytes::from(format!("k{k:03}"))).await.unwrap();
            }
            env.clock().sleep(Duration::from_millis(1)).await;
            let snapshot = db.snapshot();
            let live = |from: u32| -> Vec<Bytes> {
                (from..20)
                    .filter(|k| ![4, 5, 6, 9].contains(k) && expected(*k, 120, 20).is_some())
                    .map(|k| Bytes::from(format!("k{k:03}")))
                    .collect()
            };
            let got = db
                .seek(b"k003"..b"k020", 3, &snapshot)
                .await
                .unwrap()
                .into_iter()
                .map(|(k, _)| k)
                .collect::<Vec<_>>();
            assert_eq!(got, live(3).into_iter().take(3).collect::<Vec<_>>());
            assert!(!got.contains(&b("k004")), "a deleted key does not count");
            let first = db.seek(b"k0045"..b"k020", 1, &snapshot).await.unwrap();
            assert_eq!(
                first.first().map(|(k, _)| k.clone()),
                live(5).first().cloned()
            );
            assert!(
                db.seek(b"k000"..b"k020", 0, &snapshot)
                    .await
                    .unwrap()
                    .is_empty()
            );
            // Past the range's end nothing, and a write after the snapshot unseen.
            db.put(b("k0035"), b("later")).await.unwrap();
            let bounded = db.seek(b"k003"..b"k004", 5, &snapshot).await.unwrap();
            assert!(bounded.iter().all(|(k, _)| k == "k003"), "{bounded:?}");
            let fresh = db.snapshot();
            let seen = db.seek(b"k0031"..b"k020", 1, &fresh).await.unwrap();
            assert_eq!(seen.first().map(|(k, _)| k.clone()), Some(b("k0035")));
        })
    });
}

/// The range delete (D-055, SHARD.md §11 storage 3): an install of nothing over the
/// span, so its keys go with one manifest switch and no tombstone is written, every
/// key outside it stays, a write to the span after the delete survives it, and a
/// reopen sees the same.
// PROPOSED(D-055): the range delete, an install of nothing.
#[test]
fn a_range_delete_takes_a_span_out_in_one_switch() {
    let mut sim = Sim::new(SimConfig::new(41));
    let node = sim.add_node();
    let want = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..150, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let entries_before: u64 = db.levels().iter().flatten().map(|t| t.entries).sum();
            let removal = db.delete_range(b("k005")..b("k015"));
            let seq = removal.seq().expect("numbered");
            let done = removal.await.unwrap();
            assert_eq!((done.seq, done.added, done.keys), (seq, 0, 0));
            let entries_after: u64 = db.levels().iter().flatten().map(|t| t.entries).sum();
            assert!(
                entries_after < entries_before,
                "the span's writes left the tables and nothing took their place: {entries_before} then {entries_after}"
            );
            db.put(b("k007"), b("after")).await.unwrap();
            let mut want = Vec::new();
            for k in 0..20u32 {
                let got = db.get(format!("k{k:03}").as_bytes()).await.unwrap();
                let expect = if (5..15).contains(&k) {
                    (k == 7).then(|| b("after"))
                } else {
                    expected(k, 150, 20)
                };
                assert_eq!(got, expect, "k{k:03}");
                want.push(expect);
            }
            want
        })
    });
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            let mut got = Vec::new();
            for k in 0..20 {
                got.push(db.get(format!("k{k:03}").as_bytes()).await.unwrap());
            }
            got
        })
    });
    assert_eq!(reopened, want);
    let switches_after_delete = sim
        .trace()
        .iter()
        .skip_while(|r| !matches!(r.event, TraceEvent::SpanInstalled { .. }))
        .take_while(|r| {
            !matches!(
                r.event,
                TraceEvent::MemtableRotated { .. } | TraceEvent::NodeCrashed { .. }
            )
        })
        .filter(|r| matches!(r.event, TraceEvent::CurrentSwitched { .. }))
        .count();
    assert!(switches_after_delete >= 1);
}

/// A source from a store further along than the live engine, as a range's snapshot
/// from a leader is (D-054): its writes are numbered above every number the live
/// engine has given. Installed, every table the install adds carries the install's
/// own number and no other, and a local write after the install reads over the
/// installed value. The engine that keeps the source's numbers
/// (`Variant::InstallKeepsSourceNumbers`) hides that later write behind the
/// installed one, which is the mechanism its crash test catches.
// PROPOSED(D-054): the installed sequence numbers are the install's.
#[test]
fn an_install_from_a_store_further_along_carries_the_install_s_number() {
    for variant in [Variant::Correct, Variant::InstallKeepsSourceNumbers] {
        let mut sim = Sim::new(SimConfig::new(43));
        let node = sim.add_node();
        on_node(&mut sim, node, move |env| {
            Box::pin(async move {
                let mut live_config = config(400);
                live_config.dir = "/live".into();
                live_config.variant = variant;
                let (live, _) = Engine::open(env.clone(), live_config).await.unwrap();
                fill(&live, 0..40, 20).await;
                let mut donor_config = config(400);
                donor_config.dir = "/donor".into();
                let (donor, _) = Engine::open(env.clone(), donor_config).await.unwrap();
                for _ in 0..300 {
                    drop(donor.write(ananke_storage::WriteBatch::new(), false));
                }
                let mut batch = ananke_storage::WriteBatch::new();
                for k in 5..9 {
                    batch.put(
                        Bytes::from(format!("k{k:03}")),
                        Bytes::from(format!("donor-{k}")),
                    );
                }
                let donor_seq = donor.write(batch, true).await.unwrap();
                assert!(donor_seq > 300);
                donor
                    .checkpoint_span(b"k005"..b"k009", Path::new("/stage/donor"))
                    .await
                    .unwrap();
                let source = live
                    .open_span_source(Path::new("/stage/donor"))
                    .await
                    .unwrap();
                let done = live
                    .install_span(b("k005")..b("k009"), source)
                    .await
                    .unwrap();
                assert!(done.seq < donor_seq, "the live engine is behind the donor");
                let installed: Vec<(u64, u64)> = live.levels()[0]
                    .iter()
                    .filter(|t| t.first_key >= b("k005") && t.last_key < b("k009"))
                    .map(|t| (t.first_seq, t.max_seq))
                    .collect();
                assert_eq!(installed.len(), done.added, "{installed:?}");
                // A local write to the span, flushed into a table of its own, and
                // then the live engine taken past the donor's numbers.
                let local = live.put(b("k006"), b("local")).await.unwrap();
                assert!(local > done.seq && local < donor_seq);
                for i in 0..20 {
                    live.put(Bytes::from(format!("z{i:02}")), Bytes::from(vec![b'x'; 40]))
                        .await
                        .unwrap();
                }
                env.clock().sleep(Duration::from_millis(1)).await;
                for _ in 0..donor_seq {
                    drop(live.write(ananke_storage::WriteBatch::new(), false));
                }
                live.put(b("zz"), b("past")).await.unwrap();
                assert!(live.snapshot().version() > donor_seq);
                let read = live.get(b"k006").await.unwrap();
                if variant == Variant::Correct {
                    assert!(
                        installed.iter().all(|&s| s == (done.seq, done.seq)),
                        "every installed table carries the install's number {}: {installed:?}",
                        done.seq
                    );
                    assert_eq!(
                        read,
                        Some(b("local")),
                        "the local write reads over the install"
                    );
                } else {
                    assert!(
                        installed.iter().all(|&s| s == (donor_seq, donor_seq)),
                        "the variant keeps the donor's number {donor_seq}: {installed:?}"
                    );
                    assert_eq!(
                        read,
                        Some(b("donor-6")),
                        "the variant hides the later local write behind the installed value"
                    );
                }
            })
        });
    }
}

/// An install and a range delete whose futures are dropped the moment they are
/// numbered still run to their switches, in the task the engine spawned for each
/// (D-054): the install is in force, a later install is not refused as in
/// progress, and a later write is flushed as usual, with the flusher never failing.
// PROPOSED(D-054): the install runs in a task of its own.
#[test]
fn a_dropped_install_or_range_delete_still_runs_to_its_switch() {
    use ananke_storage::SpanSource;
    let mut sim = Sim::new(SimConfig::new(47));
    let node = sim.add_node();
    let (install_seq, delete_seq) = on_node_for(&mut sim, node, Duration::from_millis(50), |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            db.checkpoint_span(b"k005"..b"k012", Path::new("/stage/one"))
                .await
                .unwrap();
            fill(&db, 90..150, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let source = db.open_span_source(Path::new("/stage/one")).await.unwrap();
            let install = db.install_span(b("k005")..b("k012"), source);
            let install_seq = install.seq().expect("numbered");
            drop(install);
            env.clock().sleep(Duration::from_millis(5)).await;
            for k in 0..20u32 {
                let want = if (5..12).contains(&k) {
                    expected(k, 90, 20)
                } else {
                    expected(k, 150, 20)
                };
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    want,
                    "k{k:03} after the dropped install"
                );
            }
            let installed: Vec<(u64, u64)> = db.levels()[0]
                .iter()
                .filter(|t| t.first_key >= b("k005") && t.last_key < b("k012"))
                .map(|t| (t.first_seq, t.max_seq))
                .collect();
            assert!(
                !installed.is_empty() && installed.iter().all(|&s| s == (install_seq, install_seq)),
                "the installed tables are in service at the install's number: {installed:?}"
            );

            let removal = db.delete_range(b("k013")..b("k016"));
            let delete_seq = removal
                .seq()
                .expect("not refused as in progress: the dropped install finished");
            drop(removal);
            env.clock().sleep(Duration::from_millis(5)).await;
            for k in 13..16 {
                assert_eq!(db.get(format!("k{k:03}").as_bytes()).await.unwrap(), None);
            }
            // A third, awaited, is not refused either.
            db.install_span(b("k017")..b("k018"), SpanSource::empty())
                .await
                .unwrap();

            // A later write, and enough after it to fill the memtable: flushed.
            let later = db.put(b("k007"), b("after")).await.unwrap();
            for i in 0..20 {
                db.put(Bytes::from(format!("z{i:02}")), Bytes::from(vec![b'x'; 40]))
                    .await
                    .unwrap();
            }
            env.clock().sleep(Duration::from_millis(5)).await;
            assert!(
                db.manifest().flushed_seq >= later,
                "the write after the installs was flushed: {} < {later}",
                db.manifest().flushed_seq
            );
            assert_eq!(db.get(b"k007").await.unwrap(), Some(b("after")));
            (install_seq, delete_seq)
        })
    });
    let trace = sim.trace();
    let installed: Vec<u64> = trace
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::SpanInstalled { seq, .. } => Some(seq),
            _ => None,
        })
        .collect();
    assert!(
        installed.contains(&install_seq) && installed.contains(&delete_seq),
        "{installed:?}"
    );
    assert!(
        !trace
            .iter()
            .any(|r| matches!(r.event, TraceEvent::FlusherFailed { .. })),
        "the flusher never failed"
    );
}

/// An install whose switch of `CURRENT` fails after its manifest is written leaves
/// a manifest file under the next number and does not know whether `CURRENT` names
/// it (D-054). The engine quiesces, traced, so no flush writes under that number. Its owner
/// hears of it, and each later write gets the error (D-294). The install is a range delete with
/// an event of its caller's (D-167). It is not traced, since nobody knows whether the span is
/// gone, and neither is that of the delete that is refused after it.
///
/// The pair is `FlusherEndsAlone`, the engine before D-294: it tells nobody but the caller and
/// takes every later write, and none of them is flushed any more.
// PROPOSED(D-054): an error writing or switching to the install's manifest
// quiesces the engine.
#[test]
fn an_install_whose_switch_fails_quiesces_the_engine() {
    an_install_whose_switch_fails(Variant::Correct);
    an_install_whose_switch_fails(Variant::FlusherEndsAlone);
}

fn an_install_whose_switch_fails(variant: Variant) {
    use ananke_storage::{InstallRefused, SpanSource};
    let mut sim = Sim::new(SimConfig::new(53));
    let node = sim.add_node();
    on_node_for(&mut sim, node, Duration::from_millis(50), |env| {
        Box::pin(async move {
            let config = EngineConfig {
                variant,
                ..config(400)
            };
            let (db, _) = Engine::open(env.clone(), config).await.unwrap();
            let told = Arc::new(Mutex::new(Vec::new()));
            let tell = told.clone();
            db.on_failure(move |error| tell.lock().unwrap().push(error.to_string()));
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            // An install first, so every memtable is flushed and the next install
            // writes no manifest before its own.
            db.install_span(b("k000")..b("k001"), SpanSource::empty())
                .await
                .unwrap();
            let before = db.manifest().number;
            // CURRENT.tmp as a directory: the switch's open of it fails.
            env.fs()
                .create_dir_all(Path::new("/db/CURRENT.tmp"))
                .await
                .unwrap();
            let failed = db
                .delete_ranges_traced(vec![b("k005")..b("k009")], gone(5))
                .await;
            assert!(failed.is_err(), "{failed:?}");
            assert!(db.quiesced(), "the engine quiesced");
            assert_eq!(db.manifest().number, before, "nothing switched in memory");
            let manifests: Vec<u64> = env
                .fs()
                .read_dir(Path::new("/db"))
                .await
                .unwrap()
                .iter()
                .filter_map(|n| ananke_storage::manifest::manifest_of(n))
                .collect();
            assert!(
                manifests.contains(&(before + 1)),
                "the install's manifest file holds the next number: {manifests:?}"
            );
            // No flush runs, so none collides with that file.
            if variant == Variant::Correct {
                // D-294
                let error = failed.unwrap_err().to_string();
                assert_eq!(*told.lock().unwrap(), [error.as_str()]);
                let held = db.get(b"k007").await.unwrap();
                let later = db.put(b("k007"), b("after")).await.unwrap_err();
                assert_eq!(later.to_string(), error);
                assert_eq!(db.get(b"k007").await.unwrap(), held);
            } else {
                assert!(told.lock().unwrap().is_empty());
                let later = db.put(b("k007"), b("after")).await.unwrap();
                for i in 0..20 {
                    db.put(Bytes::from(format!("z{i:02}")), Bytes::from(vec![b'x'; 40]))
                        .await
                        .unwrap();
                }
                env.clock().sleep(Duration::from_millis(5)).await;
                assert!(db.manifest().flushed_seq < later);
                assert_eq!(db.get(b"k007").await.unwrap(), Some(b("after")));
            }
            let refusal = db
                .delete_ranges_traced(vec![b("k010")..b("k011")], gone(10))
                .await
                .err()
                .and_then(|e| InstallRefused::from_io(&e));
            assert_eq!(refusal, Some(InstallRefused::Quiesced));
        })
    });
    let trace = sim.trace();
    // D-167
    assert!(said_gone(&trace).is_empty(), "neither delete is in force");
    assert!(trace.iter().any(|r| matches!(
        r.event,
        TraceEvent::EngineQuiesced { reason, .. } if reason.contains("install")
    )));
    assert!(
        !trace
            .iter()
            .any(|r| matches!(r.event, TraceEvent::FlusherFailed { .. }))
    );
}

/// An install whose deletion of the tables it took out fails after its switch is
/// in force, and resolves as made (D-054): the error is traced, the span reads as
/// installed, and a reopen removes the leftovers and reads the same. The install is a range
/// delete with an event of its caller's (D-167), which is traced once, right after the switch
/// and so before the error.
// PROPOSED(D-054): an error after the switch does not undo the install.
#[test]
fn an_install_whose_cleanup_fails_after_the_switch_resolves_as_made() {
    let mut sim = Sim::new(SimConfig::new(59));
    let node = sim.add_node();
    let want = on_node_for(&mut sim, node, Duration::from_millis(50), |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            // A table holding only keys of the span, then the rest.
            for k in 5..9 {
                db.put(
                    Bytes::from(format!("k{k:03}")),
                    Bytes::from(vec![b'v'; 100]),
                )
                .await
                .unwrap();
            }
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let inside = db.levels()[0]
                .iter()
                .find(|t| t.first_key >= b("k005") && t.last_key < b("k009"))
                .map(|t| t.number)
                .expect("a table holds only the span's keys");
            // Gone before the install deletes it: its deletion fails.
            env.fs()
                .remove_file(&ananke_storage::manifest::sst_path(
                    Path::new("/db"),
                    inside,
                ))
                .await
                .unwrap();
            let done = db
                .delete_ranges_traced(vec![b("k005")..b("k009")], gone(5))
                .await
                .unwrap();
            assert!(done.removed >= 1);
            assert!(
                db.levels().iter().flatten().all(|t| t.number != inside),
                "the table is out of service"
            );
            let mut want = Vec::new();
            for k in 0..20u32 {
                let expect = if (5..9).contains(&k) {
                    None
                } else {
                    expected(k, 90, 20)
                };
                assert_eq!(
                    db.get(format!("k{k:03}").as_bytes()).await.unwrap(),
                    expect,
                    "k{k:03}"
                );
                want.push(expect);
            }
            want
        })
    });
    let trace = sim.trace();
    let failed = trace
        .iter()
        .position(|r| matches!(&r.event, TraceEvent::InstallCleanupFailed { .. }))
        .expect("the error is traced");
    // D-167
    let said = said_gone(&trace);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(at_its_switch(&trace, said[0]) && said[0] < failed);
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            let mut got = Vec::new();
            for k in 0..20 {
                got.push(db.get(format!("k{k:03}").as_bytes()).await.unwrap());
            }
            got
        })
    });
    assert_eq!(reopened, want);
}

/// The event that these tests have a range delete trace: a caller's word that the span whose
/// first key has this number is gone.
// D-167
fn gone(span: u64) -> TraceEvent {
    TraceEvent::RangeRemoved {
        range: span,
        generation: 1,
        incarnation: 1,
        cause: RangeRemovedCause::Collected,
        kept: None,
    }
}

/// Where the trace says [`gone`], of any span.
// D-167
fn said_gone(trace: &[TraceRecord]) -> Vec<usize> {
    (0..trace.len())
        .filter(|&at| matches!(trace[at].event, TraceEvent::RangeRemoved { .. }))
        .collect()
}

/// Whether the record at `said` stands right after the `CurrentSwitched` of a range delete, at
/// its instant.
// D-167
fn at_its_switch(trace: &[TraceRecord], said: usize) -> bool {
    let switch = &trace[said - 1];
    let TraceEvent::CurrentSwitched { manifest } = switch.event else {
        return false;
    };
    let deletes = |r: &TraceRecord| {
        matches!(&r.event, TraceEvent::SpanInstalled { manifest: of, added, repair: None, .. }
            if *of == manifest && added.is_empty())
    };
    switch.at == trace[said].at && trace[..said].iter().any(deletes)
}

/// A range delete says that its span is gone when that is so, and not when it resolves
/// (D-167). Each operation of this disk takes a tenth of a millisecond, so the deletion of the
/// tables and of the log segments that the switch let go takes a while. The node crashes in
/// it, before the caller has its answer. The caller's event is in the trace by then, once, at
/// the switch, and the span is gone at the next open.
// D-167
#[test]
fn a_range_delete_traces_its_callers_event_at_its_switch() {
    let mut sim_config = SimConfig::new(67);
    sim_config.fs.latency_min = Duration::from_micros(100);
    sim_config.fs.latency_max = Duration::from_micros(100);
    let mut sim = Sim::new(sim_config);
    let node = sim.add_node();
    let resolved: Out<()> = Arc::default();
    let env = sim.env(node);
    env.clone().spawn("test", {
        let resolved = resolved.clone();
        async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            fill(&db, 0..90, 20).await;
            db.delete_ranges_traced(vec![b("k005")..b("k009")], gone(5))
                .await
                .unwrap();
            *resolved.lock().unwrap() = Some(());
        }
    });
    let mut read = 0;
    loop {
        sim.run_for(Duration::from_micros(10));
        assert!(resolved.lock().unwrap().is_none(), "it resolved first");
        let fresh = sim.trace_from(read);
        if !said_gone(&fresh).is_empty() {
            break;
        }
        read += fresh.len();
    }
    sim.crash(node);
    sim.restart(node);
    let trace = sim.trace();
    let said = said_gone(&trace);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(at_its_switch(&trace, said[0]));
    let read = on_node_for(&mut sim, node, Duration::from_millis(100), |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            read_all(&db).await
        })
    });
    let want: Vec<Option<Bytes>> = (0..20)
        .map(|k| match k {
            5..9 => None,
            _ => expected(k, 90, 20),
        })
        .collect();
    assert_eq!(read, want);
}

/// An install whose task is dropped before it has an outcome, here with its node at
/// a crash, resolves its caller's future with an error instead of leaving it
/// pending for good (D-054).
// PROPOSED(D-054): the caller always learns how the install ended.
#[test]
fn an_install_whose_task_ends_without_an_outcome_resolves_with_an_error() {
    use ananke_storage::SpanInstall;
    use std::task::{Context, Poll, Waker};
    // Every file operation takes a tenth of a millisecond, so the install is still
    // at work when the node crashes.
    let mut sim_config = SimConfig::new(61);
    sim_config.fs.latency_min = Duration::from_micros(100);
    sim_config.fs.latency_max = Duration::from_micros(100);
    let mut sim = Sim::new(sim_config);
    let node = sim.add_node();
    let stash: Arc<Mutex<Option<SpanInstall>>> = Arc::default();
    let out = stash.clone();
    let env = sim.env(node);
    env.clone().spawn("test", async move {
        let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
        fill(&db, 0..40, 20).await;
        *out.lock().unwrap() = Some(db.delete_range(b("k005")..b("k009")));
        env.clock().sleep(Duration::from_secs(60)).await;
        drop(db);
    });
    while stash.lock().unwrap().is_none() {
        sim.run_for(Duration::from_micros(10));
    }
    let mut install = stash.lock().unwrap().take().expect("numbered");
    assert!(install.seq().is_some());
    let mut cx = Context::from_waker(Waker::noop());
    assert!(
        std::pin::Pin::new(&mut install).poll(&mut cx).is_pending(),
        "the install had not finished when its node crashed"
    );
    sim.crash(node);
    match std::pin::Pin::new(&mut install).poll(&mut cx) {
        Poll::Ready(Err(error)) => assert!(
            error.to_string().contains("ended without an outcome"),
            "{error}"
        ),
        other => panic!("the install resolved {other:?}"),
    }
}

/// The keys `k000` to `k019` as the engine reads them.
async fn read_all(db: &Engine<SimEnv>) -> Vec<Option<Bytes>> {
    let mut got = Vec::new();
    for k in 0..20 {
        got.push(db.get(format!("k{k:03}").as_bytes()).await.unwrap());
    }
    got
}

/// A range lives in two spans (D-066), and its install is one step over both
/// (D-068): a checkpoint of two spans holds each at the one version it names; the
/// install over both takes every key of each out and puts the checkpoint's in, and
/// carries the receiver's repair — a put over an installed key, a delete of one, a
/// put of a key the source lacks — as a table of its own at the record after the
/// install's, all in one manifest switch. Every key outside the spans stays as it
/// was, a write after the install is read over the repair, and a reopen sees the
/// same.
// PROPOSED(D-068): several spans and the receiver's repair, in one manifest switch.
#[test]
fn an_install_of_two_spans_carries_its_repair_in_one_switch() {
    let mut sim = Sim::new(SimConfig::new(53));
    let node = sim.add_node();
    let expected_after = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let spans = [b("k002")..b("k005"), b("k010")..b("k014")];
            let info = db
                .checkpoint_spans(
                    &[
                        &spans[0].start[..]..&spans[0].end[..],
                        &spans[1].start[..]..&spans[1].end[..],
                    ],
                    Path::new("/stage/two"),
                )
                .await
                .unwrap();
            assert_eq!(info.version, 90, "both spans at the one version");
            let at_checkpoint: Vec<Option<Bytes>> = (0..20).map(|k| expected(k, 90, 20)).collect();
            fill(&db, 90..150, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let source = db.open_span_source(Path::new("/stage/two")).await.unwrap();
            let in_spans = |k: usize| (2..5).contains(&k) || (10..14).contains(&k);
            let live_in_spans = (0..20)
                .filter(|&k| in_spans(k) && at_checkpoint[k].is_some())
                .count();
            // The repair: a put over a key the source holds, a delete of another,
            // and a put of a key it may not hold.
            let mut repair = ananke_storage::WriteBatch::new();
            repair.put(b("k003"), b("term"));
            repair.delete(b("k011"));
            repair.put(b("k013"), b("stale"));
            repair.put(b("k013"), b("tail"));
            let install = db.install_spans(spans.to_vec(), source, repair);
            assert_eq!(install.seq(), Some(151), "numbered above every write taken");
            assert_eq!(install.repair_seq(), Some(152), "the repair's is the next");
            let done = install.await.unwrap();
            assert_eq!((done.seq, done.repair_seq), (151, Some(152)));
            assert_eq!(done.keys, live_in_spans as u64);
            let mut want: Vec<Option<Bytes>> = (0..20)
                .map(|k| {
                    if in_spans(k as usize) {
                        at_checkpoint[k as usize].clone()
                    } else {
                        expected(k, 150, 20)
                    }
                })
                .collect();
            want[3] = Some(b("term"));
            want[11] = None;
            want[13] = Some(b("tail"));
            assert_eq!(read_all(&db).await, want, "after the install");
            // The repair is a table of its own at level 0, carrying its number and
            // no other; the installed tables carry the install's.
            let level_0 = db.levels()[0].clone();
            let repair_tables: Vec<_> = level_0.iter().filter(|t| t.max_seq == 152).collect();
            assert_eq!(repair_tables.len(), 1, "{level_0:?}");
            let table = repair_tables[0];
            assert_eq!(
                (
                    table.first_seq,
                    table.entries,
                    &table.first_key,
                    &table.last_key
                ),
                (152, 3, &b("k003"), &b("k013"))
            );
            assert!(
                level_0
                    .iter()
                    .filter(|t| t.max_seq == 151)
                    .all(|t| t.first_seq == 151),
                "{level_0:?}"
            );
            // A write to a span after the install is read over the repair.
            let seq = db.put(b("k011"), b("after")).await.unwrap();
            assert!(seq > 152);
            want[11] = Some(b("after"));
            assert_eq!(db.get(b"k011").await.unwrap(), Some(b("after")));
            want
        })
    });
    let trace = sim.trace();
    let installed = trace
        .iter()
        .position(|r| matches!(r.event, TraceEvent::SpanInstalled { .. }))
        .expect("the install is traced");
    let manifest = match &trace[installed].event {
        TraceEvent::SpanInstalled {
            manifest,
            spans,
            seq,
            repair,
            ..
        } => {
            assert_eq!(*seq, 151);
            assert_eq!(spans, &vec![(b("k002"), b("k005")), (b("k010"), b("k014"))]);
            let (repair_seq, _, first, last) = repair.as_ref().expect("the repair is traced");
            assert_eq!((*repair_seq, first, last), (152, &b("k003"), &b("k013")));
            *manifest
        }
        _ => unreachable!(),
    };
    // One switch after the replacement is written, to the manifest the install
    // named, and no other before the next flush.
    let switches: Vec<u64> = trace[installed..]
        .iter()
        .take_while(|r| {
            !matches!(
                r.event,
                TraceEvent::WalSegmentOpened { .. } | TraceEvent::MemtableRotated { .. }
            )
        })
        .filter_map(|r| match r.event {
            TraceEvent::CurrentSwitched { manifest } => Some(manifest),
            _ => None,
        })
        .collect();
    assert_eq!(switches, [manifest], "one switch");
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            read_all(&db).await
        })
    });
    assert_eq!(
        reopened, expected_after,
        "a reopen sees the install and its repair"
    );
}

/// Two adjacent spans, the first ending where the second begins, are one install
/// (D-068), and the key at the boundary is the second's. The repair deletes the
/// first span's first key, puts at the shared boundary and at each span's last key,
/// and puts a key then deletes it. Every key and a scan across both spans read
/// right after the install, after a compaction takes the repair's table and the
/// installed ones into level 1, and after a reopen.
// PROPOSED(D-068): a set of spans is sorted and disjoint; adjacent spans are allowed.
#[test]
fn an_install_of_two_adjacent_spans_reads_right_at_their_boundary() {
    use ananke_storage::WriteBatch;
    // Every key of k000 to k019 and a scan of them, which covers both spans and
    // the keys on either side.
    async fn reads(db: &Engine<SimEnv>) -> (Vec<Option<Bytes>>, Vec<(Bytes, Bytes)>) {
        let snapshot = db.snapshot();
        let scanned = db
            .scan(&b"k000"[..]..&b"k020"[..], &snapshot)
            .await
            .unwrap();
        (read_all(db).await, scanned)
    }
    let mut sim = Sim::new(SimConfig::new(67));
    let node = sim.add_node();
    let (want, after_install, after_compaction) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..90, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let spans = [b("k004")..b("k008"), b("k008")..b("k012")];
            let info = db
                .checkpoint_spans(
                    &[b"k004"..b"k008", b"k008"..b"k012"],
                    Path::new("/stage/adjacent"),
                )
                .await
                .unwrap();
            assert_eq!(info.version, 90);
            fill(&db, 90..150, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let source = db
                .open_span_source(Path::new("/stage/adjacent"))
                .await
                .unwrap();
            let mut repair = WriteBatch::new();
            repair.delete(b("k004"));
            repair.put(b("k008"), b("boundary"));
            repair.put(b("k007"), b("first-last"));
            repair.put(b("k011"), b("second-last"));
            repair.put(b("k006"), b("brief"));
            repair.delete(b("k006"));
            let done = db
                .install_spans(spans.to_vec(), source, repair)
                .await
                .unwrap();
            assert_eq!(done.repair_seq, Some(done.seq + 1));
            let mut want: Vec<Option<Bytes>> = (0..20)
                .map(|k| {
                    if (4..12).contains(&k) {
                        expected(k, 90, 20)
                    } else {
                        expected(k, 150, 20)
                    }
                })
                .collect();
            want[4] = None;
            want[6] = None;
            want[7] = Some(b("first-last"));
            want[8] = Some(b("boundary"));
            want[11] = Some(b("second-last"));
            let after_install = reads(&db).await;
            // The repair's table goes into level 1 with the installed tables.
            let repair_table = db.levels()[0]
                .iter()
                .find(|t| t.max_seq == done.seq + 1)
                .map(|t| t.number)
                .expect("the repair's table is at level 0");
            let mut rounds = Vec::new();
            while let Some(round) = db.compact_once().await.unwrap() {
                rounds.push(round);
            }
            assert!(
                rounds
                    .iter()
                    .any(|r| r.level == 0 && r.inputs.contains(&repair_table)),
                "no round took the repair's table {repair_table} into level 1: {rounds:?}"
            );
            assert!(db.levels()[0].is_empty(), "{:?}", db.levels());
            (want, after_install, reads(&db).await)
        })
    });
    let scanned: Vec<(Bytes, Bytes)> = want
        .iter()
        .enumerate()
        .filter_map(|(k, v)| v.clone().map(|v| (Bytes::from(format!("k{k:03}")), v)))
        .collect();
    let want = (want, scanned);
    assert_eq!(after_install, want, "after the install");
    assert_eq!(after_compaction, want, "after a compaction to level 1");
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            reads(&db).await
        })
    });
    assert_eq!(reopened, want, "after a reopen");
}

/// An install over a set of spans is refused, and the store left as it was, when
/// the set is empty or a span in it holds no key, when two spans overlap or are out
/// of order, when the repair writes outside every span, a span's own end among the
/// keys outside it, and when the source holds a key outside every span: by a
/// table's end before it is numbered, or key by key when a table's two ends lie in
/// two spans and a key lies between. A checkpoint of spans out of order is refused
/// too (D-068).
// PROPOSED(D-068): the refusals of an install over several spans.
#[test]
fn an_install_of_several_spans_is_refused_when_it_cannot_be_made() {
    use ananke_storage::{InstallRefused, SpanSource, WriteBatch};
    let mut sim = Sim::new(SimConfig::new(59));
    let node = sim.add_node();
    on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..40, 20).await;
            let before = read_all(&db).await;
            let refusal = |e: std::io::Error| InstallRefused::from_io(&e);
            let refused_at_once = |install: ananke_storage::SpanInstall| {
                assert_eq!(install.seq(), None);
                assert_eq!(install.repair_seq(), None);
                install
            };
            let none = refused_at_once(db.install_spans(
                Vec::new(),
                SpanSource::empty(),
                WriteBatch::new(),
            ));
            assert_eq!(
                none.await.err().and_then(refusal),
                Some(InstallRefused::EmptySpan)
            );
            let hollow = refused_at_once(db.install_spans(
                vec![b("k001")..b("k002"), b("k005")..b("k005")],
                SpanSource::empty(),
                WriteBatch::new(),
            ));
            assert_eq!(
                hollow.await.err().and_then(refusal),
                Some(InstallRefused::EmptySpan)
            );
            let overlapping =
                refused_at_once(db.delete_ranges(vec![b("k001")..b("k006"), b("k004")..b("k008")]));
            assert_eq!(
                overlapping.await.err().and_then(refusal),
                Some(InstallRefused::SpansOverlap {
                    end: b("k006"),
                    start: b("k004")
                })
            );
            let unsorted = refused_at_once(db.install_spans(
                vec![b("k010")..b("k012"), b("k001")..b("k003")],
                SpanSource::empty(),
                WriteBatch::new(),
            ));
            assert_eq!(
                unsorted.await.err().and_then(refusal),
                Some(InstallRefused::SpansOverlap {
                    end: b("k012"),
                    start: b("k001")
                })
            );
            let mut repair = WriteBatch::new();
            repair.put(b("k002"), b("inside"));
            repair.delete(b("k007"));
            let stray = refused_at_once(db.install_spans(
                vec![b("k001")..b("k003"), b("k010")..b("k012")],
                SpanSource::empty(),
                repair,
            ));
            assert_eq!(
                stray.await.err().and_then(refusal),
                Some(InstallRefused::RepairOutsideSpan { key: b("k007") })
            );
            // A span's end is not in it: a repair write exactly at the end of either
            // span is outside, though every other write of the repair is at a span's
            // first or last key.
            for end in ["k003", "k012"] {
                let mut repair = WriteBatch::new();
                repair.put(b("k001"), b("first"));
                repair.put(b("k002"), b("last"));
                repair.put(b("k011"), b("last"));
                repair.put(b(end), b("end"));
                let at_the_end = refused_at_once(db.install_spans(
                    vec![b("k001")..b("k003"), b("k010")..b("k012")],
                    SpanSource::empty(),
                    repair,
                ));
                assert_eq!(
                    at_the_end.await.err().and_then(refusal),
                    Some(InstallRefused::RepairOutsideSpan { key: b(end) }),
                    "a repair write at {end}, a span's end"
                );
            }
            let checkpoint_out_of_order = db
                .checkpoint_spans(
                    &[b"k005"..b"k010", b"k000"..b"k003"],
                    Path::new("/stage/bad"),
                )
                .await;
            assert!(matches!(
                checkpoint_out_of_order.err().and_then(refusal),
                Some(InstallRefused::SpansOverlap { .. })
            ));
            // One table, k000 to k008 (k009's last write is a delete).
            db.checkpoint_spans(
                &[b"k000"..b"k003", b"k005"..b"k010"],
                Path::new("/stage/two"),
            )
            .await
            .unwrap();
            let source = db.open_span_source(Path::new("/stage/two")).await.unwrap();
            assert_eq!(source.tables(), 1);
            assert_eq!(source.key_range(), Some((b("k000"), b("k008"))));
            let past_the_end = refused_at_once(db.install_spans(
                vec![b("k000")..b("k003"), b("k005")..b("k008")],
                source,
                WriteBatch::new(),
            ));
            assert!(matches!(
                past_the_end.await.err().and_then(refusal),
                Some(InstallRefused::OutsideSpan { .. })
            ));
            // Both ends inside, k002 between the spans: numbered, then refused as
            // the installed tables are written.
            let source = db.open_span_source(Path::new("/stage/two")).await.unwrap();
            let between = db.install_spans(
                vec![b("k000")..b("k002"), b("k005")..b("k010")],
                source,
                WriteBatch::new(),
            );
            assert!(between.seq().is_some());
            assert_eq!(
                between.await.err().and_then(refusal),
                Some(InstallRefused::OutsideSpan {
                    first: b("k002"),
                    last: b("k002")
                })
            );
            assert_eq!(
                read_all(&db).await,
                before,
                "every refusal left the store as it was"
            );
            // And the next install is not refused as in progress.
            db.delete_ranges(vec![b("k000")..b("k001"), b("k019")..b("k020")])
                .await
                .unwrap();
            assert_eq!(db.get(b"k000").await.unwrap(), None);
        })
    });
}

/// The range delete over several spans (D-068): an install of nothing over the set,
/// so every span's keys go with one manifest switch and no tombstone and no repair
/// is written, every key outside them stays, a write to a span after the delete
/// survives it, and a reopen sees the same.
// PROPOSED(D-068): the range delete over several spans, in one manifest switch.
#[test]
fn a_range_delete_of_two_spans_takes_them_out_in_one_switch() {
    let mut sim = Sim::new(SimConfig::new(61));
    let node = sim.add_node();
    let want = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(400)).await.unwrap();
            fill(&db, 0..150, 20).await;
            env.clock().sleep(Duration::from_millis(1)).await;
            let removal = db.delete_ranges(vec![b("k002")..b("k005"), b("k010")..b("k014")]);
            let seq = removal.seq().expect("numbered");
            assert_eq!(removal.repair_seq(), None, "a delete carries no repair");
            let done = removal.await.unwrap();
            assert_eq!(
                (done.seq, done.repair_seq, done.added, done.keys),
                (seq, None, 0, 0)
            );
            db.put(b("k011"), b("after")).await.unwrap();
            let want: Vec<Option<Bytes>> = (0..20u32)
                .map(|k| {
                    if (2..5).contains(&k) || (10..14).contains(&k) {
                        (k == 11).then(|| b("after"))
                    } else {
                        expected(k, 150, 20)
                    }
                })
                .collect();
            assert_eq!(read_all(&db).await, want);
            want
        })
    });
    let trace = sim.trace();
    let installed = trace
        .iter()
        .position(|r| matches!(r.event, TraceEvent::SpanInstalled { .. }))
        .expect("the delete is traced");
    let manifest = match &trace[installed].event {
        TraceEvent::SpanInstalled {
            manifest,
            spans,
            added,
            repair,
            ..
        } => {
            assert_eq!(spans.len(), 2);
            assert!(added.is_empty() && repair.is_none());
            *manifest
        }
        _ => unreachable!(),
    };
    let switches: Vec<u64> = trace[installed..]
        .iter()
        .take_while(|r| {
            !matches!(
                r.event,
                TraceEvent::WalSegmentOpened { .. } | TraceEvent::MemtableRotated { .. }
            )
        })
        .filter_map(|r| match r.event {
            TraceEvent::CurrentSwitched { manifest } => Some(manifest),
            _ => None,
        })
        .collect();
    assert_eq!(switches, [manifest], "one switch");
    let reopened = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, config(400)).await.unwrap();
            read_all(&db).await
        })
    });
    assert_eq!(reopened, want);
}

// D-233: a table is compared with its entry in the manifest. The sweeps' faults were not seen
// to put an intact table in the place of another, so these tests do it by hand.

const FIRST_KEY: &str = "first key differs from the manifest";

/// Puts `bytes` in the place of whatever the file at `path` holds.
async fn replace_file(env: &SimEnv, path: &Path, bytes: Bytes) {
    let options = OpenOptions::new().write(true).create(true).truncate(true);
    let file = env.fs().open(path, options).await.unwrap();
    file.write_at(0, bytes).await.unwrap();
    file.sync().await.unwrap();
}

async fn whole_file(env: &SimEnv, path: &Path) -> Bytes {
    let file = env.fs().open(path, OpenOptions::new().read(true)).await;
    file.unwrap().read_at(0, 1 << 20).await.unwrap()
}

/// Opens the store in `/db` with `variant` and leaves the disk as it is. Returns the tables
/// that the open dropped, each with the reason that the trace gives, whether the recovery
/// says that writes were lost, and what the engine then answers for `key`.
fn opened(
    sim: &mut Sim,
    node: ananke_env::NodeId,
    variant: Variant,
    key: &'static str,
) -> (Vec<(u64, &'static str)>, bool, Option<Bytes>) {
    let from = sim.trace().len();
    let (dropped, lost, answer) = on_node(sim, node, move |env| {
        Box::pin(async move {
            let config = EngineConfig {
                variant,
                quiesce_on_loss: true,
                ..config(200)
            };
            let (db, recovery) = Engine::open(env, config).await.unwrap();
            let dropped: Vec<u64> = recovery.dropped.iter().map(|t| t.number).collect();
            let answer = db.get(key.as_bytes()).await.unwrap();
            (dropped, recovery.lost_writes(), answer)
        })
    });
    let said: Vec<(u64, &'static str)> = sim.trace()[from..]
        .iter()
        .filter_map(|r| match &r.event {
            TraceEvent::SstDropped { number, reason, .. } => Some((*number, *reason)),
            _ => None,
        })
        .collect();
    let numbers: Vec<u64> = said.iter().map(|(number, _)| *number).collect();
    assert_eq!(numbers, dropped, "the trace and the recovery name the same");
    (said, lost, answer)
}

/// A store of two tables at level 0 whose files have each other's names. Table 1 has `a`
/// and an old value of `k`, table 2 has `b` and the value that replaced it.
fn two_tables_with_their_names_exchanged() -> (Sim, ananke_env::NodeId) {
    let mut sim = Sim::new(SimConfig::new(383));
    let node = sim.add_node();
    on_node_for(&mut sim, node, Duration::from_millis(50), |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), config(200)).await.unwrap();
            for (key, fill) in [("a", b'1'), ("k", b'1'), ("b", b'2'), ("k", b'2')] {
                let value = Bytes::from(vec![fill; 60]);
                db.put(b(key), value).await.unwrap();
            }
            env.clock().sleep(Duration::from_millis(5)).await;
            let listed: Vec<(u64, u64, u64)> = db
                .manifest()
                .ssts
                .iter()
                .map(|t| (t.number, t.first_seq, t.max_seq))
                .collect();
            assert_eq!(listed, vec![(1, 1, 2), (2, 3, 4)], "a table for two writes");
            drop(db);
            env.clock().sleep(Duration::from_millis(5)).await;
            let (dir, aside) = (Path::new("/db"), Path::new("/db/aside"));
            let (one, two) = (sst_path(dir, 1), sst_path(dir, 2));
            let fs = env.fs();
            fs.rename(&one, aside).await.unwrap();
            fs.rename(&two, &one).await.unwrap();
            fs.rename(aside, &two).await.unwrap();
            fs.sync_dir(dir).await.unwrap();
        })
    });
    (sim, node)
}

/// Two intact tables under each other's names (#383). Each passes every check of its own,
/// and neither is the one that the manifest lists. The open names both and calls it a loss.
/// Without the comparison the store opens as whole and answers with the value that a later
/// acknowledged write had replaced.
#[test]
fn two_tables_under_each_others_names_are_dropped() {
    let (mut sim, node) = two_tables_with_their_names_exchanged();
    assert_eq!(
        opened(&mut sim, node, Variant::Correct, "k"),
        (vec![(1, FIRST_KEY), (2, FIRST_KEY)], true, None)
    );
    let old = Bytes::from(vec![b'1'; 60]);
    assert_eq!(
        opened(&mut sim, node, Variant::OpenIgnoresEntry, "k"),
        (vec![], false, Some(old)),
        "the variant takes both for the tables listed"
    );
}

/// One intact table for each field of the entry, which differs from the entry in that field
/// alone: the open drops it and names the field. The table that the engine wrote is taken
/// when it is written again byte for byte, so nothing but the difference is refused.
#[test]
fn a_table_that_differs_from_its_entry_in_one_field_is_dropped_for_that_field() {
    type Writes = Vec<(&'static str, u64, usize)>;
    let listed = [("b", 1, 40), ("d", 2, 40), ("f", 3, 40)];
    let table = |writes: &[(&str, u64, usize)]| {
        let mut writer = SstWriter::new();
        for &(key, seq, len) in writes {
            let value = Value::Live(Bytes::from(vec![b'v'; len]));
            writer.add(key.as_bytes(), seq, &value);
        }
        writer.finish()
    };
    // An entry of a block is its header of 8 bytes, the internal key of 11 and the value, so
    // the first value takes up the room of a write that is left out.
    let one_write = 8 + 11 + 40;
    let cases: [(Writes, Option<&'static str>); 8] = [
        (listed.to_vec(), None),
        (
            vec![("b", 1, 40), ("d", 2, 40 + BLOCK_BYTES), ("f", 3, 40)],
            Some("size differs from the manifest"),
        ),
        (
            vec![("b", 1, 40 + one_write), ("f", 3, 40)],
            Some("number of writes differs from the manifest"),
        ),
        (
            vec![("a", 1, 40), ("d", 2, 40), ("f", 3, 40)],
            Some(FIRST_KEY),
        ),
        (
            vec![("b", 1, 40), ("d", 2, 40), ("g", 3, 40)],
            Some("last key differs from the manifest"),
        ),
        (
            vec![("b", 2, 40), ("d", 2, 40), ("f", 3, 40)],
            Some("lowest sequence number differs from the manifest"),
        ),
        (
            vec![("b", 1, 40), ("d", 2, 40), ("f", 4, 40)],
            Some("highest sequence number differs from the manifest"),
        ),
        (
            vec![("b", 11, 40), ("d", 12, 40), ("f", 13, 40)],
            Some("lowest sequence number differs from the manifest"),
        ),
    ];
    for (writes, reason) in cases {
        let mut sim = Sim::new(SimConfig::new(383));
        let node = sim.add_node();
        let (engines, other) = (table(&listed), table(&writes));
        on_node_for(&mut sim, node, Duration::from_millis(50), |env| {
            Box::pin(async move {
                let (db, _) = Engine::open(env.clone(), config(200)).await.unwrap();
                for key in ["b", "d", "f"] {
                    let value = Bytes::from(vec![b'v'; 40]);
                    db.put(b(key), value).await.unwrap();
                }
                env.clock().sleep(Duration::from_millis(5)).await;
                drop(db);
                env.clock().sleep(Duration::from_millis(5)).await;
                let path = sst_path(Path::new("/db"), 1);
                assert_eq!(whole_file(&env, &path).await, engines);
                replace_file(&env, &path, other).await;
            })
        });
        let dropped: Vec<(u64, &str)> = reason.iter().map(|&reason| (1, reason)).collect();
        let value = Bytes::from(vec![b'v'; 40]);
        assert_eq!(
            opened(&mut sim, node, Variant::Correct, "f"),
            (dropped, reason.is_some(), reason.is_none().then_some(value)),
            "{writes:?}"
        );
        let (dropped, lost, _) = opened(&mut sim, node, Variant::OpenIgnoresEntry, "f");
        assert_eq!((dropped, lost), (vec![], false), "the variant: {writes:?}");
    }
}

/// A span's checkpoint that has the table of an earlier checkpoint in the place of its own,
/// which is how files of two snapshots end in one directory (#381). The engine refuses it
/// as a source and names the table. Without the comparison it installs, and the value that
/// a later acknowledged write had put there is gone.
#[test]
fn a_source_with_an_earlier_checkpoints_table_is_refused() {
    let installed = |variant: Variant| {
        let mut sim = Sim::new(SimConfig::new(383));
        let node = sim.add_node();
        on_node_for(&mut sim, node, Duration::from_millis(50), move |env| {
            Box::pin(async move {
                let config = EngineConfig {
                    variant,
                    ..config(1 << 20)
                };
                let (db, _) = Engine::open(env.clone(), config).await.unwrap();
                let span = b("a")..b("z");
                let (one, two) = (Path::new("/stage/one"), Path::new("/stage/two"));
                db.put(b("a"), b("1")).await.unwrap();
                db.put(b("k"), b("old")).await.unwrap();
                db.checkpoint_span(b"a"..b"z", one).await.unwrap();
                db.put(b("k"), b("new")).await.unwrap();
                db.checkpoint_span(b"a"..b"z", two).await.unwrap();
                let earlier = whole_file(&env, &sst_path(one, 1)).await;
                replace_file(&env, &sst_path(two, 1), earlier).await;
                match db.open_span_source(two).await {
                    Ok(source) => {
                        db.install_span(span, source).await.unwrap();
                        Ok(db.get(b"k").await.unwrap())
                    }
                    Err(error) => Err(engine::InstallRefused::from_io(&error).unwrap()),
                }
            })
        })
    };
    let refused = "/stage/two's table 1 is missing, damaged or not the one its manifest describes";
    assert_eq!(
        installed(Variant::Correct),
        Err(engine::InstallRefused::SourceDamaged(refused.into()))
    );
    assert_eq!(installed(Variant::OpenIgnoresEntry), Ok(Some(b("old"))));
}

/// A fallback takes the newest older manifest whose every table is there (D-022). One whose
/// table is intact and is not the one it lists is passed over like one with a damaged table.
#[test]
fn a_fallback_passes_over_a_manifest_whose_table_is_not_the_one_listed() {
    let fell_back = |variant: Variant| {
        let (mut sim, node) = two_tables_with_their_names_exchanged();
        on_node_for(&mut sim, node, Duration::from_millis(50), move |env| {
            Box::pin(async move {
                replace_file(&env, &current_path(Path::new("/db")), b("not a name")).await;
                let config = EngineConfig {
                    variant,
                    allow_manifest_fallback: true,
                    allow_head_gap: true,
                    ..config(200)
                };
                let (_db, recovery) = Engine::open(env, config).await.unwrap();
                (recovery.manifest, recovery.rejected)
            })
        })
    };
    let damaged = Rejected::TableDamaged(1);
    assert_eq!(
        fell_back(Variant::Correct),
        (1, vec![(3, damaged.clone()), (2, damaged)]),
        "the first manifest lists no table"
    );
    assert_eq!(fell_back(Variant::OpenIgnoresEntry), (3, vec![]));
}

/// A store whose first open is cut short, at whatever step and by a loss of power or by a kill, is
/// one that was never open: the next open begins it again, and what is acknowledged then is there
/// after another loss of power. Where the first process had come so far that it acknowledged a
/// write, that write is there.
// D-275
#[test]
fn a_first_open_that_is_cut_short_begins_again() {
    let ms = Duration::from_millis(1);
    let write = |key: &'static str, out: &Out<()>| {
        let out = out.clone();
        move |env: SimEnv| async move {
            let (db, _) = Engine::open(env, config(4096)).await.unwrap();
            db.put(b(key), b("v")).await.unwrap();
            *out.lock().unwrap() = Some(());
            // The process stays, and its store with it.
            std::future::pending::<()>().await;
            drop(db);
        }
    };
    let mut without_current = [0, 0];
    for (seed, power) in (0..16).flat_map(|seed| [(seed, true), (seed, false)]) {
        for steps in 1.. {
            let mut sim = Sim::new(SimConfig::new(seed));
            let node = sim.add_node();
            sim.set_disk_delay(node, ms, ms);
            let first = Out::<()>::default();
            let env = sim.env(node);
            env.clone().spawn("first", write("first", &first)(env));
            sim.run_steps(steps);
            let acknowledged = first.lock().unwrap().is_some();
            if power {
                sim.crash(node);
                let names = sim.durable_names(node, Path::new("/db"));
                let has = |name: &str| names.iter().any(|n| n == Path::new(name));
                let manifest = manifest::manifest_path(Path::new(""), 1);
                if has(manifest.to_str().unwrap()) && !has("CURRENT") {
                    let bytes = sim.durable_contents(node, &Path::new("/db").join(manifest));
                    let whole = Manifest::decode(&bytes.unwrap()).is_ok();
                    without_current[usize::from(whole)] += 1;
                }
            } else {
                sim.kill(node);
            }
            sim.restart(node);
            let second = Out::<()>::default();
            let env = sim.env(node);
            env.clone().spawn("second", write("second", &second)(env));
            sim.run_for(200 * ms);
            assert!(
                second.lock().unwrap().is_some(),
                "seed {seed}, power lost: {power}, {steps} steps: the second open or its write"
            );
            sim.crash(node);
            sim.restart(node);
            let there = on_node_for(&mut sim, node, 200 * ms, |env| {
                Box::pin(async move {
                    let (db, _) = Engine::open(env, config(4096)).await.unwrap();
                    let first = db.get(b"first").await.unwrap().is_some();
                    (first, db.get(b"second").await.unwrap().is_some())
                })
            });
            assert!(
                there.1 && (there.0 || !acknowledged),
                "seed {seed}, power lost: {power}, {steps} steps: {there:?} of {acknowledged}"
            );
            if acknowledged {
                break;
            }
        }
    }
    println!("a first manifest without a CURRENT, torn and whole: {without_current:?}");
    assert!(without_current.iter().all(|&met| met > 0));
}

/// What is no first open that was cut short keeps its refusal where its `CURRENT` is gone: a
/// table, a segment of the log, a later manifest, and a first one that says that it holds
/// something. What a first open can have left begins again.
// D-275
#[test]
fn only_what_a_first_open_leaves_begins_again_without_a_current() {
    let empty = Manifest {
        number: 1,
        ..Manifest::empty()
    };
    let later = Manifest {
        number: 2,
        ..Manifest::empty()
    };
    let flushed = Manifest {
        flushed_seq: 7,
        ..empty.clone()
    };
    let dir = Path::new("/db");
    let first = manifest::manifest_path(dir, 1);
    let torn = empty.encode().slice(..5);
    let left = [
        ("nothing", vec![], true),
        (
            "a first manifest, empty",
            vec![(first.clone(), Bytes::new())],
            true,
        ),
        ("a first manifest, torn", vec![(first.clone(), torn)], true),
        (
            "a first manifest, whole",
            vec![(first.clone(), empty.encode())],
            true,
        ),
        (
            "a CURRENT that has not got its name",
            vec![
                (first.clone(), empty.encode()),
                (dir.join("CURRENT.tmp"), manifest::encode_current(1)),
            ],
            true,
        ),
        (
            "a table",
            vec![(manifest::sst_path(dir, 1), Bytes::new())],
            false,
        ),
        (
            "a segment",
            vec![(wal::segment_path(dir, 1), Bytes::new())],
            false,
        ),
        (
            "a second manifest, torn",
            vec![(manifest::manifest_path(dir, 2), later.encode().slice(..5))],
            false,
        ),
        (
            "a second manifest",
            vec![(manifest::manifest_path(dir, 2), later.encode())],
            false,
        ),
        (
            "a first manifest that counts writes",
            vec![(first, flushed.encode())],
            false,
        ),
    ];
    for (what, files, begins_again) in left {
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let names: Vec<_> = files.iter().map(|(path, _)| path.clone()).collect();
        let opened = on_node(&mut sim, node, |env| {
            Box::pin(async move {
                env.fs().create_dir_all(Path::new("/db")).await.unwrap();
                for (path, bytes) in files {
                    let options = OpenOptions::new().write(true).create(true);
                    let file = env.fs().open(&path, options).await.unwrap();
                    file.write_at(0, bytes).await.unwrap();
                }
                let opened = Engine::open(env, config(400)).await;
                opened.map(|(_, recovery)| (recovery.manifest, recovery.replayed))
            })
        });
        if begins_again {
            assert_eq!(opened.unwrap(), (1, 0), "{what}");
        } else {
            let refused = OpenRefused::from_io(&opened.unwrap_err());
            assert_eq!(refused, Some(OpenRefused::CurrentMissing), "{what}");
            let kept = sim.trace().iter().all(|record| {
                !matches!(&record.event, TraceEvent::OrphanRemoved { path } if names.contains(path))
            });
            assert!(kept, "{what}: a refusal takes nothing away");
        }
    }
}

/// What level 0 of a store has under one install after another, with too few writes between them to fill
/// a memtable: the most tables there as an install resolves, which is when it has the most, those there
/// some seconds after the last, and the rounds that the engine made. The levels below it stay under
/// their limits.
// D-282
fn level_0_under_installs(l0_after_installs: Option<usize>) -> (usize, usize, usize) {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    sim.set_disk_delay(node, Duration::from_micros(100), Duration::from_micros(100));
    let out: Out<(usize, usize)> = Arc::default();
    let (env, done) = (sim.env(node), out.clone());
    env.clone().spawn("test", async move {
        let config = EngineConfig {
            background_compaction: true,
            l0_after_installs,
            level_base_bytes: 1 << 20,
            sst_bytes: 64 << 10,
            ..config(16 * 1024)
        };
        let (db, _) = Engine::open(env.clone(), config).await.unwrap();
        let level_0 = || db.levels()[0].len();
        let mut most = 0;
        for i in 0..120 {
            for n in 0..4 {
                db.put(b(&format!("a{n}")), Bytes::from(vec![b'x'; 200]))
                    .await
                    .unwrap();
            }
            let mut repair = engine::WriteBatch::new();
            for n in 0..10 {
                repair.put(b(&format!("r{i:03}/{n}")), Bytes::from(vec![b'y'; 100]));
            }
            let span = b(&format!("r{i:03}/"))..b(&format!("r{i:03}0"));
            db.install_spans(vec![span], engine::SpanSource::empty(), repair)
                .await
                .unwrap();
            most = most.max(level_0());
        }
        env.clock().sleep(Duration::from_secs(5)).await;
        for i in 0..120 {
            let own = db.get(&b(&format!("r{i:03}/9"))).await.unwrap();
            assert_eq!(own, Some(Bytes::from(vec![b'y'; 100])), "install {i}");
        }
        *done.lock().unwrap() = Some((most, level_0()));
    });
    sim.run_for(Duration::from_secs(120));
    let (most, last) = take(&out);
    let rounds = sim
        .trace()
        .iter()
        .filter(|record| matches!(record.event, TraceEvent::CompactionWritten { .. }))
        .count();
    (most, last, rounds)
}

/// A store that is filled by installs merges its level 0, though its flusher flushes nothing: each
/// install puts two tables there, the memtable that it flushed and its own. The level is never longer
/// than the number that asks for a round and what one install adds. Without the number it keeps them all.
///
/// The disk takes time here, as every disk does. On one that takes none, the task that installs and the
/// one that merges are drawn against each other at one instant, and level 0 came to 20 tables where 8 ask
/// for a round.
// D-282
#[test]
fn level_0_is_merged_after_installs_too() {
    for asks in [8, 16] {
        let (most, last, rounds) = level_0_under_installs(Some(asks));
        println!("a round at {asks}: at most {most} tables, {last} in the end, {rounds} rounds");
        assert!(
            most <= asks + 2,
            "{most} tables at level 0, {asks} ask for a round"
        );
        assert!(
            last < asks,
            "{last} tables are left and nothing asked for a round"
        );
        assert!((10..=60).contains(&rounds), "{rounds} rounds");
    }
    assert_eq!(level_0_under_installs(None), (240, 240, 0));
}

/// Installs with no write between them: there is no memtable that the flusher could be handed, so it looks
/// at level 0 only because each install asks for it.
// D-282
#[test]
fn level_0_is_merged_after_installs_that_flush_nothing() {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    sim.set_disk_delay(node, Duration::from_micros(100), Duration::from_micros(100));
    let most = on_node_for(&mut sim, node, Duration::from_secs(60), |env| {
        Box::pin(async move {
            let config = EngineConfig {
                background_compaction: true,
                l0_after_installs: Some(8),
                ..config(16 * 1024)
            };
            let (db, _) = Engine::open(env.clone(), config).await.unwrap();
            let mut most = 0;
            for i in 0..60 {
                let mut repair = engine::WriteBatch::new();
                repair.put(b(&format!("r{i:03}/")), Bytes::from(vec![b'y'; 100]));
                let span = b(&format!("r{i:03}/"))..b(&format!("r{i:03}0"));
                db.install_spans(vec![span], engine::SpanSource::empty(), repair)
                    .await
                    .unwrap();
                most = most.max(db.levels()[0].len());
                env.clock().sleep(Duration::from_millis(20)).await;
            }
            most
        })
    });
    println!("a round at 8: at most {most} tables");
    assert!(
        (8..=9).contains(&most),
        "{most} tables at level 0, 8 ask for a round"
    );
}

/// The record of an install hands the flusher the memtable, and the flusher waits behind the install. The
/// install flushes that memtable and fails at its own manifest, so the engine stops, with a level 0 that asks for
/// a round. The flusher makes none: its manifest would have the number that the install's file may have.
// D-282
#[test]
fn no_round_follows_an_install_that_fails_at_its_manifest() {
    // The store begins with manifest 1, and the install flushes the memtable under 2.
    const OF_THE_INSTALL: u64 = 3;
    let its_own: fn(&Path) -> bool =
        |path| path == manifest::manifest_path(Path::new("/db"), OF_THE_INSTALL);
    for seed in 0..40 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        // On a disk that takes no time the install is over before the flusher runs.
        sim.set_disk_delay(node, Duration::from_micros(10), Duration::from_micros(100));
        on_node_for(&mut sim, node, Duration::from_millis(400), move |env| {
            Box::pin(async move {
                let config = EngineConfig {
                    background_compaction: true,
                    l0_trigger: 1,
                    l0_after_installs: Some(1),
                    ..config(16 * 1024)
                };
                let (db, _) = Engine::open(env.clone(), config).await.unwrap();
                for n in 0..4 {
                    write_one(&db, &format!("k{n}"), 40, true).await;
                }
                assert_eq!(db.manifest().number + 2, OF_THE_INSTALL);
                env.fs().refuse_next(Refused::Create, its_own);
                db.delete_range(b("k1")..b("k2")).await.unwrap_err();
                env.clock().sleep(Duration::from_millis(100)).await;
            })
        });
        let trace = sim.trace();
        let stopped = trace
            .iter()
            .position(|record| matches!(record.event, TraceEvent::EngineQuiesced { .. }))
            .expect("the engine stopped");
        let flushed = trace[..stopped].iter().any(|record| {
            matches!(
                record.event,
                TraceEvent::CurrentSwitched { manifest: 2, .. }
            )
        });
        assert!(flushed, "seed {seed}: the install flushed the memtable");
        for record in &trace[stopped..] {
            let works = matches!(
                record.event,
                TraceEvent::ManifestWritten { .. }
                    | TraceEvent::CompactionWritten { .. }
                    | TraceEvent::CurrentSwitched { .. }
                    | TraceEvent::FlusherFailed { .. }
            );
            assert!(
                !works,
                "seed {seed}: {:?} by a stopped engine",
                record.event
            );
        }
    }
}

// ---- An error of the disk ends the flusher, and with it the engine (D-294) ----

/// The writes of a course, one record each. Four of them fill a memtable.
const FILLING: usize = 60;

thread_local! {
    /// How many syncs of the directory still go through before the one that is refused.
    static SYNCS_BEFORE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn the_sync_that_is_due(path: &Path) -> bool {
    path == Path::new("/db") && {
        let before = SYNCS_BEFORE.get();
        SYNCS_BEFORE.set(before.wrapping_sub(1));
        before == 0
    }
}

/// What a disk refuses the flusher: the operation, the path, and how many syncs of the directory go
/// through first, where it is one of those.
type Place = (&'static str, Refused, fn(&Path) -> bool, usize);

/// The flush of the second memtable writes the second table, and the fourth table at level 0 brings
/// a compaction, which writes the fifth. A flush syncs the directory for its table, for its
/// manifest and for the rename of `CURRENT`.
const FLUSHER_REFUSED: &[Place] = &[
    (
        "a write of a table in a flush",
        Refused::Write { kept: 0 },
        |path| path.ends_with("000002.sst"),
        0,
    ),
    (
        "a write of a table in a compaction",
        Refused::Write { kept: 0 },
        |path| path.ends_with("000005.sst"),
        0,
    ),
    (
        "the creation of CURRENT.tmp",
        Refused::Create,
        |path| path.ends_with("CURRENT.tmp"),
        0,
    ),
    ("the first sync", Refused::SyncDir, the_sync_that_is_due, 0),
    ("the second sync", Refused::SyncDir, the_sync_that_is_due, 1),
    ("the third sync", Refused::SyncDir, the_sync_that_is_due, 2),
];

/// What came of a flusher that met an error, with the process that had it and with the next one.
struct FlusherEnded {
    /// What the engine told its owner, and what it told one that asked once it had ended.
    told: Vec<String>,
    told_late: Vec<String>,
    acknowledged: usize,
    /// What the writes said that were not taken.
    refused: BTreeSet<String>,
    /// Whether the engine is quiesced, so that no install and no compaction by hand begins either.
    quiesced: bool,
    /// The tables that were made after the error.
    tables_after: usize,
    /// The manifest that the first process last switched to, and the one that the next open took.
    manifests: (u64, u64),
}

fn flusher_refused(place: Place, variant: Variant, end: End, seed: u64) -> FlusherEnded {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    let store = EngineConfig {
        segment_bytes: 1 << 20,
        refuse_log_damage: true,
        variant,
        ..config(700)
    };
    let (first, second) = (store.clone(), store);
    let told = Arc::new(Mutex::new(Vec::new()));
    let told_late = Arc::new(Mutex::new(Vec::new()));
    let (tell, tell_late) = (told.clone(), told_late.clone());
    let (db, acknowledged, refused) = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env.clone(), first).await.unwrap();
            db.on_failure(move |error| tell.lock().unwrap().push(error.to_string()));
            let (mut acknowledged, mut refused) = (Vec::new(), BTreeSet::new());
            for write in 0..FILLING {
                if write == 5 {
                    SYNCS_BEFORE.set(place.3);
                    env.fs().refuse_next(place.1, place.2);
                }
                match ask(&db, write, 200, true).await {
                    Ok(_) => acknowledged.push(write),
                    Err(error) => {
                        refused.insert(error.to_string());
                    }
                }
                env.clock().sleep(Duration::from_micros(10)).await;
            }
            assert!(!env.fs().refusal_is_due(), "{} was not met", place.0);
            assert_eq!(there(&db, 0, FILLING).await, acknowledged, "{}", place.0);
            db.on_failure(move |error| tell_late.lock().unwrap().push(error.to_string()));
            (db, acknowledged, refused)
        })
    });
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|record| record.event).collect();
    let failed = |event: &TraceEvent| matches!(event, TraceEvent::FlusherFailed { .. });
    let at = events.iter().position(failed).expect("the flusher ended");
    let made = |event: &&TraceEvent| matches!(event, TraceEvent::SstWritten { .. });
    let switched = events.iter().rev().find_map(|event| match event {
        TraceEvent::CurrentSwitched { manifest } => Some(*manifest),
        _ => None,
    });
    match end {
        End::LosesPower => sim.crash(node),
        End::Killed | End::ByItself => sim.kill(node),
    }
    let quiesced = db.quiesced();
    drop(db);
    sim.restart(node);
    let before = sim.trace_len();
    let safe = acknowledged.clone();
    let manifest = on_node(&mut sim, node, |env| {
        Box::pin(async move {
            let (db, recovery) = Engine::open(env, second).await.unwrap();
            assert_eq!(there(&db, 0, FILLING).await, safe, "{}: {end:?}", place.0);
            for write in FILLING..2 * FILLING {
                ask(&db, write, 200, true).await.unwrap();
            }
            recovery.manifest
        })
    });
    let next = sim.trace_from(before);
    assert!(!next.iter().any(|record| failed(&record.event)));
    let made_next = next.iter().filter(|record| made(&&record.event)).count();
    assert!(made_next > 10, "{}: the next process flushes", place.0);
    FlusherEnded {
        told: told.lock().unwrap().clone(),
        told_late: told_late.lock().unwrap().clone(),
        acknowledged: acknowledged.len(),
        refused,
        quiesced,
        tables_after: events[at..].iter().filter(made).count(),
        manifests: (switched.expect("a flush before that"), manifest),
    }
}

/// An error of the disk in a flush or in a compaction ends the engine: its owner hears of it, once,
/// and each later write gets that error (#455). An owner that asks only then hears of it at once, as
/// a server does whose flusher failed during its start. What was acknowledged is there at the next open,
/// which flushes again. That holds too where the error came after a manifest was written, before
/// the switch to it or during the switch (#55): the open finds that manifest beside the one in
/// force, and either removes it or goes by it.
///
/// The pair is `FlusherEndsAlone`, the engine as it was: on the same seeds it acknowledges every
/// write, tells nobody, and makes no table any more.
// D-294: an error of the flusher ends the engine.
#[test]
fn an_error_of_the_flusher_ends_the_engine_and_the_next_open_goes_on() {
    let mut named_and_not_synced = 0;
    for &place in FLUSHER_REFUSED {
        for end in [End::Killed, End::LosesPower] {
            for seed in 0..20 {
                let what = format!("{}, {end:?}, seed {seed}", place.0);
                let right = flusher_refused(place, Variant::Correct, end, seed);
                assert_eq!(right.told.len(), 1, "{what}: {:?}", right.told);
                assert!(right.told[0].starts_with("the disk refused the "), "{what}");
                assert_eq!(
                    right.told_late, right.told,
                    "{what}: asked once it had ended"
                );
                assert_eq!(
                    right.refused,
                    BTreeSet::from([right.told[0].clone()]),
                    "{what}"
                );
                assert!(right.acknowledged < FILLING / 2, "{what}");
                assert_eq!((right.quiesced, right.tables_after), (true, 0), "{what}");
                let (switched, next) = right.manifests;
                assert!(next == switched || next == switched + 1, "{what}");
                named_and_not_synced += u64::from(next > switched);

                let old = flusher_refused(place, Variant::FlusherEndsAlone, end, seed);
                assert_eq!((old.told.len(), old.refused.len()), (0, 0), "{what}");
                assert!(old.told_late.is_empty(), "{what}");
                assert!(!old.quiesced, "{what}");
                assert_eq!((old.acknowledged, old.tables_after), (FILLING, 0), "{what}");
            }
        }
    }
    println!("{named_and_not_synced} opens went by a manifest whose switch had failed");
    assert!(named_and_not_synced > 0, "no error came during a switch");
}

/// An install flushes the memtable below it by itself. Where the disk refuses the switch of that
/// flush, whoever asked for the install gets the error, and the memtable stays for the flusher. The
/// flusher finds a manifest under the number that it would take (#55), so it ends, and the engine
/// with it.
// D-294: an error of the flusher ends the engine.
#[test]
fn an_install_whose_own_flush_fails_ends_the_engine() {
    for seed in 0..20 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        on_node_for(&mut sim, node, Duration::from_millis(200), move |env| {
            Box::pin(async move {
                let config = config(16 * 1024);
                let (db, _) = Engine::open(env.clone(), config).await.unwrap();
                let told = Arc::new(Mutex::new(Vec::new()));
                let tell = told.clone();
                db.on_failure(move |error| tell.lock().unwrap().push(error.kind()));
                for n in 0..4 {
                    write_one(&db, &format!("k{n}"), 40, true).await;
                }
                let switch = |path: &Path| path.ends_with("CURRENT.tmp");
                env.fs().refuse_next(Refused::Create, switch);
                let error = db.delete_range(b("k1")..b("k2")).await.unwrap_err();
                assert_eq!(error.to_string(), "the disk refused the creation");
                env.clock().sleep(Duration::from_millis(100)).await;
                assert_eq!(*told.lock().unwrap(), [std::io::ErrorKind::AlreadyExists]);
                db.put(b("k9"), b("after")).await.unwrap_err();
                assert!(db.quiesced());
            })
        });
    }
}

// ---- An engine whose store is replaced ends its work first (D-303) ----

/// How the owner of an engine at work lets go of it before it puts another store into the directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LetsGo {
    /// It drops the engine: the server of one group as it was (#463).
    Drops,
    /// It retires the engine.
    Retires,
    /// It drops the engine, and retires what is left of that.
    RetiresWhatIsLeft,
    /// It has a checkpoint made while the engine takes writes, and retires the engine as soon as it
    /// has the answer. The flusher waited behind the checkpoint, and its turn comes after that.
    RetiresBehindACheckpoint,
}

/// What came of an engine that its owner let go of after some writes.
struct LetGo {
    /// The names in the directory once the owner had let go, and those a second later.
    names: [BTreeSet<std::path::PathBuf>; 2],
    /// The memtables that waited for a flush when the owner let go.
    waited: usize,
    /// What the owner found of a retired engine that it still had.
    retired: Option<Retired>,
    /// How often the engine said that it is retired with work under way.
    said: usize,
    /// Whether a flush and whether a compaction came to its end after it had said so.
    ended: [bool; 2],
}

/// A retired engine as its owner finds it.
struct Retired {
    /// The memtables that wait for a flush.
    waiting: usize,
    /// Whether a round of compaction is due.
    due: bool,
    /// What came of the round that the owner asks for then.
    round: Option<ananke_storage::Compaction>,
    /// What the engine says to a write.
    refuses: String,
}

/// An engine that takes `writes` records on a slow disk, each acknowledged before the next. Its
/// flusher falls behind, so with the number of records it changes what is under way when the owner
/// lets go. One that `rests` first has nothing to do then. What is under way comes to its end, and
/// never to an error. Then the process or the machine ends, and the next open has every record.
fn let_go(writes: usize, rests: Duration, how: LetsGo, end: End) -> LetGo {
    let mut sim = Sim::new(SimConfig::new(writes as u64));
    let node = sim.add_node();
    sim.set_disk_delay(node, MILLISECOND, MILLISECOND * 2);
    let store = EngineConfig {
        background_compaction: true,
        refuse_log_damage: true,
        ..config(700)
    };
    let next = store.clone();
    let behind = how == LetsGo::RetiresBehindACheckpoint;
    let all = if behind { writes + 4 } else { writes };
    let (names, waited, retired) = on_node_for(&mut sim, node, MILLISECOND * 5_000, |env| {
        Box::pin(async move {
            let limit = store.l0_trigger;
            let (db, _) = Engine::open(env.clone(), store).await.unwrap();
            let db = Arc::new(db);
            for write in 0..writes {
                ask(&db, write, 200, true).await.unwrap();
            }
            env.clock().sleep(rests).await;
            if behind {
                let (writer, written) = (db.clone(), Arc::new(Mutex::new(writes)));
                let counts = written.clone();
                env.spawn("writer", async move {
                    for write in writes..all {
                        ask(&writer, write, 200, true).await.unwrap();
                        *counts.lock().unwrap() += 1;
                    }
                });
                db.checkpoint(Path::new("/taken")).await.unwrap();
                while *written.lock().unwrap() < all {
                    env.clock().sleep(MILLISECOND).await;
                }
            }
            let waited = db.immutable_memtables();
            let (remains, mut retired) = (db.remains(), None);
            if behind || how == LetsGo::Retires {
                db.retire().await;
                let (waiting, due) = (db.immutable_memtables(), db.levels()[0].len() >= limit);
                let round = db.compact_once().await.unwrap();
                let refuses = ask(&db, all, 200, true).await.unwrap_err().to_string();
                retired = Some(Retired {
                    waiting,
                    due,
                    round,
                    refuses,
                });
            }
            drop(db);
            if how == LetsGo::RetiresWhatIsLeft {
                remains.retire().await;
            }
            let mut names = Vec::new();
            for later in [0, 1_000] {
                env.clock().sleep(MILLISECOND * later).await;
                let there = env.fs().read_dir(Path::new("/db")).await.unwrap();
                names.push(there.into_iter().collect());
            }
            (<[_; 2]>::try_from(names).unwrap(), waited, retired)
        })
    });
    let events: Vec<TraceEvent> = sim.trace().into_iter().map(|record| record.event).collect();
    let fails = |event: &TraceEvent| matches!(event, TraceEvent::FlusherFailed { .. });
    let failed = events.iter().any(fails);
    assert!(!failed, "{writes} writes, {how:?}: the disk is sound");
    let says = |event: &TraceEvent| matches!(event, TraceEvent::EngineRetired { .. });
    let said = events.iter().position(says).unwrap_or(events.len());
    let ended = [
        |event: &TraceEvent| matches!(event, TraceEvent::MemtableFlushed { .. }),
        |event: &TraceEvent| matches!(event, TraceEvent::CompactionWritten { .. }),
    ];
    match end {
        End::LosesPower => sim.crash(node),
        End::Killed | End::ByItself => sim.kill(node),
    }
    sim.restart(node);
    let there = on_node_for(&mut sim, node, MILLISECOND * 5_000, |env| {
        Box::pin(async move {
            let (db, _) = Engine::open(env, next).await.unwrap();
            there(&db, 0, all).await
        })
    });
    assert!(there.into_iter().eq(0..all), "{writes} writes, {how:?}");
    LetGo {
        names,
        waited,
        retired,
        said: events.iter().filter(|event| says(event)).count(),
        ended: ended.map(|ends| events[said..].iter().any(ends)),
    }
}

/// An engine that is retired ends the flush or the compaction that it had begun, and begins
/// nothing more. When its owner has the answer, at most one of the memtables that waited is gone,
/// and a round of compaction that is due is made neither then nor by hand. From then on a write
/// gets an error, and no file of the directory comes or goes, also where the flusher waited behind
/// a checkpoint and gets its turn only now. An engine that has nothing to do says nothing. What it
/// had acknowledged is there at the next open.
///
/// The pair is an owner that only drops the engine: that goes on, and the directory changes under
/// whatever the owner puts there.
// D-303: the engine that an install replaces.
#[test]
fn a_retired_engine_ends_its_work_and_leaves_the_directory_alone() {
    let (mut ended, mut left, mut due, mut behind, mut changed) = ([0, 0], 0, 0, 0, 0);
    let long = MILLISECOND * 1_000;
    for writes in 5..=64 {
        let end = [End::LosesPower, End::Killed][writes % 2];
        for (how, rests) in [
            (LetsGo::Retires, Duration::ZERO),
            (LetsGo::RetiresWhatIsLeft, Duration::ZERO),
            (LetsGo::RetiresBehindACheckpoint, long),
        ] {
            let after = let_go(writes, rests, how, end);
            let of = format!("{writes} writes, {how:?}, {end:?}");
            assert_eq!(after.names[0], after.names[1], "{of}: it went on");
            assert!(after.said == 1 || after.said + after.waited == 0, "{of}");
            let is_there = how != LetsGo::RetiresWhatIsLeft;
            assert_eq!(after.retired.is_some(), is_there, "{of}");
            if let Some(found) = after.retired {
                let (waited, waiting) = (after.waited, found.waiting);
                assert!(waiting + 1 >= waited, "{of}: {waiting} of {waited} wait");
                assert_eq!(found.round, None, "{of}: a round began");
                let says = "another store takes the place of this one";
                assert_eq!(found.refuses, says, "{of}");
                if rests == long {
                    behind += usize::from(waited > 0 && waiting == waited);
                } else {
                    due += usize::from(found.due);
                }
            }
            if rests == long {
                continue;
            }
            let rested = let_go(writes, long, how, end);
            assert_eq!(
                (rested.waited, rested.said),
                (0, 0),
                "{of}: it had nothing to do"
            );
            assert_eq!(rested.names[0], rested.names[1], "{of}");
            left += usize::from(after.waited > 1);
            for (count, ended) in ended.iter_mut().zip(after.ended) {
                *count += usize::from(ended);
            }
        }
        let old = let_go(writes, Duration::ZERO, LetsGo::Drops, end);
        assert_eq!(old.said, 0, "{writes} writes");
        changed += usize::from(old.names[0] != old.names[1]);
    }
    println!(
        "120 engines were retired at work: {} ended a flush first, {} a compaction, and in {left} more \
         than one memtable waited; {due} of 60 had a round of compaction due; the flusher of {behind} of 60 \
         waited behind a checkpoint; {changed} of 60 that were dropped went on",
        ended[0], ended[1]
    );
    assert!(
        ended[0] > 20 && ended[1] > 5 && left > 5,
        "{ended:?}, {left}"
    );
    assert!(due > 1, "only {due} had a round of compaction left to make");
    assert!(behind > 30, "only {behind} flushers waited");
    assert!(changed > 30, "only {changed} went on");
}
