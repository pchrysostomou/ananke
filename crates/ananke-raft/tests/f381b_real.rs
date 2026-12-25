//! Trial only: on the real runtime, how often a checkpoint comes between the flush that fills level 0 and
//! the compaction which that flush brings.
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use ananke_env::real::RealEnv;
use ananke_env::{Environment, File, FileSystem, OpenOptions};
use ananke_storage::manifest::{self, Manifest};
use ananke_storage::{Engine, EngineConfig, WriteBatch};
use bytes::Bytes;

#[test]
fn a_checkpoint_between_a_flush_and_its_compaction() {
    let root = tempfile::tempdir().unwrap();
    let root: PathBuf = root.path().to_path_buf();
    for writers in [1usize, 3] {
        let root = root.join(format!("w{writers}"));
        RealEnv::run(|env| async move {
            let mut config = EngineConfig::new(root.join("db"));
            config.memtable_bytes = 16 * 1024;
            config.segment_bytes = 16 * 1024;
            let (db, _) = Engine::open(env.clone(), config).await.unwrap();
            let db = Arc::new(db);
            let stop = Arc::new(AtomicBool::new(false));
            let writes = Arc::new(AtomicU64::new(0));
            for w in 0..writers {
                let (db, stop, writes) = (db.clone(), stop.clone(), writes.clone());
                let _ = env.spawn("writer", async move {
                    let mut n = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let mut batch = WriteBatch::new();
                        batch.put(
                            Bytes::from(format!("k{w}-{}", n % 16)),
                            Bytes::from(vec![b'x'; 200]),
                        );
                        db.write(batch, false).await.unwrap();
                        writes.fetch_add(1, Ordering::Relaxed);
                        n += 1;
                    }
                });
            }
            let started = Instant::now();
            let (mut takes, mut between, mut same_name) = (0u64, 0u64, 0u64);
            let mut waiting: Option<u64> = None;
            while started.elapsed() < Duration::from_secs(150) {
                let dir = root.join(format!("take-{takes}"));
                db.checkpoint(&dir).await.unwrap();
                takes += 1;
                let file = env
                    .fs()
                    .open(
                        &manifest::manifest_path(&dir, 1),
                        OpenOptions::new().read(true),
                    )
                    .await
                    .unwrap();
                let size = usize::try_from(file.size().await.unwrap()).unwrap();
                let m = Manifest::decode(&file.read_at(0, size).await.unwrap()).unwrap();
                let level0 = m.level(0);
                let newest = m.ssts.iter().map(|t| t.number).max().unwrap();
                // The next take: does the number of the table of the memtables now stand below level 0?
                if let Some(number) = waiting.take() {
                    if m.ssts.iter().any(|t| t.number == number && t.level == 1) {
                        same_name += 1;
                    }
                }
                if level0.len() >= 5 {
                    between += 1;
                    waiting = Some(newest);
                }
                std::fs::remove_dir_all(&dir).unwrap();
            }
            stop.store(true, Ordering::Relaxed);
            println!(
                "REAL|{writers} writers|{takes} checkpoints in {:?}, {} writes|{between} came between the flush that filled level 0 and its compaction|after {same_name} of them the next checkpoint has the memtables' number on a merged table",
                started.elapsed(),
                writes.load(Ordering::Relaxed)
            );
        });
    }
}
