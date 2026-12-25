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
    let tmp = tempfile::tempdir().unwrap();
    for (writers, takers) in [(1usize, 1usize), (2, 4), (4, 8)] {
        let root: PathBuf = tmp.path().join(format!("w{writers}"));
        RealEnv::run(|env| async move {
            let mut config = EngineConfig::new(root.join("db"));
            config.memtable_bytes = 4 * 1024;
            config.segment_bytes = 16 * 1024;
            let (db, _) = Engine::open(env.clone(), config).await.unwrap();
            let db = Arc::new(db);
            let stop = Arc::new(AtomicBool::new(false));
            let (writes, takes, between, wide) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
            let mut tasks = Vec::new();
            for w in 0..writers {
                let (db, stop, writes) = (db.clone(), stop.clone(), writes.clone());
                tasks.push(env.spawn("writer", async move {
                    let mut n = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let mut batch = WriteBatch::new();
                        batch.put(Bytes::from(format!("k{w}-{}", n % 16)), Bytes::from(vec![b'x'; 200]));
                        db.write(batch, true).await.unwrap();
                        writes.fetch_add(1, Ordering::Relaxed);
                        n += 1;
                    }
                }));
            }
            for t in 0..takers {
                let (env2, db, stop, root) = (env.clone(), db.clone(), stop.clone(), root.clone());
                let (takes, between, wide) = (takes.clone(), between.clone(), wide.clone());
                tasks.push(env.spawn("taker", async move {
                    let mut n = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let dir = root.join(format!("take-{t}-{n}"));
                        n += 1;
                        db.checkpoint(&dir).await.unwrap();
                        takes.fetch_add(1, Ordering::Relaxed);
                        let file = env2.fs().open(&manifest::manifest_path(&dir, 1), OpenOptions::new().read(true)).await.unwrap();
                        let size = usize::try_from(file.size().await.unwrap()).unwrap();
                        let m = Manifest::decode(&file.read_at(0, size).await.unwrap()).unwrap();
                        let level0 = m.level(0).len();
                        if level0 >= 5 { between.fetch_add(1, Ordering::Relaxed); }
                        if level0 == 4 { wide.fetch_add(1, Ordering::Relaxed); }
                        std::fs::remove_dir_all(&dir).unwrap();
                    }
                }));
            }
            let started = Instant::now();
            ananke_env::Clock::sleep(env.clock(), Duration::from_secs(100)).await;
            stop.store(true, Ordering::Relaxed);
            println!("REAL|{writers} writers, {takers} takers|{} writes and {} checkpoints in {:?}|{} came between the flush that filled level 0 and its compaction|{} had three tables at level 0 and the memtables", writes.load(Ordering::Relaxed), takes.load(Ordering::Relaxed), started.elapsed(), between.load(Ordering::Relaxed), wide.load(Ordering::Relaxed));
        });
    }
}
