//! Writes the small store that `tests/releases.rs` opens: a table, and a log with each kind of
//! record. Whoever makes a release runs this on the release's commit and adds the files to
//! `tests/fixtures`, so that every build after it is asked to read them:
//!
//! ```sh
//! cargo run -p ananke-storage --example release_store -- crates/ananke-storage/tests/fixtures/vX.Y.Z-store
//! ```

use std::time::Duration;

use ananke_env::{Clock, Environment};
use ananke_storage::{Engine, EngineConfig, WriteBatch};
use bytes::Bytes;

fn main() {
    let dir = std::env::args().nth(1).expect("the store's directory");
    let mut config = EngineConfig::new(dir.into());
    // The first batch takes more, and all that comes after it less.
    config.memtable_bytes = 300;
    ananke_env::RealEnv::run(|env| async move {
        let (db, _) = Engine::open(env.clone(), config)
            .await
            .expect("the store opens");
        let b = |s: &str| Bytes::copy_from_slice(s.as_bytes());

        let mut first = WriteBatch::new();
        for key in ["deleted", "deleted in a batch", "in the table", "replaced"] {
            first.put(b(key), b("written first, into the table"));
        }
        db.write(first, true).await.expect("the first batch");
        while db.ssts() == 0 {
            env.clock().sleep(Duration::from_millis(5)).await;
        }

        let mut second = WriteBatch::new();
        second.put(b("replaced"), b("written later"));
        second.delete(b("deleted in a batch"));
        db.write(second, true).await.expect("the second batch");
        db.put(b("in the log"), b("written later"))
            .await
            .expect("a put");
        db.delete(b("deleted")).await.expect("a delete");
        assert_eq!(db.ssts(), 1, "the last three writes are in the log alone");
    });
}
