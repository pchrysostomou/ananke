//! A store of each release before, opened by the code of today. The files are what
//! `examples/release_store.rs` left on a real disk when it was built with the release itself,
//! and every release adds a folder of its own. A log says nowhere how its records are laid out,
//! so a layout that changes unseen loses the log of whoever goes from one release to the next:
//! 0.3.0 lost that of 0.2.0.
// D-288

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Environment, File, FileSystem, NodeId, OpenOptions};
use ananke_storage::{Engine, EngineConfig, EngineRecovery};
use bytes::Bytes;

const DIR: &str = "/db";

type Files = [(&'static str, &'static [u8]); 5];

/// A release and the files of its store.
macro_rules! store {
    ($release:literal) => {{
        let files: Files = [
            (
                "000001.sst",
                include_bytes!(concat!("fixtures/v", $release, "-store/000001.sst")),
            ),
            (
                "000001.wal",
                include_bytes!(concat!("fixtures/v", $release, "-store/000001.wal")),
            ),
            (
                "CURRENT",
                include_bytes!(concat!("fixtures/v", $release, "-store/CURRENT")),
            ),
            (
                "MANIFEST-000001",
                include_bytes!(concat!("fixtures/v", $release, "-store/MANIFEST-000001")),
            ),
            (
                "MANIFEST-000002",
                include_bytes!(concat!("fixtures/v", $release, "-store/MANIFEST-000002")),
            ),
        ];
        ($release, files)
    }};
}

/// The releases so far.
fn stores() -> [(&'static str, Files); 3] {
    [store!("0.2.0"), store!("0.3.0"), store!("0.4.0")]
}

/// A disk with `files` on it.
fn disk_with(files: Files) -> (Sim, NodeId) {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("the release", async move {
        let fs = env.fs();
        fs.create_dir_all(Path::new(DIR)).await.unwrap();
        for (name, bytes) in files {
            let new = OpenOptions::new().write(true).create_new(true);
            let file = fs.open(&Path::new(DIR).join(name), new).await.unwrap();
            file.write_at(0, Bytes::from_static(bytes)).await.unwrap();
            file.sync().await.unwrap();
        }
        fs.sync_dir(Path::new(DIR)).await.unwrap();
    });
    sim.run_for(Duration::from_millis(10));
    (sim, node)
}

/// What an open of the store found, and all that it holds then. Afterwards `key` is written.
/// `strict` opens it as a server under Raft does, which refuses a damaged log. Each key is also
/// read by itself, and the part from it to the next one. Such a read takes only the tables whose
/// bounds, as the old manifest has them, let the keys in (D-282).
fn open_and_write(
    sim: &mut Sim,
    node: NodeId,
    strict: bool,
    key: &'static str,
) -> (EngineRecovery, Vec<(String, String)>) {
    let out = Arc::new(Mutex::new(None));
    let (env, found): (SimEnv, _) = (sim.env(node), out.clone());
    env.clone().spawn("today", async move {
        let mut config = EngineConfig::new(DIR.into());
        config.refuse_log_damage = strict;
        let (db, recovery) = Engine::open(env, config).await.expect("the store opens");
        let all = db.scan(&b""[..]..&b"~"[..], &db.snapshot()).await.unwrap();
        for (at, (key, value)) in all.iter().enumerate() {
            assert_eq!(db.get(key).await.unwrap().as_ref(), Some(value));
            let next = all.get(at + 1).map_or(&b"~"[..], |(next, _)| &next[..]);
            let part = db.scan(&key[..]..next, &db.snapshot()).await.unwrap();
            assert_eq!(part, all[at..=at]);
        }
        assert_eq!(db.get(b"in the middle").await.unwrap(), None);
        db.put(
            Bytes::from_static(key.as_bytes()),
            Bytes::from_static(b"today"),
        )
        .await
        .unwrap();
        let text = |bytes: Bytes| String::from_utf8(bytes.to_vec()).unwrap();
        let all = all.into_iter().map(|(k, v)| (text(k), text(v))).collect();
        *found.lock().unwrap() = Some((recovery, all));
    });
    sim.run_for(Duration::from_millis(10));
    out.lock().unwrap().take().expect("the store was read")
}

#[test]
fn a_store_of_each_release_is_read_whole_and_written_on() {
    let written = [
        ("in the log", "written later"),
        ("in the table", "written first, into the table"),
        ("replaced", "written later"),
    ];
    for (release, files) in stores() {
        for strict in [false, true] {
            let what = format!("a store of {release}, strict {strict}");
            let (mut sim, node) = disk_with(files);
            let mut holds = written.map(|(k, v)| (k.to_owned(), v.to_owned())).to_vec();

            let (recovery, all) = open_and_write(&mut sim, node, strict, "today 1");
            assert_eq!(recovery.wal.stop, None, "{what}");
            assert_eq!((recovery.tables.len(), recovery.replayed), (1, 3), "{what}");
            assert_eq!(all, holds, "{what}");

            // The log has segments of two builds now.
            holds.push(("today 1".to_owned(), "today".to_owned()));
            let (recovery, all) = open_and_write(&mut sim, node, strict, "today 2");
            assert_eq!(recovery.wal.stop, None, "{what}, the second time");
            assert_eq!(all, holds, "{what}, the second time");
        }
    }
}

/// The version of this build has a store too, once it is a release: `tests/fixtures/README.md`
/// says how one is made.
#[test]
fn the_release_of_this_build_has_a_store() {
    let version = env!("CARGO_PKG_VERSION");
    assert!(
        stores().iter().any(|(release, _)| *release == version),
        "no store of {version}: write one with examples/release_store.rs and add it here"
    );
}
