//! SSTables on the simulated disk: round trips, prefix compression across blocks,
//! tombstones, and what a flipped bit or a torn tail does.

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{Environment, File, FileSystem, OpenOptions};
use ananke_storage::ikey::{self, LATEST};
use ananke_storage::sst::{Contents, SstReader, SstWriter};
use ananke_storage::{Seq, Value};
use bytes::Bytes;

fn value(i: u32) -> Value {
    if i % 7 == 3 {
        Value::Tombstone
    } else {
        Value::Live(Bytes::from(format!(
            "value-{i}-{}",
            "x".repeat((i % 90) as usize)
        )))
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("user/table/{:08}/column", i * 3).into_bytes()
}

/// Writes `bytes` to `/t.sst`, corrupts it with `mangle`, and opens it.
fn with_table<T: Send + 'static>(
    seed: u64,
    bytes: Bytes,
    mangle: impl FnOnce(&mut Vec<u8>) + Send + 'static,
    check: impl FnOnce(
        std::io::Result<SstReader<ananke_env::sim::SimFile>>,
    ) -> std::pin::Pin<Box<dyn Future<Output = T> + Send>>
    + Send
    + 'static,
) -> T {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    let env = sim.env(node);
    let out: Arc<Mutex<Option<T>>> = Arc::default();
    let o = out.clone();
    env.clone().spawn("test", async move {
        let fs = env.fs();
        let mut data = bytes.to_vec();
        mangle(&mut data);
        let file = fs
            .open(
                Path::new("/t.sst"),
                OpenOptions::new().read(true).write(true).create_new(true),
            )
            .await
            .unwrap();
        file.write_at(0, Bytes::from(data)).await.unwrap();
        file.sync().await.unwrap();
        let reader = SstReader::open(file).await;
        *o.lock().unwrap() = Some(check(reader).await);
    });
    sim.run_for(Duration::from_millis(1));
    out.lock().unwrap().take().expect("the task finished")
}

use std::future::Future;

/// The write of key `i` is numbered `i + 1`.
fn seq(i: u32) -> Seq {
    u64::from(i) + 1
}

fn table(n: u32) -> Bytes {
    let mut writer = SstWriter::new();
    for i in 0..n {
        writer.add(&key(i), seq(i), &value(i));
    }
    writer.finish()
}

#[test]
fn every_key_comes_back_and_absent_keys_do_not() {
    let (blocks, entries) = with_table(
        1,
        table(3000),
        |_| {},
        |reader| {
            Box::pin(async move {
                let reader = reader.unwrap();
                reader.verify().await.unwrap();
                for i in 0..3000 {
                    assert_eq!(
                        reader.get(&key(i), LATEST).await.unwrap(),
                        Some((seq(i), value(i))),
                        "key {i}"
                    );
                    // At a snapshot before the write, the key is not there.
                    assert_eq!(reader.get(&key(i), seq(i) - 1).await.unwrap(), None);
                }
                for i in 0..3000u32 {
                    let absent = format!("user/table/{:08}/column", i * 3 + 1);
                    assert_eq!(reader.get(absent.as_bytes(), LATEST).await.unwrap(), None);
                }
                assert_eq!(reader.get(b"", LATEST).await.unwrap(), None);
                assert_eq!(reader.get(b"zzz", LATEST).await.unwrap(), None);
                // The iterator walks every entry in order.
                let reader = Arc::new(reader);
                let mut iter = reader.iter();
                let mut n = 0u32;
                while let Some((ikey, value)) = iter.next().await.unwrap() {
                    let (user, s) = ikey::decode(&ikey).unwrap();
                    assert_eq!((user.to_vec(), s, value), (key(n), seq(n), self::value(n)));
                    n += 1;
                }
                assert_eq!(n, 3000);
                // Seeking lands on the first entry at or after the target, in any block.
                for target in [0u32, 1, 777, 2999] {
                    iter.seek(&ikey::lower_bound(&key(target))).await.unwrap();
                    let (ikey, _) = iter.next().await.unwrap().unwrap();
                    assert_eq!(ikey::decode(&ikey).unwrap().0.to_vec(), key(target));
                }
                iter.seek(&ikey::lower_bound(b"zzz")).await.unwrap();
                assert!(iter.next().await.unwrap().is_none());
                (reader.blocks(), reader.entries())
            })
        },
    );
    assert!(blocks > 20, "3000 entries span many blocks: {blocks}");
    assert_eq!(entries, 3000);
}

#[test]
fn an_empty_table_opens_and_holds_nothing() {
    with_table(
        2,
        table(0),
        |_| {},
        |reader| {
            Box::pin(async move {
                let reader = reader.unwrap();
                reader.verify().await.unwrap();
                assert_eq!(reader.get(b"a", LATEST).await.unwrap(), None);
                assert_eq!((reader.blocks(), reader.entries()), (0, 0));
            })
        },
    );
}

#[test]
fn a_flipped_bit_in_a_data_block_fails_verify_and_the_read_that_hits_it() {
    with_table(
        3,
        table(500),
        |data| data[100] ^= 0x04,
        |reader| {
            Box::pin(async move {
                let reader = reader.unwrap();
                assert!(reader.verify().await.is_err());
                // The first block is the one with the flip; a key in it fails, a later one reads.
                assert!(reader.get(&key(0), LATEST).await.is_err());
                assert_eq!(
                    reader.get(&key(499), LATEST).await.unwrap(),
                    Some((seq(499), value(499)))
                );
            })
        },
    );
}

#[test]
fn a_torn_tail_or_a_flipped_footer_bit_does_not_open() {
    with_table(
        4,
        table(100),
        |data| data.truncate(data.len() - 20),
        |reader| {
            Box::pin(async move {
                assert!(reader.is_err());
            })
        },
    );
    with_table(
        5,
        table(100),
        |data| {
            let n = data.len();
            data[n - 10] ^= 1;
        },
        |reader| {
            Box::pin(async move {
                assert!(reader.is_err());
            })
        },
    );
    with_table(
        6,
        table(100),
        |data| {
            let n = data.len();
            data[n - 60] ^= 1;
        },
        |reader| {
            Box::pin(async move {
                // A flip in the index block.
                assert!(reader.is_err());
            })
        },
    );
}

/// Several writes of one key sit together, newest first; a lookup at a snapshot
/// answers with the newest at or below it, and a tombstone answers as itself.
#[test]
fn a_lookup_at_a_snapshot_sees_the_newest_write_at_or_below_it() {
    let mut writer = SstWriter::new();
    writer.add(b"a", 9, &Value::Tombstone);
    writer.add(b"a", 6, &Value::Live(Bytes::from("a6")));
    writer.add(b"a", 2, &Value::Live(Bytes::from("a2")));
    writer.add(b"b", 4, &Value::Live(Bytes::from("b4")));
    assert_eq!(
        writer.key_range(),
        Some((Bytes::from("a"), Bytes::from("b")))
    );
    assert_eq!(writer.seq_range(), Some((2, 9)));
    assert_eq!(writer.entries(), 4);
    with_table(
        6,
        writer.finish(),
        |_| {},
        |reader| {
            Box::pin(async move {
                let reader = reader.unwrap();
                reader.verify().await.unwrap();
                let get = |key: &'static [u8], at: Seq| {
                    let reader = &reader;
                    async move { reader.get(key, at).await.unwrap() }
                };
                assert_eq!(get(b"a", LATEST).await, Some((9, Value::Tombstone)));
                assert_eq!(get(b"a", 9).await, Some((9, Value::Tombstone)));
                assert_eq!(
                    get(b"a", 8).await,
                    Some((6, Value::Live(Bytes::from("a6"))))
                );
                assert_eq!(
                    get(b"a", 5).await,
                    Some((2, Value::Live(Bytes::from("a2"))))
                );
                assert_eq!(get(b"a", 1).await, None);
                assert_eq!(
                    get(b"b", LATEST).await,
                    Some((4, Value::Live(Bytes::from("b4"))))
                );
                assert_eq!(get(b"b", 3).await, None);
                assert_eq!(get(b"ab", LATEST).await, None);
            })
        },
    );
}

/// What `verify` says a table holds is what the writer says went in, over many blocks: the
/// file's size, the writes, the first and the last user key and the range of sequence
/// numbers (D-NNN). The keys have a zero byte, which an internal key escapes, each is
/// written twice, and the numbers do not follow the keys.
#[test]
fn verify_returns_what_the_table_holds() {
    let mut writer = SstWriter::new();
    for i in 0..500u32 {
        let user = [&b"k\0"[..], &i.to_be_bytes()[..]].concat();
        let older = 10 + 2 * u64::from(i * 7919 % 500);
        writer.add(&user, older + 1, &value(i));
        writer.add(&user, older, &value(i + 1));
    }
    let (entries, key_range) = (writer.entries(), writer.key_range());
    let seq_range = writer.seq_range();
    let bytes = writer.finish();
    assert_eq!((entries, seq_range), (1000, Some((10, 1009))));
    let first = Bytes::from_static(b"k\0\0\0\0\0");
    assert_eq!(key_range.as_ref().map(|(k, _)| k), Some(&first));
    let written = Contents {
        bytes: bytes.len() as u64,
        entries,
        key_range,
        seq_range,
    };
    let read = |bytes: Bytes| {
        with_table(
            383,
            bytes,
            |_| {},
            |reader| {
                Box::pin(async move {
                    let reader = reader.unwrap();
                    (reader.blocks(), reader.verify().await.unwrap())
                })
            },
        )
    };
    let (blocks, contents) = read(bytes);
    assert!(blocks > 10, "{blocks} blocks");
    assert_eq!(contents, written);
    // A table without a write says so by its count, and has no ranges.
    let empty = SstWriter::new().finish();
    let nothing = Contents {
        bytes: empty.len() as u64,
        entries: 0,
        key_range: None,
        seq_range: None,
    };
    assert_eq!(read(empty), (0, nothing));
}
