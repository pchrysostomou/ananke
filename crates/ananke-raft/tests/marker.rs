//! The marker of a store with a number (D-306, ananke#43): one line with a sum, which no cut and no
//! changed byte leaves as another valid mark; and a mark of a later form, which nobody takes for a
//! loss.

use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_env::{Environment, File, FileSystem, OpenOptions};
use ananke_raft::store::{
    LaterStore, LostState, Marker, MarkerVariant, joining_mark, mark_store, mark_store_joining,
    mark_store_lost, marker, marker_bytes, marker_path, refuse_lost_store, whole_mark,
};
use ananke_storage::crc32c::crc32c;
use bytes::Bytes;

const DIR: &str = "/engine";
const STORE: u64 = 0x91ab_03c2_d4e5_f607;
const OTHER: u64 = 0x77e0_a1b2_c3d4_e5f6;

/// What `run` ends with on a machine of its own.
fn on_a_disk<T, F>(run: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let mut sim = Sim::new(SimConfig::new(306));
    let node = sim.add_node();
    let env = sim.env(node);
    let ended = Arc::new(Mutex::new(None));
    let (result, run) = (ended.clone(), run(env.clone()));
    env.spawn("marks", async move {
        let value = run.await;
        *result.lock().unwrap() = Some(value);
    });
    sim.run_for(Duration::from_secs(5));
    let value = ended.lock().unwrap().take();
    value.expect("it ends")
}

/// Puts `bytes` where the marker goes, as they are.
async fn put(env: &SimEnv, bytes: Vec<u8>) {
    let dir = Path::new(DIR);
    env.fs().create_dir_all(dir).await.unwrap();
    let options = OpenOptions::new().write(true).create(true).truncate(true);
    let file = env.fs().open(&marker_path(dir), options).await.unwrap();
    file.write_at(0, Bytes::from(bytes)).await.unwrap();
    file.sync().await.unwrap();
}

#[test]
fn a_mark_with_a_number_cut_at_any_byte_is_no_whole_one() {
    let read = |bytes: &[u8], variant| Marker::of_under(Some(bytes), variant);
    let mut read_whole = Vec::new();
    for variant in [MarkerVariant::Correct, MarkerVariant::NumberInTheSecondLine] {
        let mark = whole_mark(Some(STORE), variant);
        assert_eq!(read(&mark, variant), Marker::Whole(Some(STORE)));
        for cut in 0..mark.len() {
            match read(&mark[..cut], variant) {
                Marker::Lost(_) => {}
                says => read_whole.push((variant, cut, says)),
            }
        }
    }
    // The broken form: a cut behind the first line is a whole store without a number.
    let first_line = "ananke raft store\n".len();
    let broken = MarkerVariant::NumberInTheSecondLine;
    assert_eq!(read_whole, [(broken, first_line, Marker::Whole(None))]);
    // And the mark of an engine that is being made says lost, cut or not.
    let joining = joining_mark(STORE);
    assert!(joining.starts_with(b"ananke raft store lost\njoining 91ab03c2d4e5f607"));
    for cut in 0..=joining.len() {
        let says = read(&joining[..cut], MarkerVariant::Correct);
        assert!(matches!(says, Marker::Lost(_)), "cut {cut}: {says:?}");
    }
    assert_eq!(
        whole_mark(None, MarkerVariant::Correct),
        b"ananke raft store\n"
    );
}

/// A line whose sum is wrong is a loss like every other text (D-041), so its node re-seeds by itself.
/// Without the sum a changed digit is the mark of another store.
#[test]
fn a_mark_with_a_changed_byte_is_a_loss_and_never_another_stores() {
    let mark = whole_mark(Some(STORE), MarkerVariant::Correct);
    let mut others = 0;
    for at in 0..mark.len() {
        for change in 1..=u8::MAX {
            let mut harmed = mark.clone();
            harmed[at] ^= change;
            let says = Marker::of(Some(&harmed));
            let lost = matches!(says, Marker::Lost(_));
            assert!(lost, "byte {at}, changed by {change:02x}: {says:?}");
            let broken = Marker::of_under(Some(&harmed), MarkerVariant::SumNotCompared);
            others += u32::from(matches!(broken, Marker::Whole(Some(there)) if there != STORE));
        }
    }
    // Each of the sixteen digits can become any of the fifteen others.
    assert_eq!(others, 16 * 15);
}

#[test]
fn only_sixteen_digits_their_sum_and_the_end_of_the_line_are_a_number() {
    let line = |digits: &str| {
        let text = format!("ananke raft store {digits}");
        let sum = crc32c(text.as_bytes());
        format!("{text} crc {sum:08x}\n").into_bytes()
    };
    let right = line("91ab03c2d4e5f607");
    assert_eq!(right, whole_mark(Some(STORE), MarkerVariant::Correct));
    let mut lines: Vec<Vec<u8>> = [
        "0000000000000000",
        "91AB03C2D4E5F607",
        "+1ab03c2d4e5f607",
        "91ab03c2d4e5f60",
        "91ab03c2d4e5f6071",
        "91ab03c2d4e5f607 ",
    ]
    .map(line)
    .into();
    lines.push(b"ananke raft store 91ab03c2d4e5f607\n".to_vec());
    lines.push([right.as_slice(), b"\n"].concat());
    lines.push(right.to_ascii_uppercase());
    for line in lines {
        let says = Marker::of(Some(&line));
        let text = String::from_utf8_lossy(&line);
        assert!(matches!(says, Marker::Lost(_)), "{text:?}: {says:?}");
    }
}

#[test]
fn a_mark_of_a_later_version_is_no_loss_and_nobody_writes_over_it() {
    for (rest, form) in [
        ("2\n", 2),
        ("2", 2),
        ("3 store 91ab03c2d4e5f607\nand a line\n", 3),
        ("99999999999999999999\n", u32::MAX),
    ] {
        let mark = format!("ananke raft store form {rest}").into_bytes();
        assert_eq!(Marker::of(Some(&mark)), Marker::Later(form));
        let broken = Marker::of_under(Some(&mark), MarkerVariant::LaterIsLost);
        assert!(matches!(broken, Marker::Lost(_)), "{broken:?}");
        let written = mark.clone();
        let (refused, marked, left) = on_a_disk(move |env| async move {
            let dir = Path::new(DIR);
            put(&env, written).await;
            let refused = refuse_lost_store(&env, dir).await.unwrap_err();
            let mut marked = Vec::new();
            for store in [None, Some(STORE)] {
                marked.push(mark_store(&env, dir, store).await.is_err());
            }
            let left = marker_bytes(&env, dir).await.unwrap();
            (refused, marked, left.unwrap().to_vec())
        });
        assert!(LostState::from_io(&refused).is_none(), "{refused}");
        let inner = refused.get_ref().and_then(|inner| inner.downcast_ref());
        assert_eq!(inner, Some(&LaterStore(form)));
        assert!(!refused.to_string().contains("give up"), "{refused}");
        assert_eq!((marked, left), (vec![true, true], mark));
    }
}

/// A number is written where nothing is marked yet, and over the mark of an engine that is being
/// made for the same store. Every other mark stays.
#[test]
fn a_number_goes_over_no_other_mark() {
    let lost = [b"ananke raft store lost\n".as_slice(), b"a hole\n"].concat();
    for (before, taken) in [
        (None, true),
        (Some(joining_mark(STORE)), true),
        (Some(whole_mark(Some(STORE), MarkerVariant::Correct)), true),
        (Some(joining_mark(OTHER)), false),
        (Some(whole_mark(Some(OTHER), MarkerVariant::Correct)), false),
        (Some(whole_mark(None, MarkerVariant::Correct)), false),
        (Some(lost), false),
    ] {
        let there = before.clone();
        let (marked, left) = on_a_disk(move |env| async move {
            let dir = Path::new(DIR);
            env.fs().create_dir_all(dir).await.unwrap();
            if let Some(bytes) = there {
                put(&env, bytes).await;
            }
            let marked = mark_store(&env, dir, Some(STORE)).await.is_ok();
            (marked, marker_bytes(&env, dir).await.unwrap())
        });
        let whole = whole_mark(Some(STORE), MarkerVariant::Correct);
        let expected = if taken { Some(whole) } else { before.clone() };
        let left = left.map(|bytes| bytes.to_vec());
        assert_eq!((marked, left), (taken, expected), "{before:?}");
    }
}

/// A start opens a store with a number as it opens one without. The mark without a number stays
/// what it was, and does not take a number away.
#[test]
fn a_server_without_numbers_leaves_a_number_where_it_is() {
    let says = on_a_disk(|env| async move {
        let dir = Path::new(DIR);
        env.fs().create_dir_all(dir).await.unwrap();
        mark_store_joining(&env, dir, STORE).await.unwrap();
        let joining = marker(&env, dir).await.unwrap();
        mark_store(&env, dir, Some(STORE)).await.unwrap();
        mark_store(&env, dir, None).await.unwrap();
        let named = marker(&env, dir).await.unwrap();
        mark_store_lost(&env, dir, "a hole").await.unwrap();
        mark_store(&env, dir, None).await.unwrap();
        (joining, named, marker_bytes(&env, dir).await.unwrap())
    });
    let joining = Marker::Lost(format!("joining {STORE:016x}"));
    let bytes = Some(Bytes::from_static(b"ananke raft store\n"));
    assert_eq!(says, (joining, Marker::Whole(Some(STORE)), bytes));
}
