//! The write-ahead log under the simulator without faults: framing, recovery's stop
//! rule, group commit. The crash sweep with every fault on is `sim/wal.rs`.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use ananke_env::sim::{Refused, Sim, SimConfig};
use ananke_env::{Environment, File, FileSystem, OpenOptions, TraceEvent, WalStop, WalStopReason};
use ananke_storage::crc32c::crc32c;
use ananke_storage::wal::{HEADER_LEN, LogDamaged, encode_record, segment_path};
use ananke_storage::{CoveredStop, HeadGap, HeadGapPolicy, Recovery, Variant, Wal, WalConfig};
use bytes::Bytes;

const DIR: &str = "/wal";

fn config(variant: Variant) -> WalConfig {
    config_at(variant, 1)
}

/// The log as `variant` would open it with the caller's tables holding everything
/// below `expected_head`.
fn config_at(variant: Variant, expected_head: u64) -> WalConfig {
    WalConfig {
        dir: DIR.into(),
        segment_bytes: 256,
        variant,
        expected_head,
        refuse_damage: false,
        head_gap: HeadGapPolicy::Discard,
    }
}

type Out<T> = Arc<Mutex<Option<T>>>;

fn out<T>() -> Out<T> {
    Arc::new(Mutex::new(None))
}

fn take<T>(out: &Out<T>) -> T {
    out.lock().unwrap().take().expect("the task finished")
}

/// Writes `bytes` as segment `segment`, durably.
async fn write_segment<E: Environment>(env: &E, segment: u64, bytes: Vec<u8>) {
    let fs = env.fs();
    fs.create_dir_all(Path::new(DIR)).await.unwrap();
    let file = fs
        .open(
            &segment_path(Path::new(DIR), segment),
            OpenOptions::new().write(true).create_new(true),
        )
        .await
        .unwrap();
    file.write_at(0, Bytes::from(bytes)).await.unwrap();
    file.sync().await.unwrap();
    fs.sync_dir(Path::new(DIR)).await.unwrap();
}

/// Records numbered from `first`.
fn records(first: u64, payloads: &[&[u8]]) -> Vec<u8> {
    let mut buf = Vec::new();
    for (i, payload) in payloads.iter().enumerate() {
        encode_record(&mut buf, first + i as u64, payload);
    }
    buf
}

fn payload(i: u64) -> Bytes {
    Bytes::from(vec![
        u8::try_from(i % 251).unwrap();
        usize::try_from(i % 40).unwrap()
    ])
}

#[test]
fn an_empty_directory_recovers_nothing_and_starts_segment_one() {
    let mut sim = Sim::new(SimConfig::new(1));
    let node = sim.add_node();
    let env = sim.env(node);
    let result: Out<(Recovery, Vec<std::path::PathBuf>)> = out();
    let r = result.clone();
    env.clone().spawn("open", async move {
        let (_wal, recovery) = Wal::open(env.clone(), config(Variant::Correct))
            .await
            .unwrap();
        let names = env.fs().read_dir(Path::new(DIR)).await.unwrap();
        *r.lock().unwrap() = Some((recovery, names));
    });
    sim.run_for(Duration::from_millis(1));
    let (recovery, names) = take(&result);
    assert_eq!(
        recovery,
        Recovery {
            first_seq: 1,
            head_gap: None,
            covered_stops: vec![],
            records: vec![],
            stop: None,
            discarded: 0,
            next_seq: 1
        }
    );
    assert_eq!(names, vec![std::path::PathBuf::from("000001.wal")]);
}

#[test]
fn records_come_back_in_order_after_reopen_across_segments() {
    let mut sim = Sim::new(SimConfig::new(2));
    let node = sim.add_node();
    let env = sim.env(node);
    let seqs: Out<Vec<u64>> = out();
    let s = seqs.clone();
    env.clone().spawn("writer", async move {
        let (wal, _) = Wal::open(env, config(Variant::Correct)).await.unwrap();
        let mut got = Vec::new();
        for i in 0..60 {
            let append = wal.append(payload(i));
            assert_eq!(append.seq(), i + 1, "the number is known at enqueue");
            got.push(append.await.unwrap());
        }
        *s.lock().unwrap() = Some(got);
    });
    sim.run_for(Duration::from_millis(1));
    assert_eq!(take(&seqs), (1..=60).collect::<Vec<_>>());
    let opened = sim
        .trace()
        .iter()
        .filter(|r| matches!(r.event, TraceEvent::WalSegmentOpened { .. }))
        .count();
    assert!(
        opened > 2,
        "60 records of up to 40 bytes span several 256-byte segments, got {opened}"
    );

    let env = sim.env(node);
    let result: Out<Recovery> = out();
    let r = result.clone();
    env.clone().spawn("reader", async move {
        let (_wal, recovery) = Wal::open(env, config(Variant::Correct)).await.unwrap();
        *r.lock().unwrap() = Some(recovery);
    });
    sim.run_for(Duration::from_millis(1));
    let recovery = take(&result);
    assert_eq!(recovery.records, (0..60).map(payload).collect::<Vec<_>>());
    assert_eq!(
        (recovery.stop, recovery.discarded, recovery.next_seq),
        (None, 0, 61)
    );
}

#[test]
fn concurrent_appenders_share_syncs() {
    let mut fewer_syncs_than_records = 0;
    for seed in 0..20 {
        let mut sim = Sim::new(SimConfig::new(seed));
        let node = sim.add_node();
        let env = sim.env(node);
        let seqs: Out<Vec<u64>> = Arc::new(Mutex::new(Some(Vec::new())));
        let opened: Out<Arc<Wal<_>>> = out();
        let o = opened.clone();
        env.clone().spawn("open", async move {
            let (wal, _) = Wal::open(env, config(Variant::Correct)).await.unwrap();
            *o.lock().unwrap() = Some(Arc::new(wal));
        });
        sim.run_for(Duration::from_millis(1));
        let wal = take(&opened);
        for _ in 0..4 {
            let (wal, seqs) = (wal.clone(), seqs.clone());
            sim.env(node).spawn("appender", async move {
                for i in 0..8 {
                    let seq = wal.append(payload(i)).await.unwrap();
                    seqs.lock().unwrap().as_mut().unwrap().push(seq);
                }
            });
        }
        drop(wal);
        sim.run_for(Duration::from_millis(1));
        let mut got = take(&seqs);
        got.sort_unstable();
        assert_eq!(got, (1..=32).collect::<Vec<_>>(), "seed {seed}");
        let syncs = sim
            .trace()
            .iter()
            .filter(|r| matches!(r.event, TraceEvent::WalSynced { .. }))
            .count();
        assert!(syncs <= 32, "seed {seed}: {syncs} syncs for 32 records");
        fewer_syncs_than_records += usize::from(syncs < 32);
    }
    assert!(
        fewer_syncs_than_records > 0,
        "no seed ever grouped two records under one sync"
    );
}

/// Recovers with `variant` after the segments were written by hand; the log is
/// dropped at once so the directory shows recovery's cleanup.
fn recover(sim: &mut Sim, node: ananke_env::NodeId, variant: Variant) -> (Recovery, Vec<String>) {
    recover_at(sim, node, variant, 1)
}

/// As [`recover`], with the caller's tables holding everything below `expected_head`.
fn recover_at(
    sim: &mut Sim,
    node: ananke_env::NodeId,
    variant: Variant,
    expected_head: u64,
) -> (Recovery, Vec<String>) {
    let env = sim.env(node);
    let result: Out<(Recovery, Vec<String>)> = out();
    let r = result.clone();
    env.clone().spawn("recover", async move {
        let (wal, recovery) = Wal::open(env.clone(), config_at(variant, expected_head))
            .await
            .unwrap();
        drop(wal);
        let names = env.fs().read_dir(Path::new(DIR)).await.unwrap();
        let names = names.iter().map(|n| n.display().to_string()).collect();
        *r.lock().unwrap() = Some((recovery, names));
    });
    sim.run_for(Duration::from_millis(1));
    take(&result)
}

#[test]
fn recovery_stops_at_a_torn_record_cuts_it_and_discards_later_segments() {
    let mut sim = Sim::new(SimConfig::new(3));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("setup", async move {
        let mut one = records(1, &[b"alpha", b"beta"]);
        let good = one.len() as u64;
        one.extend_from_slice(&records(3, &[b"gamma"])[..HEADER_LEN + 2]);
        write_segment(&env, 1, one).await;
        write_segment(&env, 2, records(3, &[b"delta"])).await;
        assert_eq!(good, 2 * HEADER_LEN as u64 + 9);
    });
    sim.run_for(Duration::from_millis(1));
    let (recovery, names) = recover(&mut sim, node, Variant::Correct);
    assert_eq!(
        recovery.records,
        vec![Bytes::from("alpha"), Bytes::from("beta")]
    );
    assert_eq!(
        recovery.stop,
        Some(WalStop {
            segment: 1,
            offset: 2 * HEADER_LEN as u64 + 9,
            reason: WalStopReason::TornRecord
        })
    );
    assert_eq!((recovery.discarded, recovery.next_seq), (1, 3));
    // Segment 1 was cut; segment 2 was discarded and the fresh segment numbered past
    // it, since a segment number is never reused.
    assert_eq!(names, ["000001.wal", "000003.wal"]);
    assert_eq!(
        sim.durable_contents(node, &segment_path(Path::new(DIR), 1))
            .map(|b| b.len()),
        Some(2 * HEADER_LEN + 9)
    );
    assert_eq!(
        sim.durable_contents(node, &segment_path(Path::new(DIR), 3))
            .map(|b| b.len()),
        Some(0)
    );
    assert!(sim.trace().iter().any(|r| r.event
        == TraceEvent::WalTruncated {
            segment: 1,
            len: 2 * HEADER_LEN as u64 + 9
        }));
    // A second recovery is clean.
    let (again, _) = recover(&mut sim, node, Variant::Correct);
    assert_eq!(again.records.len(), 2);
    assert_eq!((again.stop, again.discarded, again.next_seq), (None, 0, 3));
}

#[test]
fn recovery_stops_at_a_bad_checksum_unless_the_variant_skips_it() {
    for variant in [Variant::Correct, Variant::NoChecksum] {
        let mut sim = Sim::new(SimConfig::new(4));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("setup", async move {
            let mut one = records(1, &[b"alpha", b"beta", b"gamma"]);
            // Flip one bit of "beta"'s payload.
            let beta = HEADER_LEN + 5 + HEADER_LEN;
            one[beta] ^= 0x10;
            write_segment(&env, 1, one).await;
        });
        sim.run_for(Duration::from_millis(1));
        let (recovery, _) = recover(&mut sim, node, variant);
        match variant {
            Variant::Correct => {
                assert_eq!(recovery.records, vec![Bytes::from("alpha")]);
                assert_eq!(
                    recovery.stop,
                    Some(WalStop {
                        segment: 1,
                        offset: HEADER_LEN as u64 + 5,
                        reason: WalStopReason::BadChecksum
                    })
                );
            }
            _ => {
                // The bug: the flipped byte comes back as data.
                assert_eq!(
                    recovery.records,
                    vec![
                        Bytes::from("alpha"),
                        Bytes::from("reta"),
                        Bytes::from("gamma")
                    ]
                );
                assert_eq!(recovery.stop, None);
            }
        }
    }
}

/// A hole in the segment numbers is not a stop while the records stay contiguous:
/// a discarded segment's number is never reused, so holes are normal. A segment that
/// went missing with records in it shows as a gap at the next segment's first record
/// (`recovery_stops_at_a_gap_in_the_numbering`).
#[test]
fn a_hole_in_the_segment_numbers_is_not_a_stop_while_the_records_are_contiguous() {
    let mut sim = Sim::new(SimConfig::new(5));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("setup", async move {
        write_segment(&env, 1, records(1, &[b"alpha"])).await;
        write_segment(&env, 3, records(2, &[b"gamma"])).await;
    });
    sim.run_for(Duration::from_millis(1));
    let (recovery, names) = recover(&mut sim, node, Variant::Correct);
    assert_eq!(
        recovery.records,
        vec![Bytes::from("alpha"), Bytes::from("gamma")]
    );
    assert_eq!(recovery.stop, None);
    assert_eq!((recovery.discarded, recovery.next_seq), (0, 3));
    // The fresh segment is numbered past the highest one held.
    assert_eq!(names, ["000001.wal", "000003.wal", "000004.wal"]);
}

/// A first record past the expected head is a missing head: refused, the open fails
/// and touches nothing; discarded, the whole log goes and a fresh segment starts at
/// the head (D-022).
#[test]
fn a_missing_head_is_refused_or_discards_the_log() {
    let mut sim = Sim::new(SimConfig::new(7));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("setup", async move {
        write_segment(&env, 1, records(3, &[b"gamma", b"delta"])).await;
        write_segment(&env, 2, records(5, &[b"epsilon"])).await;
    });
    sim.run_for(Duration::from_millis(1));
    /// What an open produced: the recovery, or the head gap the error carried, and
    /// the directory listing after it.
    type Outcome = (Result<Recovery, Option<HeadGap>>, Vec<String>);
    let open = |sim: &mut Sim, policy: HeadGapPolicy| {
        let env = sim.env(node);
        let result: Out<Outcome> = out();
        let r = result.clone();
        env.clone().spawn("open", async move {
            let mut config = config(Variant::Correct);
            config.head_gap = policy;
            let outcome = match Wal::open(env.clone(), config).await {
                Ok((wal, recovery)) => {
                    drop(wal);
                    Ok(recovery)
                }
                Err(e) => Err(HeadGap::from_io(&e)),
            };
            let names = env.fs().read_dir(Path::new(DIR)).await.unwrap();
            let names = names.iter().map(|n| n.display().to_string()).collect();
            *r.lock().unwrap() = Some((outcome, names));
        });
        sim.run_for(Duration::from_millis(1));
        take(&result)
    };
    let (refused, names) = open(&mut sim, HeadGapPolicy::Refuse);
    assert_eq!(
        refused.unwrap_err(),
        Some(HeadGap {
            expected: 1,
            found: 3
        })
    );
    assert_eq!(names, ["000001.wal", "000002.wal"]);
    assert_eq!(
        sim.durable_contents(node, &segment_path(Path::new(DIR), 1))
            .map(|b| b.len()),
        Some(2 * HEADER_LEN + 10),
        "nothing was cut"
    );
    let (discarded, names) = open(&mut sim, HeadGapPolicy::Discard);
    let recovery = discarded.unwrap();
    assert_eq!(recovery.head_gap, Some((1, 3)));
    assert!(recovery.records.is_empty());
    assert_eq!(
        recovery.stop,
        Some(WalStop {
            segment: 1,
            offset: 0,
            reason: WalStopReason::Gap {
                expected: 1,
                found: 3
            }
        })
    );
    // Every segment is removed rather than cut, so a lost sync cannot bring the
    // old records back; the fresh segment is numbered past them all.
    assert_eq!((recovery.discarded, recovery.next_seq), (2, 1));
    assert_eq!(names, ["000003.wal"]);
    let gaps: Vec<(u64, u64, bool)> = sim
        .trace()
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::HeadGap {
                expected,
                found,
                discarded,
            } => Some((expected, found, discarded)),
            _ => None,
        })
        .collect();
    assert_eq!(gaps, [(1, 3, false), (1, 3, true)]);
}

/// A segment that ends early because the sync of its last group was lost, followed
/// by an intact next segment, reads as a hole; the sequence numbers catch it.
#[test]
fn recovery_stops_at_a_gap_in_the_numbering() {
    let mut sim = Sim::new(SimConfig::new(6));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("setup", async move {
        write_segment(&env, 1, records(1, &[b"alpha", b"beta"])).await;
        // Record 3 never reached the disk; segment 2 starts at 4.
        write_segment(&env, 2, records(4, &[b"delta", b"epsilon"])).await;
    });
    sim.run_for(Duration::from_millis(1));
    let (recovery, names) = recover(&mut sim, node, Variant::Correct);
    assert_eq!(
        recovery.records,
        vec![Bytes::from("alpha"), Bytes::from("beta")]
    );
    assert_eq!(
        recovery.stop,
        Some(WalStop {
            segment: 2,
            offset: 0,
            reason: WalStopReason::Gap {
                expected: 3,
                found: 4
            }
        })
    );
    assert_eq!((recovery.discarded, recovery.next_seq), (0, 3));
    // Segment 2 was cut to nothing and reopened fresh as the next segment.
    assert_eq!(names, ["000001.wal", "000002.wal", "000003.wal"]);
}

/// Records numbered from `first`, each payload tagged with which writing it came
/// from, so a stale copy of a number can be told from the live one.
fn tagged(first: u64, count: u64, tag: &str) -> Vec<u8> {
    let mut buf = Vec::new();
    for i in 0..count {
        encode_record(
            &mut buf,
            first + i,
            format!("{tag}-{}", first + i).as_bytes(),
        );
    }
    buf
}

/// The tag each recovered record carries.
fn tags(recovery: &Recovery) -> Vec<String> {
    recovery
        .records
        .iter()
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .collect()
}

/// The supersedes in the trace: `(segment, expected, found, dropped)`.
fn supersedes(sim: &Sim) -> Vec<(u64, u64, u64, u64)> {
    sim.trace()
        .iter()
        .filter_map(|r| match r.event {
            TraceEvent::WalSuperseded {
                segment,
                expected,
                found,
                dropped,
            } => Some((segment, expected, found, dropped)),
            _ => None,
        })
        .collect()
}

/// D-062, the state the nightly found at seed 3123, built by hand. A previous
/// recovery cut segment 14 to nothing; the disk lied about the sync of that cut and
/// the crash after it dropped the truncation, so segment 14 came back whole, holding
/// 166..=172 under numbers the log had re-issued to the live segment 15. The tables
/// hold through 171, so the engine opens the log expecting its head at 172.
///
/// Segment 15's first record, 165, is *behind* the reading: segments are created in
/// increasing order, so segment 15 is the later writing and its numbers supersede
/// segment 14's copies. The correct log drops the stale seven and returns the live
/// thirteen; the variant that trusts the earlier segment takes the stale copies for
/// current, stops, and destroys the thirteen acknowledged records behind them —
/// which is the violation the nightly reported ("record 166 came back changed").
// PROPOSED(D-062): the WAL's supersede rule.
#[test]
fn a_segment_a_betrayed_cut_brought_back_whole_is_superseded_by_the_live_one() {
    for variant in [Variant::Correct, Variant::TrustsAStaleSegment] {
        let mut sim = Sim::new(SimConfig::new(8));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("setup", async move {
            write_segment(&env, 13, tagged(152, 13, "old")).await;
            write_segment(&env, 14, tagged(166, 7, "stale")).await;
            write_segment(&env, 15, tagged(165, 13, "live")).await;
        });
        sim.run_for(Duration::from_millis(1));
        let (recovery, names) = recover_at(&mut sim, node, variant, 172);
        match variant {
            Variant::Correct => {
                assert_eq!(recovery.first_seq, 165);
                assert_eq!(
                    tags(&recovery),
                    (165..=177)
                        .map(|s| format!("live-{s}"))
                        .collect::<Vec<String>>(),
                    "every record comes from the live segment"
                );
                assert_eq!((recovery.stop, recovery.next_seq), (None, 178));
                assert_eq!(
                    supersedes(&sim),
                    [(15, 173, 165, 7)],
                    "segment 15 superseded segment 14's seven stale records"
                );
                // Nothing was cut: with no stop, the stale segment stays on disk and
                // is superseded again at the next open until a flush deletes it.
                assert_eq!(
                    names,
                    ["000013.wal", "000014.wal", "000015.wal", "000016.wal"]
                );
            }
            _ => {
                // The bug: the resurrected segment is taken for current.
                assert_eq!(recovery.first_seq, 166);
                assert_eq!(
                    tags(&recovery),
                    (166..=172)
                        .map(|s| format!("stale-{s}"))
                        .collect::<Vec<String>>(),
                    "the stale copies came back as current"
                );
                assert_eq!(
                    recovery.stop,
                    Some(WalStop {
                        segment: 15,
                        offset: 0,
                        reason: WalStopReason::Gap {
                            expected: 173,
                            found: 165
                        }
                    }),
                    "the live segment reads as an ordinary gap and stops recovery"
                );
                assert_eq!(recovery.next_seq, 173);
                assert!(supersedes(&sim).is_empty());
                // The live segment was cut to nothing: thirteen acknowledged records
                // gone, and the stale 172 above the tables' 171 to be replayed.
                assert_eq!(
                    sim.durable_contents(node, &segment_path(Path::new(DIR), 15))
                        .map(|b| b.len()),
                    Some(0)
                );
            }
        }
    }
}

/// D-062's other shape: the betrayed cut was to a shorter length, not to nothing, so
/// the stale records come back *behind* live ones in the same segment and contiguous
/// with them — segment 1 holds the live 100..=110 and the stale 111..=120 a cut had
/// removed, and segment 2 holds the live 111..=118 written after that cut. Nothing in
/// segment 1 is ill-formed, so only segment 2's backwards first record can tell the
/// two writings apart. The tables here hold only through 99, so the head guard the
/// forward jump uses cannot help: it is the direction of the jump that decides.
// PROPOSED(D-062): the WAL's supersede rule.
#[test]
fn a_betrayed_cut_to_a_shorter_length_is_superseded_below_the_expected_head_too() {
    for variant in [Variant::Correct, Variant::TrustsAStaleSegment] {
        let mut sim = Sim::new(SimConfig::new(9));
        let node = sim.add_node();
        let env = sim.env(node);
        env.clone().spawn("setup", async move {
            let mut one = tagged(100, 11, "live");
            one.extend_from_slice(&tagged(111, 10, "stale"));
            write_segment(&env, 1, one).await;
            write_segment(&env, 2, tagged(111, 8, "live")).await;
        });
        sim.run_for(Duration::from_millis(1));
        let (recovery, _names) = recover_at(&mut sim, node, variant, 100);
        assert_eq!(recovery.first_seq, 100);
        match variant {
            Variant::Correct => {
                assert_eq!(
                    tags(&recovery),
                    (100..=118)
                        .map(|s| format!("live-{s}"))
                        .collect::<Vec<String>>(),
                    "the stale tail is dropped and the live records are whole"
                );
                assert_eq!((recovery.stop, recovery.next_seq), (None, 119));
                assert_eq!(supersedes(&sim), [(2, 121, 111, 10)]);
            }
            _ => {
                // The bug: ten stale records returned as current and the live
                // 111..=118 cut away behind them.
                assert_eq!(
                    tags(&recovery)[11..],
                    (111..=120)
                        .map(|s| format!("stale-{s}"))
                        .collect::<Vec<String>>()
                );
                assert_eq!(
                    recovery.stop,
                    Some(WalStop {
                        segment: 2,
                        offset: 0,
                        reason: WalStopReason::Gap {
                            expected: 121,
                            found: 111
                        }
                    })
                );
                assert_eq!(recovery.next_seq, 121);
                assert!(supersedes(&sim).is_empty());
            }
        }
    }
}

/// D-062's narrowing, and the guard that carries it: the rule fires only at a
/// segment's **first** record. What warrants superseding is the order in which
/// segments are created — a file whose first record is behind the reading was written
/// after every file read before it, so its copies of those numbers are the later
/// writing's. Inside a segment there is no such warrant. The bytes after a backwards
/// jump mid-file belong to no writing the reader can name: the tail of an earlier,
/// longer writing that the re-issued records did not cover, a stray write, a
/// corruption the checksums happened not to catch. The reader cannot tell, so it
/// stops at the jump and keeps every record it has read.
///
/// Segment 1 holds the live 100..=112 and then, at a non-zero offset, a tail numbered
/// from 109 again. Recovery returns the thirteen live records whole and stops at the
/// jump, cutting the stale tail away. Superseding there instead would drop the live
/// 109..=112 and hand back the stale copies in their place — which is why the guard
/// is not decoration: delete `at == 0` from `parse_segment` and this test fails, while
/// the other ten in this file and the pinned seed 3123 all still pass.
///
/// Both readers behave alike here, which is the point: this shape is outside what
/// D-062 changed, and the pair's difference is at a segment's first record only.
// PROPOSED(D-062): the WAL's supersede rule.
#[test]
fn a_backwards_jump_inside_a_segment_is_still_a_stop_and_keeps_the_live_records() {
    for variant in [Variant::Correct, Variant::TrustsAStaleSegment] {
        let mut sim = Sim::new(SimConfig::new(10));
        let node = sim.add_node();
        let env = sim.env(node);
        let live = tagged(100, 13, "live");
        // The jump is at the first byte after the live records, never at zero.
        let at = live.len() as u64;
        assert!(at > 0);
        env.clone().spawn("setup", async move {
            let mut one = live;
            one.extend_from_slice(&tagged(109, 4, "stale"));
            write_segment(&env, 1, one).await;
        });
        sim.run_for(Duration::from_millis(1));
        let (recovery, names) = recover_at(&mut sim, node, variant, 100);
        assert_eq!(recovery.first_seq, 100);
        assert_eq!(
            tags(&recovery),
            (100..=112)
                .map(|s| format!("live-{s}"))
                .collect::<Vec<String>>(),
            "the live records are kept whole and no stale copy is returned"
        );
        assert_eq!(
            recovery.stop,
            Some(WalStop {
                segment: 1,
                offset: at,
                reason: WalStopReason::Gap {
                    expected: 113,
                    found: 109
                }
            }),
            "a backwards jump that is not a segment's first record is still a gap"
        );
        assert_eq!((recovery.discarded, recovery.next_seq), (0, 113));
        assert!(
            supersedes(&sim).is_empty(),
            "nothing is superseded away from a segment's first record"
        );
        // The stale tail was cut off and the live records left on disk.
        assert_eq!(
            sim.durable_contents(node, &segment_path(Path::new(DIR), 1))
                .map(|b| b.len()),
            Some(usize::try_from(at).unwrap())
        );
        assert_eq!(names, ["000001.wal", "000002.wal"]);
    }
}

/// D-266: what is left of a log whose third segment cannot be read to its end. The tables
/// hold everything through 35, so the caller opens it with its head at 36, and the flush has
/// deleted the segments before the third.
struct Left {
    name: &'static str,
    /// The segments from the third on.
    segments: Vec<Vec<u8>>,
    /// The first byte that cannot be read, in the third.
    offset: u64,
    /// Why it cannot.
    reason: WalStopReason,
    /// Whether a crash alone leaves it: the next write, cut short in the segment that was
    /// written last.
    cut_short: bool,
}

/// Every way in which the first record of a log can be torn, one with a bad checksum, and a torn
/// one that is not the first.
fn left() -> Vec<Left> {
    let torn = |seq, kept| records(seq, &[b"gamma"])[..kept].to_vec();
    let whole = || records(36, &[b"alpha", b"beta"]);
    let mut rotten = whole();
    rotten[HEADER_LEN] ^= 1;
    let left = |name, segments, cut_short| Left {
        name,
        segments,
        offset: 0,
        reason: WalStopReason::TornRecord,
        cut_short,
    };
    let mut second = records(34, &[b"zeta"]);
    let offset = second.len() as u64;
    second.extend_from_slice(&torn(35, 7));
    vec![
        left("at the head", vec![torn(36, HEADER_LEN + 2)], true),
        left(
            "at the head, all but its header gone",
            vec![torn(36, HEADER_LEN)],
            true,
        ),
        left("its header torn", vec![torn(36, HEADER_LEN - 1)], true),
        left("below the head", vec![torn(35, HEADER_LEN + 2)], false),
        left("past the head", vec![torn(37, HEADER_LEN + 2)], false),
        left(
            "at the head, a segment after it",
            vec![torn(36, HEADER_LEN + 2), whole()],
            false,
        ),
        left(
            "its header torn, a segment after it",
            vec![torn(36, 7), whole()],
            false,
        ),
        Left {
            reason: WalStopReason::BadChecksum,
            ..left("at the head, a bad checksum", vec![rotten], false)
        },
        Left {
            offset,
            ..left(
                "below the head, a whole one before it, its header torn",
                vec![second],
                false,
            )
        },
    ]
}

/// Opens the log with its head at 36, and drops it at once: what the open found, or
/// for what damage it refused the log, and the segments that are there after it.
fn open_once(
    sim: &mut Sim,
    env: &(impl Environment + 'static),
    variant: Variant,
    refuse_damage: bool,
) -> (Result<Recovery, LogDamaged>, Vec<String>) {
    let result = out();
    let (env, r) = (env.clone(), result.clone());
    env.clone().spawn("recover", async move {
        let config = WalConfig {
            refuse_damage,
            ..config_at(variant, 36)
        };
        let opened = Wal::open(env.clone(), config).await;
        let opened = opened.map(|(_, recovery)| recovery);
        let opened = opened.map_err(|error| LogDamaged::from_io(&error).expect("damage"));
        let names = env.fs().read_dir(Path::new(DIR)).await.unwrap();
        let names = names.iter().map(|n| n.display().to_string()).collect();
        *r.lock().unwrap() = Some((opened, names));
    });
    sim.run_for(Duration::from_millis(1));
    take(&result)
}

/// D-266: the write that a crash cut short is no damage, also where the log begins with it. The
/// open cuts it and gives its number again. A torn record that the tables hold, one behind
/// records that are missing, one that is not in the last segment and a bad checksum are damage
/// as before: an open that refuses damage touches nothing, and another one skips the segment and
/// reads on. The variant takes the write that was cut short for damage too.
#[test]
fn a_torn_record_that_the_log_begins_with_is_judged_by_its_own_number() {
    for variant in [Variant::Correct, Variant::TornFirstRecordIsDamage] {
        for refuse in [true, false] {
            for left in left() {
                let of = format!("{}, {variant:?}, refuses {refuse}", left.name);
                let mut sim = Sim::new(SimConfig::new(36));
                let node = sim.add_node();
                let env = sim.env(node);
                let (segments, e) = (left.segments.clone(), env.clone());
                env.spawn("setup", async move {
                    for (segment, bytes) in (3..).zip(segments) {
                        write_segment(&e, segment, bytes).await;
                    }
                });
                sim.run_for(Duration::from_millis(1));
                let on_disk = |sim: &Sim| {
                    let path = segment_path(Path::new(DIR), 3);
                    sim.durable_contents(node, &path).map(|bytes| bytes.len())
                };
                let before = on_disk(&sim);
                let stop = WalStop {
                    segment: 3,
                    offset: left.offset,
                    reason: left.reason,
                };
                let (opened, names) = open_once(&mut sim, &env, variant, refuse);
                if left.cut_short && variant == Variant::Correct {
                    let recovery = opened.expect(&of);
                    assert_eq!(recovery.stop, Some(stop), "{of}");
                    assert!(recovery.covered_stops.is_empty(), "{of}");
                    assert_eq!((recovery.records.len(), recovery.next_seq), (0, 36), "{of}");
                    assert_eq!(on_disk(&sim), Some(0), "{of}");
                    assert_eq!(names, ["000003.wal", "000004.wal"], "{of}");
                    // The next open finds nothing to stop at.
                    let recovery = open_once(&mut sim, &env, variant, true).0.expect(&of);
                    assert_eq!((recovery.stop, recovery.next_seq), (None, 36), "{of}");
                    assert!(recovery.covered_stops.is_empty(), "{of}");
                    continue;
                }
                assert_eq!(on_disk(&sim), before, "{of}");
                let whole = left.segments.len() > 1;
                if refuse {
                    let damaged = LogDamaged {
                        stop: None,
                        covered: vec![stop],
                    };
                    assert_eq!(opened, Err(damaged), "{of}");
                    assert_eq!(names.len(), left.segments.len(), "{of}");
                } else {
                    let recovery = opened.expect(&of);
                    let resumed = whole.then_some(36);
                    let skipped = CoveredStop {
                        stop,
                        from: (left.offset > 0).then_some(35),
                        resumed,
                    };
                    assert_eq!(recovery.covered_stops, [skipped], "{of}");
                    let read = if whole { 2 } else { 0 };
                    assert_eq!(
                        (recovery.stop, recovery.records.len()),
                        (None, read),
                        "{of}"
                    );
                    assert_eq!(recovery.next_seq, 36 + read as u64, "{of}");
                }
            }
        }
    }
}

/// D-266: a store that a snapshot has just built has a head past 1 and no segment. The crash cuts
/// its first write short. The next one gets the same number, and both opens after it hold it.
#[test]
fn the_numbering_goes_on_at_the_head_after_a_torn_first_record() {
    let mut sim = Sim::new(SimConfig::new(37));
    let node = sim.add_node();
    let env = sim.env(node);
    let appended = out();
    let (e, a) = (env.clone(), appended.clone());
    env.spawn("append", async move {
        write_segment(&e, 1, records(36, &[b"gamma"])[..HEADER_LEN + 2].to_vec()).await;
        let config = WalConfig {
            refuse_damage: true,
            ..config_at(Variant::Correct, 36)
        };
        let (wal, _) = Wal::open(e.clone(), config).await.unwrap();
        let first = wal.append(Bytes::from("delta")).await.unwrap();
        *a.lock().unwrap() = Some((first, wal.append(Bytes::from("epsilon")).await.unwrap()));
    });
    sim.run_for(Duration::from_millis(1));
    assert_eq!(take(&appended), (36, 37));
    for _ in 0..2 {
        let recovery = open_once(&mut sim, &env, Variant::Correct, true).0.unwrap();
        assert_eq!(recovery.records, ["delta", "epsilon"].map(Bytes::from));
        assert_eq!((recovery.first_seq, recovery.next_seq), (36, 38));
        assert_eq!((recovery.stop, recovery.covered_stops.len()), (None, 0));
    }
}

/// Opens the log on `env` and returns it with the node still running.
fn opened<E: Environment>(sim: &mut Sim, env: &E) -> Arc<Wal<E>> {
    let opened: Out<Arc<Wal<E>>> = out();
    let (env, o) = (env.clone(), opened.clone());
    env.clone().spawn("open", async move {
        let (wal, _) = Wal::open(env, config(Variant::Correct)).await.unwrap();
        *o.lock().unwrap() = Some(Arc::new(wal));
    });
    sim.run_for(Duration::from_millis(1));
    take(&opened)
}

/// Polls `future` once, with nobody to wake.
fn poll_once<T>(future: &mut Pin<Box<impl Future<Output = T>>>) -> Poll<T> {
    future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

/// Every sync of the log so far: the segment, and the first and the last record that it covered.
fn log_syncs(sim: &Sim) -> Vec<(u64, u64, u64)> {
    let trace = sim.trace();
    let syncs = trace.iter().filter_map(|record| match record.event {
        TraceEvent::WalSynced {
            segment,
            first,
            up_to,
        } => Some((segment, first, up_to)),
        _ => None,
    });
    syncs.collect()
}

/// Whether a sync through `seq` is over at the first look, with no error.
fn is_covered<E: Environment>(wal: &Wal<E>, seq: u64) -> bool {
    matches!(
        poll_once(&mut Box::pin(wal.sync_through(seq))),
        Poll::Ready(Ok(()))
    )
}

/// What a sync has covered or the open has read costs the caller no wait and the writer no turn: a
/// run in which somebody asks for it is the run without the question, record for record.
#[test]
fn a_sync_through_what_is_on_the_disk_is_over_at_once() {
    let run = |asks: bool| {
        let mut sim = Sim::new(SimConfig::new(31));
        let node = sim.add_node();
        let env = sim.env(node);
        let wal = opened(&mut sim, &env);
        let covered = |wal: &Wal<_>, seq| !asks || is_covered(wal, seq);
        // No record yet: number 0 is what an empty manifest names.
        assert!(covered(&wal, 0));
        let _first = wal.append_with(payload(1), false);
        let _second = wal.append(payload(2));
        sim.run_for(Duration::from_millis(1));
        assert_eq!(log_syncs(&sim), [(1, 1, 2)], "the second's sync, for both");
        assert!(covered(&wal, 1) && covered(&wal, 2));
        sim.run_for(Duration::from_millis(1));
        // Opened again, the log has read both, and this start has synced nothing.
        drop(wal);
        sim.run_for(Duration::from_millis(1));
        let wal = opened(&mut sim, &env);
        assert!(covered(&wal, 2));
        sim.run_for(Duration::from_millis(1));
        assert_eq!(log_syncs(&sim).len(), 1);
        format!("{:?}", sim.trace())
    };
    assert!(run(true) == run(false), "the writer heard of the question");
}

/// A record that was acknowledged without a sync has none. Asked for it, the writer syncs, though
/// nothing is queued.
#[test]
fn a_sync_through_a_written_record_syncs_alone() {
    let mut sim = Sim::new(SimConfig::new(32));
    let node = sim.add_node();
    let env = sim.env(node);
    let wal = opened(&mut sim, &env);
    let mut appends: Vec<_> = (1..=3)
        .map(|i| Box::pin(wal.append_with(payload(i), false)))
        .collect();
    sim.run_for(Duration::from_millis(1));
    for (append, seq) in appends.iter_mut().zip(1..) {
        assert!(matches!(poll_once(append), Poll::Ready(Ok(s)) if s == seq));
    }
    assert!(log_syncs(&sim).is_empty());
    let mut through = Box::pin(wal.sync_through(2));
    assert!(poll_once(&mut through).is_pending());
    sim.run_for(Duration::from_millis(1));
    assert!(matches!(poll_once(&mut through), Poll::Ready(Ok(()))));
    // A sync covers what is written, so the third has it too.
    assert_eq!(log_syncs(&sim), [(1, 1, 3)]);
    assert!(is_covered(&wal, 3));
}

/// Asked while records wait for the writer, the sync is the one of their group, whether one of
/// them asks for a sync or none does. Asked while a sync goes on that covers the record, it is
/// that one.
#[test]
fn a_sync_through_a_record_shares_the_sync_of_a_group() {
    let mut config = SimConfig::new(33);
    // Every call of the disk takes the same time, so a test can stand between two.
    let call = Duration::from_micros(100);
    (config.fs.latency_min, config.fs.latency_max) = (call, call);
    let mut sim = Sim::new(config);
    let node = sim.add_node();
    let env = sim.env(node);
    let wal = opened(&mut sim, &env);
    for (sync, first) in [(false, 1), (true, 3)] {
        let _queued = [
            wal.append_with(payload(first), false),
            wal.append_with(payload(first + 1), sync),
        ];
        let mut through = Box::pin(wal.sync_through(first));
        assert!(poll_once(&mut through).is_pending());
        sim.run_for(Duration::from_millis(1));
        assert!(matches!(poll_once(&mut through), Poll::Ready(Ok(()))));
        let syncs = log_syncs(&sim);
        assert_eq!(syncs.last(), Some(&(1, 1, first + 1)));
        assert_eq!(syncs.len() as u64, first.div_ceil(2), "one for each group");
    }

    let _synced = wal.append(payload(5));
    sim.run_for(call + call / 2);
    let mut through = Box::pin(wal.sync_through(5));
    assert!(poll_once(&mut through).is_pending(), "its sync still goes");
    sim.run_for(Duration::from_millis(1));
    assert!(matches!(poll_once(&mut through), Poll::Ready(Ok(()))));
    assert_eq!(log_syncs(&sim)[2..], [(1, 1, 5)], "no second sync");
}

/// The rotation syncs the segment that it leaves. A sync through a record of that one is over at
/// once then, and a sync through one of the next segment is that segment's.
#[test]
fn a_sync_through_a_record_covers_the_segments_before_it() {
    let mut sim = Sim::new(SimConfig::new(34));
    let node = sim.add_node();
    let env = sim.env(node);
    let wal = opened(&mut sim, &env);
    // Two records fill a segment of 256 bytes.
    let long = Bytes::from(vec![b'x'; 200]);
    for _ in 1..=3 {
        let _written = wal.append_with(long.clone(), false);
        sim.run_for(Duration::from_millis(1));
    }
    assert_eq!(wal.segments(), [1, 2]);
    assert_eq!(log_syncs(&sim), [(1, 1, 2)], "at the rotation");
    assert!(is_covered(&wal, 1) && is_covered(&wal, 2));
    let mut through = Box::pin(wal.sync_through(3));
    assert!(poll_once(&mut through).is_pending());
    sim.run_for(Duration::from_millis(1));
    assert!(matches!(poll_once(&mut through), Poll::Ready(Ok(()))));
    assert_eq!(log_syncs(&sim)[1..], [(2, 3, 3)]);
}

/// Whether `outcome` is the disk's refusal of `what`.
fn is_refused<T>(outcome: &Poll<std::io::Result<T>>, what: &str) -> bool {
    match outcome {
        Poll::Ready(Err(error)) => error.to_string() == format!("the disk refused the {what}"),
        _ => false,
    }
}

/// The disk refuses one write, or one sync, while a record and a wait for a sync are under way
/// together, as they are where a flush waits. Both get the error, and so does whoever asks later,
/// at once, even for a record that a sync had covered. The log has ended: nothing goes to the
/// segment any more, also not when the log is closed.
// D-275
#[test]
fn the_first_write_or_sync_that_fails_ends_the_log() {
    for (refused, what) in [
        (Refused::Write { kept: 0 }, "write"),
        (Refused::Write { kept: 9 }, "write"),
        (Refused::Sync { kept: 0 }, "sync"),
        (Refused::Sync { kept: 1 }, "sync"),
    ] {
        let mut sim = Sim::new(SimConfig::new(35));
        let node = sim.add_node();
        let env = sim.env(node);
        let wal = opened(&mut sim, &env);
        let mut covered = Box::pin(wal.append(payload(1)));
        let mut written = Box::pin(wal.append_with(payload(2), false));
        sim.run_for(Duration::from_millis(1));
        assert!(matches!(poll_once(&mut covered), Poll::Ready(Ok(1))));
        assert!(matches!(poll_once(&mut written), Poll::Ready(Ok(2))));
        let _written = wal.append_with(payload(3), false);
        sim.run_for(Duration::from_millis(1));
        let syncs = log_syncs(&sim);
        assert_eq!(syncs, [(1, 1, 2)]);

        env.fs()
            .refuse_next(refused, |path| path.extension() == Some("wal".as_ref()));
        let mut append = Box::pin(wal.append(payload(4)));
        let mut through = Box::pin(wal.sync_through(3));
        assert!(poll_once(&mut through).is_pending());
        sim.run_for(Duration::from_millis(1));
        assert!(!env.fs().refusal_is_due());
        assert!(is_refused(&poll_once(&mut append), what));
        assert!(is_refused(&poll_once(&mut through), what));

        let left = sim.unsynced(node, &segment_path(Path::new(DIR), 1));
        for sync in [true, false] {
            let mut later = Box::pin(wal.append_with(payload(5), sync));
            assert!(is_refused(&poll_once(&mut later), what));
        }
        let mut covered = Box::pin(wal.sync_through(1));
        assert!(is_refused(&poll_once(&mut covered), what));
        drop((through, covered));
        drop(wal);
        sim.run_for(Duration::from_millis(1));
        assert_eq!(log_syncs(&sim), syncs);
        let after = sim.unsynced(node, &segment_path(Path::new(DIR), 1));
        assert_eq!(after, left, "{refused:?}");
    }
}

/// The machine loses power at any moment of an open that finds, behind a record that was synced,
/// one that was not, and then either what the disk kept of a write that it refused or a record
/// whose sync it refused. The open writes all of that over itself and syncs it before it reads,
/// and it cuts a torn end after that. So the next one finds the synced record wherever the power
/// went, and the others as soon as the first open had synced them, also where the torn end that it
/// has written again was not cut yet.
// D-275
#[test]
fn a_loss_of_power_inside_an_open_costs_no_record() {
    let path = segment_path(Path::new(DIR), 1);
    for (refused, held) in [
        (Refused::Write { kept: 9 }, 2),
        (Refused::Sync { kept: 0 }, 3),
    ] {
        let (mut synced, mut uncut, mut cut) = (false, 0, 0);
        for at in (0..).map(|n| Duration::from_micros(20 * n)) {
            let mut sim = Sim::new(SimConfig::new(36));
            let node = sim.add_node();
            let env = sim.env(node);
            let wal = opened(&mut sim, &env);
            let _covered = wal.append(payload(1));
            sim.run_for(Duration::from_millis(1));
            let _written = wal.append_with(payload(2), false);
            sim.run_for(Duration::from_millis(1));
            env.fs()
                .refuse_next(refused, |path| path.extension() == Some("wal".as_ref()));
            let _refused = wal.append(payload(3));
            sim.run_for(Duration::from_millis(1));
            assert!(!env.fs().refusal_is_due());
            sim.kill(node);
            sim.restart(node);

            // From here on the run is the same for every `at`, and only ends later.
            sim.set_disk_delay(node, Duration::from_micros(100), Duration::from_micros(300));
            let (env, open): (_, Out<()>) = (sim.env(node), out());
            let o = open.clone();
            env.clone().spawn("open", async move {
                Wal::open(env, config(Variant::Correct)).await.unwrap();
                *o.lock().unwrap() = Some(());
            });
            assert_eq!(sim.unsynced(node, &path) > 0, held == 2);
            let from = sim.trace_len();
            sim.run_for(at);
            let whole = open.lock().unwrap().is_some();
            let trace = sim.trace_from(from);
            let traced = |kind: fn(&TraceEvent) -> bool| trace.iter().any(|r| kind(&r.event));
            let truncated = traced(|e| matches!(e, TraceEvent::WalTruncated { .. }));
            // What the disk gave up is not pending. There only the end of the reading says that
            // the open has put it on the disk.
            synced |= traced(|e| matches!(e, TraceEvent::WalRecovered { .. }));
            synced |= held == 2 && sim.unsynced(node, &path) == 0;
            sim.crash(node);
            sim.restart(node);
            sim.set_disk_delay(node, Duration::ZERO, Duration::ZERO);

            let (next, _) = recover(&mut sim, node, Variant::Correct);
            let least = if synced || whole { held } else { 1 };
            assert!(next.records.len() >= least, "{refused:?}, {at:?}: {next:?}");
            let first: Vec<Bytes> = (1..=next.records.len() as u64).map(payload).collect();
            assert_eq!(next.records, first, "{refused:?}, {at:?}");
            uncut += u32::from(synced && !truncated && next.stop.is_some());
            cut += u32::from(truncated && !whole);
            if whole {
                break;
            }
        }
        println!(
            "{refused:?}: {uncut} ends with the torn end synced and not cut, {cut} behind the cut"
        );
        assert_eq!(
            uncut > 0 && cut > 0,
            held == 2,
            "{refused:?}: {uncut}, {cut}"
        );
    }
}

/// [`records`] as release 0.2.0 wrote them: `len | crc32c | seq | payload`.
fn records_of_0_2(first: u64, payloads: &[&[u8]]) -> Vec<u8> {
    let mut buf = Vec::new();
    for (seq, payload) in (first..).zip(payloads) {
        let len = u32::try_from(payload.len()).unwrap().to_le_bytes();
        let seq = seq.to_le_bytes();
        let sum = crc32c(&[&len[..], &seq, payload].concat()).to_le_bytes();
        buf.extend([&len[..], &sum, &seq, payload].concat());
    }
    buf
}

/// What a recovery reads of one segment that holds `bytes`, and where it stops.
fn read_segment(bytes: Vec<u8>) -> (Vec<Bytes>, Option<(u64, WalStopReason)>) {
    let mut sim = Sim::new(SimConfig::new(3));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("setup", async move {
        write_segment(&env, 1, bytes).await;
    });
    sim.run_for(Duration::from_millis(1));
    let (recovery, _) = recover(&mut sim, node, Variant::Correct);
    let stop = recovery.stop.map(|stop| (stop.offset, stop.reason));
    (recovery.records, stop)
}

// D-288
#[test]
fn a_log_of_release_0_2_is_read_beside_the_segments_of_today() {
    let mut sim = Sim::new(SimConfig::new(3));
    let node = sim.add_node();
    let env = sim.env(node);
    env.clone().spawn("setup", async move {
        write_segment(&env, 1, records_of_0_2(1, &[b"one", b""])).await;
        write_segment(&env, 2, Vec::new()).await;
        write_segment(&env, 3, records_of_0_2(3, &[b"three"])).await;
        write_segment(&env, 4, records(4, &[b"four", b"five"])).await;
    });
    sim.run_for(Duration::from_millis(1));
    let (recovery, names) = recover(&mut sim, node, Variant::Correct);
    assert_eq!(recovery.stop, None);
    assert_eq!(recovery.records, ["one", "", "three", "four", "five"]);
    assert_eq!((recovery.first_seq, recovery.next_seq), (1, 6));
    assert_eq!(
        names.len(),
        5,
        "nothing is cut, and a new one is begun: {names:?}"
    );
}

/// Every bit of the second record flipped, and every length that a crash can leave: what
/// stands before the damage is read and nothing else.
// D-288
#[test]
fn damage_in_a_segment_of_release_0_2_stops_the_log_where_it_is() {
    let whole = records_of_0_2(1, &[b"alpha", b"beta", b"gamma"]);
    let ends = [0, 21, 41, 62];
    assert_eq!(whole.len(), ends[3]);
    let kept = |n: usize| ["alpha", "beta", "gamma"][..n].to_vec();

    for bit in ends[1] * 8..ends[2] * 8 {
        let mut bytes = whole.clone();
        bytes[bit / 8] ^= 1 << (bit % 8);
        let (records, stop) = read_segment(bytes);
        assert_eq!(records, kept(1), "bit {bit}");
        let (offset, _) = stop.expect("a stop");
        assert_eq!(offset, 21, "bit {bit}");
    }
    for len in 0..=whole.len() {
        let (records, stop) = read_segment(whole[..len].to_vec());
        let n = ends.iter().rposition(|end| *end <= len).unwrap();
        assert_eq!(records, kept(n), "cut to {len}");
        let at = (ends[n] != len).then_some(ends[n] as u64);
        assert_eq!(stop.map(|(offset, _)| offset), at, "cut to {len}");
        if n > 0 && at.is_some() {
            let torn = Some(WalStopReason::TornRecord);
            assert_eq!(stop.map(|(_, reason)| reason), torn, "cut to {len}");
        }
    }
}

/// A flipped bit in the length of an old record can look like a write that a crash cut short, and
/// whole records can stand behind it. So an open that refuses damage refuses an old segment
/// wherever reading stops in it, also at a write that was cut short, and touches nothing. Any
/// other open cuts the log there, as release 0.2.0 did.
// D-288
#[test]
fn an_open_that_refuses_damage_refuses_any_stop_in_a_segment_of_release_0_2() {
    let first = records_of_0_2(36, &[b"one", b"two", b"three"]);
    let mut longer = first.clone();
    // The length of the second record.
    longer[19 + 2] ^= 1;
    let behind = records_of_0_2(39, &[b"four", b"five"]);
    let short = first[..first.len() - 1].to_vec();
    let cases = [
        ("a damaged length", vec![longer, behind], 19, vec!["one"]),
        ("a write cut short", vec![short], 38, vec!["one", "two"]),
    ];
    for (name, segments, offset, kept) in cases {
        let mut sim = Sim::new(SimConfig::new(3));
        let node = sim.add_node();
        let env = sim.env(node);
        let (e, all) = (env.clone(), segments.clone());
        env.spawn("setup", async move {
            for (n, bytes) in (1..).zip(all) {
                write_segment(&e, n, bytes).await;
            }
        });
        sim.run_for(Duration::from_millis(1));

        let stop = Some(WalStop {
            segment: 1,
            offset,
            reason: WalStopReason::TornRecord,
        });
        let (refused, names) = open_once(&mut sim, &env, Variant::Correct, true);
        let damage = refused.expect_err(name);
        assert_eq!((damage.stop, damage.covered), (stop, vec![]), "{name}");
        assert_eq!(names.len(), segments.len(), "{name}: {names:?}");

        // It is there as it was: the next open comes to the same place.
        let (opened, _) = open_once(&mut sim, &env, Variant::Correct, false);
        let recovery = opened.expect(name);
        assert_eq!(recovery.stop, stop, "{name}");
        assert_eq!(recovery.records, kept, "{name}");
    }
}

/// The layout is asked of the segment in which reading stops, and not of the log's first one. So a
/// write of today that a crash cut short is no damage behind a segment of release 0.2.0 either:
/// an open that refuses damage cuts it, and keeps every record before it.
// D-288
#[test]
fn a_write_of_today_cut_short_behind_an_old_segment_is_no_damage() {
    let mut sim = Sim::new(SimConfig::new(3));
    let node = sim.add_node();
    let env = sim.env(node);
    let e = env.clone();
    env.spawn("setup", async move {
        write_segment(&e, 1, records_of_0_2(36, &[b"one", b"two"])).await;
        let mut last = records(38, &[b"three", b"four"]);
        last.pop();
        write_segment(&e, 2, last).await;
    });
    sim.run_for(Duration::from_millis(1));
    let (opened, names) = open_once(&mut sim, &env, Variant::Correct, true);
    let recovery = opened.expect("a write cut short in a segment of today");
    assert_eq!(recovery.records, ["one", "two", "three"]);
    let stop = WalStop {
        segment: 2,
        offset: (HEADER_LEN + b"three".len()) as u64,
        reason: WalStopReason::TornRecord,
    };
    assert_eq!(recovery.stop, Some(stop));
    assert_eq!(
        names.len(),
        3,
        "both stay, and a new one is begun: {names:?}"
    );
}

/// A segment of today whose first record is damaged, in any one bit, is not taken for one of
/// release 0.2.0.
// D-288
#[test]
fn a_damaged_segment_of_today_is_not_read_as_an_old_one() {
    let whole = records(1, &[b"alpha", b"beta"]);
    for bit in 0..(HEADER_LEN + 5) * 8 {
        let mut bytes = whole.clone();
        bytes[bit / 8] ^= 1 << (bit % 8);
        let (records, stop) = read_segment(bytes);
        assert_eq!(records, [""; 0], "bit {bit}");
        assert_eq!(stop, Some((0, WalStopReason::BadChecksum)), "bit {bit}");
    }
}
