//! The making and the removal of a joining node's engine, cut at every operation of the disk. The
//! next start goes on by itself, and an engine of another store is never touched. A member's disk
//! that is not mounted is waited for, and found when it comes.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use ananke_env::NodeId;
use ananke_env::sim::{Sim, SimConfig, SimEnv};
use ananke_raft::store::{joining_mark, mark_store_lost};

use super::super::{Configured, Order, Run};
use super::*;

const DATA: &str = "/data";
const ENGINE: &str = "/data/engine";
const STORE: u64 = 0x91ab_03c2_d4e5_f607;
const OTHER: u64 = 0x77e0_a1b2_c3d4_e5f6;
const KIND: io::ErrorKind = io::ErrorKind::Other;

/// What `run` ends with on `node`.
fn on<T, F>(sim: &mut Sim, node: NodeId, run: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let env = sim.env(node);
    let ended = Arc::new(Mutex::new(None));
    let (result, run) = (ended.clone(), run(env.clone()));
    env.spawn("disk", async move {
        let value = run.await;
        *result.lock().unwrap() = Some(value);
    });
    sim.run_for(Duration::from_secs(5));
    let value = ended.lock().unwrap().take();
    value.expect("it ends")
}

fn joining(store: u64) -> NodeFile {
    NodeFile {
        node: 3,
        cluster: 0x5f3a_9c0d_11e2_b7a4,
        store,
        count: 1,
        run: Run::default(),
        standing: Standing::Joining(Order::Init),
        rebuilt: false,
        founding: 0x1a2b_3c4d,
        peers: BTreeMap::new(),
        gave_up: Vec::new(),
    }
}

fn disk(env: &SimEnv, variant: Variant) -> Disk<SimEnv> {
    let mut first = WriteBatch::new();
    first.put(Bytes::from_static(b"first"), Bytes::from_static(b"state"));
    let engine = EngineConfig::new(PathBuf::from(ENGINE));
    Disk::new(env.clone(), engine, Some(first), variant)
}

fn state(variant: Variant) -> State {
    let is = Configured {
        node: 3,
        founding: 0x1a2b_3c4d,
        three: [1, 2, 3],
    };
    State::new(is, 7, variant)
}

/// A machine whose `NODE` says that it joins with [`STORE`], and whose engine has begun.
fn machine(seed: u64) -> (Sim, NodeId) {
    let mut sim = Sim::new(SimConfig::new(seed));
    let node = sim.add_node();
    on(&mut sim, node, |env| async move {
        env.fs().create_dir_all(Path::new(ENGINE)).await.unwrap();
        disk(&env, Variant::Correct)
            .write(None, &joining(STORE))
            .await
            .unwrap();
    });
    (sim, node)
}

/// A machine whose node is a member: its engine is whole, and `NODE` says so.
fn member(seed: u64) -> (Sim, NodeId) {
    let (mut sim, node) = machine(seed);
    on(&mut sim, node, |env| async move {
        let (disk, begun) = (disk(&env, Variant::Correct), joining(STORE));
        disk.make_engine(Some(&begun), STORE).await.unwrap();
        let mut member = joining(STORE);
        member.standing = Standing::Member;
        disk.write(Some(&begun), &member).await.unwrap();
    });
    (sim, node)
}

/// Takes the node's disk away with a loss of power. What the next start has is the empty directory
/// that the disk was mounted over.
fn away(sim: &mut Sim, node: NodeId) -> ananke_env::sim::Disk {
    sim.crash(node);
    let own = sim.take_disk(node);
    sim.restart(node);
    on(sim, node, |env| async move {
        env.fs().create_dir_all(Path::new(DATA)).await.unwrap();
    });
    own
}

/// Starts the node. How the start ended is there once it has, and `None` while it waits.
fn begins(sim: &mut Sim, node: NodeId, variant: Variant) -> Arc<Mutex<Option<Began>>> {
    let env = sim.env(node);
    let ended = Arc::new(Mutex::new(None));
    let result = ended.clone();
    env.clone().spawn("start", async move {
        let began = disk(&env, variant).begin(&mut state(variant)).await;
        *result.lock().unwrap() = Some(began);
    });
    ended
}

/// Starts the node and gives it ten seconds. How it ended, or `None` where it waits.
fn start(sim: &mut Sim, node: NodeId, variant: Variant, refuse: Option<u64>) -> Option<Began> {
    if let Some(skip) = refuse {
        sim.env(node).fs().refuse_after(skip, KIND);
    }
    let ended = begins(sim, node, variant);
    sim.run_for(Duration::from_secs(10));
    ended.lock().unwrap().take()
}

/// A loss of power, or the end of the process alone, and the machine is there again.
fn cut(sim: &mut Sim, node: NodeId, power: bool) {
    if power {
        sim.crash(node);
    } else {
        sim.kill(node);
    }
    sim.restart(node);
}

/// Puts `bytes` into the engine's directory, as they are.
async fn put(env: &SimEnv, name: &str, bytes: Vec<u8>) {
    let dir = Path::new(ENGINE);
    let options = OpenOptions::new().write(true).create(true).truncate(true);
    let file = env.fs().open(&dir.join(name), options).await.unwrap();
    file.write_at(0, Bytes::from(bytes)).await.unwrap();
    file.sync().await.unwrap();
    env.fs().sync_dir(dir).await.unwrap();
}

/// Whose engine stands there.
fn own(sim: &mut Sim, node: NodeId, store: u64) -> Own {
    on(sim, node, move |env| async move {
        match disk(&env, Variant::Correct).look().await {
            Found::There { engine, .. } => engine.own(store, Variant::Correct),
            found => panic!("{found:?}"),
        }
    })
}

/// Every operation of a start that makes the engine is refused once, and the machine loses power
/// there. The start behind it goes on by itself, to the whole engine.
#[test]
fn an_engine_that_was_cut_at_any_step_is_made_anew_by_the_next_start() {
    let mut foreign = 0;
    let mut steps = 0;
    for skip in 0.. {
        let mut ended = false;
        for power in [true, false] {
            for variant in [Variant::Correct, Variant::CutEngineIsForeign] {
                let (mut sim, node) = machine(306 + skip);
                let first = start(&mut sim, node, Variant::Correct, Some(skip));
                // An error of the system is the reason that the node gives, whatever it was doing.
                let refused = sim.env(node).fs().refused();
                let says = matches!(first, Some(Began::Ends(End::Disk(_))));
                assert_eq!(
                    says,
                    refused.is_some(),
                    "operation {skip}, {refused:?}: {first:?}"
                );
                ended |= refused.is_none();
                cut(&mut sim, node, power);
                let next = start(&mut sim, node, variant, None);
                if variant == Variant::Correct {
                    assert_eq!(next, None, "operation {skip}");
                    assert_eq!(own(&mut sim, node, STORE), Own::Whole, "operation {skip}");
                    // The one behind that makes nothing anew.
                    cut(&mut sim, node, power);
                    let from = sim.trace_len();
                    assert_eq!(start(&mut sim, node, variant, None), None);
                    // Its engine is not even opened.
                    let opened = sim
                        .trace_from(from)
                        .iter()
                        .any(|record| matches!(record.event, TraceEvent::WalSegmentOpened { .. }));
                    assert!(!opened, "operation {skip}");
                } else if next == Some(Began::Ends(End::AnotherEngine)) {
                    foreign += 1;
                }
            }
        }
        if ended {
            break;
        }
        steps += 1;
    }
    assert!(steps > 20, "only {steps} operations were cut");
    assert!(
        foreign > 0,
        "the broken node took no cut engine for a foreign one"
    );
}

/// Who takes a new store removes the engine of the old one first and writes `NODE` after it. A cut
/// at any operation leaves an engine that the next start knows for its own.
#[test]
fn an_engine_goes_before_the_new_number_is_written() {
    for whole in [true, false] {
        for skip in 0.. {
            let (mut sim, node) = machine(3_060 + skip);
            let made = if whole { None } else { Some(24) };
            start(&mut sim, node, Variant::Correct, made);
            cut(&mut sim, node, false);
            let refused = on(&mut sim, node, move |env| async move {
                let disk = disk(&env, Variant::Correct);
                let Some(Read::Whole(there)) = disk.node().await.unwrap() else {
                    panic!("NODE is whole");
                };
                env.fs().refuse_after(skip, KIND);
                let actions = vec![Action::RemoveEngine(STORE), Action::Write(joining(OTHER))];
                disk.perform(Some(there), actions, None).await;
                env.fs().refused()
            });
            cut(&mut sim, node, true);
            let next = start(&mut sim, node, Variant::Correct, None);
            assert_eq!(next, None, "whole {whole}, {refused:?}");
            if refused.is_none() {
                assert!(skip > 10, "only {skip} operations");
                break;
            }
        }
    }
}

/// The engine of another store, wherever its own node was with it, is left as it is.
#[test]
fn an_engine_of_another_store_is_left_alone() {
    let whole = |store| ananke_raft::store::whole_mark(Some(store), Default::default());
    let lost = b"ananke raft store lost\na hole\n".to_vec();
    for (mark, broken) in [
        (joining_mark(OTHER), Variant::EngineNotCompared),
        (joining_mark(OTHER), Variant::RemovesByPath),
        (whole(OTHER), Variant::RemovesByPath),
        (lost, Variant::RemovesByPath),
    ] {
        for variant in [Variant::Correct, broken] {
            let (mut sim, node) = machine(30_600);
            let bytes = mark.clone();
            on(&mut sim, node, |env| async move {
                let dir = Path::new(ENGINE);
                mark_store_lost(&env, dir, "to be written over")
                    .await
                    .unwrap();
                put(&env, "RAFT-STORE", bytes).await;
                put(&env, "000001.sst", b"rows".to_vec()).await;
            });
            let began = start(&mut sim, node, variant, None);
            let table = sim.durable_contents(node, &Path::new(ENGINE).join("000001.sst"));
            if variant == Variant::Correct {
                assert_eq!(began, Some(Began::Ends(End::AnotherEngine)));
                assert_eq!(table.as_deref(), Some(b"rows".as_slice()));
            } else {
                assert_eq!(table, None, "{broken:?} did not touch it");
            }
        }
    }
}

/// A byte that the disk has changed in a member's marker is a loss, which the server mends by a
/// re-seed. Without the sum the engine seems to be another store's, and the node ends for nothing.
#[test]
fn a_changed_digit_in_the_marker_is_a_loss_and_makes_no_other_store() {
    for (variant, expected) in [
        (Variant::Correct, Began::Runs(Some(STORE))),
        (
            Variant::MarkerSumNotCompared,
            Began::Ends(End::AnotherEngine),
        ),
    ] {
        let (mut sim, node) = machine(30_602);
        assert_eq!(start(&mut sim, node, Variant::Correct, None), None);
        cut(&mut sim, node, false);
        on(&mut sim, node, |env| async move {
            let (disk, dir) = (disk(&env, Variant::Correct), Path::new(ENGINE));
            let Some(Read::Whole(there)) = disk.node().await.unwrap() else {
                panic!("NODE is whole");
            };
            let mut member = there.clone();
            member.standing = Standing::Member;
            disk.write(Some(&there), &member).await.unwrap();
            let mark = marker_bytes(&env, dir).await.unwrap().unwrap();
            let mut mark = mark.to_vec();
            let digit = "ananke raft store ".len();
            assert_eq!(mark[digit], b'9');
            mark[digit] = b'8';
            put(&env, "RAFT-STORE", mark).await;
        });
        assert_eq!(start(&mut sim, node, variant, None), Some(expected));
        // D-309: what the re-seed builds is an engine that was built after a loss.
        let there = on(&mut sim, node, |env| async move {
            disk(&env, Variant::Correct).node().await.unwrap()
        });
        let Some(Read::Whole(there)) = there else {
            panic!("NODE is whole");
        };
        assert_eq!(there.rebuilt, variant == Variant::Correct);
    }
}

/// `NODE` is written over nothing but what this process last saw there.
#[test]
fn a_disk_that_was_mounted_over_the_directory_is_not_written_to() {
    let (mut sim, node) = machine(30_601);
    let (written, removed, left) = on(&mut sim, node, |env| async move {
        let disk = disk(&env, Variant::Correct);
        let mine = joining(OTHER);
        let written = disk.write(Some(&mine), &mine).await;
        let removed = disk.remove_engine(Some(&mine), OTHER).await;
        (written, removed, disk.node().await.unwrap())
    });
    let not_mine = Err(Failure::NotMine);
    assert_eq!((written, removed), (not_mine.clone(), not_mine));
    assert_eq!(left, Some(Read::Whole(joining(STORE))));
}

/// While a node with nothing waited, a disk with an engine and no `NODE` came there, as each version up to
/// 0.4.0 leaves it. The node's first `NODE` is not written beside that engine.
// D-310
#[test]
fn a_first_file_is_not_written_beside_an_engine() {
    let mut sim = Sim::new(SimConfig::new(30_613));
    let node = sim.add_node();
    let (failed, left, same) = on(&mut sim, node, |env| async move {
        env.fs().create_dir_all(Path::new(ENGINE)).await.unwrap();
        let disk = disk(&env, Variant::Correct);
        disk.make_engine(None, OTHER).await.unwrap();
        let before = files(&env).await;
        let first = vec![Action::Write(joining(STORE))];
        let next = disk.perform(None, first, None).await;
        let failed = matches!(next, Next::Event(Event::Failed(Failure::NotMine)));
        let left = disk.node().await.unwrap();
        (failed, left, before == files(&env).await)
    });
    assert_eq!((failed, left, same), (true, None, true));
}

/// A new `NODE` that was reported written outlives a loss of power.
#[test]
fn a_written_file_outlives_a_loss_of_power() {
    for seed in 0..50 {
        let (mut sim, node) = machine(seed);
        cut(&mut sim, node, true);
        let left = on(&mut sim, node, |env| async move {
            disk(&env, Variant::Correct).node().await.unwrap()
        });
        assert_eq!(left, Some(Read::Whole(joining(STORE))), "seed {seed}");
    }
}

/// A member's disk is not mounted at one start. The node waits at the empty directory and leaves
/// it empty, where one that takes itself for new founds. At the next start its disk is back, and it
/// runs with its own store: `NODE` has counted the two starts that it was there for.
#[test]
fn a_member_whose_disk_is_away_for_one_start_waits_and_then_runs_with_its_own_store() {
    let its_own = Some(Began::Runs(Some(STORE)));
    for (variant, without) in [
        (Variant::Correct, None),
        (Variant::BlankFounds, Some(Began::Runs(None))),
    ] {
        let (mut sim, node) = member(30_603);
        assert_eq!(start(&mut sim, node, variant, None), its_own);
        let own = away(&mut sim, node);
        assert_eq!(start(&mut sim, node, variant, None), without, "{variant:?}");
        if variant == Variant::BlankFounds {
            continue;
        }
        sim.run_for(3 * LOOK);
        let names = on(&mut sim, node, |env| async move {
            env.fs().read_dir(Path::new(DATA)).await.unwrap()
        });
        assert!(names.is_empty(), "{names:?}");
        sim.crash(node);
        sim.put_disk(node, own);
        sim.restart(node);
        assert_eq!(start(&mut sim, node, variant, None), its_own);
        let there = on(&mut sim, node, |env| async move {
            disk(&env, Variant::Correct).node().await.unwrap()
        });
        let Some(Read::Whole(there)) = there else {
            panic!("{there:?}");
        };
        assert_eq!((there.standing, there.run.count), (Standing::Member, 2));
    }
}

/// A member's disk is mounted while the node waits for it. The next look finds it, so within a
/// minute whenever that was, and ends the process: what it looked at is not there any more. The
/// next start runs with the node's own store. One that takes itself for new has founded by then,
/// on the empty directory.
#[test]
fn a_disk_that_is_mounted_while_the_node_waits_is_found_within_a_minute() {
    for (after, looks) in [(1, 1), (30, 1), (59, 1), (61, 2), (150, 3)] {
        for variant in [Variant::Correct, Variant::BlankFounds] {
            let (mut sim, node) = member(after);
            let own = away(&mut sim, node);
            let began = begins(&mut sim, node, variant);
            sim.run_for(Duration::from_secs(after));
            if variant == Variant::BlankFounds {
                assert_eq!(*began.lock().unwrap(), Some(Began::Runs(None)));
                continue;
            }
            assert_eq!(*began.lock().unwrap(), None, "after {after} s");
            let trace = sim.trace();
            let waits = trace.iter().filter(|record| {
                matches!(&record.event, TraceEvent::NodeIs { found, does, .. }
                    if *found == "blank" && *does == "waits")
            });
            assert_eq!(waits.count(), looks, "after {after} s");
            sim.put_disk(node, own);
            sim.run_for(LOOK);
            let found = Some(Began::Ends(End::AnotherDisk));
            assert_eq!(*began.lock().unwrap(), found, "mounted after {after} s");
            let next = start(&mut sim, node, variant, None);
            assert_eq!(next, Some(Began::Runs(Some(STORE))));
        }
    }
}

/// Every file of the engine's directory with its bytes.
async fn files(env: &SimEnv) -> Vec<(PathBuf, Bytes)> {
    let mut files = Vec::new();
    for name in env.fs().read_dir(Path::new(ENGINE)).await.unwrap() {
        let path = Path::new(ENGINE).join(&name);
        let file = env.fs().open(&path, OpenOptions::new().read(true)).await;
        let file = file.unwrap();
        let size = usize::try_from(file.size().await.unwrap()).unwrap();
        files.push((name, file.read_at(0, size).await.unwrap()));
    }
    files
}

/// Another store's whole engine took the place of the node's own after the look of its start, and
/// `NODE` is still its own. The engine is neither emptied nor written to.
#[test]
fn an_engine_that_took_the_place_since_the_look_is_left_alone() {
    for action in [Action::RemoveEngine(STORE), Action::MakeEngine(STORE)] {
        for variant in [Variant::Correct, Variant::RemovesByPath] {
            let (mut sim, node) = machine(30_604);
            let does = action.clone();
            let (failed, same) = on(&mut sim, node, move |env| async move {
                let mine = joining(STORE);
                let theirs = disk(&env, Variant::Correct);
                theirs.make_engine(Some(&mine), OTHER).await.unwrap();
                let before = files(&env).await;
                let next = disk(&env, variant)
                    .perform(Some(mine), vec![does], None)
                    .await;
                let failed = matches!(next, Next::Event(Event::Failed(Failure::NotMine)));
                (failed, before == files(&env).await)
            });
            let right = variant == Variant::Correct;
            assert_eq!((failed, same), (right, right), "{action:?}, {variant:?}");
        }
    }
}

/// Release 0.4.0 reads the format's record before it goes by the marker. It refuses a store with a
/// number and touches nothing. With the record of a store without one it takes the healthy engine
/// for a lost one.
#[test]
fn release_0_4_0_refuses_a_store_with_a_number_and_touches_nothing() {
    use ananke_raft::format::{FORMAT_FILE, FormatRefused, Found, STORE_FORMAT, encode_record};
    use ananke_raft::node::{Start, StartOrder, start_store};
    use ananke_raft::store::KeyPrefix;
    for old_record in [false, true] {
        let (mut sim, node) = member(30_605);
        let (found, lost, same) = on(&mut sim, node, move |env| async move {
            if old_record {
                put(&env, FORMAT_FILE, encode_record(STORE_FORMAT).to_vec()).await;
            }
            let before = files(&env).await;
            let engine = EngineConfig::new(PathBuf::from(ENGINE));
            let (prefix, order) = (KeyPrefix::group(0), StartOrder::AsRelease040);
            let started = start_store(&env, 3, &engine, Default::default(), &prefix, order).await;
            let found = match &started {
                Start::Failed(error) => FormatRefused::from_io(error).map(|refused| refused.found),
                _ => None,
            };
            let lost = matches!(started, Start::Refused(_));
            (found, lost, before == files(&env).await)
        });
        let refused = (!old_record).then_some(Found::Recorded(NUMBERED_FORMAT));
        assert_eq!((found, lost, same), (refused, old_record, true));
    }
}

/// S5 of a `replace`: the engine of a new store gets the mark of a loss and nothing else. Power is lost at each
/// operation, and no start behind it finds an engine that is whole, which would have nothing and say so to
/// nobody.
// D-319
#[test]
fn a_new_store_that_was_cut_at_any_step_never_opens_fresh() {
    let marks = |sim: &mut Sim, node, rules, refuse: Option<u64>| {
        on(sim, node, move |env| async move {
            let disk = disk(&env, rules);
            let Some(Read::Whole(there)) = disk.node().await.unwrap() else {
                panic!("NODE is whole");
            };
            if let Some(skip) = refuse {
                env.fs().refuse_after(skip, KIND);
            }
            let actions = vec![Action::MarkLost(STORE)];
            let next = disk.perform(Some(there), actions, None).await;
            let done = matches!(next, Next::Event(Event::Done));
            (done, env.fs().refused().is_none())
        })
    };
    for (rules, opens) in [
        (Variant::Correct, false),
        (Variant::ReplacedOpensFresh, true),
    ] {
        let mut fresh = false;
        for skip in 0.. {
            let mut ended = false;
            for power in [true, false] {
                let (mut sim, node) = machine(31_900 + skip);
                on(&mut sim, node, move |env| async move {
                    let actions = vec![Action::Write(joining(STORE))];
                    disk(&env, rules).perform(None, actions, None).await;
                });
                ended |= marks(&mut sim, node, rules, Some(skip)).1;
                cut(&mut sim, node, power);
                fresh |= own(&mut sim, node, STORE) == Own::Whole;
                // The next start marks it, whatever was cut.
                let (marked, _) = marks(&mut sim, node, rules, None);
                cut(&mut sim, node, power);
                let own = own(&mut sim, node, STORE);
                fresh |= own == Own::Whole;
                if rules == Variant::Correct {
                    assert!(marked, "operation {skip}: the next start marks it");
                    assert_eq!(own, Own::Cut, "operation {skip}: marked as lost");
                }
            }
            if ended {
                assert!(skip > 5, "only {skip} operations were cut");
                break;
            }
        }
        assert_eq!(fresh, opens, "{rules:?}: a start finds a whole engine");
    }
}
