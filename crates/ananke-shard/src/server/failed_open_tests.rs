//! A node whose start meets an error of the disk ends with it, and the next start has all that the node
//! had, on each of its ranges (D-304, ananke#467). `FailedOpenIsLoss` is the node as it was: it gave up
//! its engine, and every range in it.
//!
//! The simulated disk refuses one operation of a start, each in turn, whatever it is
//! ([`SimFs::refuse_after`](ananke_env::sim::SimFs::refuse_after)). Node 1 of three runs alone here, so
//! nobody can give it back what it gives up, and nobody writes to it.

use ananke_env::sim::{Sim, SimConfig};
use ananke_env::{File, NodeId, OpenOptions};
use ananke_raft::store::Marker;

use super::collection_tests::{at, servers};
use super::*;
use crate::identity::{self, NodeFile, Run, Standing};
use crate::open_splits::{OpenSplit, record_into, record_key};

const DIR: &str = "/n";
/// The ranges that configuration names beside the two of the system.
const L: RangeId = RangeId(2);
const R: RangeId = RangeId(3);
/// The entries of each of them, and how many of those it has applied.
const ENTRIES: u64 = 40;
const APPLIED: u64 = 35;
/// The kinds that the errors of the disk have in turn. Damage has the last one too.
const KINDS: [io::ErrorKind; 3] = [
    io::ErrorKind::Other,
    io::ErrorKind::PermissionDenied,
    io::ErrorKind::InvalidData,
];

fn engine() -> EngineConfig {
    let mut engine = EngineConfig::new(PathBuf::from(DIR));
    engine.memtable_bytes = 4096;
    engine.segment_bytes = 4096;
    engine
}

/// Who node 1 is with this store. The first state has the addresses of the configuration, as the one that
/// a node without an identity founds, so the two start on one engine here.
fn member(config: &ServerConfig, store: u64) -> identity::Identity {
    let node = NodeFile {
        node: 1,
        cluster: 5,
        store,
        count: 1,
        run: Run::default(),
        standing: Standing::Member,
        rebuilt: false,
        founding: 0,
        peers: BTreeMap::new(),
        gave_up: Vec::new(),
    };
    let rules = identity::Variant::AddressInTheFirstState;
    identity::Identity::new(config, node, rules).expect("three nodes with addresses")
}

/// Starts node 1. The error with which its `run` returns goes where this says.
fn starts(
    sim: &Sim,
    node: NodeId,
    variants: Variants,
    store: Option<u64>,
) -> Arc<Mutex<Option<String>>> {
    let span = |id, start: &'static [u8], end: &'static [u8]| Range {
        id,
        start: Bytes::from_static(start),
        end: Bytes::from_static(end),
    };
    let mut config = ServerConfig {
        id: ServerId(1),
        listen: at(1),
        servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
        ranges: vec![span(L, b"a", b"m"), span(R, b"m", b"z")],
        bootstrap: servers(&[1, 2, 3]),
        raft: RaftConfig {
            variants,
            ..RaftConfig::default()
        },
        lease_reads: true,
        engine: engine(),
        inbox_bytes: 1 << 20,
        snapshot_cap: 4,
        id_block: 8,
        refill_at: 2,
        merge_wait: None,
        merge_without: None,
        reads_outstanding: READS_OUTSTANDING,
        node: NodeVariants::correct(),
        range_variants: RangeVariants::correct(),
        rebalance: None,
        trace_rounds: false,
        identity: None,
    };
    config.identity = store.map(|store| member(&config, store));
    let ended: Arc<Mutex<Option<String>>> = Arc::default();
    let (env, told) = (sim.env(node), ended.clone());
    env.clone().spawn("node", async move {
        let error = run(env, config).await.expect_err("its socket stays open");
        *told.lock().expect("the error") = Some(error.to_string());
    });
    ended
}

/// What a start says of each range that it opens: its term, the index that it has applied, its last one
/// and whether the node lost it.
type Held = BTreeMap<u64, (Term, Index, Index, String)>;

/// One start of the node.
#[derive(Debug)]
struct Course {
    /// What the disk refused it.
    refused: Option<String>,
    /// The error with which it ended. None where the node serves what it holds.
    ended: Option<String>,
    /// The reasons that it traced for that.
    traced: Vec<String>,
    /// Why it gave up its engine, if it did.
    gave_up: Option<String>,
    /// Whether it recorded what the first state of its cluster created.
    founded: bool,
    held: Held,
    /// Whether it had restated all that it holds. What it still reads then is its lease.
    restated: bool,
}

/// One start. With `refuse` the disk refuses the operation behind so many others, unless the start has
/// come to its end before that.
fn one_start(sim: &mut Sim, node: NodeId, variants: Variants, refuse: Option<u64>) -> Course {
    one_start_as(sim, node, variants, refuse, None)
}

/// [`one_start`], where `store` is the number of the node's store, if it knows who it is.
// D-306
fn one_start_as(
    sim: &mut Sim,
    node: NodeId,
    variants: Variants,
    refuse: Option<u64>,
    store: Option<u64>,
) -> Course {
    let begin = sim.trace_len();
    if let Some(skip) = refuse {
        let kind = KINDS[skip as usize % KINDS.len()];
        sim.env(node).fs().refuse_after(skip, kind);
    }
    let error = starts(sim, node, variants, store);
    let mut from = begin;
    let mut restated = false;
    while !restated && error.lock().expect("the error").is_none() {
        sim.run_steps(1);
        let trace = sim.trace_from(from);
        from += trace.len();
        let last = |event: &TraceEvent| matches!(event, TraceEvent::RangesRestated { .. });
        restated = trace.iter().any(|record| last(&record.event));
    }
    // The lease is read behind that word, and long before the first election.
    sim.run_for(Duration::from_millis(1));
    let refused = sim.env(node).fs().refused();
    if refused.is_some() {
        // A task of the engine can have met it, and the node ends a little later.
        sim.run_for(Duration::from_secs(1));
    }
    let ended = error.lock().expect("the error").clone();
    let (mut traced, mut gave_up, mut held) = (Vec::new(), None, Held::new());
    let mut founded = false;
    for record in sim.trace_from(begin) {
        match record.event {
            TraceEvent::RaftServerFailed { reason, .. } => traced.push(reason),
            TraceEvent::RaftRefused { reason, .. } => gave_up = Some(reason),
            TraceEvent::MetaApplied { index: 0, .. } => founded = true,
            TraceEvent::RaftRecovered {
                range,
                term,
                applied,
                last_index,
                state,
                ..
            } => {
                held.insert(range, (term, applied, last_index, format!("{state:?}")));
            }
            _ => {}
        }
    }
    Course {
        refused,
        ended,
        traced,
        gave_up,
        founded,
        held,
        restated,
    }
}

/// Ends the node's process, with a loss of `power` or without.
fn stop(sim: &mut Sim, node: NodeId, power: bool) {
    if power {
        sim.crash(node);
    } else {
        sim.kill(node);
    }
    sim.restart(node);
}

/// Does `work` on `node`, whose own process has ended.
fn by_hand<T: Send + 'static>(
    sim: &mut Sim,
    node: NodeId,
    work: impl Future<Output = T> + Send + 'static,
) -> T {
    let done: Arc<Mutex<Option<T>>> = Arc::default();
    let told = done.clone();
    sim.env(node).spawn("by hand", async move {
        let value = work.await;
        *told.lock().expect("the value") = Some(value);
    });
    loop {
        let value = done.lock().expect("the value").take();
        if let Some(value) = value {
            stop(sim, node, false);
            return value;
        }
        sim.run_steps(1);
    }
}

fn key_in(range: RangeId, index: Index) -> Bytes {
    let first = if range == L { 'b' } else { 'n' };
    Bytes::from(format!("{first}{index}"))
}

fn value(index: Index) -> Bytes {
    Bytes::from(vec![index as u8; 120])
}

/// A node that has founded its four ranges, with entries in both that clients write to: its engine has
/// tables and a log of several segments. The oldest writes by hand, which are in tables by now, are an
/// open split of L and the node's lease.
fn machine() -> (Sim, NodeId) {
    let mut sim = Sim::new(SimConfig::new(30_420));
    let node = sim.add_node();
    let first = one_start(&mut sim, node, Variants::correct(), None);
    assert_eq!(first.ended, None);
    stop(&mut sim, node, false);
    let env = sim.env(node);
    by_hand(&mut sim, node, async move {
        let opened = RaftStore::open_dir(env, engine(), KeyPrefix::group(L.get())).await;
        let (left, _) = opened.expect("L's store opens");
        let opened = left.open_sibling(KeyPrefix::group(R.get())).await;
        let (right, _) = opened.expect("R's store opens");
        let mut oldest = WriteBatch::new();
        let split = OpenSplit {
            right: RangeId(9),
            index: 1,
            term: 3,
        };
        record_into(&KeyPrefix::group(L.get()), &[split], &mut oldest);
        let (run, first, last) = (1, 9, 16);
        let lease = LeaseRecord { run, first, last };
        oldest.put(system::lease_key(ServerId(1)), lease.encode());
        let written = left.engine().write(oldest, true).await;
        written.expect("a write");
        for index in 1..=ENTRIES {
            for (range, store) in [(L, &left), (R, &right)] {
                let command = Command::Put {
                    key: key_in(range, index),
                    value: value(index),
                };
                let persist = Persist {
                    term: 3,
                    vote: Some(ServerId(2)),
                    truncate_from: None,
                    append: vec![Entry {
                        term: 3,
                        index,
                        payload: Payload::Command(command.encode()),
                    }],
                    config: None,
                    compact_to: None,
                    settled: false,
                    votes_again: false,
                };
                store.persist(&persist).await.expect("a persist");
                if index <= APPLIED {
                    let applied = apply_command(store, index, Some(&command)).await;
                    applied.expect("an apply");
                }
            }
        }
    });
    (sim, node)
}

/// How many of the values that both ranges have applied are in the engine in `dir`.
fn values_in(sim: &mut Sim, node: NodeId, dir: PathBuf) -> u64 {
    let env = sim.env(node);
    by_hand(sim, node, async move {
        let config = EngineConfig { dir, ..engine() };
        let opened = RaftStore::open_dir(env, config, KeyPrefix::group(L.get())).await;
        let (store, _) = opened.expect("it opens");
        let mut there = 0;
        for index in 1..=APPLIED {
            for range in [L, R] {
                let key = user_key(&key_in(range, index));
                let held = store.engine().get(&key).await.expect("a read");
                there += u64::from(held == Some(value(index)));
            }
        }
        there
    })
}

/// Each operation of a node's start, refused once: the start ends with the disk's error and says so, it
/// gives nothing up, and the next start has every range with its log, its term and its values, also after
/// a loss of power in between. The node as it was gives up its engine, and the ranges that clients write
/// to are in none that it opens from then on.
#[test]
fn an_error_of_the_disk_at_a_nodes_start_costs_the_start_and_no_range() {
    let (mut sim, node) = machine();
    let whole = one_start(&mut sim, node, Variants::correct(), None).held;
    assert_eq!(whole.keys().copied().collect::<Vec<_>>(), [0, 1, 2, 3]);
    for range in [L, R] {
        let neither = "Neither".to_owned();
        let all = (3, APPLIED, ENTRIES, neither);
        assert_eq!(whole[&range.get()], all, "{range:?}");
    }
    let as_it_was = Variants::of(&[Variant::FailedOpenIsLoss]);
    let (mut given_up, mut ended_as_it_was) = (BTreeMap::new(), BTreeSet::new());
    let (mut went_on, mut behind) = (Vec::new(), Vec::new());
    let (mut operations, mut cost) = (0, 0);
    for skip in 0.. {
        let (mut sim, node) = machine();
        let first = one_start(&mut sim, node, Variants::correct(), Some(skip));
        assert_eq!(first.gave_up, None, "operation {skip}: {first:?}");
        let Some(what) = first.refused.clone() else {
            assert_eq!((first.ended, first.held), (None, whole.clone()));
            break;
        };
        operations += 1;
        if let Some(reason) = first.ended {
            assert!(reason.contains("the disk refused the"), "{what}: {reason}");
            assert_eq!(first.traced, [reason], "operation {skip}, the {what}");
            if first.restated {
                behind.push(what.clone());
            }
        } else {
            assert_eq!(first.held, whole, "operation {skip}, the {what}");
            went_on.push(what.clone());
        }
        stop(&mut sim, node, skip % 2 == 1);
        let next = one_start(&mut sim, node, Variants::correct(), None);
        assert_eq!(
            (next.ended, next.gave_up, next.held),
            (None, None, whole.clone()),
            "after operation {skip}, the {what}"
        );
        stop(&mut sim, node, false);
        let values = values_in(&mut sim, node, PathBuf::from(DIR));
        assert_eq!(values, 2 * APPLIED, "after operation {skip}, the {what}");

        // The node as it was, at the same operation of the same start.
        let (mut sim, node) = machine();
        let first = one_start(&mut sim, node, as_it_was, Some(skip));
        assert_eq!(first.refused.as_ref(), Some(&what), "the same operation");
        stop(&mut sim, node, false);
        let next = one_start(&mut sim, node, as_it_was, None);
        assert_eq!(next.ended, None, "after operation {skip}, the {what}");
        if let Some(reason) = first.gave_up {
            let has: Vec<u64> = next.held.keys().copied().collect();
            assert_eq!(has, [0, 1], "after operation {skip}, the {what}");
            stop(&mut sim, node, false);
            let second = crate::reseed::generation_dir(Path::new(DIR), 1);
            assert_eq!(values_in(&mut sim, node, second), 0, "the {what}");
            given_up.insert(what, reason);
            cost += 1;
        } else {
            assert_eq!(next.held, whole, "after operation {skip}, the {what}");
            ended_as_it_was.insert(what);
        }
    }
    println!("{operations} operations of a node's start, each refused once");
    println!("{cost} of them cost the node as it was its engine:");
    for (what, reason) in &given_up {
        println!("  the {what}: {reason}");
    }
    println!("ended as it was: {ended_as_it_was:?}");
    println!("ended with every range restated: {behind:?}");
    println!("the node goes on without: {went_on:?}");
    for file in ["CURRENT", ".sst", ".wal"] {
        let costs = |what: &String| what.starts_with("read of") && what.ends_with(file);
        assert!(given_up.keys().any(costs), "{file}: {given_up:?}");
    }
    assert!(went_on.is_empty(), "{went_on:?}");
    let of_a_table = |what: &String| what.starts_with("read of") && what.ends_with(".sst");
    assert!(behind.iter().any(of_a_table), "the lease: {behind:?}");
}

/// Each operation of a node's first start, refused once: the write of what its ranges begin with is one
/// of them. The start ends with the disk's error and says so, and the next one founds the same ranges.
/// The node as it was gives up the engine that it has only begun, and has no range for clients then.
#[test]
fn an_error_of_the_disk_at_a_nodes_first_start_costs_the_start_and_the_next_founds_its_ranges() {
    let fresh = || {
        let mut sim = Sim::new(SimConfig::new(30_421));
        let node = sim.add_node();
        (sim, node)
    };
    let has = |held: &Held| held.keys().copied().collect::<Vec<_>>();
    let (mut sim, node) = fresh();
    let founded = one_start(&mut sim, node, Variants::correct(), None).held;
    assert_eq!(has(&founded), [0, 1, 2, 3]);
    let as_it_was = Variants::of(&[Variant::FailedOpenIsLoss]);
    let (mut refused, mut given_up, mut went_on) = (Vec::new(), Vec::new(), Vec::new());
    for skip in 0.. {
        let (mut sim, node) = fresh();
        let first = one_start(&mut sim, node, Variants::correct(), Some(skip));
        assert_eq!(first.gave_up, None, "operation {skip}: {first:?}");
        let Some(what) = first.refused.clone() else {
            assert_eq!((first.ended, first.held), (None, founded));
            break;
        };
        if let Some(reason) = first.ended {
            assert!(reason.contains("the disk refused the"), "{what}: {reason}");
            assert_eq!(first.traced, [reason], "operation {skip}, the {what}");
        } else {
            went_on.push(what.clone());
        }
        stop(&mut sim, node, skip % 2 == 1);
        let next = one_start(&mut sim, node, Variants::correct(), None);
        assert_eq!(
            (next.ended, next.gave_up, next.held),
            (None, None, founded.clone()),
            "after operation {skip}, the {what}"
        );

        let (mut sim, node) = fresh();
        let first = one_start(&mut sim, node, as_it_was, Some(skip));
        if first.gave_up.is_some() {
            stop(&mut sim, node, false);
            let next = one_start(&mut sim, node, as_it_was, None);
            assert_eq!(
                has(&next.held),
                [0, 1],
                "after operation {skip}, the {what}"
            );
            given_up.push(what.clone());
        }
        refused.push(what);
    }
    println!(
        "{} operations of a node's first start, each refused once",
        refused.len()
    );
    println!(
        "{} of them cost the node as it was its engine: {given_up:?}",
        given_up.len()
    );
    println!("the node goes on without: {went_on:?}");
    let of_a_log = |what: &String| what.starts_with("sync of") && what.ends_with(".wal");
    assert!(refused.iter().any(of_a_log), "{refused:?}");
    assert!(!given_up.is_empty(), "{refused:?}");
    assert!(went_on.is_empty(), "{went_on:?}");
}

/// A node that knows who it is had its first state before it was a member (ananke#43), so an engine that
/// has none has lost it. Its start ends, says so, and writes none, however often it is tried. The node
/// that does not know who it is founds on the same engine, as every node did before D-306, and on what
/// that one has written both of them run with every range. The one that knows cannot tell whether a
/// server ran there before, so it records again what the first state created, until a replica has done
/// something.
// D-306
#[test]
fn a_node_that_knows_who_it_is_founds_nothing_where_its_first_state_is_gone() {
    let mut sim = Sim::new(SimConfig::new(30_601));
    let node = sim.add_node();
    let who = Some(7);
    for start in 1..=2 {
        let known = one_start_as(&mut sim, node, Variants::correct(), None, who);
        let why = NoFirstState.to_string();
        assert_eq!(known.ended, Some(why.clone()), "start {start}: {known:?}");
        assert_eq!((known.traced, known.founded), (vec![why], false));
        stop(&mut sim, node, start == 1);
    }
    // Nothing of a first state came onto the disk: this one still finds a fresh engine.
    let unknown = one_start(&mut sim, node, Variants::correct(), None);
    assert_eq!((unknown.ended, unknown.founded), (None, true));
    let ranges: Vec<u64> = unknown.held.keys().copied().collect();
    assert_eq!(ranges, [0, 1, 2, 3]);
    for (store, records) in [(who, true), (None, false)] {
        stop(&mut sim, node, false);
        let next = one_start_as(&mut sim, node, Variants::correct(), None, store);
        assert_eq!((next.ended, next.founded), (None, records), "{store:?}");
        assert_eq!(next.held, unknown.held, "{store:?}");
    }
    // A replica that has voted has done something, and nobody records it as new again.
    stop(&mut sim, node, false);
    let env = sim.env(node);
    by_hand(&mut sim, node, async move {
        let opened = RaftStore::open_dir(env, engine(), KeyPrefix::group(META_RANGE.get())).await;
        let (store, _) = opened.expect("range 1's store opens");
        let vote = Persist {
            term: 3,
            vote: Some(ServerId(2)),
            truncate_from: None,
            append: Vec::new(),
            config: None,
            compact_to: None,
            settled: false,
            votes_again: false,
        };
        store.persist(&vote).await.expect("a persist");
    });
    let later = one_start_as(&mut sim, node, Variants::correct(), None, who);
    assert_eq!((later.ended, later.founded), (None, false));
    assert_eq!(later.held[&META_RANGE.get()].0, 3);
}

/// A record of a range that is none ends the start as an error of the disk does: with its reason in the
/// trace, and with nothing given up.
#[test]
fn a_record_of_a_range_that_is_none_ends_the_start_and_the_trace_has_the_reason() {
    let prefix = KeyPrefix::group(L.get());
    for key in [prefix.descriptor_key(), record_key(&prefix)] {
        let (mut sim, node) = machine();
        let env = sim.env(node);
        by_hand(&mut sim, node, async move {
            let opened = RaftStore::open_dir(env, engine(), KeyPrefix::group(L.get())).await;
            let (store, _) = opened.expect("L's store opens");
            let written = store.engine().put(key, Bytes::from_static(b"none")).await;
            written.expect("a write");
        });
        let start = one_start(&mut sim, node, Variants::correct(), None);
        let reason = start.ended.expect("the start ends");
        assert_eq!((start.traced, start.gave_up), (vec![reason], None));
    }
}

/// Flips a bit in the middle of the engine's oldest table.
fn harm(sim: &mut Sim, node: NodeId) {
    let env = sim.env(node);
    by_hand(sim, node, async move {
        let mut tables = env.fs().read_dir(Path::new(DIR)).await.expect("a listing");
        tables.retain(|name| name.extension() == Some("sst".as_ref()));
        tables.sort();
        let path = Path::new(DIR).join(&tables[0]);
        let options = OpenOptions::new().read(true).write(true);
        let file = env.fs().open(&path, options).await.expect("a table");
        let middle = file.size().await.expect("its size") / 2;
        let byte = file.read_at(middle, 1).await.expect("a byte")[0];
        let other = Bytes::from(vec![byte ^ 1]);
        file.write_at(middle, other).await.expect("a write");
        file.sync().await.expect("a sync");
    });
}

/// An engine that is really damaged is given up as before. An error of the disk while the node marks it
/// and builds another one ends the start, and the next one goes on from what is there: it opens neither
/// the damaged engine nor one that is half built (D-212), and no replica votes as if nothing was lost.
#[test]
fn an_error_of_the_disk_while_a_damaged_engine_is_replaced_ends_the_start_and_the_next_replaces_it()
{
    let mut went_on = Vec::new();
    let mut again = BTreeMap::new();
    let mut operations = 0;
    for skip in 0.. {
        let (mut sim, node) = machine();
        harm(&mut sim, node);
        let first = one_start(&mut sim, node, Variants::correct(), Some(skip));
        let Some(what) = first.refused.clone() else {
            assert_eq!(first.ended, None, "a start without a refusal");
            assert!(first.gave_up.is_some(), "{first:?}");
            break;
        };
        operations += 1;
        if let Some(reason) = first.ended {
            assert!(reason.contains("the disk refused the"), "{what}: {reason}");
            assert_eq!(first.traced, [reason], "operation {skip}, the {what}");
        } else {
            went_on.push(what.clone());
        }
        stop(&mut sim, node, skip % 2 == 1);
        let next = one_start(&mut sim, node, Variants::correct(), None);
        assert_eq!(next.ended, None, "after operation {skip}, the {what}");
        let has: Vec<u64> = next.held.keys().copied().collect();
        assert_eq!(has, [0, 1], "after operation {skip}, the {what}");
        for (range, (_, _, _, state)) in &next.held {
            assert_ne!(state, "Neither", "range {range} after the {what}");
        }
        let reason = next.gave_up.unwrap_or_else(|| "whole".to_owned());
        *again.entry(reason).or_insert(0) += 1;
        stop(&mut sim, node, false);
        let env = sim.env(node);
        let says = by_hand(&mut sim, node, async move {
            marker(&env, Path::new(DIR)).await.expect("a marker")
        });
        assert!(matches!(says, Marker::Lost(_)), "the {what}: {says:?}");
    }
    println!("{operations} operations of a start that replaces its engine, each refused once");
    println!("what the next start said of the engine that it found: {again:?}");
    println!("the node goes on without: {went_on:?}");
    // The mark that the new engine is whole is the last that such a start asks of the disk.
    assert!(!again.contains_key("whole"), "{again:?}");
    assert!(again.contains_key(UNFINISHED_RESEED), "{again:?}");
    let marked = |reason: &String| reason.contains("marker says this store lost state");
    assert!(again.keys().any(marked), "{again:?}");
    assert!(went_on.is_empty(), "{went_on:?}");
}
