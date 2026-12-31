//! A node that crashes while a `Merge` takes R into L, and starts again from its disk (SHARD.md §6,
//! step 3). It is one of three whole servers. No coordinator proposes the `Merge` here: the test puts
//! it into L's log on each while all are down, with the states of both ranges that come before it,
//! and L's next leader commits it.
// D-267

use ananke_env::NodeId;
use ananke_env::sim::{Sim, SimConfig, SimEnv, TraceRecord};
use ananke_raft::store::PURPOSE_ABORTS;

use super::super::collection_tests::{at, servers};
use super::super::*;
use crate::collection::NEVER;

mod ended;
mod told;

const L: RangeId = RangeId(2);
const R: RangeId = RangeId(3);

/// Where R comes from. The mark that the merge writes takes a range that configuration names off
/// the list of what a start opens, and one that a split made is on no such list.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Made {
    ByConfiguration,
    BySplit,
}

fn span(id: RangeId, start: &'static [u8], end: &'static [u8]) -> Range {
    Range {
        id,
        start: Bytes::from_static(start),
        end: Bytes::from_static(end),
    }
}

/// Runs server `id` on `node` until it is stopped.
fn starts(sim: &mut Sim, node: NodeId, id: u64, made: Made) {
    starts_with(sim, node, id, made, RaftConfig::default());
}

fn starts_with(sim: &mut Sim, node: NodeId, id: u64, made: Made, raft: RaftConfig) {
    starts_under(sim, node, id, (made, raft), RangeVariants::correct());
}

fn starts_under(
    sim: &mut Sim,
    node: NodeId,
    id: u64,
    (made, raft): (Made, RaftConfig),
    range_variants: RangeVariants,
) {
    let env = sim.env(node);
    let ranges = match made {
        Made::ByConfiguration => vec![span(L, b"k0", b"k5"), span(R, b"k5", b"k9")],
        Made::BySplit => vec![span(L, b"k0", b"k9")],
    };
    env.clone().spawn("node", async move {
        let config = ServerConfig {
            id: ServerId(id),
            listen: at(id),
            servers: [1, 2, 3].map(|id| (ServerId(id), at(id))).to_vec(),
            ranges,
            bootstrap: servers(&[1, 2, 3]),
            raft,
            engine: EngineConfig::new(PathBuf::from("/n1")),
            inbox_bytes: 1 << 20,
            snapshot_cap: 4,
            id_block: 8,
            refill_at: 2,
            merge_wait: None,
            merge_without: None,
            reads_outstanding: READS_OUTSTANDING,
            lease_reads: true,
            node: NodeVariants::correct(),
            range_variants,
            rebalance: None,
            trace_rounds: false,
            identity: None,
        };
        run(env, config).await.expect("the node runs");
    });
}

fn crashes(sim: &mut Sim, node: NodeId) {
    sim.crash(node);
    sim.restart(node);
}

/// The disk just before the entry: L is `Merging` and has the `Merge` last in its log, and R is
/// frozen at all that it has applied and has the record of an attempt that ended. A node that is not to
/// hear of the entry has it not in its log.
async fn into_the_attempt(env: SimEnv, made: Made, hears: bool) {
    let config = EngineConfig::new(PathBuf::from("/n1"));
    let opened = RaftStore::open_dir(env, config, KeyPrefix::group(L.get())).await;
    let (left, had) = opened.expect("L's store opens");
    let opened = left.open_sibling(KeyPrefix::group(R.get())).await;
    let (right, _) = opened.expect("R's store opens");
    let key = left.prefix().descriptor_key();
    let held = left.engine().get(&key).await.expect("a read");
    let mut of_l = RangeDescriptor::decode(held.expect("L is here")).expect("a descriptor");
    if made == Made::BySplit {
        let noop = Persist {
            term: left.term(),
            vote: left.vote(),
            truncate_from: None,
            append: vec![Entry {
                term: left.term(),
                index: 1,
                payload: Payload::Noop,
            }],
            config: None,
            compact_to: None,
            settled: false,
            votes_again: None,
        };
        right.persist(&noop).await.expect("a persist");
        right.apply(1, WriteBatch::new()).await.expect("an apply");
        of_l.end = user_key(b"k5");
        of_l.generation += 1;
    }
    let mut of_r = of_l.clone();
    (of_r.range, of_r.start, of_r.end) = (R, user_key(b"k5"), user_key(b"k9"));
    of_r.state = RangeState::Subsumed {
        into: L.get(),
        into_start: of_l.start.clone(),
        begun: 1,
        index: right.applied(),
    };
    of_l.state = RangeState::Merging {
        right: R.get(),
        right_generation: of_r.generation,
        begun: 1,
    };
    let merge = Command::Merge {
        right: of_r.encode(),
        begun: 1,
        right_index: right.applied(),
    };
    let last = Persist {
        term: left.term(),
        vote: left.vote(),
        truncate_from: None,
        append: vec![Entry {
            term: left.term(),
            index: had.log.last().map_or(0, |entry| entry.index) + 1,
            payload: Payload::Command(merge.encode()),
        }],
        config: None,
        compact_to: None,
        settled: false,
        votes_again: None,
    };
    if hears {
        left.persist(&last).await.expect("a persist");
    }
    let mut state = WriteBatch::new();
    state.put(key, of_l.encode());
    state.put(right.prefix().descriptor_key(), of_r.encode());
    state.put(right.prefix().key(PURPOSE_ABORTS, &[7; 16]), Bytes::new());
    let written = left.engine().write(state, true).await;
    written.expect("a write");
}

/// Three nodes that have the entry in their logs and are down, on disks whose every operation takes
/// a millisecond or two. The fourth has a store and runs no server: see [`crash_at`].
fn before_the_entry(made: Made) -> (Sim, [NodeId; 3], NodeId) {
    before_the_entry_with(made, &RaftConfig::default(), true)
}

/// [`before_the_entry`], with cores as `raft` says. Where `first_hears` is not set, the first node has
/// no such entry in its log.
fn before_the_entry_with(
    made: Made,
    raft: &RaftConfig,
    first_hears: bool,
) -> (Sim, [NodeId; 3], NodeId) {
    let mut config = SimConfig::new(5);
    config.fs.latency_min = Duration::from_millis(1);
    config.fs.latency_max = Duration::from_millis(2);
    let mut sim = Sim::new(config);
    let nodes = [1, 2, 3].map(|_| sim.add_node());
    let beside = sim.add_node();
    let env = sim.env(beside);
    env.clone().spawn("a store", async move {
        let config = EngineConfig::new(PathBuf::from("/n1"));
        let opened = RaftStore::open_dir(env, config, KeyPrefix::group(L.get())).await;
        opened.expect("a store opens");
    });
    for (node, id) in nodes.into_iter().zip(1..) {
        starts_with(&mut sim, node, id, made, raft.clone());
    }
    sim.run_for(Duration::from_secs(5));
    for node in nodes {
        crashes(&mut sim, node);
    }
    for node in nodes {
        let env = sim.env(node);
        let hears = first_hears || node != nodes[0];
        env.clone()
            .spawn("the attempt", into_the_attempt(env, made, hears));
    }
    sim.run_for(Duration::from_secs(1));
    for node in nodes {
        crashes(&mut sim, node);
    }
    (sim, nodes, beside)
}

fn all_start(sim: &mut Sim, nodes: [NodeId; 3], made: Made) {
    for (node, id) in nodes.into_iter().zip(1..) {
        starts(sim, node, id, made);
    }
}

/// What the trace has of `node`.
fn trace_of(sim: &Sim, node: NodeId) -> Vec<TraceRecord> {
    let own = |record: &TraceRecord| record.node == Some(node);
    sim.trace().into_iter().filter(own).collect()
}

fn merged(record: &TraceRecord) -> bool {
    matches!(
        record.event,
        TraceEvent::RangeMerged {
            range: 2,
            right: 3,
            ..
        }
    )
}

/// What the start after a crash states: whether it has R, and whether R's mark is at *never*.
fn stated(trace: &[TraceRecord]) -> (bool, bool) {
    let said = trace.iter().find_map(|record| match &record.event {
        TraceEvent::RangesRestated {
            ranges, departed, ..
        } => {
            assert!(ranges.contains(&L.get()), "L is here: {ranges:?}");
            Some((
                ranges.contains(&R.get()),
                departed.contains(&(R.get(), NEVER)),
            ))
        }
        _ => None,
    });
    said.expect("the start states its ranges")
}

/// Crashes the first node at `moment`, starts it again and says what the disk had: whether R was
/// there with its mark at *never*, and whether L had both spans while the merge's record was not told.
/// Whatever it had, the next start goes on from it, and in the end L has R's span and R is gone.
///
/// What was written and not synced survives a crash or not, by a draw. `draws` crashes of the node
/// beside, right before that one, move the draw on and change nothing else.
fn crash_at(made: Made, moment: Duration, draws: u32) -> (bool, bool) {
    let (mut sim, nodes, beside) = before_the_entry(made);
    let node = nodes[0];
    all_start(&mut sim, nodes, made);
    sim.run_for(moment);
    let before = trace_of(&sim, node);
    let told = before.iter().filter(|record| merged(record)).count();
    for _ in 0..draws {
        crashes(&mut sim, beside);
    }
    crashes(&mut sim, node);
    let from = trace_of(&sim, node).len();
    starts(&mut sim, node, 1, made);
    sim.run_for(Duration::from_secs(5));
    let trace = trace_of(&sim, node);
    let (has_r, never) = stated(&trace[from..]);
    let what = format!("{made:?}, {moment:?}, {draws}: told {told}, R {has_r}, never {never}");
    assert!(!(told > 0 && has_r), "what is told is on the disk: {what}");
    assert!(has_r || never, "R goes with its mark: {what}");
    let after = trace[from..].iter().filter(|record| merged(record)).count();
    assert_eq!(after, usize::from(has_r), "it merges once: {what}");
    let last = trace.iter().rev().find_map(|record| match &record.event {
        TraceEvent::RangeDescriptor {
            range: 2,
            start,
            end,
            state,
            ..
        } => Some((start.clone(), end.clone(), state.clone())),
        _ => None,
    });
    let whole = (user_key(b"k0"), user_key(b"k9"), RangeState::Live);
    assert_eq!(last, Some(whole), "{what}");
    for record in &trace {
        let stalls = matches!(record.event, TraceEvent::RangeMergeStalled { .. });
        let fails = matches!(record.event, TraceEvent::RaftServerFailed { .. });
        assert!(!stalls && !fails, "{what}: {:?}", record.event);
    }
    (has_r && never, !has_r && told == 0)
}

/// The first node crashes at every point from the question for R's core to the end of the merge.
///
/// - Before the batch the start has R again, also where R's mark stands at *never* already: the
///   descriptor and the table are what a start goes by. L comes to the entry once more.
/// - After the batch it has L alone, over both spans. Where the crash cut the merge's record off,
///   what the start states is all that the trace has of it, and nothing merges again.
///
/// The record follows the batch at once. So a crash falls between the two only while the batch is
/// synced, and only where the draw keeps what was written. A sync takes a millisecond or more, and
/// the last one before the record is asked at ten points, with four draws at each.
#[test]
fn a_crash_inside_a_merge_leaves_both_ranges_or_the_merged_one() {
    for made in [Made::ByConfiguration, Made::BySplit] {
        let (mut sim, nodes, _) = before_the_entry(made);
        let began = sim.now();
        all_start(&mut sim, nodes, made);
        sim.run_for(Duration::from_secs(5));
        let trace = trace_of(&sim, nodes[0]);
        let when = |what: &dyn Fn(&TraceRecord) -> bool| {
            let found = trace
                .iter()
                .find(|record| record.at >= began && what(record));
            found.expect("the trace has it").at - began
        };
        let held = when(&|record| {
            matches!(
                record.event,
                TraceEvent::RangeCollectionHeld { range: 3, .. }
            )
        });
        let record = when(&merged);
        let end = record + Duration::from_millis(2);
        // L's leader has its office from before the entry could commit. So it is the merge that has
        // it tell the meta range, whose two records become one.
        let told = when(&|record| match &record.event {
            TraceEvent::MetaApplied { descriptors, .. } => descriptors.iter().any(|one| {
                let whole = one.start == user_key(b"k0") && one.end == user_key(b"k9");
                one.range == L.get() && whole && !one.won.is_empty()
            }),
            _ => false,
        });
        assert!(told > record, "{made:?}: meta has it after {told:?}");
        let step = (end - held) / 80;
        let marked = (0..=80).filter(|point| crash_at(made, held + step * *point, 0).0);
        let marked = marked.count();
        let syncs = (1..=10).map(|back| record - Duration::from_micros(95) * back);
        let cut = syncs.flat_map(|moment| (0..4).map(move |draws| (moment, draws)));
        let cut = cut.filter(|(moment, draws)| crash_at(made, *moment, *draws).1);
        let cut = cut.count();
        println!("{made:?}: marked and not merged {marked}, merged and not told {cut}");
        assert!(
            marked >= 5 && cut >= 5,
            "{made:?}: both crashes happen: {marked}, {cut}"
        );
    }
}
