//! What a `Merge` whose shared checks all pass does on one node (SHARD.md §6, step 3). It takes R
//! in where the node has it as the entry asks, and stands still where it has not. The `raft`,
//! `apply` and `snapshot` tasks are the real ones, and the disk is read key by key.
// D-NNN

use ananke_env::RangeRemovedCause;
use ananke_raft::store::{PURPOSE_ABORTS, PURPOSE_META};

use super::*;
use crate::collection::{Mark, NEVER};

/// R's generation. It is above L's, so the merged range's is one above this one.
const OF_R: u64 = FIRST_GENERATION + 4;

/// The name of a record that R has of an attempt which ended.
const ABORT: [u8; 16] = [7; 16];

/// How R stands on the node when the entry comes to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Own {
    /// As the entry asks.
    Frozen,
    /// Frozen by the attempt, with less applied than the entry says.
    Behind,
    /// Its freeze has not applied here.
    Live,
    /// The node has it, and no core of it is held for the entry: something made it since the
    /// question.
    MadeSince,
    /// The node has none.
    Nowhere,
}

/// What the node had, and what it has when all is done.
struct After {
    before: BTreeMap<Bytes, Bytes>,
    now: BTreeMap<Bytes, Bytes>,
    applied: Index,
    table: Vec<RangeDescriptor>,
    stores: Vec<RangeId>,
    mark: Option<Mark>,
    error: Option<String>,
    trace: Vec<TraceEvent>,
}

/// R's descriptor in the entry, frozen by the attempt at `index`.
fn frozen_at(index: Index) -> RangeDescriptor {
    RangeDescriptor {
        generation: OF_R,
        state: RangeState::Subsumed {
            into: L.get(),
            into_start: first_descriptor(&left()).start,
            begun: BEGUN,
            index,
        },
        ..first_descriptor(&right())
    }
}

/// L's descriptor in the attempt.
fn merging() -> RangeDescriptor {
    RangeDescriptor {
        state: RangeState::Merging {
            right: R.get(),
            right_generation: OF_R,
            begun: BEGUN,
        },
        ..first_descriptor(&left())
    }
}

/// All that the engine under `store` has.
async fn disk(store: &RaftStore<SimEnv>) -> BTreeMap<Bytes, Bytes> {
    let (engine, end) = (store.engine(), [0xff; 9]);
    let all = engine.scan(&[][..]..&end[..], &engine.snapshot()).await;
    all.expect("a scan").into_iter().collect()
}

/// A node on which L comes to the `Merge` and then to two writes, with R as `own` says.
fn after(own: Own, variants: RangeVariants) -> After {
    let run = move |env: SimEnv| async move {
        let local = Queue::new();
        let (host, mut applier) = holding_both(&env, &local).await;
        applier.range_variants = variants;
        applier.marks = host.marks.clone();
        applier.placeholders = host.placeholders.clone();
        let mut task = snapshot_task(&env, &host, &local);
        task.marks = host.marks.clone();
        let freeze = BEFORE + Index::from(own == Own::Behind);
        let mut of_r = frozen_at(freeze);
        if own == Own::Live {
            of_r.state = RangeState::Live;
        }
        let (store, group) = (lock(&host.stores)[&L].clone(), KeyPrefix::group(R.get()));
        let mut state = WriteBatch::new();
        state.put(store.prefix().descriptor_key(), merging().encode());
        state.put(group.descriptor_key(), of_r.encode());
        state.put(group.key(PURPOSE_ABORTS, &ABORT), Bytes::from_static(b"k9"));
        let written = store.engine().write(state, true).await;
        written.expect("a write");
        lock(&host.descriptors).extend([(L, merging()), (R, of_r)]);
        let mut cores = Cores::new(host.node);
        cores.insert(L, core(L));
        match own {
            Own::MadeSince => {}
            Own::Nowhere => drop(lock(&host.stores).remove(&R)),
            _ => cores.insert(R, core(R)),
        }
        let before = disk(&store).await;
        let commands = [
            Command::Merge {
                right: frozen_at(freeze).encode(),
                begun: BEGUN,
                right_index: freeze,
            },
            put(),
            put(),
        ];
        let entries = (BEFORE + 1..).zip(commands).map(|(index, command)| Entry {
            term: TERM,
            index,
            payload: Payload::Command(command.encode()),
        });
        host.hand_over(ApplyJob {
            range: L,
            work: ApplyWork::Entries(entries.collect()),
        });
        let (jobs, local_end) = (host.jobs.clone(), local.clone());
        env.clone()
            .spawn("snapshot", async move { task.run().await });
        env.clone().spawn("apply", async move {
            apply(&jobs, &applier, NodeVariants::correct()).await;
        });
        env.clone().spawn("the end", {
            let env = env.clone();
            async move {
                env.clock().sleep(Duration::from_secs(1)).await;
                local_end.close();
            }
        });
        let (table, stores, marks) = (
            host.descriptors.clone(),
            host.stores.clone(),
            host.marks.clone(),
        );
        let config = TaskConfig {
            id: host.id,
            tick: Duration::from_secs(60),
            variants: host.node,
            cores: ananke_raft::core::Variants::correct(),
            ranges: RangeVariants::correct(),
        };
        let mut node = Node::new(env.clone(), config, cores, Outbox::new(), host);
        let ended = node.raft(&Inbox::new(1 << 20), &local).await;
        After {
            before,
            now: disk(&store).await,
            applied: store.applied(),
            table: lock(&table).values().cloned().collect(),
            stores: lock(&stores).keys().copied().collect(),
            mark: marks.of(R),
            error: ended.err().map(|error| error.to_string()),
            trace: Vec::new(),
        }
    };
    let (mut after, trace) = crate::install::tests::on_a_node_with_a_disk(run);
    after.trace = trace.iter().map(|record| record.event.clone()).collect();
    after
}

/// Where `event` stands in the trace, which has it once.
fn once(after: &After, event: impl Fn(&TraceEvent) -> bool) -> usize {
    let mut places = (0..after.trace.len()).filter(|at| event(&after.trace[*at]));
    let place = places.next().expect("the trace has it");
    assert_eq!(places.next(), None, "it has it once");
    place
}

/// The one batch: L has both spans, one generation above the higher of the two, `Live`, and the
/// index of its last merge. Every key of R's own has gone, and the records of R's aborts stand
/// under L. No user key has moved. R has a mark that lets nobody make it again, and the tables
/// have L alone. The records follow one another with nothing between them. R's core goes and is
/// not let go, and L goes on.
#[test]
fn a_merge_takes_in_the_range_that_the_node_has_as_the_entry_asks() {
    let after = after(Own::Frozen, RangeVariants::correct());
    let merged = RangeDescriptor {
        end: first_descriptor(&right()).end,
        generation: OF_R + 1,
        state: RangeState::Live,
        ..merging()
    };
    let (of_l, of_r) = (KeyPrefix::group(L.get()), KeyPrefix::group(R.get()));
    let at = BEFORE + 1;
    let counts = of_l.key(PURPOSE_META, b"applied");
    let written = first_descriptor(&left()).start;
    let mut expected = after.before.clone();
    let had = expected.len();
    expected.retain(|key, _| !of_r.span().contains(key));
    assert!(expected.len() + 4 < had, "R had a table: {had}");
    expected.insert(of_l.descriptor_key(), merged.encode());
    expected.insert(of_l.merged_key(), Bytes::copy_from_slice(&at.to_be_bytes()));
    expected.insert(of_l.key(PURPOSE_ABORTS, &ABORT), Bytes::from_static(b"k9"));
    // The applied index, and the key that the two writes behind the entry put.
    let settled = |mut disk: BTreeMap<Bytes, Bytes>| {
        disk.retain(|key, _| *key != counts && !(*key > written && key.ends_with(b"k1")));
        disk
    };
    assert_eq!(settled(after.now.clone()), settled(expected));
    assert_eq!((after.applied, &after.error), (BEFORE + 3, &None));
    assert_eq!(after.mark.map(|mark| mark.excluded_at), Some(NEVER));
    assert_eq!((&after.table, &after.stores), (&vec![merged], &vec![L]));
    let first = once(&after, |event| {
        matches!(event, TraceEvent::RangeMerged { range, right, begun, index, right_index, right_generation, right_applied }
            if (*range, *right) == (L.get(), R.get())
                && (*begun, *index, *right_index) == (BEGUN, at, BEFORE)
                && (*right_generation, *right_applied) == (OF_R, BEFORE))
    });
    let next = &after.trace[first + 1..first + 4];
    assert!(
        matches!(next, [
            TraceEvent::RangeRemoved { range: 3, generation: OF_R, cause: RangeRemovedCause::Merged, .. },
            TraceEvent::RangeDescriptor { range, .. },
            TraceEvent::RaftApply { range: applied, index, .. },
        ] if (*range, *applied, *index) == (L.get(), L.get(), at)),
        "{next:?}"
    );
    let let_go =
        |event: &TraceEvent| matches!(event, TraceEvent::RangeCollectionReleased { range: 3, .. });
    assert!(!after.trace.iter().any(let_go), "R's core goes");
}

/// The node's own R has to be here, frozen by the attempt, with all applied that the entry says,
/// and its core held. Where it is not, nothing of the entry is written and nothing behind it
/// applies. The trace says so once, no task ends, and R's core is let go if one was held.
#[test]
fn a_merge_stands_still_where_the_node_has_not_got_r_as_the_entry_asks() {
    for own in [Own::Behind, Own::Live, Own::MadeSince, Own::Nowhere] {
        let after = after(own, RangeVariants::correct());
        assert_eq!(after.now, after.before, "{own:?} writes nothing");
        assert_eq!(after.applied, BEFORE, "{own:?}");
        assert_eq!((after.mark, &after.error), (None, &None), "{own:?}");
        let has_r = own != Own::Nowhere;
        assert_eq!(after.stores.contains(&R), has_r, "{own:?}");
        assert!(after.table.contains(&merging()), "{own:?}");
        once(&after, |event| {
            matches!(event, TraceEvent::RangeMergeStalled { range, right, index }
                if (*range, *right, *index) == (L.get(), R.get(), BEFORE + 1))
        });
        let count = |what: fn(&TraceEvent) -> bool| after.trace.iter().filter(|e| what(e)).count();
        let held = usize::from(matches!(own, Own::Behind | Own::Live));
        let let_go = count(|e| matches!(e, TraceEvent::RangeCollectionReleased { range: 3, .. }));
        assert_eq!(let_go, held, "{own:?}");
        let failed = count(|e| matches!(e, TraceEvent::RaftServerFailed { .. }));
        assert_eq!(failed, 0, "{own:?}");
    }
}
