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

/// How often a client asks R for a key.
const ASKED: u64 = 1_000;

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

/// Puts the node into the attempt that the `Merge` ends: L is `Merging`, and R is as `of_r` says.
/// The three that ask or raise the marks have the same ones, as on a node that runs.
pub(super) async fn in_the_attempt(
    host: &ServerHost<SimEnv>,
    applier: &mut ServerApplier<SimEnv>,
    task: &mut install::Task<SimEnv>,
    of_r: RangeDescriptor,
) {
    applier.marks = host.marks.clone();
    applier.placeholders = host.placeholders.clone();
    task.marks = host.marks.clone();
    let (store, group) = (lock(&host.stores)[&L].clone(), KeyPrefix::group(R.get()));
    let mut state = WriteBatch::new();
    state.put(store.prefix().descriptor_key(), merging().encode());
    state.put(group.descriptor_key(), of_r.encode());
    state.put(group.key(PURPOSE_ABORTS, &ABORT), Bytes::from_static(b"k9"));
    let written = store.engine().write(state, true).await;
    written.expect("a write");
    lock(&host.descriptors).extend([(L, merging()), (R, of_r)]);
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
    answers: Vec<Response>,
}

/// Three requests wait in R's replica: a write whose entry is above the freeze, one whose entry a
/// snapshot brought, and a read. Another client asks R for a key all the time.
fn clients_wait(host: &ServerHost<SimEnv>, local: &Queue<Local>, env: &SimEnv) {
    let replica = host.replica(R).expect("R's replica");
    let mut replica = lock(&replica);
    for (index, seq) in [(BEFORE + 1, 1), (BEFORE, 2)] {
        let waits = Waiting {
            term: TERM,
            from: at(8),
            client: 8,
            seq,
        };
        replica.pending.insert(index, waits);
    }
    let get = |client, seq| Request {
        client,
        seq,
        command: Command::Get {
            key: Bytes::from_static(b"k6"),
        },
    };
    let read = WaitingRead {
        from: at(9),
        request: get(9, 3),
        asker: None,
        question: None,
    };
    replica.reads.insert(0, read);
    env.clone().spawn("a client", {
        let (env, local) = (env.clone(), local.clone());
        async move {
            for seq in 0..ASKED {
                local.push(Local::Request {
                    range: R,
                    from: at(7),
                    request: get(7, seq),
                });
                env.clock().sleep(Duration::from_micros(200)).await;
            }
        }
    });
}

/// R's descriptor in the entry, frozen by the attempt at `index`.
pub(super) fn frozen_at(index: Index) -> RangeDescriptor {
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
        let mut task = snapshot_task(&env, &host, &local);
        let freeze = BEFORE + Index::from(own == Own::Behind);
        let mut of_r = frozen_at(freeze);
        if own == Own::Live {
            of_r.state = RangeState::Live;
        }
        in_the_attempt(&host, &mut applier, &mut task, of_r).await;
        let store = lock(&host.stores)[&L].clone();
        clients_wait(&host, &local, &env);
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
        let answers = host.answers.clone();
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
            answers: std::iter::from_fn(|| answers.remove_first(|_| true))
                .map(|(_, bytes)| RangedResponse::decode(bytes).expect("an answer").response)
                .collect(),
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
    let written = user_key(b"k1");
    let mut expected = after.before.clone();
    let had = expected.len();
    expected.retain(|key, _| !of_r.span().contains(key));
    assert!(expected.len() + 4 < had, "R had a table: {had}");
    expected.insert(of_l.descriptor_key(), merged.encode());
    expected.insert(of_l.merged_key(), Bytes::copy_from_slice(&at.to_be_bytes()));
    expected.insert(of_l.key(PURPOSE_ABORTS, &ABORT), Bytes::from_static(b"k9"));
    // The applied index, and the key that the two writes behind the entry put.
    let settled = |mut disk: BTreeMap<Bytes, Bytes>| {
        disk.retain(|key, _| *key != counts && *key != written);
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

/// Whoever waits for an answer of R when its core goes hears of L, once: the write above the freeze
/// and the read. Of the write that a snapshot brought nothing is said, since it took effect. A
/// client that asks R meanwhile is answered every time. From the first answer that names L on, each
/// one does, also to what waited behind R's held core: the node never says again that R has no
/// leader here.
// D-195: a range that has gone is not one that is being made.
#[test]
fn whoever_waits_for_the_range_that_was_taken_in_is_told_of_the_other() {
    let after = after(Own::Frozen, RangeVariants::correct());
    let refused = Reply::RangeMismatch {
        descriptors: vec![after.table[0].encode()],
    };
    let of = |client| {
        let own = after.answers.iter().filter(move |one| one.client == client);
        own.map(|one| (one.seq, one.reply.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(of(8), [(1, refused.clone())]);
    assert_eq!(of(9), [(3, refused.clone())]);
    let mut asked = of(7);
    asked.sort_by_key(|(seq, _)| *seq);
    assert_eq!(asked.len() as u64, ASKED, "each has one answer");
    let first = asked.iter().position(|(_, reply)| *reply == refused);
    let first = first.expect("L is named");
    assert!(first > 0, "R was asked before the merge too");
    let other = asked[first..].iter().find(|(_, reply)| *reply != refused);
    assert_eq!(other, None, "behind the first that names L, at {first}");
}

/// What a run of [`both_come`] in the attempt says at every point: the order, and whether L came to
/// the entry while another had R's hold.
fn met(other: Other, frozen: bool) -> Vec<(Vec<&'static str>, bool, Vec<TraceRecord>)> {
    let runs = (0..POINTS).map(|point| {
        let after = STEP * point;
        let attempt = Attempt {
            frozen,
            met: Arc::default(),
        };
        let met = attempt.met.clone();
        let mut sim = Sim::new(slow_disk());
        let node = sim.add_node();
        let (of_l, _) = ran(&mut sim, node, move |env| async move {
            both_come(&env, other, after, Some(attempt)).await
        });
        let trace = sim.trace();
        let order = told(&trace);
        assert_eq!(
            of_l, LAST_OF_L,
            "L goes on: {other:?}, {after:?}, {order:?}"
        );
        let held = trace.iter().find(|record| {
            matches!(
                record.event,
                TraceEvent::RangeCollectionHeld { range: 3, .. }
            )
        });
        let met = lock(&met).take();
        let met = met.is_some_and(|met| held.is_some_and(|held| met < held.at));
        (order, met, trace)
    });
    runs.collect()
}

/// An install of R that has R's hold when L comes to the entry: the merge has asked for nothing but
/// R's core, and waits for it. Then both are done, the install first. One that comes later finds
/// that R has ended, and makes no R.
#[test]
fn a_merge_waits_for_an_install_of_r_that_has_its_hold() {
    let runs = met(Other::InstallOfR, true);
    let (alone, behind) = (
        vec!["held", "removed", "merge"],
        vec!["R in", "held", "removed", "merge"],
    );
    for (order, _, _) in &runs {
        assert!(*order == alone || *order == behind, "{order:?}");
    }
    let inside = runs
        .iter()
        .filter(|(order, met, _)| *met && *order == behind);
    assert!(
        inside.count() > 0,
        "L comes to the entry inside the install"
    );
    assert!(runs.iter().any(|(order, ..)| *order == alone));
}

/// Two writes stand behind an entry at which L stands still, and are dropped. A snapshot that has
/// the entry ends that, and the core that its switch builds names them again: each applies once,
/// also where the snapshot comes first.
#[test]
fn what_stood_behind_a_stall_applies_once_after_the_snapshot() {
    let mut stalls = 0;
    for (order, _, trace) in met(Other::InstallOfL, false) {
        let count = |what: &dyn Fn(&TraceEvent) -> bool| {
            trace.iter().filter(|record| what(&record.event)).count()
        };
        for behind in [MERGE + 1, MERGE + 2] {
            let applied = count(&|event| {
                matches!(event, TraceEvent::RaftApply { server: 1, range, index, .. }
                    if (*range, *index) == (L.get(), behind))
            });
            assert_eq!(applied, 1, "the entry at {behind}: {order:?}");
        }
        let stalled = count(&|event| matches!(event, TraceEvent::RangeMergeStalled { .. }));
        assert!(stalled <= 1 && !order.contains(&"removed"), "{order:?}");
        stalls += stalled;
    }
    assert!(stalls > 0, "L stands still in some run");
}
