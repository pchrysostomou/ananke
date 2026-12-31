//! What a `Merge` whose shared checks all pass does on one node (SHARD.md §6, step 3). It takes R
//! in where the node has it as the entry asks, and stands still where it has not. The `raft`,
//! `apply` and `snapshot` tasks are the real ones, and the disk is read key by key.
// D-267

use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};

use ananke_env::RangeRemovedCause;
use ananke_raft::store::{PURPOSE_ABORTS, PURPOSE_META};

use super::*;
use crate::client::Cache;
use crate::collection::{Mark, NEVER};
use crate::install::tests::on_a_node;
use crate::meta;
use crate::server::collection_tests::{described, server_one};
use crate::server::split_first_tests::behind;

/// R's generation. It is above L's, so the merged range's is one above this one.
pub(super) const OF_R: u64 = FIRST_GENERATION + 4;

/// The name of a record that R has of an attempt which ended.
pub(super) const ABORT: [u8; 16] = [7; 16];

/// How often a client asks R for a key.
pub(super) const ASKED: u64 = 1_000;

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
    /// Frozen by an entry of its log, behind one write more ([`LAST_WRITE`]). The `Merge` asks for
    /// both.
    Whole,
    /// `Live`, with neither that write nor the freeze applied. The `Merge` asks for both.
    Short,
    /// As the entry asks, but its voters are not L's. This node is one of them.
    OtherVoters,
    /// Its voters are not L's, and this node is none of them.
    OtherVotersNotHere,
}

/// What R's last write before the freeze puts at `k6`, where one stands behind [`BEFORE`].
const LAST_WRITE: &[u8] = b"last";

impl Own {
    /// R's descriptor in the entry.
    fn asked(self) -> RangeDescriptor {
        let mut asked = frozen_at(match self {
            Self::Behind => BEFORE + 1,
            Self::Whole | Self::Short => BEFORE + 2,
            _ => BEFORE,
        });
        if matches!(self, Self::OtherVoters | Self::OtherVotersNotHere) {
            asked.voters = servers(&[1, 4, 5]);
        }
        asked
    }
}

/// R applies its last write and then its freeze, as entries of its log.
async fn freezes(applier: &ServerApplier<SimEnv>, asked: &RangeDescriptor) {
    let commands = [
        Command::Put {
            key: Bytes::from_static(b"k6"),
            value: Bytes::from_static(LAST_WRITE),
        },
        Command::Subsume {
            into: L.get(),
            into_start: first_descriptor(&left()).start,
            begun: BEGUN,
            right_generation: OF_R,
            voters: asked.voters.iter().map(|id| id.0).collect(),
        },
    ];
    let entries = (BEFORE + 1..).zip(commands).map(|(index, command)| Entry {
        term: TERM,
        index,
        payload: Payload::Command(command.encode()),
    });
    let work = ApplyWork::Entries(entries.collect());
    applier.run(ApplyJob { range: R, work }).await;
    assert_eq!(lock(&applier.descriptors).get(&R), Some(asked));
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
    /// What L has open, as a stream of it names it.
    open: Vec<OpenSplit>,
    trace: Vec<TraceEvent>,
    answers: Vec<Response>,
}

/// [`put`], as a leader that has applied the merges here puts it behind them: the merged range refuses
/// one that names no generation (SHARD.md §3).
// D-267
fn put_behind() -> Command {
    Command::WriteAt {
        generation: OF_R + 2,
        write: Box::new(put()),
    }
}

/// Four requests wait in R's replica: a write whose entry is above the freeze, one whose entry a
/// snapshot brought, one that this replica proposed twice, and a read. Another client asks R for a
/// key all the time.
pub(super) fn clients_wait(host: &ServerHost<SimEnv>, local: &Queue<Local>, env: &SimEnv) {
    let replica = host.replica(R).expect("R's replica");
    let mut replica = lock(&replica);
    for (index, seq) in [(BEFORE + 1, 1), (BEFORE, 2)] {
        let waits = Waiting {
            term: TERM,
            from: at(8),
            client: 8,
            seq,
            generation: 1,
        };
        replica.pending.insert(index, waits);
    }
    // Another leader's entry had the first one's place in this replica's log, so a copy was proposed
    // again, above the freeze. But a server that had the first entry led later, and it committed
    // there. A snapshot brought that. It ends the log, and whoever waits goes on waiting.
    let waits = Waiting {
        term: TERM,
        from: at(6),
        client: 6,
        seq: 4,
        generation: 1,
    };
    replica.pending.insert(BEFORE + 2, waits);
    let mut places = once::Places::of((BEFORE, TERM - 1));
    places.again((BEFORE + 2, TERM), BEFORE - 1);
    replica.proposed.insert((6, 4), places);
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
    // The next read that comes has a number of its own.
    replica.next_read = 1;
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
pub(super) fn merging() -> RangeDescriptor {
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
pub(super) async fn disk(store: &RaftStore<SimEnv>) -> BTreeMap<Bytes, Bytes> {
    let (engine, end) = (store.engine(), [0xff; 9]);
    let all = engine.scan(&[][..]..&end[..], &engine.snapshot()).await;
    all.expect("a scan").into_iter().collect()
}

/// The range behind R, for the tests in which L takes in two.
pub(super) const Q: RangeId = RangeId(4);

/// Q's descriptor, frozen at the only entry of its log by the attempt of L that `begun` names.
pub(super) fn of_q(begun: Index) -> RangeDescriptor {
    RangeDescriptor {
        range: Q,
        start: user_key(b"k9"),
        end: user_key(b"m"),
        state: RangeState::Subsumed {
            into: L.get(),
            into_start: first_descriptor(&left()).start,
            begun,
            index: 1,
        },
        ..first_descriptor(&right())
    }
}

/// Puts [`Q`] on the node as `frozen` says.
pub(super) async fn with_q(host: &ServerHost<SimEnv>, frozen: RangeDescriptor) {
    let beside = lock(&host.stores)[&L].clone();
    let opened = beside.open_sibling(KeyPrefix::group(Q.get())).await;
    let (store, _) = opened.expect("the store of Q opens");
    let first = Persist {
        term: TERM,
        vote: None,
        truncate_from: None,
        append: log(Q, 0, 1),
        config: None,
        compact_to: None,
        settled: false,
        votes_again: false,
    };
    store.persist(&first).await.expect("a persist");
    let mut state = WriteBatch::new();
    state.put(store.prefix().descriptor_key(), frozen.encode());
    state.put(user_key(b"k9"), Bytes::from_static(b"of Q"));
    store.apply(1, state).await.expect("an apply");
    lock(&host.stores).insert(Q, Arc::new(store));
    lock(&host.descriptors).insert(Q, frozen);
    lock(&host.replicas).insert(Q, Arc::new(Mutex::new(Replica::new())));
}

/// A node on which L comes to the `Merge` and then to two writes, with R as `own` says.
fn after(own: Own, variants: RangeVariants) -> After {
    after_then(own, variants, vec![put_behind(), put_behind()])
}

/// [`after`], with the entries `then` behind the `Merge`. A second `Merge` among them takes in
/// [`Q`], which the node has then.
fn after_then(own: Own, variants: RangeVariants, then: Vec<Command>) -> After {
    after_with(own, variants, then, None)
}

/// [`after_then`]. Where `open` says something, L has these splits open, on record and in the list,
/// and the `snapshot` task is busy with another job all the time. So what R's end leaves of them is
/// the merge's own doing.
fn after_with(
    own: Own,
    variants: RangeVariants,
    then: Vec<Command>,
    open: Option<Vec<OpenSplit>>,
) -> After {
    let run = move |env: SimEnv| async move {
        let local = Queue::new();
        let (host, mut applier) = holding_both(&env, &local).await;
        applier.range_variants = variants;
        let mut task = snapshot_task(&env, &host, &local);
        let asked = own.asked();
        let mut of_r = asked.clone();
        if matches!(own, Own::Live | Own::Whole | Own::Short) {
            of_r.state = RangeState::Live;
        }
        in_the_attempt(&host, &mut applier, &mut task, of_r).await;
        if own == Own::Whole {
            freezes(&applier, &asked).await;
            while local.remove_first(|_| true).is_some() {}
        }
        let store = lock(&host.stores)[&L].clone();
        clients_wait(&host, &local, &env);
        let mut cores = Cores::new(host.node);
        cores.insert(L, core(L));
        match own {
            Own::MadeSince => {}
            Own::Nowhere | Own::OtherVotersNotHere => drop(lock(&host.stores).remove(&R)),
            _ => cores.insert(R, core(R)),
        }
        let second = |command: &Command| matches!(command, Command::Merge { .. });
        if let Some(place) = then.iter().position(second) {
            // The entry right before it has begun the attempt.
            with_q(&host, of_q(BEFORE + 1 + place as Index)).await;
            cores.insert(Q, core(Q));
        }
        let busy = open.is_some();
        if let Some(open) = open {
            let mut record = WriteBatch::new();
            open_splits::record_into(store.prefix(), &open, &mut record);
            let written = store.engine().write(record, true).await;
            written.expect("the record");
            host.switching.open.set(L, open);
        }
        let before = disk(&store).await;
        let first = [Command::Merge {
            right: asked.encode(),
            begun: BEGUN,
            right_index: match asked.state {
                RangeState::Subsumed { index, .. } => index,
                _ => unreachable!("the entry has R frozen"),
            },
        }];
        let commands = first.into_iter().chain(then);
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
        if !busy {
            env.clone()
                .spawn("snapshot", async move { task.run().await });
        }
        env.clone().spawn("apply", async move {
            let (node, ranges) = (NodeVariants::correct(), RangeVariants::correct());
            apply(&jobs, &applier, node, ranges).await;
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
        let switching = host.switching.clone();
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
            open: switching.open.up_to(L, store.applied()),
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

/// Each key at which `one` and `other` are not alike, with what the one and the other have there.
pub(super) fn differing(
    one: &BTreeMap<Bytes, Bytes>,
    other: &BTreeMap<Bytes, Bytes>,
) -> Vec<(Bytes, Option<Bytes>, Option<Bytes>)> {
    let keys: BTreeSet<&Bytes> = one.keys().chain(other.keys()).collect();
    keys.into_iter()
        .map(|key| (key.clone(), one.get(key).cloned(), other.get(key).cloned()))
        .filter(|(_, one, other)| one != other)
        .collect()
}

/// What L on the node tells a client that reads `key`: nothing where the key is not in its span
/// there, and else the value, or that the key has none.
fn reads(node: &After, key: &'static [u8]) -> Option<Option<Bytes>> {
    let of_l = node.table.iter().find(|one| one.range == L);
    let (of_l, key) = (of_l.expect("L is here"), user_key(key));
    (of_l.start <= key && key < of_l.end).then(|| node.now.get(&key).cloned())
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
        since: OF_R + 1,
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
    let mut differs = differing(&after.now, &expected);
    differs.retain(|(key, ..)| *key != counts && *key != written);
    assert!(
        differs.is_empty(),
        "each key with what the disk has and what it should have: {differs:?}"
    );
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
        let differs = differing(&after.now, &after.before);
        assert!(differs.is_empty(), "{own:?} writes nothing: {differs:?}");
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

/// R's last write has applied on one node and not on the other when L comes to the entry. Only the
/// first takes R in. If the second did too, L would stand at one and the same entry on both, and
/// tell a client of the write on the one and of the value before it on the other: the write, which
/// R has acknowledged, is lost as soon as the second one leads.
#[test]
fn a_node_whose_r_lacks_the_last_write_does_not_take_it_in() {
    let early = RangeVariants::of(&[RangeVariant::MergeBeforeRightApplied]);
    for (variants, loses) in [(RangeVariants::correct(), false), (early, true)] {
        let [whole, short] = [Own::Whole, Own::Short].map(|own| after(own, variants));
        let (one, other) = (reads(&whole, b"k6"), reads(&short, b"k6"));
        let last = Bytes::from_static(LAST_WRITE);
        assert_eq!(one, Some(Some(last)), "{variants:?}");
        assert_eq!(
            other.is_some() && other != one,
            loses,
            "{variants:?}: of k6 L says {one:?} on one node, at entry {}, and {other:?} on the \
             other, at entry {}",
            whole.applied,
            short.applied
        );
    }
}

/// Where a client looks for a key of R after the merge: by the meta range, which knew both ranges and
/// is told what the node has now, and by its own cache, which learns the same. Both have to name a
/// range that is there. With a generation that is not above R's, R stays named for its keys for
/// good, no node has R, and nobody reads `k6` again.
#[test]
fn a_client_finds_the_keys_of_the_range_that_was_taken_in() {
    let low = RangeVariants::of(&[RangeVariant::MergeTakesLeftGeneration]);
    for (variants, found) in [(RangeVariants::correct(), true), (low, false)] {
        let after = after(Own::Frozen, variants);
        let (mut records, mut cache) = (BTreeMap::new(), Cache::new());
        let known = [merging(), frozen_at(BEFORE)];
        for descriptor in known.iter().chain(&after.table) {
            meta::merge(&mut records, descriptor, false);
            cache.learn(descriptor);
        }
        let key = user_key(b"k6");
        let above = (Excluded(&key[..]), Unbounded);
        let named = records.range::<[u8], _>(above).next();
        let named = named.map(|(_, record)| record.range).expect("a record");
        let cached = cache.lookup(&key).map(|cached| cached.range);
        let cached = cached.expect("the cache has the key");
        let here = [named, cached].map(|range| after.stores.contains(&range));
        assert_eq!(
            here, [found; 2],
            "{variants:?}: the meta range looks for k6 in {named:?} and a client in {cached:?}, \
             and the node has {:?}",
            after.stores
        );
    }
}

/// R has other voters than L, and one of L's nodes has both ranges. Every replica of L ends the
/// attempt alike and goes on. If that one took R in, L's other replicas, which have no R, would
/// stand before the entry: the next write of L is on one node of three, and so are R's keys.
#[test]
fn a_range_with_other_voters_is_not_taken_in_where_a_node_has_both() {
    let divergent = RangeVariants::of(&[RangeVariant::MergeDivergentReplicas]);
    for (variants, alike) in [(RangeVariants::correct(), true), (divergent, false)] {
        let nodes = [Own::OtherVoters, Own::OtherVotersNotHere].map(|own| after(own, variants));
        let [one, other] = nodes.map(|node| {
            let [next, of_r] = [b"k1", b"k6"].map(|key| reads(&node, key));
            (node.applied, next, of_r)
        });
        assert_eq!(
            one == other,
            alike,
            "{variants:?}: the last entry of L, k1 and k6 are {one:?} on the node that has both \
             ranges, and {other:?} on one that has L alone"
        );
        assert_eq!(one.1, Some(Some(Bytes::from_static(b"v"))), "{variants:?}");
    }
}

/// The next entry of L splits the merged range, at a key that was R's. It applies on what the merge
/// has just written: the new range has R's key, L ends where it begins, and no task fails though
/// R's core and files go meanwhile.
#[test]
fn the_merged_range_splits_at_the_next_entry() {
    let new = RangeId(9);
    let split = Command::Split {
        key: Bytes::from_static(b"k6"),
        right: new.get(),
    };
    let after = after_then(
        Own::Frozen,
        RangeVariants::correct(),
        vec![split, put_behind()],
    );
    assert_eq!((after.applied, &after.error), (BEFORE + 3, &None));
    assert_eq!(after.stores, [L, new]);
    let spans = after.table.iter().map(|one| (&one.start, &one.end));
    let [start, at, end] = [b"k0", b"k6", b"k9"].map(|key| user_key(key));
    assert_eq!(spans.collect::<Vec<_>>(), [(&start, &at), (&at, &end)]);
    let of_r = after.before.get(&at).cloned();
    assert!(
        of_r.is_some() && after.now.get(&at).cloned() == of_r,
        "k6: {of_r:?}"
    );
    let failed = |event: &&TraceEvent| matches!(event, TraceEvent::RaftServerFailed { .. });
    assert_eq!(after.trace.iter().find(failed), None);
}

/// L begins its next attempt at the next entry and takes in the range behind R with the one after.
/// All of them were handed over at once: the second `Merge` waits for its own core behind the first.
#[test]
fn the_merged_range_takes_in_the_next_one() {
    let begun = BEFORE + 2;
    let of_q = of_q(begun);
    let begin = Command::MergeBegin {
        right: Q.get(),
        right_generation: FIRST_GENERATION,
        boundary: of_q.start.clone(),
        voters: vec![1, 2, 3],
    };
    let merge = Command::Merge {
        right: of_q.encode(),
        begun,
        right_index: 1,
    };
    let then = vec![begin, merge, put_behind()];
    let after = after_then(Own::Frozen, RangeVariants::correct(), then);
    assert_eq!((after.applied, &after.error), (BEFORE + 4, &None));
    let whole = RangeDescriptor {
        end: of_q.end,
        generation: OF_R + 2,
        state: RangeState::Live,
        since: OF_R + 2,
        ..merging()
    };
    assert_eq!((&after.table, &after.stores), (&vec![whole], &vec![L]));
    let last = after.now.get(&KeyPrefix::group(L.get()).merged_key());
    assert_eq!(
        last,
        Some(&Bytes::copy_from_slice(&(BEFORE + 3).to_be_bytes()))
    );
    let [of_r, of_q] = [b"k6", b"k9"].map(|key| reads(&after, key).flatten());
    assert_eq!(of_r, after.before.get(&user_key(b"k6")).cloned());
    assert_eq!(of_q, Some(Bytes::from_static(b"of Q")));
}

/// A snapshot of L from before the entry that comes when the merge is done changes nothing, since L
/// has applied more. One that comes before it is installed, and L takes R in after that. The watch
/// asks meanwhile that no key of R's is without a range.
#[test]
fn a_snapshot_of_l_from_below_the_merge_does_not_undo_it() {
    let runs = met(Other::InstallOfLBelow, true);
    for (order, ..) in &runs {
        let place = |what| order.iter().position(|one| *one == what);
        let removed = place("removed").expect("L takes R in");
        let undone = place("L in").is_some_and(|at| at > removed);
        assert!(
            !undone,
            "a snapshot from below the merge is installed over it: {order:?}"
        );
    }
    let installed = runs.iter().filter(|(order, ..)| order.contains(&"L in"));
    let installed = installed.count();
    assert!(
        installed > 0 && installed < runs.len(),
        "both come first: {installed}"
    );
}

/// Whoever waits for an answer of R when its core goes hears of L, once: the write above the freeze
/// and the read. Of the write that a snapshot brought nothing is said, since it took effect. Nor is
/// anything said of the write that was proposed twice, since its first entry may have. A client that
/// asks R meanwhile is answered every time. From the first answer that names L on, each one does,
/// also to what waited behind R's held core: the node never says again that R has no leader here.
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
    assert_eq!(
        of(6),
        [],
        "a write that may have taken effect at the freeze is not refused"
    );
    let mut asked = of(7);
    asked.sort_by_key(|(seq, _)| *seq);
    assert_eq!(asked.len() as u64, ASKED, "each has one answer");
    let first = asked.iter().position(|(_, reply)| *reply == refused);
    let first = first.expect("L is named");
    assert!(first > 0, "R was asked before the merge too");
    let other = asked[first..].iter().find(|(_, reply)| *reply != refused);
    assert_eq!(other, None, "behind the first that names L, at {first}");
}

/// What a run of [`both_come`] in the attempt says.
struct Came {
    /// How far L is.
    applied: Index,
    order: Vec<&'static str>,
    /// Whether L came to the entry while another had R's hold.
    met: bool,
    stands: Stands,
    trace: Vec<TraceRecord>,
}

/// What a run of [`both_come`] in the attempt says at every point: the order, and whether L came to
/// the entry while another had R's hold. L goes on in each.
pub(super) fn met(other: Other, frozen: bool) -> Vec<(Vec<&'static str>, bool, Vec<TraceRecord>)> {
    let runs = came(other, frozen).into_iter().map(|run| {
        let order = run.order;
        assert_eq!(run.applied, LAST_OF_L, "L goes on: {other:?}, {order:?}");
        assert!(!run.stands.stalled, "L's core: {other:?}, {order:?}");
        (order, run.met, run.trace)
    });
    runs.collect()
}

/// A run at each point.
fn came(other: Other, frozen: bool) -> Vec<Came> {
    let runs = (0..POINTS).map(|point| {
        let after = STEP * point;
        let attempt = Attempt {
            frozen,
            met: Arc::default(),
            stands: Arc::default(),
        };
        let (met, stands) = (attempt.met.clone(), attempt.stands.clone());
        let mut sim = Sim::new(slow_disk());
        let node = sim.add_node();
        let (applied, _) = ran(&mut sim, node, move |env| async move {
            both_come(&env, other, after, Some(attempt)).await
        });
        let trace = sim.trace();
        let held = trace.iter().find(|record| {
            matches!(
                record.event,
                TraceEvent::RangeCollectionHeld { range: 3, .. }
            )
        });
        let met = lock(&met).take();
        let stands = lock(&stands).take().expect("the run is over");
        Came {
            applied,
            order: told(&trace),
            met: met.is_some_and(|met| held.is_some_and(|held| met < held.at)),
            stands,
            trace,
        }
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
        assert!(
            *order == alone || *order == behind,
            "R's core is held for the merge while the install of R has it, or for nothing: {order:?}"
        );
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
/// also where the snapshot comes first, and also where the job of the second waits until the
/// snapshot has come. The first is missing before it then, and the node says nothing of that.
#[test]
fn what_stood_behind_a_stall_applies_once_after_the_snapshot() {
    for other in [Other::InstallOfL, Other::InstallOfLBeforeAJob] {
        let (mut stalls, mut between) = (0, 0);
        for (order, _, trace) in met(other, false) {
            let all = |what: &dyn Fn(&TraceEvent) -> bool| -> Vec<Instant> {
                let said = trace.iter().filter(|record| what(&record.event));
                said.map(|record| record.at).collect()
            };
            for behind in [MERGE + 1, MERGE + 2] {
                let applied = all(&|event| {
                    matches!(event, TraceEvent::RaftApply { server: 1, range, index, .. }
                        if (*range, *index) == (L.get(), behind))
                });
                assert_eq!(applied.len(), 1, "the entry at {behind}: {order:?}");
            }
            let failed = all(&|event| matches!(event, TraceEvent::RaftServerFailed { .. }));
            assert_eq!(failed, [], "{other:?}: nothing is missing: {order:?}");
            let stalled = all(&|event| matches!(event, TraceEvent::RangeMergeStalled { .. }));
            assert!(
                stalled.len() <= 1 && !order.contains(&"removed"),
                "{order:?}"
            );
            stalls += stalled.len();
            let switched = all(&|event| {
                matches!(event, TraceEvent::RaftSnapshot { server: 1, range, taken: false, .. }
                    if *range == L.get())
            });
            between += usize::from(
                stalled
                    .iter()
                    .any(|from| switched[0] > *from && switched[0] < *from + LATE),
            );
        }
        println!("{other:?}: {stalls} stalls, {between} of them end within {LATE:?}");
        assert!(stalls > 0, "L stands still in some run");
        assert!(
            between > 0,
            "the second write waits until the snapshot has come"
        );
    }
}

/// L stands still at the entry, whose R is not frozen here, and its core hears of it: the core that
/// was there, or the one that an install from right below the entry has made. From then on it turns
/// every append down as a placeholder does and asks for index 1, and the answer names no store, so
/// the leader forgets what the replica had. Nothing brings another snapshot from below the entry in
/// then, for the replica has everything that such a one has.
///
/// A replica that has come past the entry answers with the number of its store.
// D-276
#[test]
fn a_replica_that_stalls_answers_as_a_placeholder_does() {
    let mut below = [0, 0];
    for other in [Other::Nobody, Other::InstallOfLBelow] {
        for run in came(other, false) {
            let when = format!("{other:?}, {:?}", run.order);
            assert_eq!(run.applied, MERGE - 1, "L stands before the entry: {when}");
            assert!(run.stands.stalled, "L's core has not heard of it: {when}");
            let answer = Message::AppendEntriesResponse {
                term: TERM,
                success: false,
                prev_index: LAST_OF_L,
                match_index: 0,
                hint: 1,
                echo: 0,
                local: 0,
                incarnation: 0,
                refused: true,
                reseeded: false,
            };
            assert_eq!(timeless(run.stands.answer), answer, "{when}");
            if other == Other::InstallOfLBelow {
                below[usize::from(run.order.contains(&"L in"))] += 1;
            }
        }
    }
    assert!(
        below[0] > 0 && below[1] > 0,
        "with that install and without: {below:?}"
    );
    for run in came(Other::Nobody, true) {
        let store = run.stands.store;
        assert!(!run.stands.stalled);
        assert!(
            matches!(run.stands.answer, Message::AppendEntriesResponse {
                success: true, incarnation, refused: false, ..
            } if incarnation == store && store != 0),
            "{:?}",
            run.stands.answer
        );
    }
}

/// `answer` without the sender's clock.
fn timeless(mut answer: Message) -> Message {
    if let Message::AppendEntriesResponse { local, .. } = &mut answer {
        *local = 0;
    }
    answer
}

/// A split made R out of L, and the node has that split open still when the merge applies: each time
/// that an entry of R's own would have closed it, another task had L. The merge's batch takes R off
/// L's record, and the list by which L's streams name splits goes with it. A split of L that made
/// another range stays.
///
/// So a node that is behind on L, with the split's entry in its log and not applied, installs a stream
/// of the merged L at once. If the stream named R it would apply the split first. That makes a range
/// that has ended, whose keys stand in the way of every snapshot of L.
// D-267, D-262
#[test]
fn a_merge_closes_the_split_that_made_the_range_that_it_takes_in() {
    let split = |right, index| OpenSplit {
        right,
        index,
        term: TERM,
    };
    let (of_r, other) = (split(R, 1), split(RangeId(9), 2));
    let key = open_splits::record_key(&KeyPrefix::group(L.get()));
    let mut named = Vec::new();
    for (open, stays) in [(vec![of_r], vec![]), (vec![of_r, other], vec![other])] {
        let node = after_with(
            Own::Whole,
            RangeVariants::correct(),
            vec![put_behind()],
            Some(open.clone()),
        );
        once(&node, |event| {
            matches!(event, TraceEvent::RangeMerged { .. })
        });
        assert_eq!(node.applied, BEFORE + 2);
        assert_eq!(node.before.get(&key), Some(&open_splits::encode(&open)));
        let record = (!stays.is_empty()).then(|| open_splits::encode(&stays));
        assert_eq!(node.now.get(&key), record.as_ref(), "on record");
        assert_eq!(node.open, stays, "in the list");
        named.push(node.open);
    }
    // The stream of the first node, and one that still names R.
    for (what, open, at_once) in [
        ("as the merge leaves it", named.remove(0), true),
        ("with R in it", vec![of_r], false),
    ] {
        on_a_node(move |env| async move {
            let (host, _) = server_one(&env, &described(1, &[1, 2, 3]), &Queue::new()).await;
            // Its replica of L has applied nothing.
            let store = lock(&host.stores)[&L].clone();
            let opened = store.open_sibling(KeyPrefix::group(Q.get())).await;
            let (store, _) = opened.expect("a store");
            lock(&host.stores).insert(L, Arc::new(store));
            let ready = Local::Snapshot(SnapAnswer::Ready {
                range: L,
                from: ServerId(2),
                at: Identity {
                    term: 2,
                    last_index: 30,
                    last_term: 2,
                    take: 0,
                },
                open: open.iter().map(|split| (split.index, split.term)).collect(),
            });
            let installs = match host.local_core(&ready, &behind(0)) {
                CoreWork::Hold(HeldFor::Install) => true,
                CoreWork::Step => false,
                _ => panic!("{what}: the core steps, or is held for the install"),
            };
            assert_eq!(installs, at_once, "{what}");
        });
    }
}
