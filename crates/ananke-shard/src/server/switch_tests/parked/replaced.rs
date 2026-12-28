//! A snapshot of L from past the merge comes to a node that still holds R (SHARD.md §6, Q27).
// D-272

use ananke_env::RangeRemovedCause;
use ananke_raft::store::PURPOSE_ABORTS;

use super::*;
use crate::collection::tests::told;
use crate::collection::{Candidate, NEVER, QuietRanges};
use crate::install::tests::{
    asked_again, completed_again, ends_and_names, makes, one_job, streams_of,
    takes_as_a_placeholder,
};
use crate::invariants::Fold;

/// L with both spans, as its leader has it after the merge.
pub(super) fn whole() -> RangeDescriptor {
    let of_r = taken::frozen_at(BEFORE);
    RangeDescriptor {
        end: of_r.end,
        generation: of_r.generation + 1,
        since: of_r.generation + 1,
        ..first_descriptor(&left())
    }
}

/// Why R left the node, for each point at which the rest of L's log comes.
fn causes(frozen: bool) -> Vec<(RangeRemovedCause, bool)> {
    let runs = taken::met(Other::InstallOfWhole, frozen);
    let cause = |record: &TraceRecord| match &record.event {
        TraceEvent::RangeRemoved {
            range: 3, cause, ..
        } => Some(*cause),
        _ => None,
    };
    let stalled = |record: &TraceRecord| matches!(record.event, TraceEvent::RangeMergeStalled { range, .. } if range == L.get());
    let runs = runs.into_iter().map(|(order, _, trace)| {
        let left: Vec<_> = trace.iter().filter_map(cause).collect();
        assert_eq!(left.len(), 1, "R leaves the node once: {left:?}, {order:?}");
        (left[0], trace.iter().any(stalled))
    });
    runs.collect()
}

/// R leaves with the snapshot or with the entry, whichever comes first, and once. The entry can wait
/// for R's core when the snapshot asks for it. The watch of `both_come` asks at every moment that each
/// key is in one range of the table.
#[test]
fn a_snapshot_from_past_the_merge_ends_the_frozen_range_or_finds_it_taken_in() {
    let runs = causes(true);
    let of = |why| runs.iter().filter(|(cause, _)| *cause == why).count();
    let (merged, replaced) = (
        of(RangeRemovedCause::Merged),
        of(RangeRemovedCause::Replaced),
    );
    assert!(
        merged > 0 && replaced > 0,
        "{merged} merged, {replaced} replaced"
    );
    assert_eq!(merged + replaced, runs.len());
}

/// An R that is behind its freeze does not let the entry apply. L stands still there, or has not come
/// to the entry yet, and the snapshot ends R in both.
#[test]
fn a_snapshot_from_past_the_merge_ends_a_range_that_is_behind_its_freeze() {
    let runs = causes(false);
    let replaced = |(cause, _): &(RangeRemovedCause, bool)| *cause == RangeRemovedCause::Replaced;
    assert!(runs.iter().all(replaced), "{runs:?}");
    assert!(runs.iter().any(|(_, stalled)| *stalled), "{runs:?}");
    assert!(runs.iter().any(|(_, stalled)| !*stalled), "{runs:?}");
}

/// A range that L was split into after the merge. It begins left of R or where R does.
const N: RangeId = RangeId(5);

/// The snapshot at `at` of the range of `held`, whose stream ends `ends` after all has started.
struct Stream {
    held: RangeDescriptor,
    at: Index,
    ends: Duration,
    /// Whether it names the split that made R, [`SPLIT`], as open.
    names: bool,
}

/// The entry of L's log that made R, where the node has not applied it yet.
const SPLIT: Index = BEFORE + 1;

impl Stream {
    /// A snapshot at the merge whose stream has ended at the start.
    fn of(held: RangeDescriptor) -> Self {
        let (at, ends, names) = (MERGE, Duration::ZERO, false);
        Self {
            held,
            at,
            ends,
            names,
        }
    }

    fn at(mut self, millis: u64) -> Self {
        self.ends = Duration::from_millis(millis);
        self
    }
}

/// A stream on its way, by its range, its last entry and its end, with the store of its leader and the
/// spans that its files cover.
struct Coming {
    range: RangeId,
    at: Index,
    ends: Duration,
    leader: Arc<RaftStore<SimEnv>>,
    spans: Vec<KeyRange<Bytes>>,
    /// Whether the files are here, as they are of the first stream of each range.
    staged: bool,
    names: bool,
}

/// What the node had, what the leaders of the streams had, and what the node has in the end.
struct Fed {
    before: BTreeMap<Bytes, Bytes>,
    brought: Vec<BTreeMap<Bytes, Bytes>>,
    now: BTreeMap<Bytes, Bytes>,
    table: Vec<RangeDescriptor>,
    stores: Vec<RangeId>,
    mark: Option<u64>,
    /// The ranges of which the `snapshot` task still has a stream.
    streams: Vec<RangeId>,
    trace: Vec<TraceRecord>,
    answers: Vec<Response>,
}

/// The span `[start, end)` that L has after the merge, or a part of it that was split off since.
fn part(range: RangeId, start: &[u8], end: &[u8], generation: u64) -> RangeDescriptor {
    RangeDescriptor {
        range,
        start: user_key(start),
        end: user_key(end),
        generation: whole().generation + generation,
        ..whole()
    }
}

/// R frozen by an attempt whose first entry L has not applied here.
fn frozen_ahead_of_l() -> RangeDescriptor {
    let mut of_r = taken::frozen_at(BEFORE);
    if let RangeState::Subsumed { begun, .. } = &mut of_r.state {
        *begun = BEFORE + 1;
    }
    of_r
}

/// R as it was before the freeze.
fn live() -> RangeDescriptor {
    RangeDescriptor {
        state: RangeState::Live,
        ..taken::frozen_at(BEFORE)
    }
}

/// A replica's statement of the descriptor that it has at the entry `at`.
fn states(held: &RangeDescriptor, at: Index) -> TraceEvent {
    TraceEvent::RangeDescriptor {
        range: held.range.get(),
        index: at,
        applied: at,
        start: held.start.clone(),
        end: held.end.clone(),
        generation: held.generation,
        voters: held.voters.iter().map(|voter| voter.0).collect(),
        state: held.state.clone(),
    }
}

/// Feeds a node that has the replicas `held`, of L and of R, with each of `streams`. R has a key of
/// its own right before its end, and clients wait at it as they do before a merge. A range that the
/// node has no replica of has never been there. The core of a third, [`taken::Q`], is on its way.
fn fed(held: Vec<RangeDescriptor>, streams: Vec<Stream>) -> Fed {
    fed_and_told(held, streams, None)
}

/// The nonce of the run whose collector asks, and the number of its second question.
const ASKS: (u64, u64) = (17, 19);

/// As [`fed`], where the node's collector has the word of `heir`'s leader about R.
fn fed_and_told(
    held: Vec<RangeDescriptor>,
    streams: Vec<Stream>,
    heir: Option<RangeDescriptor>,
) -> Fed {
    fed_beside(held, streams, heir, None)
}

/// How many entries R's leader sends in [`fed_beside`], each a write of one key. They keep the `apply`
/// task busy for longer than an install takes from its question for R's core to its switch.
const MORE: Index = 64;

/// As [`fed_and_told`], where R's leader sends [`MORE`] entries, all committed, `more` after the start.
fn fed_beside(
    held: Vec<RangeDescriptor>,
    streams: Vec<Stream>,
    heir: Option<RangeDescriptor>,
    more: Option<Duration>,
) -> Fed {
    let states_all = held.iter().map(|held| states(held, BEFORE));
    let starts = heir.iter().map(|_| TraceEvent::RangesRestated {
        ranges: held.iter().map(|held| held.range.get()).collect(),
        run: ASKS.0,
        departed: Vec::new(),
    });
    let first = states_all.chain(starts).collect::<Vec<_>>();
    let behind_the_split = streams.iter().any(|one| one.names);
    // The leaders had R from the split on, and froze it before they merged it.
    let made = behind_the_split.then(|| states(&live(), BEFORE));
    let shown = streams.iter().map(|one| states(&one.held, one.at));
    let shown = made.into_iter().chain(shown);
    let answers = heir.iter().flat_map(|heir| {
        let answer = TraceEvent::RangeCollectionAnswered {
            server: 101,
            range: heir.range.get(),
            asker: 1,
            seq: ASKS.1,
            index: MERGE,
            lease: false,
            applied: MERGE,
            generation: Some(heir.generation),
            voters: heir.voters.iter().map(|voter| voter.0).collect(),
        };
        [states(heir, MERGE), answer]
    });
    let shown = shown.chain(answers).collect::<Vec<_>>();
    let says = first.clone();
    let run = move |env: SimEnv| async move {
        let local = Queue::new();
        let (mut host, mut applier) = holding_both(&env, &local).await;
        let store = lock(&host.stores)[&L].clone();
        let mut state = WriteBatch::new();
        let abort = KeyPrefix::group(R.get()).key(PURPOSE_ABORTS, &taken::ABORT);
        state.put(abort, Bytes::from_static(b"k9"));
        state.put(user_key(b"k8"), Bytes::from_static(b"of R"));
        store.engine().write(state, true).await.expect("a write");
        let mut state = WriteBatch::new();
        for own in [left(), right()] {
            let (range, group) = (own.id, KeyPrefix::group(own.id.get()));
            if let Some(held) = held.iter().find(|held| held.range == range) {
                state.put(group.descriptor_key(), held.encode());
                lock(&host.descriptors).insert(range, held.clone());
                continue;
            }
            let of_another = |key: &Bytes| held.iter().any(|held| held.contains(key));
            for key in taken::disk(&store).await.into_keys() {
                let of_own = own.span().contains(&key) && !of_another(&key);
                if group.span().contains(&key) || of_own {
                    state.delete(key);
                }
            }
            lock(&host.stores).remove(&range);
            lock(&host.descriptors).remove(&range);
            lock(&host.applied).remove(&range);
            lock(&host.replicas).remove(&range);
        }
        store.engine().write(state, true).await.expect("a write");
        if let Some(of_q) = held.iter().find(|held| held.range == taken::Q) {
            taken::with_q(&host, of_q.clone()).await;
        }
        let mut task = snapshot_task(&env, &host, &local);
        applier.marks = host.marks.clone();
        applier.placeholders = host.placeholders.clone();
        task.marks = host.marks.clone();
        let mut cores = Cores::new(host.node);
        for held in held.iter().filter(|held| held.range != taken::Q) {
            cores.insert(held.range, core(held.range));
        }
        if held.iter().any(|held| held.range == R) {
            taken::clients_wait(&host, &local, &env);
        }
        if let Some(heir) = heir {
            let last_contact = env.clock().now();
            let quiet = QuietRanges::silent_since(R, last_contact);
            host.quiet = Some(Arc::new(Mutex::new(quiet)));
            task.quiet = host.quiet.clone();
            let candidate = Candidate {
                descriptor: lock(&host.descriptors)[&R].clone(),
                node: host.id,
                incarnation: lock(&host.stores)[&R].incarnation(),
                last_contact,
            };
            let proof = told(&candidate, &heir, &heir).expect("a proof");
            local.push(Local::RemovalVerified(proof));
        }
        let before = taken::disk(&store).await;
        // Every snapshot is ready before the first stream comes, and the first stream of each range
        // is there with all its files.
        let (mut brought, mut comes) = (Vec::new(), VecDeque::<Coming>::new());
        for (by, stream) in (2..).zip(streams) {
            let Stream {
                held,
                at,
                ends,
                names,
            } = stream;
            let bare = |key: &Bytes| {
                let user = ananke_raft::apply::user_key_of(key).expect("a user's key");
                Bytes::copy_from_slice(user)
            };
            let range = Range {
                id: held.range,
                start: bare(&held.start),
                end: bare(&held.end),
            };
            let keys = [&b"k2"[..], b"k4", b"k6", b"k7", b"k8"];
            let keys = keys.into_iter().filter(|key| held.contains(&user_key(key)));
            let keys: Vec<_> = keys.collect();
            let (leader, spans) = leads(&env, &range, by, at, Some(held), &keys).await;
            brought.push(taken::disk(&leader).await);
            let first = !comes.iter().any(|one| one.range == range.id);
            if first {
                if !lock(&host.stores).contains_key(&range.id) {
                    takes_as_a_placeholder(&mut task, range.id);
                }
                let staged = completed(&mut task, range.id, identity(at));
                checkpoint(&leader, &spans, &staged).await;
            }
            comes.push_back(Coming {
                range: range.id,
                at,
                ends,
                leader,
                spans,
                staged: first,
                names,
            });
        }
        let start = env.clock().now();
        for own in says {
            env.trace(own);
        }
        let streams = Arc::new(Mutex::new(Vec::new()));
        env.clone().spawn("snapshot", {
            let (env, local, streams) = (env.clone(), local.clone(), streams.clone());
            let stores = host.stores.clone();
            async move {
                loop {
                    let since = env.clock().now() - start;
                    let next = comes.pop_front_if(|next| next.ends <= since);
                    if let Some(Coming {
                        range,
                        at,
                        leader,
                        spans,
                        staged,
                        names,
                        ..
                    }) = next
                    {
                        let here = lock(&stores).contains_key(&range);
                        // A stream goes with the replica that it was for. Then its leader begins again.
                        if !(staged && streams_of(&task).contains(&range)) {
                            if !here {
                                takes_as_a_placeholder(&mut task, range);
                            }
                            let staged = completed_again(&mut task, range, identity(at)).await;
                            checkpoint(&leader, &spans, &staged).await;
                        }
                        if names {
                            let (right, index, term) = (R, SPLIT, TERM);
                            let split = OpenSplit { right, index, term };
                            ends_and_names(&mut task, range, vec![split]);
                        } else if here {
                            local.push(ready(range, at));
                        } else {
                            makes(&mut task, range).await;
                        }
                    } else if !one_job(&mut task).await {
                        *lock(&streams) = streams_of(&task);
                        env.clock().sleep(Duration::from_micros(100)).await;
                        asked_again(&mut task, L);
                    }
                }
            }
        });
        let (jobs, local_end) = (host.jobs.clone(), local.clone());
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
        let (answers, table, marks) = (
            host.answers.clone(),
            host.descriptors.clone(),
            host.marks.clone(),
        );
        let stores = host.stores.clone();
        let config = TaskConfig {
            id: host.id,
            tick: Duration::from_secs(60),
            variants: host.node,
            cores: ananke_raft::core::Variants::correct(),
            ranges: RangeVariants::correct(),
        };
        let inbox = Inbox::new(1 << 20);
        if behind_the_split {
            let split = Command::Split {
                key: right().start,
                right: R.get(),
            };
            let entry = Entry {
                term: TERM,
                index: SPLIT,
                payload: Payload::Command(split.encode()),
            };
            let _ = inbox.admit(append(&env, L, BEFORE, vec![entry], BEFORE));
        }
        if let Some(after) = more {
            env.clone().spawn("the leader of R", {
                let (env, inbox) = (env.clone(), inbox.clone());
                async move {
                    env.clock().sleep(after).await;
                    let last = BEFORE + MORE;
                    let _ = inbox.admit(append(&env, R, BEFORE, log(R, BEFORE, last), last));
                }
            });
        }
        let mut node = Node::new(env.clone(), config, cores, Outbox::new(), host);
        let ended = node.raft(&inbox, &local).await;
        ended.expect("the raft task ends");
        let fed = Fed {
            before,
            brought,
            now: taken::disk(&store).await,
            table: lock(&table).values().cloned().collect(),
            stores: lock(&stores).keys().copied().collect(),
            mark: marks.of(R).map(|mark| mark.excluded_at),
            streams: lock(&streams).clone(),
            trace: Vec::new(),
            answers: std::iter::from_fn(|| answers.remove_first(|_| true))
                .map(|(_, bytes)| RangedResponse::decode(bytes).expect("an answer").response)
                .collect(),
        };
        (fed, start)
    };
    let ((mut fed, start), trace) = crate::install::tests::on_a_node_with_a_disk(run);
    // What the leaders did before is on the same node, and is none of its own.
    let mut own = trace.into_iter().skip_while(|record| record.at < start);
    let stated = |record: &TraceRecord| first.contains(&record.event);
    while fed.trace.iter().filter(|record| stated(record)).count() < first.len() {
        fed.trace
            .push(own.next().expect("the node states what it has"));
    }
    // A leader has shown the descriptor of its snapshot by then, each on a node of its own. The ranges
    // from before the merge were shown before that, here as in any run.
    let last = fed.trace.last().expect("a statement").clone();
    for (node, event) in (100..).map(NodeId::new).zip(shown) {
        let (node, last) = (Some(node), last.clone());
        fed.trace.push(TraceRecord {
            node,
            event,
            ..last
        });
    }
    fed.trace.extend(own);
    fed
}

impl Fed {
    /// The node has the ranges of `table` and no other, each with the keys that the stream beside it
    /// brought, or with its own from before where none is named. R has ended for good: nothing of its
    /// table is on the disk, and no key of its span but those of the ranges that are here. No check
    /// that reads the trace finds a fault.
    fn has(&self, table: &[(RangeDescriptor, Option<usize>)], what: &str) {
        self.is_faultless(what);
        self.holds(table, what);
    }

    /// No check that reads the trace finds a fault.
    fn is_faultless(&self, what: &str) {
        self.is_faultless_but_for(&[], what);
    }

    /// As [`Self::is_faultless`], where this trace has nothing of what the folds in `blind` read.
    fn is_faultless_but_for(&self, blind: &[Fold], what: &str) {
        let mut checker = crate::invariants::Checker::new(true);
        checker.extend(&self.trace);
        // The merge and the split are the leaders' and not on this trace. So check 19, which follows the span
        // of every range, sees R's keys twice.
        let faults = checker
            .verdicts()
            .into_iter()
            .filter_map(|(fold, verdict)| {
                let asked = fold != Fold::Tiling && !blind.contains(&fold);
                let verdict = verdict.err().filter(|_| asked);
                verdict.map(|fault| (fold, fault))
            });
        assert_eq!(faults.collect::<Vec<_>>(), [], "{what}");
    }

    /// What [`Self::has`] says, but for the checks.
    fn holds(&self, table: &[(RangeDescriptor, Option<usize>)], what: &str) {
        let ranges: Vec<_> = table.iter().map(|(own, _)| own.range).collect();
        let own: Vec<_> = table.iter().map(|(own, _)| own.clone()).collect();
        assert_eq!(self.table, own, "{what}");
        assert_eq!(self.stores, ranges, "{what}");
        assert_eq!(self.streams, [], "{what}: a stream is left");
        assert_eq!(self.mark, Some(NEVER), "{what}: R's mark");
        let mut user = BTreeMap::new();
        for (own, stream) in table {
            let from = stream.map_or(&self.before, |stream| &self.brought[stream]);
            let of_own = from.iter().filter(|(key, _)| own.contains(key));
            user.extend(of_own.map(|(key, value)| (key.clone(), value.clone())));
            let on_disk = self
                .now
                .get(&KeyPrefix::group(own.range.get()).descriptor_key());
            assert_eq!(on_disk, Some(&own.encode()), "{what}: on the disk");
        }
        let of_the_ranges = |key: &Bytes| {
            ranges
                .iter()
                .any(|range| KeyPrefix::group(range.get()).span().contains(key))
        };
        let first_user_key = user_key(b"");
        for (key, value) in &self.now {
            let known = if *key < first_user_key {
                of_the_ranges(key)
            } else {
                user.get(key) == Some(value)
            };
            assert!(known, "{what}: {key:?} is {value:?}, and should not be");
        }
        for key in user.keys() {
            assert!(self.now.contains_key(key), "{what}: {key:?} is not there");
        }
    }

    /// The installs, the refusals and R's end, in the order of the trace, each with its range.
    fn says(&self) -> Vec<(&'static str, RangeId)> {
        let what = |record: &TraceRecord| match record.event {
            TraceEvent::RaftSnapshot {
                range,
                taken: false,
                ..
            } => Some(("in", RangeId(range))),
            TraceEvent::RaftSnapshotStartOver { range, reason, .. } => match reason {
                ananke_env::StartOver::Overlaps => Some(("overlaps", RangeId(range))),
                ananke_env::StartOver::Outdated => Some(("outdated", RangeId(range))),
                _ => None,
            },
            TraceEvent::RangeRemoved {
                range,
                cause: RangeRemovedCause::Replaced,
                ..
            } => Some(("ended", RangeId(range))),
            _ => None,
        };
        self.trace.iter().filter_map(what).collect()
    }

    /// What `client` heard, by the number of its request.
    fn heard(&self, client: u64) -> Vec<(u64, Reply)> {
        let own = self.answers.iter().filter(|one| one.client == client);
        own.map(|one| (one.seq, one.reply.clone())).collect()
    }
}

/// However far L and R have come on the node, the snapshot of L from past the merge ends R: with L in
/// the attempt, with L below its first entry, and with R that never heard of the freeze. The disk has
/// what L's leader has and nothing else.
#[test]
fn a_snapshot_from_past_the_merge_leaves_nothing_of_r_on_the_disk() {
    let of_l = first_descriptor(&left());
    for (what, held) in [
        (
            "in the attempt",
            [taken::merging(), taken::frozen_at(BEFORE)],
        ),
        ("L below the attempt", [of_l.clone(), frozen_ahead_of_l()]),
        ("no freeze", [of_l, live()]),
    ] {
        let fed = fed(held.to_vec(), vec![Stream::of(whole())]);
        fed.has(&[(whole(), Some(0))], what);
        assert_eq!(fed.says(), [("ended", R), ("in", L)], "{what}");
    }
}

/// The node has L from before the split that made R, with the split's entry in its log and no word that it
/// is committed. A stream from between the split and the merge names the split, since R had no entry of
/// its own at the time. The entry goes first (D-262), and makes a replica of a range that has ended
/// everywhere else. No leader of R will ever speak to it. The snapshot from past the merge ends it as it
/// ends any other, with what the split gave it.
#[test]
fn a_named_split_makes_an_r_that_has_ended_and_the_next_snapshot_ends_it() {
    let before = RangeDescriptor {
        end: whole().end,
        ..first_descriptor(&left())
    };
    let half = RangeDescriptor {
        generation: FIRST_GENERATION + 1,
        ..first_descriptor(&left())
    };
    let between = Stream {
        at: SPLIT,
        names: true,
        ..Stream::of(half).at(5)
    };
    let fed = fed(vec![before], vec![between, Stream::of(whole()).at(40)]);
    let made = |record: &TraceRecord| {
        let cause = ananke_env::RangeCause::Split;
        matches!(record.event, TraceEvent::RangeCreated { range: 3, cause: why, .. } if why == cause)
    };
    let made = fed.trace.iter().filter(|record| made(record)).count();
    assert_eq!(made, 1, "the split makes R");
    let of_r = fed.before.get(&user_key(b"k8"));
    assert_eq!(of_r, Some(&Bytes::from_static(b"of R")));
    fed.holds(&[(whole(), Some(1))], "the named split");
    // The configuration that the split took effect in was on the disk before the trace began, and what the
    // other servers have in their logs is not on it.
    let blind = [Fold::SplitLineage, Fold::RightHalfMajority];
    fed.is_faultless_but_for(&blind, "the named split");
    assert_eq!(fed.says(), [("ended", R), ("in", L)]);
}

/// L was split again behind the merge, inside R's old span. Its snapshot ends before R does, and what
/// the node has of R behind that end belongs to nobody here: it goes too.
#[test]
fn a_snapshot_that_ends_inside_r_leaves_nothing_of_r_behind_its_end() {
    let held = vec![taken::merging(), taken::frozen_at(BEFORE)];
    let shorter = part(L, b"k0", b"k7", 1);
    let fed = fed(held, vec![Stream::of(shorter.clone())]);
    let of_r = fed.before.get(&user_key(b"k8"));
    assert_eq!(of_r, Some(&Bytes::from_static(b"of R")));
    fed.has(&[(shorter, Some(0))], "the shorter one");
}

/// A node that has L from before the merge and no R: the snapshot's span is wider than L's own, and
/// the switch puts its keys there.
#[test]
fn a_wider_snapshot_comes_to_a_node_that_has_no_r() {
    for of_l in [first_descriptor(&left()), taken::merging()] {
        let what = format!("{:?}", of_l.state);
        let mut fed = fed(vec![of_l], vec![Stream::of(whole())]);
        assert_eq!(fed.mark, None, "R was never here: {what}");
        fed.mark = Some(NEVER);
        fed.has(&[(whole(), Some(0))], &what);
        assert_eq!(fed.says(), [("in", L)], "{what}");
    }
}

/// A node that has R and no L gets the range that has R's keys now. It makes the replica, and R ends
/// with it, frozen or not, wherever the new range begins.
#[test]
fn a_new_replica_ends_r_where_no_replica_of_l_is_here() {
    for start in [&b"k4"[..], b"k5"] {
        for of_r in [taken::frozen_at(BEFORE), live()] {
            let what = format!("from {start:?}, {:?}", of_r.state);
            let of_n = part(N, start, b"k9", 1);
            let fed = fed(vec![of_r], vec![Stream::of(of_n.clone())]);
            fed.has(&[(of_n, Some(0))], &what);
            assert_eq!(fed.says(), [("ended", R), ("in", N)], "{what}");
        }
    }
}

/// L's replica is in the attempt still, and asks for R at its end. So the snapshot of N waits, also
/// where it begins where R does. Once L is fed, which leaves R as it is, N comes again and ends R.
#[test]
fn a_new_replica_waits_until_l_needs_r_no_more() {
    for cut in [&b"k4"[..], b"k5"] {
        let held = vec![taken::merging(), taken::frozen_at(BEFORE)];
        let of_l = part(L, b"k0", cut, 1);
        let of_n = part(N, cut, b"k9", 1);
        let streams = vec![
            Stream::of(of_n.clone()),
            Stream::of(of_l.clone()).at(100),
            Stream::of(of_n.clone()).at(300),
        ];
        let fed = fed(held, streams);
        let what = format!("cut at {cut:?}");
        fed.has(&[(of_l, Some(1)), (of_n, Some(2))], &what);
        let says = [("overlaps", N), ("in", L), ("ended", R), ("in", N)];
        assert_eq!(fed.says(), says, "{what}");
    }
}

/// As above, where L has not come to the attempt that froze R. The snapshot of N stays out, also when
/// it comes a second time, and nothing of R is marked.
#[test]
fn a_new_replica_waits_for_an_l_that_is_below_the_attempt() {
    for cut in [&b"k4"[..], b"k5"] {
        let held = vec![first_descriptor(&left()), frozen_ahead_of_l()];
        let of_n = part(N, cut, b"k9", 1);
        let streams = vec![Stream::of(of_n.clone()), Stream::of(of_n).at(200)];
        let fed = fed(held.clone(), streams);
        assert_eq!(fed.table, held, "cut at {cut:?}");
        assert_eq!(fed.mark, None, "cut at {cut:?}");
        let out = [("overlaps", N), ("overlaps", N)];
        assert_eq!(fed.says(), out, "cut at {cut:?}");
    }
}

/// R is behind its freeze, and the `apply` task still has entries of it when the install asks for R's
/// core. Each of them is on the disk before the switch, or never comes there. One that came behind it
/// would put an old value of R over that of the merged range.
#[test]
fn no_entry_of_r_lands_behind_the_install_that_ends_it() {
    let mut owed = 0;
    for tenths in 0..100 {
        let more = STEP * 2 * tenths;
        let what = format!("R's entries come after {more:?}");
        let held = vec![first_descriptor(&left()), live()];
        let streams = vec![Stream::of(whole()).at(10)];
        let fed = fed_beside(held, streams, None, Some(more));
        fed.has(&[(whole(), Some(0))], &what);
        assert_eq!(fed.says(), [("ended", R), ("in", L)], "{what}");
        let at = |of: &dyn Fn(&TraceEvent) -> bool| fed.trace.iter().position(|one| of(&one.event));
        let asked = at(&|event| matches!(event, TraceEvent::RangeCollectionHeld { range: 3, .. }));
        let asked = asked.expect("the install asks for R's core");
        let applies =
            |one: &&TraceRecord| matches!(one.event, TraceEvent::RaftApply { range: 3, .. });
        owed += usize::from(fed.trace[asked..].iter().any(|one| applies(&one)));
    }
    println!("the apply task had entries of R left in {owed} of 100 runs");
    assert!(owed >= 10, "entries of R are left in {owed} of 100 runs");
}

/// The stream of a newer R ends at every point around the install that ends R. It is installed first,
/// before that install has R's core, or it waits behind it and finds no R, or it comes again for a node
/// without one and is refused, since R's mark is at *never*.
#[test]
fn an_install_of_r_beside_the_one_that_ends_it_leaves_no_r() {
    let (mut before, mut behind, mut after) = (0, 0, 0);
    for tenths in 0..100 {
        let held = vec![taken::merging(), taken::frozen_at(BEFORE)];
        let of_r = Stream {
            held: taken::frozen_at(BEFORE),
            at: SNAPSHOT_OF_R,
            ends: OTHER / 2 + STEP * tenths,
            names: false,
        };
        let what = format!("R's stream ends at {:?}", of_r.ends);
        let fed = fed(held, vec![Stream::of(whole()).at(10), of_r]);
        fed.has(&[(whole(), Some(0))], &what);
        match &fed.says()[..] {
            [("in", R), ("ended", R), ("in", L)] => before += 1,
            [("ended", R), ("in", L)] => behind += 1,
            [("ended", R), ("in", L), ("outdated", R)] => after += 1,
            other => panic!("{what}: {other:?}"),
        }
    }
    println!(
        "R's install came first {before} times, waited {behind} times and came after {after} times"
    );
    let orders = [before, behind, after];
    assert!(orders.iter().all(|times| *times >= 10), "{orders:?}");
}

/// Whoever waits at R when the snapshot ends it hears of L, once, as after a merge. Of a write that
/// the snapshot can have brought nothing is said: that is one at or below the freeze, and any where R
/// had not heard of a freeze. A client that asks R all the time is answered every time from R's end on. A
/// frozen R names itself to it before. A live one that follows says nothing to a read (D-076).
#[test]
fn whoever_waits_for_the_range_that_a_snapshot_ended_is_told_of_the_other() {
    let mut behind = Vec::new();
    for (of_r, writes) in [(taken::frozen_at(BEFORE), vec![1]), (live(), vec![])] {
        let (what, frozen) = (format!("{:?}", of_r.state), of_r != live());
        let fed = fed(vec![taken::merging(), of_r], vec![Stream::of(whole())]);
        let refused = Reply::RangeMismatch {
            descriptors: vec![whole().encode()],
        };
        let written = writes.into_iter().map(|seq| (seq, refused.clone()));
        assert_eq!(fed.heard(8), written.collect::<Vec<_>>(), "{what}");
        assert_eq!(fed.heard(9), [(3, refused.clone())], "{what}");
        let mut asked = fed.heard(7);
        asked.sort_by_key(|(seq, _)| *seq);
        let answered = asked.iter().map(|(seq, _)| *seq).collect::<Vec<_>>();
        let first = if frozen { 0 } else { answered[0] };
        assert_eq!(
            answered,
            (first..taken::ASKED).collect::<Vec<_>>(),
            "{what}"
        );
        let told = asked.iter().position(|(_, reply)| *reply == refused);
        let told = told.expect("L is named");
        assert!(told > 0 || !frozen, "{what}: R answers for itself first");
        assert!(asked[told..].iter().all(|(_, reply)| *reply == refused));
        assert!(frozen || told == 0, "{what}: a live R says nothing");
        behind.push(first + told as u64);
    }
    // R ends at the same moment in both, and the first request behind it is answered in both.
    assert_eq!(behind[0], behind[1]);
}

/// L has taken in two ranges since, and the node holds both. The core of the second is not there yet, so
/// the install is refused with the first one's core in hand, and lets it go: R is as it was and goes on
/// answering.
#[test]
fn an_install_that_lacks_one_core_lets_the_other_go() {
    let of_q = taken::of_q(BEGUN);
    let held = vec![taken::merging(), taken::frozen_at(BEFORE), of_q.clone()];
    let wider = RangeDescriptor {
        end: of_q.end.clone(),
        ..whole()
    };
    let fed = fed(held.clone(), vec![Stream::of(wider)]);
    assert_eq!(fed.table, held);
    assert_eq!((fed.mark, &fed.streams[..]), (None, &[][..]));
    assert_eq!(fed.says(), [("overlaps", L)]);
    assert_eq!(taken::differing(&fed.before, &fed.now), []);
    let of_r = fed.trace.iter().filter_map(|record| match record.event {
        TraceEvent::RangeCollectionHeld { range: 3, .. } => Some("held"),
        TraceEvent::RangeCollectionReleased { range: 3, .. } => Some("let go"),
        _ => None,
    });
    let of_r = of_r.collect::<Vec<_>>();
    assert_eq!(of_r, ["held", "let go"]);
    assert_eq!(fed.heard(7).len() as u64, taken::ASKED);
}

/// The range that has R's first key says that R has ended, and leaves this node out. R goes for good, and
/// who waits at it is told of that range, however far R has come. Where L's replica here may still need R,
/// it stays as it is.
#[test]
fn a_collector_lets_r_go_on_its_heirs_word_unless_l_still_needs_it() {
    let heir = RangeDescriptor {
        voters: vec![ServerId(2), ServerId(3), ServerId(4)],
        ..whole()
    };
    let of_l = || Some(first_descriptor(&left()));
    let frozen = || taken::frozen_at(BEFORE);
    for (what, of_l, of_r, goes) in [
        ("L is past the attempt", of_l(), frozen(), true),
        ("no L is here", None, frozen(), true),
        ("R is behind its freeze", of_l(), live(), true),
        (
            "L is in the attempt",
            Some(taken::merging()),
            frozen(),
            false,
        ),
        ("L is below the attempt", of_l(), frozen_ahead_of_l(), false),
    ] {
        let held = of_l.iter().cloned().chain([of_r.clone()]).collect();
        let fed = fed_and_told(held, Vec::new(), Some(heir.clone()));
        fed.is_faultless(what);
        let gone = fed.trace.iter().filter_map(|record| match record.event {
            TraceEvent::RangeRemoved { cause, kept, .. } => {
                Some((cause, kept.map(|kept| (kept.seq, kept.excluded_at))))
            }
            _ => None,
        });
        let gone: Vec<_> = gone.collect();
        if goes {
            assert_eq!(
                gone,
                [(RangeRemovedCause::Ended, Some((ASKS.1, NEVER)))],
                "{what}"
            );
            let left: Vec<_> = of_l.into_iter().map(|own| (own, None)).collect();
            fed.holds(&left, what);
            let named = Reply::RangeMismatch {
                descriptors: vec![heir.encode()],
            };
            let told = fed.answers.iter().any(|one| one.reply == named);
            assert!(told, "{what}: who waits at R");
        } else {
            assert_eq!(gone, [], "{what}");
            assert!(fed.table.contains(&of_r), "{what}");
            assert_eq!(fed.mark, None, "{what}");
        }
        let let_go = |record: &TraceRecord| matches!(record.event, TraceEvent::RangeCollectionReleased { range, .. } if range == R.get());
        assert_eq!(fed.trace.iter().any(let_go), !goes, "{what}: R's core");
    }
}
