//! What a node does when the entry `Merge` in L's log meets what else wants the core of R, the
//! range on the right (`server/parked.rs`; SHARD.md §6, step 3).
//!
//! The node holds both ranges, and its `raft`, `apply` and `snapshot` tasks are the real ones. The
//! `Merge` comes at every point of the other work in turn, half a millisecond apart: before it, at
//! every step of it, and after it. Wherever it comes, both ranges go on, and whoever held the core
//! of R let it go.
//!
//! Only a coordinator proposes a `Merge`, and a server refuses one from a client. Here L's leader is
//! the test, which sends the entry. The attempt that it names is not L's, so it applies as nothing.
//! What counts is who gets the core of R.
// D-260: a merge gets the core of R from the `raft` task.

use super::super::collection_tests::dropped_from;
use super::*;

mod replaced;
mod taken;

const L: RangeId = X;
const R: RangeId = RangeId(3);

/// What both replicas have applied before anything comes.
const BEFORE: Index = 3;

/// The `Merge` in L's log.
const MERGE: Index = 5;

/// The last entry of L's log, and that of R's.
const LAST_OF_L: Index = 7;
const LAST_OF_R: Index = 5;

/// The last entry of the snapshot of R.
const SNAPSHOT_OF_R: Index = 4;

/// When the other work comes. The `Merge` is sent at each [`STEP`] from zero on.
const OTHER: Duration = Duration::from_millis(10);

/// How many of those points there are. The longest of the other work takes 40 ms.
const POINTS: u32 = 120;

/// Longer than any of the other work takes.
const LONGEST: Duration = Duration::from_millis(100);

/// How long the job of L's last entry waits in [`Other::InstallOfLBeforeAJob`]. An install of L that
/// comes to a replica that stands still has switched about 160 ms after it came to stand.
const LATE: Duration = Duration::from_millis(200);

/// What else wants the core of R, or that of L.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Other {
    Nobody,
    /// R writes an entry of its log.
    PersistOfR,
    /// An install of R.
    InstallOfR,
    /// An install of R whose files are not there, so that it is given up.
    InstallOfRGivenUp,
    /// An install of L to a snapshot at this index, and one of R queued behind it. Where the flag
    /// is set, R begins to write an entry of its log right before, so that its install waits for
    /// that write and L's does not.
    InstallsOfLAndR(Index, bool),
    /// A collection of R.
    CollectionOfR,
    /// An install of L to a snapshot at the `Merge`.
    InstallOfL,
    /// An install of L to a snapshot right below the `Merge`, on which L is in the attempt.
    InstallOfLBelow,
    /// An install of L to a snapshot at the `Merge`. The job of L's last entry alone comes to the
    /// `apply` task [`LATE`] after the one before it, as behind a long job of another range.
    InstallOfLBeforeAJob,
    /// An install of L from past the merge, with both spans.
    InstallOfWhole,
}

/// What a run with a `Merge` that can take R in needs beside.
#[derive(Clone, Debug)]
struct Attempt {
    /// Whether the freeze of R has applied on the node. If not, L stands still at the entry.
    frozen: bool,
    /// When L had come to the entry while R's hold was another's than the merge's, if it was.
    met: Arc<Mutex<Option<Instant>>>,
    /// How the replica of L stands when all is done.
    stands: Arc<Mutex<Option<Stands>>>,
}

/// Whether L's core knows that its replica has stalled, and what the node answers an append then.
#[derive(Clone, Debug)]
struct Stands {
    stalled: bool,
    answer: Message,
    /// The number of the replica's store.
    store: u64,
}

impl Stands {
    /// The leader sends the replica of L on `node` an append behind its last entry.
    fn of(env: &SimEnv, node: &Node<SimEnv, ServerHost<SimEnv>>) -> Self {
        let mut core = node.cores().core(L).expect("L's core").clone();
        let sent = append(env, L, core.last_index(), Vec::new(), 0);
        let stalled = core.stalled();
        let outputs = core.step(Input::Message {
            from: sent.from,
            message: sent.message,
            now: 0,
        });
        let mut answers = outputs.into_iter().filter_map(|output| match output {
            Output::Send { message, .. } => Some(message),
            _ => None,
        });
        let mut answer = answers.next().expect("it answers");
        node.host().stamp(L, &mut answer);
        let store = lock(&node.host().stores)[&L].incarnation();
        Self {
            stalled,
            answer,
            store,
        }
    }
}

fn left() -> Range {
    Range {
        id: L,
        start: Bytes::from_static(b"k0"),
        end: Bytes::from_static(b"k5"),
    }
}

fn right() -> Range {
    Range {
        id: R,
        start: Bytes::from_static(b"k5"),
        end: Bytes::from_static(b"k9"),
    }
}

fn first_descriptor(range: &Range) -> RangeDescriptor {
    let span = range.span();
    RangeDescriptor {
        range: range.id,
        start: span.start,
        end: span.end,
        generation: FIRST_GENERATION,
        voters: servers(&[1, 2, 3]),
        state: RangeState::Live,
        since: 0,
    }
}

/// The entries of `range`'s log after `from` through `through`.
fn log(range: RangeId, from: Index, through: Index) -> Vec<Entry> {
    let command = |index: Index| match (range, index) {
        (L, MERGE) => Command::Merge {
            right: taken::frozen_at(BEFORE).encode(),
            begun: BEGUN,
            right_index: BEFORE,
        },
        _ => Command::Put {
            key: Bytes::from_static(if range == L { b"k1" } else { b"k6" }),
            value: Bytes::from(index.to_string()),
        },
    };
    (from + 1..=through)
        .map(|index| Entry {
            term: TERM,
            index,
            payload: Payload::Command(command(index).encode()),
        })
        .collect()
}

fn job(range: RangeId, from: Index, through: Index) -> ApplyJob {
    ApplyJob {
        range,
        work: ApplyWork::Entries(log(range, from, through)),
    }
}

/// Server 1 with a replica of L and one of R, which have both applied [`BEFORE`].
async fn holding_both(
    env: &SimEnv,
    local: &Queue<Local>,
) -> (ServerHost<SimEnv>, ServerApplier<SimEnv>) {
    let (host, applier) = replica(env, 1, &left(), log(L, 0, BEFORE), local).await;
    let beside = lock(&host.stores)[&L].clone();
    joins(&host, &beside, &right()).await;
    for range in [L, R] {
        applier.run(job(range, 0, BEFORE)).await;
    }
    while local.remove_first(|_| true).is_some() {}
    (host, applier)
}

/// Puts a replica of `range` on the node, in the engine that `beside` is in. Its log has the entries up to
/// [`BEFORE`], and none of them has applied.
async fn joins(host: &ServerHost<SimEnv>, beside: &RaftStore<SimEnv>, range: &Range) {
    let opened = beside.open_sibling(KeyPrefix::group(range.id.get())).await;
    let (store, _) = opened.expect("the store of the range opens");
    let held = first_descriptor(range);
    let mut first = WriteBatch::new();
    first.put(store.prefix().descriptor_key(), held.encode());
    store.engine().write(first, true).await.expect("a write");
    let persist = Persist {
        term: TERM,
        vote: None,
        truncate_from: None,
        append: log(range.id, 0, BEFORE),
        config: None,
        compact_to: None,
        settled: false,
        votes_again: false,
    };
    store.persist(&persist).await.expect("a persist");
    let applied = Applied {
        index: 0,
        term: TERM,
        config: Configuration::of(&held.voters),
    };
    lock(&host.stores).insert(range.id, Arc::new(store));
    lock(&host.descriptors).insert(range.id, held);
    lock(&host.applied).insert(range.id, applied);
    lock(&host.replicas).insert(range.id, Arc::new(Mutex::new(Replica::new())));
}

/// Server 1's core of `range`.
fn core(range: RangeId) -> Raft {
    let config = RaftConfig {
        range: range.get(),
        ..RaftConfig::default()
    };
    let (voters, log) = (plain(&[1, 2, 3]), log(range, 0, BEFORE));
    let mut core = Raft::restore(ServerId(1), voters, config, 7, TERM, None, log);
    core.step(Input::Applied(BEFORE));
    core
}

fn identity(last_index: Index) -> Identity {
    Identity {
        term: TERM,
        last_index,
        last_term: TERM,
        take: 0,
    }
}

/// The word that a stream of `range` has ended, whose snapshot is at `at`.
fn ready(range: RangeId, at: Index) -> Local {
    Local::Snapshot(SnapAnswer::Ready {
        range,
        from: FOLLOWER,
        at: identity(at),
        open: Vec::new(),
    })
}

/// A snapshot of `range` at `at`, which server `by` takes, is all there for `task` to install. It has
/// the descriptor `held` if one is given.
async fn streamed(
    env: &SimEnv,
    task: &mut install::Task<SimEnv>,
    range: &Range,
    by: u64,
    at: Index,
    held: Option<RangeDescriptor>,
) -> Local {
    let staged = completed(task, range.id, identity(at));
    let (store, spans) = leads(env, range, by, at, held, &[]).await;
    checkpoint(&store, &spans, &staged).await;
    ready(range.id, at)
}

/// The store of server `by`, whose replica of `range` has applied `at` entries, has the descriptor
/// `held` if one is given and a value of its own at each of `keys`, and has recorded a snapshot at
/// `at`. Beside it the spans that a checkpoint of the snapshot covers.
async fn leads(
    env: &SimEnv,
    range: &Range,
    by: u64,
    at: Index,
    held: Option<RangeDescriptor>,
    keys: &[&'static [u8]],
) -> (Arc<RaftStore<SimEnv>>, Vec<KeyRange<Bytes>>) {
    let (_, leader) = replica(env, by, range, log(range.id, 0, at), &Queue::new()).await;
    leader.run(job(range.id, 0, at)).await;
    let store = lock(&leader.stores)[&range.id].clone();
    if let Some(held) = held {
        let mut state = WriteBatch::new();
        state.put(store.prefix().descriptor_key(), held.encode());
        for key in keys {
            state.put(user_key(key), Bytes::from_static(b"the leader's"));
        }
        let written = store.engine().write(state, true).await;
        written.expect("a write");
    }
    let record = SnapshotRecord {
        last_index: at,
        last_term: TERM,
        config: plain(&[1, 2, 3]),
        dir: String::new(),
        taken: true,
        take: 1,
    };
    store.record_snapshot(&record).await.expect("a record");
    let spans = leader.checkpoint_spans(range.id).expect("it has a span");
    (store, spans)
}

/// The files of a snapshot that [`leads`] has made ready, in the directory `staged`.
async fn checkpoint(store: &RaftStore<SimEnv>, spans: &[KeyRange<Bytes>], staged: &Path) {
    let spans: Vec<KeyRange<&[u8]>> = spans
        .iter()
        .map(|span| &span.start[..]..&span.end[..])
        .collect();
    let taken = store.engine().checkpoint_spans(&spans, staged).await;
    taken.expect("a checkpoint");
}

/// The first key and the last of L's span and of R's are each in one range of the node's table, and
/// not in none or in two: a request for a key is taken by the range that the table names. The watch
/// of [`both_come`] asks it every 100 µs, before the merge, inside it and after it.
fn each_key_has_one_range(table: &BTreeMap<RangeId, RangeDescriptor>) {
    for key in [b"k0", b"k4", b"k5", b"k8"] {
        let key = user_key(key);
        let own = table
            .values()
            .filter(|one| one.start <= key && key < one.end);
        let own: Vec<RangeId> = own.map(|one| one.range).collect();
        assert_eq!(own.len(), 1, "{key:?} is in {own:?}: {table:?}");
    }
}

/// What the node has applied of L, and of R where it still has it, once `other` and the `Merge`,
/// which is sent `after` the start, have both come.
async fn both_come(
    env: &SimEnv,
    other: Other,
    after: Duration,
    attempt: Option<Attempt>,
) -> (Index, Option<Index>) {
    let local = Queue::new();
    let (mut host, mut applier) = holding_both(env, &local).await;
    let proof = dropped_from(env, &mut host, R);
    let mut task = snapshot_task(env, &host, &local);
    if let Some(attempt) = &attempt {
        let mut of_r = taken::frozen_at(BEFORE);
        if !attempt.frozen {
            of_r.state = RangeState::Live;
        }
        taken::in_the_attempt(&host, &mut applier, &mut task, of_r).await;
        env.clone().spawn("the watch", {
            let (env, met) = (env.clone(), attempt.met.clone());
            let (stores, switching) = (host.stores.clone(), host.switching.clone());
            let table = host.descriptors.clone();
            async move {
                for _ in 0..2_000 {
                    env.clock().sleep(Duration::from_micros(100)).await;
                    each_key_has_one_range(&lock(&table));
                    let at_the_entry = lock(&stores)[&L].applied() == MERGE - 1;
                    if at_the_entry && switching.try_enter(R).is_none() {
                        lock(&met).get_or_insert(env.clock().now());
                    }
                }
            }
        });
    }
    let (mut floor_of_l, mut floor_of_r) = (BEFORE, BEFORE);
    let mut comes = Vec::new();
    match other {
        Other::Nobody | Other::PersistOfR => {}
        Other::InstallOfRGivenUp => {
            completed(&mut task, R, identity(SNAPSHOT_OF_R));
            comes.push(ready(R, SNAPSHOT_OF_R));
        }
        Other::CollectionOfR => comes.push(Local::RemovalVerified(proof)),
        Other::InstallOfL | Other::InstallOfLBeforeAJob => {
            comes.push(streamed(env, &mut task, &left(), 2, MERGE, None).await);
            floor_of_l = MERGE;
        }
        Other::InstallOfWhole => {
            let held = replaced::whole();
            let range = Range {
                end: right().end,
                ..left()
            };
            comes.push(streamed(env, &mut task, &range, 2, MERGE, Some(held)).await);
            floor_of_l = MERGE;
        }
        Other::InstallOfLBelow => {
            let held = Some(taken::merging());
            comes.push(streamed(env, &mut task, &left(), 2, MERGE - 1, held).await);
            floor_of_l = MERGE - 1;
        }
        Other::InstallOfR | Other::InstallsOfLAndR(..) => {
            if let Other::InstallsOfLAndR(at, _) = other {
                comes.push(streamed(env, &mut task, &left(), 2, at, None).await);
                floor_of_l = at;
            }
            let held = attempt.as_ref().map(|_| taken::frozen_at(BEFORE));
            comes.push(streamed(env, &mut task, &right(), 3, SNAPSHOT_OF_R, held).await);
            floor_of_r = SNAPSHOT_OF_R;
        }
    }
    env.clone()
        .spawn("snapshot", async move { task.run().await });
    let (jobs, snaps, stores) = (host.jobs.clone(), host.snaps.clone(), host.stores.clone());
    env.clone().spawn("apply", {
        let (env, jobs) = (env.clone(), jobs.clone());
        async move {
            if other != Other::InstallOfLBeforeAJob {
                return apply(
                    &jobs,
                    &applier,
                    NodeVariants::correct(),
                    RangeVariants::correct(),
                )
                .await;
            }
            while let Some(next) = jobs.pop().await {
                if next == job(L, LAST_OF_L - 1, LAST_OF_L) {
                    env.clock().sleep(LATE).await;
                }
                applier.run(next).await;
            }
        }
    });
    let inbox = Inbox::new(1 << 20);
    env.clone().spawn("the other work", {
        let (env, inbox, local) = (env.clone(), inbox.clone(), local.clone());
        async move {
            env.clock().sleep(OTHER).await;
            // What R writes beside its install is not committed, so the snapshot is still ahead.
            let written = match other {
                Other::PersistOfR => Some(BEFORE + 1),
                Other::InstallsOfLAndR(_, true) => Some(BEFORE),
                _ => None,
            };
            if let Some(commit) = written {
                let one = log(R, BEFORE, BEFORE + 1);
                let _ = inbox.admit(append(&env, R, BEFORE, one, commit));
            }
            comes.into_iter().for_each(|input| local.push(input));
        }
    });
    let applied = {
        let stores = stores.clone();
        move |range| lock(&stores).get(&range).map(|store| store.applied())
    };
    // The leaders send the rest again until server 1 has it. R's waits until L is done, since a
    // replica that hears its leader is not collected.
    env.clone().spawn("the leaders", {
        let (env, inbox, local) = (env.clone(), inbox.clone(), local.clone());
        let applied = applied.clone();
        async move {
            env.clock().sleep(after).await;
            let all = log(L, BEFORE, LAST_OF_L);
            if other == Other::InstallOfLBeforeAJob {
                // The last entry commits by itself, and so it has a job of its own.
                let _ = inbox.admit(append(&env, L, BEFORE, all.clone(), LAST_OF_L - 1));
            }
            let _ = inbox.admit(append(&env, L, BEFORE, all, LAST_OF_L));
            for (range, floor, last) in [(L, floor_of_l, LAST_OF_L), (R, floor_of_r, LAST_OF_R)] {
                for _ in 0..50 {
                    env.clock().sleep(Duration::from_millis(20)).await;
                    if applied(range).is_none_or(|applied| applied >= last) {
                        break;
                    }
                    let rest = log(range, floor, last);
                    let _ = inbox.admit(append(&env, range, floor, rest, last));
                }
            }
            if other == Other::InstallOfLBelow {
                // The merge can be done, and nothing of R left to wait for, before the install that
                // waits behind it has come to its end.
                env.clock().sleep(LONGEST).await;
            }
            jobs.close();
            snaps.close();
            local.close();
        }
    });
    let mut cores = Cores::new(host.node);
    for range in [L, R] {
        cores.insert(range, core(range));
    }
    let task = TaskConfig {
        id: host.id,
        tick: Duration::from_secs(60),
        variants: host.node,
        cores: ananke_raft::core::Variants::correct(),
        ranges: RangeVariants::correct(),
    };
    let mut node = Node::new(env.clone(), task, cores, Outbox::new(), host);
    node.raft(&inbox, &local).await.expect("the raft task ends");
    if let Some(attempt) = attempt {
        *lock(&attempt.stands) = Some(Stands::of(env, &node));
    }
    (applied(L).expect("L is not deleted"), applied(R))
}

/// What the trace of a run says, in its order: who held the core of R and what became of it, the
/// installs, and the `Merge` itself.
fn told(trace: &[TraceRecord]) -> Vec<&'static str> {
    trace
        .iter()
        .filter_map(|record| match record.event {
            TraceEvent::RangeCollectionHeld { server: 1, range } if range == R.get() => {
                Some("held")
            }
            TraceEvent::RangeCollectionReleased { server: 1, range } if range == R.get() => {
                Some("let go")
            }
            TraceEvent::RangeRemoved { range, .. } if range == R.get() => Some("removed"),
            TraceEvent::RaftSnapshot {
                server: 1,
                range,
                taken: false,
                ..
            } => Some(if range == R.get() { "R in" } else { "L in" }),
            TraceEvent::RaftApply {
                server: 1,
                range,
                index: MERGE,
                ..
            } if range == L.get() => Some("merge"),
            _ => None,
        })
        .collect()
}

/// The orders in which the `Merge` and `other` came, over every point of it. Whatever the order,
/// both ranges go on.
fn orders(other: Other) -> std::collections::BTreeSet<Vec<&'static str>> {
    let mut orders = std::collections::BTreeSet::new();
    for point in 0..POINTS {
        let after = STEP * point;
        let mut sim = Sim::new(slow_disk());
        let node = sim.add_node();
        let (of_l, of_r) = ran(&mut sim, node, move |env| async move {
            both_come(&env, other, after, None).await
        });
        let trace = sim.trace();
        let order = told(&trace);
        let when = format!("{other:?}, the merge after {after:?}: {order:?}");
        for record in &trace {
            if let TraceEvent::RaftServerFailed { reason, .. } = &record.event {
                panic!("{when}: {reason}");
            }
        }
        assert_eq!(of_l, LAST_OF_L, "L stands still: {when}");
        match of_r {
            Some(applied) => assert_eq!(applied, LAST_OF_R, "R stands still: {when}"),
            None => assert!(order.contains(&"removed"), "R is gone: {when}"),
        }
        orders.insert(order);
    }
    println!("{other:?}: {orders:?}");
    orders
}

/// Whether `first` comes before `second` in one of `orders`.
fn some(orders: &std::collections::BTreeSet<Vec<&'static str>>, first: &str, second: &str) -> bool {
    orders.iter().any(|order| {
        let place = |what| order.iter().position(|told| *told == what);
        place(first).is_some_and(|first| place(second).is_some_and(|second| first < second))
    })
}

/// With nobody else there, and while R writes, the `raft` task has the core at once or right after
/// the write, and lets it go when the entry is applied.
#[test]
fn a_merge_holds_the_core_of_r_for_its_entry_alone() {
    let once = vec!["held", "merge", "let go"];
    assert_eq!(orders(Other::Nobody), [once.clone()].into());
    assert_eq!(orders(Other::PersistOfR), [once].into());
}

/// The question for R's core waits behind an install of R, also one that is given up, and an install
/// that comes later waits behind the merge.
#[test]
fn a_merge_that_meets_an_install_of_r_comes_before_it_or_after_it() {
    let met = orders(Other::InstallOfR);
    assert!(some(&met, "R in", "held") && some(&met, "let go", "R in"));
    assert!(met.iter().all(|order| order.contains(&"merge")));
    let given_up = orders(Other::InstallOfRGivenUp);
    assert_eq!(given_up, [vec!["held", "merge", "let go"]].into());
}

/// Installs of L and then of R are queued when the `Merge` comes. A snapshot of L that has the entry
/// takes it out of the parking. One from below it comes before the entry or not at all, since L is
/// past it then.
///
/// If the `apply` task waited for R's core with L in hand, the node could stand still. L's install
/// would wait for the `apply` task, R's for L's, and the `apply` task for R's. For that the `Merge`
/// is handed over before L's core is held, and R's core is held for its install before the question
/// for it is stepped. It takes a write of R that is under way when all of them come: R's install and
/// then the question wait for it in their order, and L's install does not.
#[test]
fn a_merge_that_meets_installs_of_l_and_of_r_holds_up_neither() {
    let below = orders(Other::InstallsOfLAndR(MERGE - 1, false));
    assert!(some(&below, "L in", "held") && some(&below, "R in", "held"));
    assert!(some(&below, "let go", "R in") && !some(&below, "merge", "L in"));
    assert!(below.iter().all(|order| order.contains(&"merge")));
    let behind_a_write = orders(Other::InstallsOfLAndR(MERGE - 1, true));
    assert!(some(&behind_a_write, "L in", "R in") && some(&behind_a_write, "R in", "held"));
    for at in [MERGE, MERGE + 1] {
        let met = orders(Other::InstallsOfLAndR(at, false));
        let passed_over = |order: &Vec<_>| order.contains(&"L in") && !order.contains(&"merge");
        assert!(met.iter().any(passed_over), "the snapshot has the merge");
        assert!(met.iter().any(|order| order.contains(&"merge")));
    }
}

/// A collection of R that came first takes the core for good, and the `Merge` goes on without one.
/// One that comes later waits behind the merge.
#[test]
fn a_merge_that_meets_a_collection_of_r_goes_on_with_its_core_or_without_one() {
    let met = orders(Other::CollectionOfR);
    assert!(some(&met, "removed", "merge") && some(&met, "merge", "removed"));
    assert!(met.iter().all(|order| order.contains(&"merge")));
}

/// The attempt that a `Merge` of the tests below names.
const BEGUN: Index = 2;

/// What a node did with the commands that L's log has from [`BEFORE`] on.
struct Did {
    /// Whose core was held, let go or removed, what applied of L, and why the node failed.
    told: Vec<String>,
    /// How far L is.
    applied: Index,
    /// The error that the `raft` task ended with.
    error: Option<String>,
}

/// A node with L and R, or with L alone, gets `jobs` of L, one after the other. Where `merging` is
/// set, L is in the attempt [`BEGUN`] to take in R.
fn did(merging: bool, has_r: bool, jobs: fn() -> Vec<Vec<Command>>) -> Did {
    let run = move |env: SimEnv| async move {
        let local = Queue::new();
        let (host, applier) = holding_both(&env, &local).await;
        let of_l = lock(&host.stores)[&L].clone();
        if merging {
            let mut own = first_descriptor(&left());
            own.state = RangeState::Merging {
                right: R.get(),
                right_generation: FIRST_GENERATION,
                begun: BEGUN,
            };
            let mut state = WriteBatch::new();
            state.put(of_l.prefix().descriptor_key(), own.encode());
            let written = of_l.engine().write(state, true).await;
            written.expect("a write");
        }
        let mut cores = Cores::new(host.node);
        cores.insert(L, core(L));
        if has_r {
            cores.insert(R, core(R));
        } else {
            lock(&host.stores).remove(&R);
        }
        let queue = host.jobs.clone();
        env.clone().spawn("apply", async move {
            apply(
                &queue,
                &applier,
                NodeVariants::correct(),
                RangeVariants::correct(),
            )
            .await;
        });
        env.clone().spawn("the end", {
            let (env, local) = (env.clone(), local.clone());
            async move {
                env.clock().sleep(Duration::from_secs(1)).await;
                local.close();
            }
        });
        let mut index = BEFORE;
        for commands in jobs() {
            let mut entries = Vec::new();
            for command in commands {
                index += 1;
                entries.push(Entry {
                    term: TERM,
                    index,
                    payload: Payload::Command(command.encode()),
                });
            }
            host.hand_over(ApplyJob {
                range: L,
                work: ApplyWork::Entries(entries),
            });
        }
        let task = TaskConfig {
            id: host.id,
            tick: Duration::from_secs(60),
            variants: host.node,
            cores: ananke_raft::core::Variants::correct(),
            ranges: RangeVariants::correct(),
        };
        let mut node = Node::new(env.clone(), task, cores, Outbox::new(), host);
        let ended = node.raft(&Inbox::new(1 << 20), &local).await;
        (of_l.applied(), ended.err().map(|error| error.to_string()))
    };
    let ((applied, error), trace) = crate::install::tests::on_a_node_with_a_disk(run);
    let told = trace.iter().filter_map(|record| match &record.event {
        TraceEvent::RangeCollectionHeld { range, .. } => Some(format!("held {range}")),
        TraceEvent::RangeCollectionReleased { range, .. } => Some(format!("let go {range}")),
        TraceEvent::RangeRemoved { range, .. } => Some(format!("removed {range}")),
        TraceEvent::RaftApply { range, index, .. } if *range == L.get() && *index > BEFORE => {
            Some(format!("applied {index}"))
        }
        TraceEvent::RangeMergeStalled { index, .. } => Some(format!("stalled at {index}")),
        TraceEvent::RaftServerFailed { reason, .. } => Some(format!("failed: {reason}")),
        _ => None,
    });
    Did {
        told: told.collect(),
        applied,
        error,
    }
}

fn put() -> Command {
    Command::Put {
        key: Bytes::from_static(b"k1"),
        value: Bytes::from_static(b"v"),
    }
}

/// A `Merge` that takes in `right`.
fn merge_of(right: &RangeDescriptor) -> Command {
    Command::Merge {
        right: right.encode(),
        begun: BEGUN,
        right_index: BEFORE,
    }
}

/// Whether `told` has all of `what` in this order.
fn in_order(told: &[String], what: &[&str]) -> bool {
    let mut told = told.iter();
    what.iter().all(|one| told.any(|other| other == one))
}

/// Every check that L's replicas share passes: L is in the attempt that the entry names, and the
/// entry has R's descriptor as the freeze left it. This node cannot take R in: its own R has not
/// applied the freeze, or it has no R. So L stands still before the entry, and the trace says so
/// once, whatever stands behind it in L's log. No task ends. Nothing of L applies any more, and R's
/// core, where it was held for the entry, is let go and not removed.
// D-267: the entry applies.
#[test]
fn a_merge_that_cannot_take_r_in_stands_still() {
    for has_r in [true, false] {
        let Did {
            told,
            applied,
            error,
        } = did(true, has_r, || {
            let mut taken = first_descriptor(&right());
            taken.state = RangeState::Subsumed {
                into: L.get(),
                into_start: first_descriptor(&left()).start,
                begun: BEGUN,
                index: BEFORE,
            };
            vec![vec![merge_of(&taken)], vec![put()], vec![put()]]
        });
        assert_eq!(applied, BEFORE, "nothing of L is written: {told:?}");
        assert_eq!(error, None, "the raft task goes on");
        let stalled = format!("stalled at {}", BEFORE + 1);
        let whole = match has_r {
            true => vec!["held 3", &stalled, "let go 3"],
            false => vec![&stalled[..]],
        };
        assert_eq!(told, whole, "it says so once, and nothing else");
    }
}

/// What the `apply` task told the `raft` task of applies that failed, in its order. A node ends at
/// the first of them. The tests that ask have no `raft` task, which would trace it.
// D-294: an error of the flusher or of an apply ends the server.
fn failures(local: &Queue<Local>) -> Vec<String> {
    let mut said = Vec::new();
    while let Some(Local::Failed(error)) = local.remove_first(|one| matches!(one, Local::Failed(_)))
    {
        said.push(error.to_string());
    }
    said
}

/// Runs every job that the `raft` task has handed over, in its order.
async fn run_all(host: &ServerHost<SimEnv>, applier: &ServerApplier<SimEnv>) {
    while let Some(next) = host.jobs.remove_first(|_| true) {
        applier.run(next).await;
    }
}

/// L stands still at a `Merge`, and its core goes on naming entries. The `apply` task drops what comes
/// to it. An install brings L past the entry, and the core that it built names all of that again. A job
/// of the core before can wait until then. It finds a gap, since what stood before it was dropped, and
/// that is none: the node says nothing of it, whether the task comes to the job behind the word that
/// the `raft` task has for the install, or in between the switch and that word. A gap in what the new
/// core names is one.
// D-267: the entry applies.
#[test]
fn a_range_that_stands_still_at_a_merge_goes_on_past_a_snapshot_that_has_it() {
    let at = BEFORE + 1;
    // The entries behind `from` through `through`, none of them a `Merge`.
    let puts = |from: Index, through: Index| {
        let entries = (from + 1..=through).map(|index| Entry {
            term: TERM,
            index,
            payload: Payload::Command(put().encode()),
        });
        ApplyJob {
            range: L,
            work: ApplyWork::Entries(entries.collect()),
        }
    };
    for (in_between, gap) in [(false, false), (true, false), (false, true), (true, true)] {
        let run = move |env: SimEnv| async move {
            let local = Queue::new();
            let (host, applier) = holding_both(&env, &local).await;
            let store = lock(&host.stores)[&L].clone();
            applier.stands_still_at(L, at, &store);
            host.hand_over(puts(at, at + 1));
            run_all(&host, &applier).await;
            assert_eq!(store.applied(), BEFORE, "it stands still");
            host.hand_over(puts(at + 1, at + 2));
            let snapshot = store.apply(at, WriteBatch::new()).await;
            snapshot.expect("the store moves on");
            if in_between {
                run_all(&host, &applier).await;
            }
            host.installed_past(L, at);
            host.hand_over(puts(at + u64::from(gap), at + 3));
            run_all(&host, &applier).await;
            (store.applied(), failures(&local))
        };
        let (did, _) = crate::install::tests::on_a_node_with_a_disk(run);
        let missing = format!("range {}: apply of {} after {at}", L.get(), at + 2);
        let expected = match gap {
            false => (at + 3, vec![]),
            true => (at, vec![missing]),
        };
        assert_eq!(did, expected, "{in_between}, {gap}");
    }
}

/// An install that brings L past the `Merge` at which it stood still takes back what the core before it
/// had left here: a later `Merge` that waits for the core of R, and what waits behind that. The new
/// core names those again. A `Merge` for which R's core was held already is dropped in the queue, and
/// R's core has its word. Where L stood still nowhere, nothing is taken back and nothing is pushed.
// D-267, D-276
#[test]
fn an_install_past_a_stall_takes_back_what_waits_for_the_core_of_r() {
    for stood in [true, false] {
        crate::install::tests::on_a_node_with_a_disk(move |env| async move {
            let local = Queue::new();
            let (host, applier) = holding_both(&env, &local).await;
            let store = lock(&host.stores)[&L].clone();
            let at = BEFORE + 1;
            if stood {
                applier.stands_still_at(L, at, &store);
            }
            // Entry `at + 1` is the later `Merge`.
            host.hand_over(job(L, at, at + 2));
            assert!(host.waits(L, at + 1), "it waits for R's core");
            let asks = host.jobs.remove_first(|_| true).expect("the question");
            assert!(matches!(asks.work, ApplyWork::AsksForRight { .. }));
            let [merge] = &log(L, at, at + 1)[..] else {
                panic!("one entry");
            };
            host.jobs.push(ApplyJob {
                range: L,
                work: ApplyWork::Merge {
                    entry: merge.clone(),
                    right: R,
                    held: true,
                },
            });
            let snapshot = store.apply(at, WriteBatch::new()).await;
            snapshot.expect("the store moves on");
            host.installed_past(L, at);
            assert_eq!(host.waits(L, at + 1), !stood, "stood still: {stood}");
            let held = host.jobs.remove_first(|_| true).expect("the merge");
            let marker = host.jobs.remove_first(|_| true).map(|marker| marker.work);
            assert_eq!(marker, stood.then_some(ApplyWork::PastTheMerge));
            assert!(host.jobs.remove_first(|_| true).is_none());
            if stood {
                applier.run(held).await;
                assert_eq!(store.applied(), at, "it is dropped");
                let word = local.remove_first(|_| true);
                let let_go = matches!(
                    word,
                    Some(Local::MergeFinished {
                        range: R,
                        result: Ok(false)
                    })
                );
                assert!(let_go, "R's core is let go");
            }
        });
    }
}

/// A replica of L stands still at a `Merge` and leaves the node. One that comes back from below that entry
/// applies what its log has: the replica stood still, and not the range.
// D-267
#[test]
fn a_replica_that_comes_back_does_not_stand_where_the_one_before_it_stood() {
    crate::install::tests::on_a_node_with_a_disk(|env| async move {
        let (host, applier) = holding_both(&env, &Queue::new()).await;
        let first = lock(&host.stores)[&L].clone();
        applier.stands_still_at(L, BEFORE + 1, &first);
        applier.run(job(L, BEFORE, BEFORE + 1)).await;
        assert_eq!(first.applied(), BEFORE, "it stands still");
        let span = left().span();
        let gone = first
            .engine()
            .delete_ranges(vec![first.prefix().span(), span.start..span.end]);
        gone.await.expect("L's keys go");
        crate::install::leave_the_tables(
            L,
            &host.stores,
            &host.descriptors,
            &host.applied,
            &applier.placeholders,
            &host.switching.open,
        );
        joins(&host, &first, &left()).await;
        let back = lock(&host.stores)[&L].clone();
        applier.run(job(L, 0, BEFORE)).await;
        assert_eq!(back.applied(), BEFORE, "it applies its own log");
    });
}

/// An entry of L fails, and a `Merge` and a write stand behind it. The node gives that entry's reason, once,
/// and nothing else. Where no entry failed, a `Merge` behind a gap still says that one is missing.
// D-267
#[test]
fn a_merge_behind_an_entry_that_failed_leaves_the_reason_to_it() {
    let torn = Bytes::from_static(b"torn");
    let why = RangeDescriptor::decode(torn.clone()).expect_err("no descriptor");
    let gap = format!("range {}: apply of {} after {BEFORE}", L.get(), BEFORE + 2);
    for (fails, reason) in [(true, why.to_string()), (false, gap)] {
        let torn = torn.clone();
        let run = move |env: SimEnv| async move {
            let local = Queue::new();
            let (host, applier) = holding_both(&env, &local).await;
            let store = lock(&host.stores)[&L].clone();
            let entry = |index, command: Command| Entry {
                term: TERM,
                index,
                payload: Payload::Command(command.encode()),
            };
            let merge = ApplyWork::Merge {
                entry: entry(BEFORE + 2, merge_of(&first_descriptor(&right()))),
                right: R,
                held: false,
            };
            let mut jobs = vec![merge];
            if fails {
                let mut disk = WriteBatch::new();
                disk.put(store.prefix().descriptor_key(), torn);
                store.engine().write(disk, true).await.expect("a write");
                let abort = Command::MergeAbort {
                    right: R.get(),
                    begun: BEGUN,
                };
                jobs.insert(0, ApplyWork::Entries(vec![entry(BEFORE + 1, abort)]));
                jobs.push(ApplyWork::Entries(vec![entry(BEFORE + 3, put())]));
            }
            for work in jobs {
                applier.run(ApplyJob { range: L, work }).await;
            }
            assert_eq!(store.applied(), BEFORE, "nothing applies");
            failures(&local)
        };
        let (said, trace) = crate::install::tests::on_a_node_with_a_disk(run);
        assert_eq!(said, [reason], "an entry fails: {fails}");
        let stalls =
            |record: &TraceRecord| matches!(record.event, TraceEvent::RangeMergeStalled { .. });
        assert!(!trace.iter().any(stalls), "an entry fails: {fails}");
    }
}

/// An entry of L fails, and the `Merge` behind it stands still. An install ends between the two. L stood
/// still at the entry that failed, and the snapshot has that one, so L goes on: the new core names what
/// lies behind the snapshot, the `Merge` too, and all of it applies.
// D-276
#[test]
fn an_install_between_an_entry_that_failed_and_a_merge_lets_the_range_go_on() {
    let failed = MERGE - 1;
    let run = move |env: SimEnv| async move {
        let local = Queue::new();
        let (host, applier) = holding_both(&env, &local).await;
        let store = lock(&host.stores)[&L].clone();
        applier.begins(L, failed, &store);
        let [merge] = &log(L, failed, MERGE)[..] else {
            panic!("one entry");
        };
        let work = ApplyWork::Merge {
            entry: merge.clone(),
            right: R,
            held: false,
        };
        applier.run(ApplyJob { range: L, work }).await;
        assert_eq!(store.applied(), BEFORE, "it stands still");
        let snapshot = store.apply(failed, WriteBatch::new()).await;
        snapshot.expect("the store moves on");
        host.installed_past(L, failed);
        host.hand_over(job(L, failed, LAST_OF_L));
        run_all(&host, &applier).await;
        let question = local.remove_first(|_| true).expect("a question");
        let held = host.local_core(&question, &core(R));
        assert!(matches!(held, CoreWork::Hold(HeldFor::Merge)));
        run_all(&host, &applier).await;
        (store.applied(), failures(&local))
    };
    let (did, _) = crate::install::tests::on_a_node_with_a_disk(run);
    assert_eq!(
        did,
        (LAST_OF_L, vec![]),
        "L applies what the new core named, and no apply fails"
    );
}

/// A split of L stands right before the `Merge` and makes the range that the entry takes in. R's
/// core is asked for when the split has applied. So it is held, and for the entry alone.
// D-260: a merge gets the core of R from the `raft` task.
#[test]
fn a_split_right_before_a_merge_makes_the_range_whose_core_is_held() {
    let Did { told, applied, .. } = did(false, true, || {
        let made = Range {
            id: RangeId(4),
            start: Bytes::from_static(b"k3"),
            end: Bytes::from_static(b"k5"),
        };
        let split = Command::Split {
            key: Bytes::from_static(b"k3"),
            right: 4,
        };
        vec![vec![split, merge_of(&first_descriptor(&made)), put()]]
    });
    assert_eq!(applied, BEFORE + 3, "L goes on: {told:?}");
    let order = ["applied 4", "held 4", "applied 5", "let go 4"];
    assert!(in_order(&told, &order), "{told:?}");
    assert!(told.contains(&"applied 6".to_owned()), "{told:?}");
}

/// Two merges in one batch have the core one after the other, each for its own entry. What stands
/// between them applies before the core is asked for again.
// D-260: a merge gets the core of R from the `raft` task.
#[test]
fn two_merges_of_one_batch_have_the_core_one_after_the_other() {
    let Did { told, applied, .. } = did(false, true, || {
        let merge = || merge_of(&first_descriptor(&right()));
        vec![vec![merge(), put(), merge(), put()]]
    });
    assert_eq!(applied, BEFORE + 4, "L goes on: {told:?}");
    let first = [
        "held 3",
        "applied 4",
        "let go 3",
        "held 3",
        "applied 6",
        "let go 3",
    ];
    assert!(in_order(&told, &first), "{told:?}");
    assert!(in_order(
        &told,
        &["applied 4", "applied 5", "held 3", "applied 6"]
    ));
    let holds = told.iter().filter(|one| *one == "held 3");
    assert_eq!(holds.count(), 2, "{told:?}");
}
