//! What a node does when a switch of a range meets a job that the range's core left to the
//! `apply` task. The switch is an install's or a collection's. The `raft` task, the `apply`
//! task and the `snapshot` task are each the real one, on one node whose every disk operation
//! takes a millisecond or two.
//!
//! The job reaches the `apply` task at every point of the switch in turn, half a millisecond
//! apart: before the switch reads what it replaces, in flight there, between its numbering and
//! the switch, between that and the host's step of `Switched`, and after it. Wherever it comes,
//! the node must end as the range's leader stands.
//!
//! The pair is [`NodeVariant::JobsRunInsideTheSwitch`], under which each kind of job does its
//! own harm at some of those points (#225).
// D-220

use ananke_env::NodeId;
use ananke_env::sim::{Sim, SimConfig, SimEnv, TraceRecord};

use super::collection_tests::{
    X, at, described, plain, running, server_one, server_over, servers, silent, snapshot_task,
};
use super::*;
use crate::install::tests::{FOLLOWER, completed, finished_with};

mod kept;
mod parked;

/// How far apart the points lie that a job is given at.
const STEP: Duration = Duration::from_micros(500);

/// How long after the core's hold a job comes that meets no install.
const LATE: Duration = Duration::from_millis(400);

/// The last entry that the node had applied when its core was held.
const HELD: Index = 7;

/// The last entry of the snapshot.
const SNAPSHOT: Index = 11;

/// The last entry of the leader's log.
const LAST: Index = 13;

/// The term of every entry.
const TERM: Term = 1;

/// The node before D-220.
const INSIDE: NodeVariants = NodeVariants::correct().with(NodeVariant::JobsRunInsideTheSwitch);

/// The node and its range layer as they are.
const CORRECT: (NodeVariants, RangeVariants) = (NodeVariants::correct(), RangeVariants::correct());

/// The job that the replaced core left.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Left {
    /// The entries after [`HELD`] through this one, which it had committed.
    Through(Index),
    /// A take.
    Take,
    /// A follower's compaction record.
    Record,
    /// The entries after [`HELD`] through this one, and a compaction record right behind them.
    /// The node hears its leader again 50 ms after the entries, so that the record is stepped
    /// into the replica that the switch built before anything else is.
    RecordBehind(Index),
}

/// How a run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum End {
    /// The node holds what its leader holds, and so does its next start after a crash.
    AsTheLeader,
    /// One of the two holds something else.
    Otherwise,
    /// An apply of the range failed, and the node ended at that error (D-294).
    Failed,
    /// The next start cannot open the range's store.
    Unopened,
}

/// What one run came to.
struct Met {
    end: End,
    /// The entries that the node applied, in order.
    applied: Vec<Index>,
    /// How many of them it applied between the numbering of the switch and the replica that
    /// the switch built.
    inside: usize,
    /// How often a job waited for the switch, and the switch for a job.
    waited: (usize, usize),
    /// The waits that the trace says something else of than it should ([`misplaced`]).
    misplaced: Vec<TraceRecord>,
    /// How long the core was held.
    hold: Duration,
}

/// What the runs of one node came to, over every point of the switch.
#[derive(Debug, Default)]
struct Seen {
    ends: BTreeMap<End, usize>,
    /// Runs that applied an entry inside the switch.
    inside: usize,
    /// Runs in which a job waited for the switch, and in which the switch waited for a job.
    waited: (usize, usize),
}

/// A disk whose every operation takes a millisecond or two, so that a switch takes tens of them.
fn slow_disk() -> SimConfig {
    let mut config = SimConfig::new(5);
    config.fs.latency_min = Duration::from_millis(1);
    config.fs.latency_max = Duration::from_millis(2);
    config
}

/// Runs `body` on `node` to its end.
fn ran<T, F>(sim: &mut Sim, node: NodeId, body: impl FnOnce(SimEnv) -> F) -> T
where
    T: Send + 'static,
    F: Future<Output = T> + Send + 'static,
{
    let env = sim.env(node);
    let out: Arc<Mutex<Option<T>>> = Arc::default();
    env.clone().spawn("test", {
        let (body, out) = (body(env), out.clone());
        async move {
            let value = body.await;
            *lock(&out) = Some(value);
        }
    });
    for _ in 0..2_000 {
        sim.run_for(Duration::from_millis(5));
        let value = lock(&out).take();
        if let Some(value) = value {
            return value;
        }
    }
    panic!("the test comes to its end")
}

/// A replica's applied index, and what it holds in the span of its range.
type State = (Index, Vec<(Bytes, Bytes)>);

async fn state_of(store: &RaftStore<SimEnv>, range: &Range) -> State {
    let span = range.span();
    let version = store.engine().snapshot();
    let held = store
        .engine()
        .scan(&span.start[..]..&span.end[..], &version)
        .await
        .expect("a scan");
    (store.applied(), held)
}

/// Server `id` with a replica of `range` whose log is `log` and which has applied nothing: its
/// host and its `apply` task. The descriptor is in a table by the time a job reads it, so a job
/// asks the disk between its look at the applied index and its write.
async fn replica(
    env: &SimEnv,
    id: u64,
    range: &Range,
    log: Vec<Entry>,
    local: &Queue<Local>,
) -> (ServerHost<SimEnv>, ServerApplier<SimEnv>) {
    let mut config = EngineConfig::new(PathBuf::from(format!("/n{id}")));
    config.memtable_bytes = 1 << 10;
    let prefix = KeyPrefix::group(range.id.get());
    let (store, _) = RaftStore::open_dir(env.clone(), config, prefix)
        .await
        .expect("the store opens");
    let span = range.span();
    let held = RangeDescriptor {
        range: range.id,
        start: span.start,
        end: span.end,
        generation: FIRST_GENERATION,
        voters: servers(&[1, 2, 3]),
        state: RangeState::Live,
        since: 0,
    };
    let mut first = WriteBatch::new();
    first.put(store.prefix().descriptor_key(), held.encode());
    store.engine().write(first, true).await.expect("a write");
    let log = Persist {
        term: TERM,
        vote: None,
        truncate_from: None,
        append: log,
        config: None,
        compact_to: None,
        settled: false,
        votes_again: false,
    };
    store.persist(&log).await.expect("a persist");
    server_over(env, id, &held, store, local).await
}

/// One run: server 1's core of `range` is held for the install of the leader's snapshot, and
/// `after` that the job that the core left reaches the `apply` task. `log` gives the command of
/// each entry.
fn met(
    range: &Range,
    log: fn(Index) -> Command,
    left: Left,
    after: Duration,
    (variants, ranges): (NodeVariants, RangeVariants),
) -> Met {
    let mut sim = Sim::new(slow_disk());
    let node = sim.add_node();
    let ((leaders, live), ended) = {
        let range = range.clone();
        ran(&mut sim, node, move |env| async move {
            meeting(&env, range, log, left, after, (variants, ranges)).await
        })
    };
    let trace = sim.trace();
    sim.crash(node);
    sim.restart(node);
    let restarted = {
        let range = range.clone();
        ran(&mut sim, node, move |env| async move {
            let config = EngineConfig::new(PathBuf::from("/n1"));
            let prefix = KeyPrefix::group(range.id.get());
            match RaftStore::open_dir(env, config, prefix).await {
                Ok((store, _)) => Some(state_of(&store, &range).await),
                Err(_) => None,
            }
        })
    };
    let failed = |record: &TraceRecord| match &record.event {
        TraceEvent::RaftServerFailed { reason, .. } => Some(reason.clone()),
        _ => None,
    };
    let failed: Vec<String> = trace.iter().filter_map(failed).collect();
    let ended: Vec<String> = ended.into_iter().collect();
    assert_eq!(failed, ended, "the node says once why it ends, and ends");
    let end = match restarted {
        _ if !failed.is_empty() => End::Failed,
        None => End::Unopened,
        Some(restarted) if live == leaders && restarted == leaders => End::AsTheLeader,
        Some(_) => End::Otherwise,
    };
    summed(&trace, range.id, end)
}

/// The run of [`met`] up to the crash: what the leader and server 1 hold at the end of it, and the
/// error that server 1's `raft` task ended with.
async fn meeting(
    env: &SimEnv,
    range: Range,
    log: fn(Index) -> Command,
    left: Left,
    after: Duration,
    (variants, ranges): (NodeVariants, RangeVariants),
) -> ((State, State), Option<String>) {
    let id = range.id;
    let entries = move |from: Index, through: Index| -> Vec<Entry> {
        (from..=through)
            .map(|index| Entry {
                term: TERM,
                index,
                payload: Payload::Command(log(index).encode()),
            })
            .collect()
    };
    let job = |from, through| ApplyJob {
        range: id,
        work: ApplyWork::Entries(entries(from, through)),
    };

    // Server 1 has applied up to `HELD`, and its core holds what the job carries.
    let through = match left {
        Left::Through(through) | Left::RecordBehind(through) => through,
        Left::Take | Left::Record => HELD,
    };
    let local = Queue::new();
    let (mut host, mut applier) = replica(env, 1, &range, entries(1, through), &local).await;
    host.node = variants;
    applier.node_variants = variants;
    applier.range_variants = ranges;
    applier.run(job(1, HELD)).await;
    let applier = Arc::new(applier);
    while local.remove_first(|_| true).is_some() {}
    let config = RaftConfig {
        range: id.get(),
        ..RaftConfig::default()
    };
    let voters = plain(&[1, 2, 3]);
    let log = entries(1, through);
    let mut core = Raft::restore(ServerId(1), voters.clone(), config, 7, TERM, None, log);
    core.step(Input::Applied(HELD));

    // Server 2 leads. It streams its snapshot to server 1, and applies the rest.
    let (_, leader) = replica(env, 2, &range, entries(1, LAST), &Queue::new()).await;
    leader.run(job(1, SNAPSHOT)).await;
    let mut snapshot = snapshot_task(env, &host, &local);
    let identity = Identity {
        term: TERM,
        last_index: SNAPSHOT,
        last_term: TERM,
        take: 0,
    };
    let staged = completed(&mut snapshot, id, identity);
    let leads = lock(&leader.stores)[&id].clone();
    let record = SnapshotRecord {
        last_index: SNAPSHOT,
        last_term: TERM,
        config: voters,
        dir: String::new(),
        taken: true,
        take: 1,
    };
    leads.record_snapshot(&record).await.expect("a record");
    let spans = leader.checkpoint_spans(id).expect("the range has a span");
    let spans: Vec<KeyRange<&[u8]>> = spans
        .iter()
        .map(|span| &span.start[..]..&span.end[..])
        .collect();
    let taken = leads.engine().checkpoint_spans(&spans, &staged).await;
    taken.expect("a checkpoint");
    leader.run(job(SNAPSHOT + 1, LAST)).await;
    let leaders = state_of(&leads, &range).await;

    // The core of server 1 asks for the job.
    let inbox = Inbox::new(1 << 20);
    let (asked, given) = (host.jobs.clone(), Queue::new());
    let one = move |work| ApplyJob { range: id, work };
    match left {
        Left::Through(through) | Left::RecordBehind(through) => {
            let admitted = inbox.admit(append(env, id, through, Vec::new(), through));
            assert!(admitted.is_admitted());
        }
        Left::Take => asked.push(one(ApplyWork::Take)),
        Left::Record => asked.push(one(ApplyWork::Record)),
    }
    env.clone()
        .spawn("snapshot", async move { snapshot.run().await });
    let store = lock(&host.stores)[&id].clone();
    let idle = Arc::new(Mutex::new(false));
    env.clone().spawn("apply", {
        let (given, idle, applier) = (given.clone(), idle.clone(), applier.clone());
        async move {
            apply(&given, &*applier, variants, ranges).await;
            *lock(&idle) = true;
        }
    });
    // The core is held. The `apply` task is behind: it gets the job `after` that, and whatever
    // the range's core asks for later behind the job.
    env.clone().spawn("behind", {
        let (env, local, given) = (env.clone(), local.clone(), given.clone());
        async move {
            let mut next = asked.pop().await;
            local.push(Local::Snapshot(SnapAnswer::Ready {
                range: id,
                from: FOLLOWER,
                at: identity,
                open: Vec::new(),
            }));
            env.clock().sleep(after).await;
            let mut behind = matches!(left, Left::RecordBehind(_)).then(|| one(ApplyWork::Record));
            while let Some(job) = next {
                given.push(job);
                if let Some(record) = behind.take() {
                    given.push(record);
                }
                next = asked.pop().await;
            }
        }
    });
    // The leader goes on, and sends the rest again until server 1 has applied it.
    env.clone().spawn("the leader", {
        let (env, store) = (env.clone(), store.clone());
        let (inbox, local) = (inbox.clone(), local.clone());
        async move {
            if matches!(left, Left::RecordBehind(_)) {
                while store.applied() < through {
                    env.clock().sleep(Duration::from_millis(1)).await;
                }
                env.clock().sleep(Duration::from_millis(50)).await;
            }
            for _ in 0..100 {
                env.clock().sleep(Duration::from_millis(10)).await;
                if store.applied() >= LAST {
                    break;
                }
                let rest = entries(SNAPSHOT + 1, LAST);
                let _ = inbox.admit(append(&env, id, SNAPSHOT, rest, LAST));
            }
            given.close();
            while !*lock(&idle) {
                env.clock().sleep(Duration::from_millis(1)).await;
            }
            local.close();
        }
    });
    let mut node = running(env, host, core);
    let ended = node.raft(&inbox, &local).await;
    if judged(variants, ranges) {
        // D-282: wherever the install came, the records in memory are those of the last entry.
        let kept = kept::index_of_the_kept(&applier, &store).await;
        let reads = ranges.contains(RangeVariant::MetaReadAtEachApply);
        assert_eq!(kept, (id == META_RANGE && !reads).then_some(LAST));
    }
    let held = (leaders, state_of(&store, &range).await);
    (held, ended.err().map(|error| error.to_string()))
}

/// Whether each run on this node has to end as the leader stands.
fn judged(variants: NodeVariants, ranges: RangeVariants) -> bool {
    variants.is_correct() && !ranges.contains(RangeVariant::MetaRecordsOutliveInstall)
}

/// Server 2's append to server 1, as the `net` task hands it over.
fn append(
    env: &SimEnv,
    range: RangeId,
    prev_index: Index,
    entries: Vec<Entry>,
    commit: Index,
) -> Received {
    Received {
        range,
        from: ServerId(2),
        sender: at(2),
        message: Message::AppendEntries {
            term: TERM,
            prev_index,
            prev_term: TERM,
            entries,
            commit,
            sent: now_nanos(env),
            settled: false,
        },
        bytes: 64,
        received: env.decision(),
    }
}

/// The waits in `trace` that are not what they say. Each is server 1's, of `range`. One takes time,
/// and is decided where it began (D-047). A job that waited goes on once the replica that the switch built is there, which is at
/// `built` in the trace. A switch that waited goes on before the engine numbers it, at `numbered`.
/// An install that finds the store at the snapshot after its wait numbers none.
fn misplaced(
    trace: &[TraceRecord],
    range: RangeId,
    numbered: Option<usize>,
    built: Option<usize>,
) -> Vec<TraceRecord> {
    let wrong = trace.iter().enumerate().filter(|(at, record)| {
        let TraceEvent::RaftSwitchWaited {
            server,
            range: of,
            install,
        } = record.event
        else {
            return false;
        };
        let in_its_place = if install {
            numbered.is_none_or(|numbered| *at < numbered)
        } else {
            built.is_some_and(|built| *at > built && record.decided < trace[built].at)
        };
        (server, of) != (1, range.get()) || !in_its_place || record.decided >= record.at
    });
    wrong.map(|(_, record)| record.clone()).collect()
}

/// What `trace` says of server 1's run with its replica of `range`, which ended as `end`.
fn summed(trace: &[TraceRecord], range: RangeId, end: End) -> Met {
    let first =
        |want: &dyn Fn(&TraceEvent) -> bool| trace.iter().position(|record| want(&record.event));
    let numbered = first(
        &|event| matches!(event, TraceEvent::TaskSpawned { name, .. } if *name == "span-install"),
    );
    let built = first(&|event| matches!(event, TraceEvent::RaftRecovered { server: 1, .. }));
    let misplaced = misplaced(trace, range, numbered, built);
    // Where nothing was switched nothing was applied inside.
    let (numbered, built) = (numbered.unwrap_or(0), built.unwrap_or(0));
    let applies: Vec<(usize, Index)> = trace
        .iter()
        .enumerate()
        .filter_map(|(at, record)| match record.event {
            TraceEvent::RaftApply {
                server: 1, index, ..
            } => Some((at, index)),
            _ => None,
        })
        .collect();
    let waited = |of: bool| {
        let waits = trace.iter().filter(|record| {
            matches!(record.event, TraceEvent::RaftSwitchWaited { install, .. } if install == of)
        });
        waits.count()
    };
    let installed = trace.iter().find(|record| {
        matches!(
            record.event,
            TraceEvent::RaftSnapshot {
                server: 1,
                taken: false,
                ..
            }
        )
    });
    Met {
        end,
        applied: applies.iter().map(|(_, index)| *index).collect(),
        inside: applies
            .iter()
            .filter(|(at, _)| (numbered..built).contains(at))
            .count(),
        waited: (waited(false), waited(true)),
        misplaced,
        hold: installed.map_or(Duration::ZERO, |installed| {
            trace[built].at.duration_since(installed.decided)
        }),
    }
}

/// [`met`] at every point of the install. On the correct node each run must end as the leader
/// stands, with each entry applied once and none inside the switch, and the trace says of each
/// wait whose it was and when.
fn everywhere(
    range: &Range,
    log: fn(Index) -> Command,
    left: Left,
    (variants, ranges): (NodeVariants, RangeVariants),
) -> Seen {
    let alone = met(range, log, left, LATE, CORRECT);
    assert_eq!(alone.end, End::AsTheLeader, "{left:?} after the install");
    assert!(
        !alone.hold.is_zero() && alone.hold < LATE,
        "an install that meets no job takes {:?}",
        alone.hold
    );
    let mut seen = Seen::default();
    let points = (0..).map(|point| STEP * point);
    for after in points.take_while(|after| *after <= alone.hold + STEP * 4) {
        let met = met(range, log, left, after, (variants, ranges));
        if judged(variants, ranges) {
            let run = format!("{left:?} given {after:?} after the hold: {:?}", met.applied);
            assert_eq!(met.end, End::AsTheLeader, "{run}");
            assert!(
                met.applied.is_sorted_by(|one, next| one < next),
                "{run}: each entry is applied once"
            );
            assert_eq!(met.inside, 0, "{run}: none inside the switch");
            assert_eq!(
                met.misplaced,
                [],
                "{run}: the trace says who waited, and when"
            );
        }
        *seen.ends.entry(met.end).or_default() += 1;
        seen.inside += usize::from(met.inside > 0);
        seen.waited.0 += usize::from(met.waited.0 > 0);
        seen.waited.1 += usize::from(met.waited.1 > 0);
    }
    println!(
        "{left:?} of range {}, {variants}, {ranges}, an install of {:?}: {seen:?}",
        range.id.get(),
        alone.hold
    );
    seen
}

/// The pair, for a job that meets an install of its range: on the correct node every run ends as
/// the leader stands ([`everywhere`]), and the points reach a job that waits for the switch and a
/// switch that waits for the job. Under `JobsRunInsideTheSwitch` the runs end in each of `harms`,
/// and in nothing else but the leader's state.
fn pair(range: &Range, log: fn(Index) -> Command, left: Left, harms: &[End]) {
    pair_of(RangeVariants::correct(), range, log, left, harms);
}

/// [`pair`] on nodes whose range layer is `ranges`.
fn pair_of(
    ranges: RangeVariants,
    range: &Range,
    log: fn(Index) -> Command,
    left: Left,
    harms: &[End],
) {
    let correct = everywhere(range, log, left, (NodeVariants::correct(), ranges));
    assert!(
        correct.waited.0 > 0 && correct.waited.1 > 0,
        "{left:?}: the points reach both waits: {correct:?}"
    );
    let inside = everywhere(range, log, left, (INSIDE, ranges));
    let ends: Vec<End> = inside.ends.keys().copied().collect();
    let expected: Vec<End> = [End::AsTheLeader].iter().chain(harms).copied().collect();
    assert_eq!(ends, expected, "{left:?} under the variant: {inside:?}");
}

/// The range of the user's keys.
fn user_range() -> Range {
    Range {
        id: X,
        start: Bytes::from_static(b"k0"),
        end: Bytes::from_static(b"k9"),
    }
}

/// A user range's log. 8 and 9, which the replaced core left, write to the keys that the
/// snapshot's last two entries write again, and nothing after the snapshot touches those.
fn user_log(index: Index) -> Command {
    let key = |name: &'static str| Bytes::from_static(name.as_bytes());
    let put = |name| Command::Put {
        key: key(name),
        value: Bytes::from(index.to_string()),
    };
    match index {
        9 => Command::Delete { key: key("k1") },
        12 => Command::Delete { key: key("k3") },
        1 | 10 => put("k1"),
        2 | 8 | 11 => put("k2"),
        3 => put("k3"),
        _ => put("k4"),
    }
}

/// Entries that the replaced core had committed below the snapshot, at its last entry, and past
/// it. Those that the install covers are skipped once it has switched, and the one past it is
/// applied once, on top of it.
///
/// Under the variant what is written between the numbering and the switch lies on top of the
/// snapshot. A core that had not committed as far as the snapshot leaves it there: a delete takes
/// a key that the snapshot has again, and a write puts an older value over the snapshot's (route
/// 1 of #225, seed 2047 of the node sweep under `SharedSnapshotDir`). One that had commits the
/// same writes as the snapshot has. In both cases an entry that asked for the applied index
/// before the install moved it, and reaches the store after that, is refused, and the range
/// applies nothing more (route 3).
#[test]
fn an_entry_that_meets_an_install_of_its_range_comes_before_the_switch_or_after_it() {
    let harms: [(Index, &[End]); 3] = [
        (9, &[End::Otherwise, End::Failed]),
        (SNAPSHOT, &[End::Failed]),
        (12, &[End::Failed]),
    ];
    for (through, harms) in harms {
        pair(&user_range(), user_log, Left::Through(through), harms);
    }
}

/// A refill on range 0 that meets range 0's install. Under the variant the counter goes back
/// behind what the snapshot had granted, so the node's next refills grant ids that others hold
/// (route 1 of #225).
#[test]
fn a_refill_that_meets_an_install_of_range_0_does_not_take_the_id_counter_back() {
    let refill = |index| Command::Refill {
        node: index % 3 + 1,
        run: index,
    };
    pair(
        &Range::root(),
        refill,
        Left::Through(9),
        &[End::Otherwise, End::Failed],
    );
}

/// The record that a `MetaUpdate` tells of `range` from `start` to `end`, live on the three nodes.
fn told(range: u64, start: &[u8], end: &[u8], generation: u64) -> Bytes {
    let descriptor = RangeDescriptor {
        range: RangeId(range),
        start: user_key(start),
        end: user_key(end),
        generation,
        voters: servers(&[1, 2, 3]),
        state: RangeState::Live,
        since: 0,
    };
    descriptor.encode()
}

/// An update of the meta range that meets its install. Under the variant a range's record goes
/// back to a generation before the snapshot's (route 1 of #225). An apply that reads the records
/// before it writes, as each did before D-282, also fails where the install comes between the two.
#[test]
fn a_meta_update_that_meets_an_install_of_range_1_does_not_take_a_record_back() {
    // One range's descriptor to the snapshot, and another's past it.
    let update = |index| Command::MetaUpdate {
        descriptors: vec![if index > SNAPSHOT {
            told(6, b"k5", b"k9", index)
        } else {
            told(5, b"k0", b"k5", index)
        }],
    };
    let (meta, left) = (Range::meta(), Left::Through(9));
    pair(&meta, update, left, &[End::Otherwise]);
    let before = RangeVariants::of(&[RangeVariant::MetaReadAtEachApply]);
    pair_of(before, &meta, update, left, &[End::Otherwise, End::Failed]);
}

/// An update of the meta range that comes after an install, which brought the split of the range
/// that the update tells of. The records that the `apply` task kept from before the install name
/// that range with both halves. A node that goes on with them cuts the old record at the split,
/// and writes the rest of it over the right half's.
// D-282
#[test]
fn a_meta_update_after_an_install_of_range_1_is_computed_from_the_installed_records() {
    // Range 5 is split by the first entry that the node had not applied when its core was held.
    let update = |index| Command::MetaUpdate {
        descriptors: match index {
            ..=HELD => vec![told(5, b"k0", b"k9", index)],
            _ if index == HELD + 1 => {
                vec![told(5, b"k0", b"k5", index), told(6, b"k5", b"k9", index)]
            }
            _ => vec![told(5, b"k0", b"k5", index)],
        },
    };
    let (meta, left) = (Range::meta(), Left::Through(9));
    everywhere(&meta, update, left, CORRECT);
    let outlive = RangeVariants::of(&[RangeVariant::MetaRecordsOutliveInstall]);
    let seen = everywhere(&meta, update, left, (NodeVariants::correct(), outlive));
    let ends: Vec<End> = seen.ends.keys().copied().collect();
    assert_eq!(ends, [End::AsTheLeader, End::Otherwise], "{seen:?}");
}

/// A take, and a follower's compaction record, that meet an install of their range. On the
/// correct node each is of what was installed, or the install replaces it. Under the variant one
/// that lands inside the switch writes a record at 7 over the install's at 11. The log goes on at
/// 12, so the range's store does not open after a crash (route 1 of #225).
#[test]
fn a_take_or_a_record_that_meets_an_install_is_of_what_was_installed() {
    for left in [Left::Take, Left::Record] {
        pair(&user_range(), user_log, left, &[End::Unopened]);
    }
}

/// A compaction record right behind entries, where an install of their range meets them. The
/// record is written at the last of the entries, once the switch's replica is in place. Through 12
/// that is past the snapshot, so that replica compacts past what it knows to be applied, and its
/// watermark goes with the compaction (D-126). It would name entry 12 in its next apply otherwise,
/// which it no longer holds.
#[test]
fn a_record_behind_an_entry_past_the_snapshot_takes_the_watermark_along() {
    for through in [SNAPSHOT, 12] {
        let left = Left::RecordBehind(through);
        let seen = everywhere(&user_range(), user_log, left, CORRECT);
        assert!(seen.waited.0 > 0 && seen.waited.1 > 0, "{seen:?}");
    }
}

/// What a collection that met a job came to.
struct Collected {
    /// The keys of X that the engine holds at the end, or `None` where the collection was given
    /// up and the replica stays.
    keys: Option<usize>,
    /// How long the collection took.
    took: Duration,
    /// Whether the job waited for it.
    waited: bool,
}

/// Server 1 collects its replica of X, and `work` reaches the `apply` task `after` the collection
/// was asked for. With `another`, the host has another store of X from when the collected one has
/// gone, as it has once a new replica of X is made there.
fn collecting(
    work: ApplyWork,
    after: Duration,
    variants: NodeVariants,
    another: bool,
) -> Collected {
    let mut sim = Sim::new(slow_disk());
    let node = sim.add_node();
    let (keys, took) = ran(&mut sim, node, move |env| async move {
        let held = described(1, &[1, 2, 3]);
        let local = Queue::new();
        let (mut host, mut applier) = server_one(&env, &held, &local).await;
        host.node = variants;
        applier.node_variants = variants;
        let proof = silent(&env, &mut host);
        let config = RaftConfig {
            range: X.get(),
            ..RaftConfig::default()
        };
        let voters = plain(&[1, 2, 3]);
        let core = Raft::restore_compacted(
            ServerId(1),
            voters.clone(),
            config,
            7,
            1,
            None,
            1,
            1,
            Some(voters),
            Vec::new(),
            false,
        );
        let store = lock(&host.stores)[&X].clone();
        let mut snapshot = snapshot_task(&env, &host, &local);
        env.clone()
            .spawn("snapshot", async move { snapshot.run().await });
        if another {
            let beside = KeyPrefix::group(X.get() + 1);
            let (other, _) = store.open_sibling(beside).await.expect("a store");
            let (env, stores) = (env.clone(), host.stores.clone());
            env.clone().spawn("another replica", async move {
                while lock(&stores).contains_key(&X) {
                    env.clock().sleep(Duration::from_micros(100)).await;
                }
                lock(&stores).insert(X, Arc::new(other));
            });
        }
        let (asked, given) = (host.jobs.clone(), Queue::new());
        let idle = Arc::new(Mutex::new(false));
        env.clone().spawn("apply", {
            let (given, idle) = (given.clone(), idle.clone());
            async move {
                apply(&given, &applier, variants, RangeVariants::correct()).await;
                *lock(&idle) = true;
            }
        });
        let took = Arc::new(Mutex::new(Duration::ZERO));
        env.clone().spawn("behind", {
            let (env, local, took) = (env.clone(), local.clone(), took.clone());
            let replicas = host.replicas.clone();
            async move {
                given.push(asked.pop().await.expect("the collection"));
                let asked_at = env.clock().now();
                let step = Duration::from_micros(100);
                env.clone().spawn("the job", {
                    let (env, given) = (env.clone(), given.clone());
                    async move {
                        env.clock().sleep(after).await;
                        given.push(ApplyJob { range: X, work });
                    }
                });
                let over = asked_at + LATE;
                while lock(&replicas).contains_key(&X) && env.clock().now() < over {
                    env.clock().sleep(step).await;
                }
                *lock(&took) = env.clock().now().duration_since(asked_at);
                env.clock().sleep_until(asked_at + after + step).await;
                given.close();
                while !*lock(&idle) {
                    env.clock().sleep(step).await;
                }
                local.close();
            }
        });
        local.push(Local::RemovalVerified(proof));
        let mut node = running(&env, host, core);
        node.raft(&Inbox::new(1024), &local)
            .await
            .expect("the raft task ends");
        let took = *lock(&took);
        let stays = lock(&node.host().stores)
            .get(&X)
            .is_some_and(|here| Arc::ptr_eq(here, &store));
        if stays {
            return (None, took);
        }
        let version = store.engine().snapshot();
        let mut keys = 0;
        for span in [store.prefix().span(), held.start..held.end] {
            let found = store
                .engine()
                .scan(&span.start[..]..&span.end[..], &version)
                .await;
            keys += found.expect("a scan").len();
        }
        (Some(keys), took)
    });
    let waited = |record: &TraceRecord| {
        matches!(
            record.event,
            TraceEvent::RaftSwitchWaited { install: false, .. }
        )
    };
    Collected {
        keys,
        took,
        waited: sim.trace().iter().any(waited),
    }
}

/// A collection's removal is a switch of the same kind. A job of the range that is in flight when
/// the collection begins keeps the range: the collection is given up, and the collector asks
/// again. One that comes at any point after that waits for the removal, finds that the node has
/// left the range, and writes nothing. So does one that finds another replica of the range there.
///
/// The node gives its `apply` task no such job: the range's core is held from before the
/// collection is asked for, and had none left. Under the variant what one writes between the
/// deletion's numbering and its switch stays on a node that has left the range.
#[test]
fn a_job_that_meets_a_collection_of_its_range_leaves_nothing_there() {
    let put = Command::Put {
        key: Bytes::from_static(b"k5"),
        value: Bytes::from_static(b"2"),
    };
    let entry = Entry {
        term: 1,
        index: 2,
        payload: Payload::Command(put.encode()),
    };
    for (name, work) in [
        ("an entry", ApplyWork::Entries(vec![entry])),
        ("a take", ApplyWork::Take),
        ("a record", ApplyWork::Record),
    ] {
        let alone = collecting(work.clone(), LATE, NodeVariants::correct(), false);
        assert_eq!(alone.keys, Some(0), "a removal that meets no job");
        for (variants, another) in [
            (NodeVariants::correct(), false),
            (INSIDE, false),
            (NodeVariants::correct(), true),
        ] {
            let points = (0..).map(|point| STEP * point);
            let runs: Vec<Collected> = points
                .take_while(|after| *after <= alone.took + STEP * 4)
                .map(|after| collecting(work.clone(), after, variants, another))
                .collect();
            let count = |of: &dyn Fn(&Collected) -> bool| runs.iter().filter(|run| of(run)).count();
            let kept = count(&|run| run.keys.is_none());
            let left = count(&|run| run.keys.is_some_and(|keys| keys > 0));
            let waited = count(&|run| run.waited);
            println!(
                "{name}, {variants}, a removal of {:?}: of {} runs {kept} kept the range, {left} \
                 left keys of it, and the job waited in {waited}{}",
                alone.took,
                runs.len(),
                if another {
                    ", with another replica there"
                } else {
                    ""
                }
            );
            let inside = variants == INSIDE;
            assert_eq!(
                (left > 0, waited > 0),
                (inside, !inside),
                "{name}, {variants}: {left} runs left keys, and the job waited in {waited}"
            );
        }
    }
}

/// A node whose install replaces the span that its `snapshot` task has copied. In [`gives_up`] that
/// is the installed span alone, so the switch leaves what stands in the rest.
const LEAVES: NodeVariants = NodeVariants::correct().with(NodeVariant::InstallReplacesCopiedSpan);

/// The range that X was split off, whose replica on the node its log brought back after a lost
/// store: with no descriptor.
const OLDER: RangeId = RangeId(9);

/// What an entry does with `k7`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Names {
    /// It writes the key.
    Puts,
    /// It reads the key.
    Gets,
    /// It is a compare-and-set whose compare fails.
    Misses,
}

/// What a run of [`gives_up`] came to.
struct GivenUp {
    /// The verdict of check 24, and what it had to judge.
    verdict: Result<(), String>,
    installs: crate::invariants::InstallCounts,
    /// How many entries that name `k7` had applied when the node read what it had installed.
    named: usize,
}

/// Server 1's install of a snapshot over `[k0, k5)` onto its replica of range X, which had
/// `[k0, k9)`. Before the engine numbers the switch, [`OLDER`] writes `k8`, or `k7` where the
/// switch leaves it. Right behind the numbering the entries `behind` apply, in turn: each is its
/// range's, and does with `k7` what it says.
fn gives_up(behind: &'static [(RangeId, Names)], variants: NodeVariants) -> GivenUp {
    let mut sim = Sim::new(slow_disk());
    let node = sim.add_node();
    ran(&mut sim, node, move |env| async move {
        let put = |index, key: &'static [u8]| Entry {
            term: TERM,
            index,
            payload: Payload::Command(
                Command::Put {
                    key: Bytes::from_static(key),
                    value: Bytes::from_static(b"late"),
                }
                .encode(),
            ),
        };
        let log = |through: Index| -> Vec<Entry> {
            let entry = |index| Entry {
                term: TERM,
                index,
                payload: Payload::Command(user_log(index).encode()),
            };
            (1..=through).map(entry).collect()
        };
        let job = |range, work| ApplyJob { range, work };

        let (whole, local) = (user_range(), Queue::new());
        let (mut host, mut applier) = replica(&env, 1, &whole, log(HELD), &local).await;
        host.node = variants;
        applier.node_variants = variants;
        let store = lock(&host.stores)[&X].clone();
        let older = KeyPrefix::group(OLDER.get());
        let (older, _) = store.open_sibling(older).await.expect("the store opens");
        lock(&applier.stores).insert(OLDER, Arc::new(older));
        applier.run(job(X, ApplyWork::Entries(log(HELD)))).await;
        let before = if variants == LEAVES { b"k7" } else { b"k8" };
        let before = job(OLDER, ApplyWork::Entries(vec![put(1, before)]));
        applier.run(before).await;

        // Server 2 leads X, whose span has narrowed there, and takes the snapshot.
        let half = Range {
            end: Bytes::from_static(b"k5"),
            ..whole
        };
        let (_, leader) = replica(&env, 2, &half, log(SNAPSHOT), &Queue::new()).await;
        leader.run(job(X, ApplyWork::Entries(log(SNAPSHOT)))).await;
        leader.run(job(X, ApplyWork::Take)).await;
        let identity = Identity {
            term: TERM,
            last_index: SNAPSHOT,
            last_term: TERM,
            take: 0,
        };
        // The task copies the span that the range has in the table.
        let had = lock(&host.descriptors)[&X].clone();
        if variants == LEAVES {
            let narrow = RangeDescriptor {
                end: half.span().end,
                ..had.clone()
            };
            lock(&host.descriptors).insert(X, narrow);
        }
        let mut snapshot = snapshot_task(&env, &host, &local);
        lock(&host.descriptors).insert(X, had);
        let staged = completed(&mut snapshot, X, identity);
        let spans = leader.checkpoint_spans(X).expect("the range has a span");
        let spans: Vec<KeyRange<&[u8]>> = spans
            .iter()
            .map(|span| &span.start[..]..&span.end[..])
            .collect();
        let leads = lock(&leader.stores)[&X].clone();
        let taken = leads.engine().checkpoint_spans(&spans, &staged).await;
        taken.expect("a checkpoint");

        let entry = |(by, names): (RangeId, Names)| {
            let key = Bytes::from_static(b"k7");
            let command = match names {
                Names::Puts => Command::Put {
                    key,
                    value: Bytes::from_static(b"late"),
                },
                Names::Gets => Command::Get { key },
                Names::Misses => Command::Cas {
                    key,
                    expect: Some(Bytes::from_static(b"never there")),
                    value: Bytes::from_static(b"never written"),
                },
            };
            let entry = Entry {
                term: TERM,
                index: if by == X { HELD + 1 } else { 2 },
                payload: Payload::Command(command.encode()),
            };
            job(by, ApplyWork::Entries(vec![entry]))
        };
        let behind: Vec<ApplyJob> = behind.iter().copied().map(entry).collect();
        let beside = async move {
            for job in behind {
                applier.run(job).await;
            }
        };
        finished_with(&mut snapshot, X, TERM, beside).await;
        env.clock().sleep(STEP).await;
    });
    // The check judges a read once its instant is over: a later record says that it is.
    sim.crash(node);
    let trace = sim.trace();
    let read = |record: &TraceRecord| matches!(record.event, TraceEvent::RaftSnapshotState { .. });
    let read = trace.iter().rposition(read).expect("the install's read");
    let names = |record: &&TraceRecord| {
        matches!(
            &record.event,
            TraceEvent::RaftApply { key: Some(key), effect: ApplyEffect::Applied, .. }
                if key[..] == *b"k7"
        )
    };
    let mut checker = crate::invariants::Checker::new(true);
    checker.extend(&trace);
    GivenUp {
        verdict: checker.verdict_of(crate::invariants::Fold::InstalledState),
        installs: crate::invariants::judged(&trace).installs,
        named: trace[..read].iter().filter(names).count(),
    }
}

/// A key that a node reads in the span that an install gave up. On the correct node a parent that
/// its log brought back after a lost store can have written it there while the switch was made:
/// the parent is held to no span, and it is another range, whose entries wait for no install of
/// this one (#248, window 2). Check 24 says so and names nothing. An entry of the range itself
/// waits there, and leaves no key.
///
/// Under the first variant that entry runs inside the switch, and check 24 names the key that it
/// left. Under the second the switch itself leaves the key. Neither is hidden by an entry of the
/// older range that names the key behind it and writes nothing: a read, or a compare-and-set whose
/// compare fails. Only a write is another range's, and it hides what the switch had left.
// D-216
#[test]
fn a_key_that_an_install_left_is_told_from_one_that_an_older_range_wrote() {
    /// Whose key is found, if there is one.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Found {
        Nothing,
        /// Another range's.
        Theirs,
        /// The install's: this many of one key are from before the switch.
        Left(usize),
    }
    use Names::{Gets, Misses, Puts};
    let correct = NodeVariants::correct();
    type Case = (&'static [(RangeId, Names)], NodeVariants, Found);
    let cases: [Case; 13] = [
        (&[(OLDER, Puts)], correct, Found::Theirs),
        (&[(X, Puts)], correct, Found::Nothing),
        (&[(X, Puts), (OLDER, Gets)], correct, Found::Nothing),
        (&[(X, Puts), (OLDER, Misses)], correct, Found::Nothing),
        (&[(OLDER, Puts)], INSIDE, Found::Theirs),
        (&[(X, Puts)], INSIDE, Found::Left(0)),
        (&[(X, Puts), (OLDER, Gets)], INSIDE, Found::Left(0)),
        (&[(X, Puts), (OLDER, Misses)], INSIDE, Found::Left(0)),
        (&[(X, Puts), (OLDER, Puts)], INSIDE, Found::Left(0)),
        (&[], LEAVES, Found::Left(1)),
        (&[(OLDER, Gets)], LEAVES, Found::Left(1)),
        (&[(OLDER, Misses)], LEAVES, Found::Left(1)),
        (&[(OLDER, Puts)], LEAVES, Found::Theirs),
    ];
    for (behind, variants, found) in cases {
        let run = gives_up(behind, variants);
        let name = format!("{behind:?} under {variants}");
        println!("{name}: {:?}; {}", run.verdict, run.installs);
        // An entry of X waits for the switch and the read behind it, unless it runs inside.
        let waits = variants == correct && behind[0].0 == X;
        let ran = if waits { 0 } else { behind.len() };
        assert_eq!(run.named, ran + usize::from(variants == LEAVES), "{name}");
        let installs = run.installs;
        assert_eq!(
            (installs.takes, installs.compared, installs.of_others),
            (1, 1, usize::from(found == Found::Theirs)),
            "{name}"
        );
        match (run.verdict, found) {
            (Ok(()), Found::Nothing | Found::Theirs) => {}
            (Err(why), Found::Left(older)) => {
                let words = format!(
                    "left 1 keys in the span that it gave up, {older} of them from before the \
                     switch, the first \"k7\""
                );
                assert!(why.ends_with(&words), "{name}: {why}");
            }
            (verdict, _) => panic!("{name}: {verdict:?}"),
        }
    }
}
