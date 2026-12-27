//! A node that crashes while an install ends its replica of R, and starts again from its disk
//! (SHARD.md §6, Q27). The other two have applied the merge and have cut L's log behind it. The first
//! was away from before the entry, holds both ranges, and gets L's snapshot when it is back.
// D-NNN

use ananke_env::{MismatchAt, RangeRemovedCause};

use super::*;

/// Cores that cut their logs behind every second entry.
fn cuts_soon() -> RaftConfig {
    RaftConfig {
        snapshot_threshold: 2,
        ..RaftConfig::default()
    }
}

/// The first node is down with both ranges on its disk, and the other two have merged them. Beside them how
/// long the trace was when all were down: what comes after it is of servers alone, and of no test's hand.
fn before_the_stream() -> (Sim, [NodeId; 3], NodeId, usize) {
    before_the_stream_with(&[], &[])
}

/// [`before_the_stream`], where L's record on the other two names the splits `open`, and the two have
/// the rules of a range that `variants` leave.
fn before_the_stream_with(
    open: &[OpenSplit],
    variants: &[RangeVariant],
) -> (Sim, [NodeId; 3], NodeId, usize) {
    let raft = cuts_soon();
    let (mut sim, nodes, beside) = before_the_entry_with(Made::ByConfiguration, &raft, false);
    let by_hand = sim.trace().len();
    for (node, id) in [(nodes[1], 2), (nodes[2], 3)] {
        if !open.is_empty() {
            on_the_disk(&mut sim, node, open.to_vec());
        }
        let with = (Made::ByConfiguration, raft.clone());
        starts_under(&mut sim, node, id, with, RangeVariants::of(variants));
    }
    sim.run_for(Duration::from_secs(5));
    for node in [nodes[1], nodes[2]] {
        let merges = trace_of(&sim, node)
            .iter()
            .filter(|one| merged(one))
            .count();
        assert_eq!(merges, 1, "the others merge");
    }
    (sim, nodes, beside, by_hand)
}

fn first_starts(sim: &mut Sim, node: NodeId) {
    starts_with(sim, node, 1, Made::ByConfiguration, cuts_soon());
}

fn ended(record: &TraceRecord) -> bool {
    let cause = RangeRemovedCause::Replaced;
    matches!(record.event, TraceEvent::RangeRemoved { range: 3, cause: why, .. } if why == cause)
}

/// L's descriptor with both spans, as a node states it.
fn whole(record: &TraceRecord) -> bool {
    match &record.event {
        TraceEvent::RangeDescriptor {
            range: 2,
            start,
            end,
            state,
            ..
        } => *start == user_key(b"k0") && *end == user_key(b"k9") && *state == RangeState::Live,
        _ => false,
    }
}

/// What a crash of the first node left on its disk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    /// Both ranges, and R's mark lets it come back.
    Before,
    /// Both ranges, with R's mark at *never*.
    Marked,
    /// L with both spans, and nothing in the trace of what became of R.
    Switched,
    /// The same, and R's end is told. L's new descriptor may be told or not.
    Told,
}

/// Crashes the first node at `moment` after its start, starts it again and says what the disk had.
/// Whatever that is, the node ends as the others are, R ends once at most behind the start, and no
/// check that reads the trace of the three finds a fault. `draws` is as for [`crash_at`].
fn cut_at(moment: Duration, draws: u32) -> Cut {
    let (mut sim, nodes, beside, by_hand) = before_the_stream();
    let node = nodes[0];
    let began = trace_of(&sim, node).len();
    first_starts(&mut sim, node);
    sim.run_for(moment);
    let told = trace_of(&sim, node)[began..].iter().any(ended);
    for _ in 0..draws {
        crashes(&mut sim, beside);
    }
    crashes(&mut sim, node);
    let from = trace_of(&sim, node).len();
    first_starts(&mut sim, node);
    sim.run_for(Duration::from_secs(5));
    let trace = trace_of(&sim, node);
    let (has_r, never) = stated(&trace[from..]);
    let cut = match (has_r, never, told) {
        (true, false, false) => Cut::Before,
        (true, true, false) => Cut::Marked,
        (false, true, false) => Cut::Switched,
        (false, true, true) => Cut::Told,
        other => panic!("{moment:?}, {draws}: {other:?}"),
    };
    let what = format!("{moment:?}, {draws}: {cut:?}");
    let ends = trace[from..].iter().filter(|record| ended(record)).count();
    assert_eq!(ends, usize::from(has_r), "R ends once: {what}");
    let last = |record: &&TraceRecord| {
        matches!(record.event, TraceEvent::RangeDescriptor { range: 2, .. })
    };
    let last = trace.iter().rev().find(last).expect("L is stated");
    assert!(whole(last), "{what}: {last:?}");
    let failed = trace
        .iter()
        .find(|record| matches!(record.event, TraceEvent::RaftServerFailed { .. }));
    assert_eq!(failed, None, "{what}");
    // The attempt was put on the three disks by hand. So R's freeze is stated here for each, as the entry
    // in R's log would have shown it.
    let trace = sim.trace();
    let servers = &trace[by_hand..];
    let mut checker = crate::invariants::Checker::new(true);
    for node in nodes {
        checker.push(&TraceRecord {
            node: Some(node),
            event: TraceEvent::RangeSubsumed {
                range: 3,
                into: 2,
                begun: 1,
                index: 1,
                generation: 1,
                voters: vec![1, 2, 3],
            },
            ..servers[0].clone()
        });
    }
    checker.extend(servers);
    let mut verdicts = checker.verdicts().into_iter();
    let fault = verdicts.find(|(_, verdict)| verdict.is_err());
    assert_eq!(fault, None, "{what}");
    cut
}

/// The first node crashes at every point from the question for R's core until L's new descriptor is
/// told.
///
/// - Up to the switch the start has both ranges, also where R's mark stands at *never* already. L's
///   leader streams again, and that install ends R.
/// - After the switch it has L alone, over both spans. Where the crash cut R's end off, or L's new
///   descriptor behind it, what the start states is all that the trace has of it, and is enough.
///
/// The trace follows the switch at once. So a crash falls between the two only while the manifest is
/// synced, and only where the draw keeps what was written, as in the test of the merge itself.
#[test]
fn a_crash_inside_an_install_that_ends_r_leaves_both_ranges_or_the_merged_one() {
    let (mut sim, nodes, _, _) = before_the_stream();
    let began = (sim.now(), trace_of(&sim, nodes[0]).len());
    first_starts(&mut sim, nodes[0]);
    sim.run_for(Duration::from_secs(5));
    let trace = trace_of(&sim, nodes[0]);
    let when = |what: &dyn Fn(&TraceRecord) -> bool| {
        let found = trace[began.1..].iter().find(|record| what(record));
        found.expect("the trace has it").at - began.0
    };
    let held = when(&|record| {
        matches!(
            record.event,
            TraceEvent::RangeCollectionHeld { range: 3, .. }
        )
    });
    let (switched, stated) = (when(&ended), when(&whole));
    assert!(held < switched && switched <= stated);
    let end = stated + Duration::from_millis(1);
    let step = (end - held) / 60;
    let mut cuts: Vec<Cut> = (0..=60)
        .map(|point| cut_at(held + step * point, 0))
        .collect();
    let syncs = (1..=10).map(|back| switched - Duration::from_micros(95) * back);
    let draws = syncs.flat_map(|moment| (0..4).map(move |draws| (moment, draws)));
    cuts.extend(draws.map(|(moment, draws)| cut_at(moment, draws)));
    let of = |cut| cuts.iter().filter(|one| **one == cut).count();
    let all = [Cut::Before, Cut::Marked, Cut::Switched, Cut::Told].map(of);
    println!("held at {held:?}, switched at {switched:?}, stated at {stated:?}: {all:?}");
    assert!(
        all.into_iter().all(|count| count >= 3),
        "each happens: {all:?}"
    );
}

/// What L's table and its descriptor have of its merges on a node, and the key that a late copy writes.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Left {
    /// The index of the last merge.
    merge: Option<Bytes>,
    /// The records of the attempts that ended, by their names.
    aborts: Vec<(Bytes, Bytes)>,
    open: Vec<OpenSplit>,
    since: u64,
    late: Option<Bytes>,
}

/// Reads L from the disk of `node`, whose server is down, and writes `open` into its record of splits
/// if one is given.
fn on_the_disk(sim: &mut Sim, node: NodeId, open: Vec<OpenSplit>) -> Left {
    let env = sim.env(node);
    let found = Arc::new(Mutex::new(None));
    env.clone().spawn("a reader", {
        let found = found.clone();
        async move {
            let config = EngineConfig::new(PathBuf::from("/n1"));
            let opened = RaftStore::open_dir(env, config, KeyPrefix::group(L.get())).await;
            let (store, _) = opened.expect("L's store opens");
            let (engine, prefix) = (store.engine(), store.prefix());
            if !open.is_empty() {
                let mut record = WriteBatch::new();
                open_splits::record_into(prefix, &open, &mut record);
                engine.write(record, true).await.expect("a write");
            }
            let span = prefix.purpose_span(PURPOSE_ABORTS);
            let now = engine.snapshot();
            let aborts = engine.scan(&span.start[..]..&span.end[..], &now).await;
            let own = engine.get(&prefix.descriptor_key()).await.expect("a read");
            let own = RangeDescriptor::decode(own.expect("L is here")).expect("a descriptor");
            let left = Left {
                merge: engine.get(&prefix.merged_key()).await.expect("a read"),
                aborts: aborts.expect("a scan"),
                open: open_splits::recorded(&store).await.expect("a list"),
                since: own.since,
                late: engine.get(&user_key(LATE)).await.expect("a read"),
            };
            *lock(&found) = Some(left);
        }
    });
    sim.run_for(Duration::from_secs(1));
    crashes(sim, node);
    lock(&found).take().expect("L is read")
}

/// A key of R's old span, which the late copies write.
const LATE: &[u8] = b"k7";

/// The node `beside` sends `command` to the servers `to`, for L as it was at `generation`.
fn asks(sim: &mut Sim, beside: NodeId, to: &'static [u64], request: (u64, u64, Command)) {
    let env = sim.env(beside);
    let (generation, seq, command) = request;
    env.clone().spawn("a request", async move {
        // The fourth node, and a port of its own for each request.
        let from = SocketAddr::new(at(4).ip(), 7100 + u16::try_from(seq).expect("a port"));
        let sock = env.net().bind(from).await.expect("a bind");
        let request = RangedRequest {
            range: L,
            generation,
            request: Request {
                client: 77,
                seq,
                command,
            },
        };
        for id in to {
            let sent = sock.send(at(*id), request.encode()).await;
            sent.expect("a send");
        }
    });
    sim.run_for(Duration::from_secs(1));
}

/// The write of a late copy.
fn late() -> Command {
    Command::Put {
        key: Bytes::from_static(LATE),
        value: Bytes::from_static(b"late"),
    }
}

/// A copy of a write that went out before the merge comes to both leaders, from the node `beside`.
/// How often the first node has refused one behind the merge by then.
fn a_late_copy_comes(sim: &mut Sim, node: NodeId, beside: NodeId, seq: u64) -> usize {
    asks(sim, beside, &[2, 3], (FIRST_GENERATION, seq, late()));
    let fenced = |record: &&TraceRecord| {
        matches!(
            record.event,
            TraceEvent::RaftApply {
                range: 2,
                effect: ApplyEffect::Fenced,
                ..
            }
        )
    };
    trace_of(sim, node).iter().filter(fenced).count()
}

/// L's generation by the last descriptor that `node` has stated.
fn on_record(sim: &Sim, node: NodeId) -> u64 {
    let trace = trace_of(sim, node);
    let mut stated = trace.iter().rev().filter_map(|record| match record.event {
        TraceEvent::RangeDescriptor {
            range: 2,
            generation,
            ..
        } => Some(generation),
        _ => None,
    });
    stated.next().expect("L is there")
}

/// Whether `record` applies an entry of L.
fn applies(record: &TraceRecord) -> bool {
    matches!(record.event, TraceEvent::RaftApply { range: 2, .. })
}

/// Four things are left of a merge in the range that took the other in: the index of the last one, by
/// which a leader sends no older snapshot; the records of the attempts that ended, R's among them; the
/// splits whose right halves have no entry of their own yet; and the generation that the fence asks. A
/// node that was away has all four from the snapshot and from nothing else, and it has them still after
/// its next start.
///
/// The fence is asked in both. The other two run without one, so a copy of a write from before the
/// merge gets into L's log. They write it, and the first node alone refuses it, by what the snapshot
/// brought. In the end the first node gets the lead, and a copy that comes to it is refused before it is an
/// entry. That goes by the descriptor in the node's memory, which its start read back.
#[test]
fn what_a_merge_leaves_comes_with_the_snapshot_and_stays_behind_a_start() {
    let open = vec![OpenSplit {
        right: RangeId(9),
        index: 1,
        term: 1,
    }];
    let (mut sim, nodes, beside, _) =
        before_the_stream_with(&open, &[RangeVariant::MergeWithoutTheFence]);
    let merge = trace_of(&sim, nodes[1]).iter().find_map(|record| {
        let TraceEvent::RangeMerged { index, .. } = record.event else {
            return None;
        };
        Some(Bytes::copy_from_slice(&index.to_be_bytes()))
    });
    let node = nodes[0];
    first_starts(&mut sim, node);
    sim.run_for(Duration::from_secs(5));
    let fed = |sim: &Sim| {
        let trace = trace_of(sim, node);
        // A start states its snapshot once more, at the index that it has.
        let installs = trace.iter().filter_map(|record| match record.event {
            TraceEvent::RaftSnapshot {
                range: 2,
                taken: false,
                last_index,
                ..
            } => Some(last_index),
            _ => None,
        });
        let installs: BTreeSet<Index> = installs.collect();
        let merges = trace.iter().filter(|record| merged(record)).count();
        (installs.len(), merges)
    };
    assert_eq!(fed(&sim), (1, 0), "by a snapshot alone");
    let refused = a_late_copy_comes(&mut sim, node, beside, 1);
    assert_eq!(refused, 1, "after the install");
    let before = fed(&sim);
    crashes(&mut sim, node);
    let installed = on_the_disk(&mut sim, node, Vec::new());

    // The others cut their logs no more, so that no snapshot follows the start.
    for (other, id) in [(nodes[1], 2), (nodes[2], 3)] {
        crashes(&mut sim, other);
        let with = (Made::ByConfiguration, RaftConfig::default());
        let without = RangeVariants::of(&[RangeVariant::MergeWithoutTheFence]);
        starts_under(&mut sim, other, id, with, without);
    }
    first_starts(&mut sim, node);
    sim.run_for(Duration::from_secs(5));
    let refused = a_late_copy_comes(&mut sim, node, beside, 2);
    assert_eq!(refused, 2, "after the start");
    let generation = on_record(&sim, node);
    asks(
        &mut sim,
        beside,
        &[2, 3],
        (generation, 3, Command::Transfer { to: 1 }),
    );
    let applied = |sim: &Sim| {
        trace_of(sim, node)
            .iter()
            .filter(|one| applies(one))
            .count()
    };
    let entries = applied(&sim);
    asks(&mut sim, beside, &[1], (FIRST_GENERATION, 4, late()));
    let trace = trace_of(&sim, node);
    let turned_away = trace.iter().filter(|record| {
        matches!(
            record.event,
            TraceEvent::RangeMismatchSent {
                range: 2,
                client: 77,
                seq: 4,
                at: MismatchAt::Receipt,
                ..
            }
        )
    });
    assert_eq!(turned_away.count(), 1, "as the leader after the start");
    assert_eq!(applied(&sim), entries, "and no entry of L comes of it");
    assert_eq!(fed(&sim), before, "no snapshot behind the start");
    crashes(&mut sim, node);
    let started = on_the_disk(&mut sim, node, Vec::new());
    crashes(&mut sim, nodes[1]);
    let leaders = on_the_disk(&mut sim, nodes[1], Vec::new());

    let late = Some(Bytes::from_static(b"late"));
    assert_eq!(
        leaders.late, late,
        "the copy gets into a node without the fence"
    );
    let expected = Left {
        late: None,
        ..leaders
    };
    assert_eq!(installed, expected, "after the install");
    assert_eq!(started, expected, "after the start");
    assert_eq!((expected.merge, expected.open), (merge, open));
    assert_eq!(expected.aborts.len(), 1, "R's record");
    assert!(expected.since > FIRST_GENERATION);
}
