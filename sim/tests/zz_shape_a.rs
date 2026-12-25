//! Temporary, never committed: which seeds carry the whole shape of D-103's test.
use std::collections::{BTreeMap, BTreeSet};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use ananke_env::sim::TraceRecord;
use ananke_env::{DropReason, MessageId, TraceEvent};
use ananke_raft::core::{Variant, Variants};
use ananke_sim::lin::History;
use ananke_sim::membership::{Report, run_on};
use ananke_sim::raft::{Cluster, OP_TIMEOUT, WRITE_TIMEOUT, server_of};
use ananke_sim::sweep;

fn verdict(report: &mut Report, records: Vec<TraceRecord>) -> Option<String> {
    report.records = records;
    report.history = History::from_trace(&report.records);
    report.check().err()
}

fn whole(shape_seed: u64, variants: Variants) {
    let mut report = run_on(Cluster::Node, shape_seed, variants);
    assert!(report.uniform(), "seed {shape_seed} is uniformly scheduled");
    let ran = report.records.clone();
    let heal = report.last_heal;
    let key_range = Cluster::Node.key_range();
    let answer = |client: u64, seq: u64| {
        ran.iter().position(|record| {
            matches!(
                record.event,
                TraceEvent::ClientReturn { client: c, seq: s, .. } if c == client && s == seq
            )
        })
    };
    // For each range, the index of its first write asked after the heal and the reads
    // asked of it before that, as (client, seq): the shape is a range with at least one
    // such read, each answered in the run. The latest such cut is taken.
    let (range, cut, reads) = report
        .ranges()
        .into_iter()
        .filter_map(|range| {
            let mut reads = Vec::new();
            for (i, record) in ran.iter().enumerate() {
                if let TraceEvent::ClientInvoke { client, seq, op } = &record.event
                    && record.at >= heal
                    && key_range(op.key()) == range
                {
                    if op.is_write() {
                        let answered = reads.iter().all(|&(c, s)| answer(c, s).is_some());
                        return (!reads.is_empty() && answered).then_some((range, i, reads));
                    }
                    reads.push((*client, *seq));
                }
            }
            None
        })
        .max_by_key(|&(_, cut, _)| cut)
        .unwrap_or_else(|| {
            panic!(
                "some range of seed {shape_seed} was asked reads after the heal, each \
                     answered, before its first write: if the schedule has moved off it, build \
                     the shape on another seed"
            )
        });
    let wedged = Some(format!(
        "seed {shape_seed}: liveness: no client write of range {range} completed after the \
             last heal at {heal:?}"
    ));
    let is_answer = |record: &TraceRecord| {
        matches!(
            record.event,
            TraceEvent::ClientReturn { client, seq, .. } if reads.contains(&(client, seq))
        )
    };
    let is_read = |record: &TraceRecord| {
        matches!(
            record.event,
            TraceEvent::ClientInvoke { client, seq, .. } if reads.contains(&(client, seq))
        )
    };
    // The messages that carried an operation's requests: the one sent right after each of
    // its `ClientSend` records.
    let requests = |of: &[(u64, u64)]| {
        let mut ids: BTreeSet<MessageId> = BTreeSet::new();
        let mut sending = false;
        for record in &ran {
            match &record.event {
                TraceEvent::ClientSend {
                    client, invoked, ..
                } => sending = of.contains(&(*client, *invoked)),
                TraceEvent::MessageSent { id, .. } if std::mem::take(&mut sending) => {
                    ids.insert(*id);
                }
                _ => {}
            }
        }
        ids
    };
    let delivers = |record: &TraceRecord, ids: &BTreeSet<MessageId>| matches!(&record.event, TraceEvent::MessageDelivered { id, .. } if ids.contains(id));
    // Nothing happens until a client that waits for `wait` has given up what it asked for:
    // `WRITE_TIMEOUT` for a write, and `OP_TIMEOUT`, which is longer, for a read.
    let stands_still = |mut records: Vec<TraceRecord>, wait: Duration| {
        let last = records.last().expect("a run has records").at;
        let at = last + wait + Duration::from_nanos(1);
        records.push(TraceRecord {
            at,
            decided: at,
            node: None,
            event: TraceEvent::TimeAdvanced { to: at },
        });
        records
    };

    // Seed 1969's shape: asked reads and no write after the heal, every read answered.
    let mut shape = ran[..cut].to_vec();
    shape.extend(
        ran[cut..]
            .iter()
            .filter(|record| is_answer(record))
            .cloned(),
    );
    assert_eq!(
        verdict(&mut report, shape),
        None,
        "range {range}'s shape passes"
    );
    assert!(!report.write_asked_after_heal_of(range));
    assert!(!report.write_heard_after_heal_of(range));
    assert_eq!(report.time_to_write_after_heal_of(range), None);
    assert_eq!(
        report.operations_after_heal_of(range),
        (reads.len(), reads.len()),
        "range {range} answered every read it was asked after the heal"
    );

    // The same reads, each heard by a server and unanswered.
    let carried = requests(&reads);
    let mut unanswered: Vec<TraceRecord> = ran[..cut]
        .iter()
        .filter(|record| !is_answer(record))
        .cloned()
        .collect();
    unanswered.extend(
        ran[cut..]
            .iter()
            .filter(|record| delivers(record, &carried))
            .cloned(),
    );
    let unanswered = stands_still(unanswered, OP_TIMEOUT);
    assert_eq!(
        verdict(&mut report, unanswered.clone()),
        Some(format!(
            "seed {shape_seed}: liveness: range {range} completed no operation after the last \
                 heal at {heal:?}, of {} that a server heard, none of them a write",
            reads.len()
        )),
        "a range asked after the heal and answering nothing"
    );

    // Nothing asked of the range at all.
    let unasked: Vec<TraceRecord> = unanswered
        .into_iter()
        .filter(|record| !is_read(record))
        .collect();
    assert_eq!(verdict(&mut report, unasked), None, "a range asked nothing");
    assert_eq!(report.operations_after_heal_of(range), (0, 0));

    // The range's first write after the heal asked and lost on the way (D-222).
    let write = match &ran[cut].event {
        TraceEvent::ClientInvoke { client, seq, .. } => (*client, *seq),
        other => panic!("the cut is before the write's own record, not {other:?}"),
    };
    let carried = requests(&[write]);
    let mut lost = ran[..=cut].to_vec();
    lost.extend(
        ran[cut..]
            .iter()
            .filter(|record| match &record.event {
                TraceEvent::ClientSend {
                    client, invoked, ..
                } => (*client, *invoked) == write,
                TraceEvent::MessageSent { id, .. } => carried.contains(id),
                _ => false,
            })
            .cloned(),
    );
    assert_eq!(
        verdict(&mut report, stands_still(lost.clone(), WRITE_TIMEOUT)),
        None,
        "asked, and no server heard it"
    );
    assert!(report.write_asked_after_heal_of(range));
    assert!(!report.write_heard_after_heal_of(range));

    // The same write heard by a server: no evidence while its client waits for it.
    let mut heard = lost.clone();
    heard.extend(
        ran[cut..]
            .iter()
            .find(|record| delivers(record, &carried))
            .cloned(),
    );
    assert_eq!(
        verdict(&mut report, heard.clone()),
        None,
        "heard, and its client still waits"
    );
    assert!(!report.write_heard_after_heal_of(range));

    // Its client has given it up, and nothing was proposed of it.
    assert_eq!(
        verdict(&mut report, stands_still(heard, WRITE_TIMEOUT)),
        wedged,
        "heard, never proposed"
    );
    assert!(report.write_heard_after_heal_of(range));

    let writes_in_the_history = |report: &Report| {
        report
            .history
            .ops
            .iter()
            .filter(|op| op.op.is_write() && op.call >= heal && key_range(op.op.key()) == range)
            .count()
    };
    assert_eq!(
        writes_in_the_history(&report),
        0,
        "the history leaves out the write no leader proposed, which is why the clause \
             reads the clients' own records"
    );

    // The same write dropped, for each reason there is. Only one is the servers' doing: that
    // no server is at the address.
    let sent = lost.last().expect("the write was sent").clone();
    let TraceEvent::MessageSent { id, from, to, .. } = sent.event else {
        panic!("the last record of the write is its message, not {sent:?}");
    };
    let gone = format!(
        "seed {shape_seed}: server {} is gone: at {:?}, after the last heal at {heal:?}, a message \
             found no socket at its address, and this scenario stops no server",
        server_of(to).expect("the write went to a server"),
        sent.at
    );
    for (reason, expected) in [
        (DropReason::Unreachable, Some(gone)),
        (DropReason::Injected, None),
        (DropReason::Partitioned, None),
        (DropReason::Oversized, None),
        (DropReason::QueueFull, None),
    ] {
        let mut dropped = lost.clone();
        let event = TraceEvent::MessageDropped {
            id,
            from,
            to,
            reason,
        };
        dropped.push(TraceRecord { event, ..sent });
        assert_eq!(
            verdict(&mut report, stands_still(dropped, WRITE_TIMEOUT)),
            expected,
            "asked, and dropped as {reason:?}"
        );
    }

    // A write of the range asked after the heal and proposed by its leader, cut before
    // it applied: the range's first proposal of a client write after the heal. A
    // proposal names the send's number, which the send maps to its operation's.
    let mut writes: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut sends: BTreeMap<(u64, u64), u64> = BTreeMap::new();
    let proposed = ran
        .iter()
        .enumerate()
        .find_map(|(i, record)| match &record.event {
            TraceEvent::ClientInvoke { client, seq, op }
                if record.at >= heal && op.is_write() && key_range(op.key()) == range =>
            {
                writes.insert((*client, *seq));
                None
            }
            TraceEvent::ClientSend {
                client,
                seq,
                invoked,
                ..
            } => {
                sends.insert((*client, *seq), *invoked);
                None
            }
            TraceEvent::RaftProposed {
                range: of,
                client,
                seq,
                ..
            } if *of == range => {
                let invoked = sends.get(&(*client, *seq)).copied().unwrap_or(*seq);
                writes.contains(&(*client, invoked)).then_some(i)
            }
            _ => None,
        })
        .expect("the range's leader proposed a write of it after the heal");
    assert_eq!(
        verdict(
            &mut report,
            stands_still(ran[..=proposed].to_vec(), WRITE_TIMEOUT)
        ),
        wedged,
        "asked, proposed, never applied"
    );
    assert!(
        writes_in_the_history(&report) > 0,
        "the proposed write is in the history, pending"
    );
}

#[test]
fn a_shape() {
    std::panic::set_hook(Box::new(|_| {}));
    for (arm, variants) in [
        ("now", Variants::default()),
        (
            "before",
            Variants::from(Variant::ConfirmedReadWaitsForSuccess),
        ),
    ] {
        for from in [1969u64, 0] {
            let runs = sweep(1000, |i| {
                let seed = from + i;
                let run = catch_unwind(AssertUnwindSafe(|| whole(seed, variants)));
                (
                    seed,
                    run.err().map(|why| {
                        why.downcast_ref::<String>()
                            .cloned()
                            .or_else(|| why.downcast_ref::<&str>().map(|s| (*s).to_owned()))
                            .unwrap_or_default()
                    }),
                )
            });
            let have: Vec<u64> = runs
                .iter()
                .filter(|(_, why)| why.is_none())
                .map(|(seed, _)| *seed)
                .collect();
            println!(
                "W {arm} from {from}: {} of 1000 carry the whole shape: {have:?}",
                have.len()
            );
            let mut kinds: BTreeMap<String, Vec<u64>> = BTreeMap::new();
            for (seed, why) in &runs {
                if let Some(why) = why {
                    let kind: String = why
                        .chars()
                        .filter(|c| !c.is_ascii_digit())
                        .take(110)
                        .collect();
                    kinds
                        .entry(kind.replace('\n', " "))
                        .or_default()
                        .push(*seed);
                }
            }
            for (kind, seeds) in &kinds {
                println!(
                    "X {arm} from {from}: {} x {kind} | first {:?}",
                    seeds.len(),
                    &seeds[..seeds.len().min(5)]
                );
            }
            for (seed, why) in runs.iter().take(12) {
                if let Some(why) = why {
                    println!(
                        "Y {arm} seed {seed}: {}",
                        why.replace('\n', " ").chars().take(400).collect::<String>()
                    );
                }
            }
        }
    }
}
