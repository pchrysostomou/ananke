//! More reads than the clients have in flight wait on a server only for a while, and each gets its answer.
//!
//! A run allows its servers the reads of its bursts beside those of the clients
//! ([`Schedule::reads_outstanding`]). So that number names a server that leaves reads behind, or keeps reads that
//! it can never confirm, later than the clients' number would, or not at all. This check keeps what the clients'
//! number says of such a server:
//!
//! - only the leader of a range holds more reads of it. Any other server refuses a read as it comes;
//! - and the leader answers as many as wait, all of them together, once it can confirm them. A read that was
//!   left behind gets no answer.
//!
//! What a leader keeps ends with its office, with the replica and with the server, and the client hears of
//! another leader or nothing. So a leader that holds too many is not named if its office ends before they are
//! due. The number alone named it. And a replica traces how many wait only where that is the most it has had, so
//! what waits later is seen only where it is more than that.
//!
//! No record says which read an answer is for. So an answer to a read that came later stands in for one that is
//! owed. And the question of a node that asks whether it is out of the range counts twice where a change of voters
//! takes it back and the leader then gives up the reads that it can no longer confirm. That hides little: within
//! [`TOGETHER`] a range gave 16 answers at the most on the median of the runs that the two times below were measured
//! on, and more than 38 on one of the thousand.
//!
//! Three kinds of read can make this ask for an answer too many. Two of them get an answer that has no record at
//! all: the question on a merge, and the confirmed read whose range stands still when its turn comes, which is
//! refused. The third comes to a leader that can confirm no read, and is refused at once. The server has counted it
//! by then, and the record of that refusal is not counted here. On those runs nothing was named, although the same
//! was asked wherever more than 2 reads waited.
// D-289

use std::collections::VecDeque;

use ananke_env::CollectionRefusal;

use super::*;

/// The answers to the reads that waited come within this time of each other. Both times here are twice the longest
/// on the right runs of seeds 0 to 999. More than 5 reads waited there and were answered 553 times, at most 95 ms
/// apart and at most 812 ms after the sixth read. The 42 of seed 8180 took 16 ms and 214 ms.
const TOGETHER: Duration = Duration::from_millis(200);
/// And within this time of the first read above the clients' number. A fault of a schedule keeps a follower away
/// for 1.15 s at the most ([`Fault::length`]).
const AFTER: Duration = Duration::from_millis(1700);

/// The reads of one range that wait on its leader, more than the clients can have in flight with it.
struct Waiting {
    /// When there were more for the first time.
    since: Instant,
    /// The most there have been.
    reads: u64,
    /// What was answered from then on, in the last [`TOGETHER`]: when, and how many reads.
    answers: VecDeque<(Instant, u64)>,
}

/// More than `clients` reads of one range wait only on its leader, and are answered.
///
/// # Errors
///
/// The server and the range of the first reads that are not.
pub(super) fn are_answered(records: &[TraceRecord], clients: usize) -> Result<(), String> {
    let mut leads: BTreeSet<(u64, u64)> = BTreeSet::new();
    let mut waiting: BTreeMap<(u64, u64), Waiting> = BTreeMap::new();
    let left = |(server, range): (u64, u64), one: &Waiting| {
        format!(
            "{} reads of range {range} wait on server {server}, over the {clients} that its clients can have in \
             flight with it, and from {:?} on it has not answered as many together within {AFTER:?}",
            one.reads, one.since
        )
    };
    for record in records {
        let late = waiting
            .iter()
            .find(|(_, one)| record.at > one.since + AFTER);
        if let Some((replica, one)) = late {
            return Err(left(*replica, one));
        }
        let node = record.node.map_or(0, |node| u64::from(node.get()));
        let (replica, answered) = match &record.event {
            TraceEvent::RaftReadsOutstanding {
                server,
                range,
                outstanding: reads,
            } => {
                if usize::try_from(*reads).expect("small") <= clients {
                    continue;
                }
                if !leads.contains(&(*server, *range)) {
                    return Err(format!(
                        "server {server} does not lead range {range} and holds {reads} reads of it at {:?}, over the \
                         {clients} that its clients can have in flight with it",
                        record.at
                    ));
                }
                let one = waiting.entry((*server, *range)).or_insert(Waiting {
                    since: record.at,
                    reads: 0,
                    answers: VecDeque::new(),
                });
                one.reads = *reads;
                one.answers.clear();
                continue;
            }
            TraceEvent::RaftRead { server, range, .. }
            | TraceEvent::RangeDescriptorRead { server, range, .. }
            | TraceEvent::RangeCollectionAnswered { server, range, .. }
            | TraceEvent::RangeCollectionRefused {
                server,
                range,
                cause: CollectionRefusal::Voided,
                ..
            } => ((*server, *range), 1),
            TraceEvent::RangeMismatchSent {
                range,
                at: MismatchAt::Read,
                ..
            } => ((node, *range), 1),
            TraceEvent::RaftReadsConfirmable {
                server,
                range,
                dropped,
                ..
            } => ((*server, *range), *dropped),
            TraceEvent::RaftTerm {
                server,
                range,
                role,
                ..
            } => {
                let replica = (*server, *range);
                if *role == "leader" {
                    leads.insert(replica);
                } else {
                    leads.remove(&replica);
                    waiting.remove(&replica);
                }
                continue;
            }
            TraceEvent::RangeRemoved { range, .. }
            | TraceEvent::RangeUnheldAnswered { range, .. } => {
                leads.remove(&(node, *range));
                waiting.remove(&(node, *range));
                continue;
            }
            TraceEvent::NodeCrashed { node } => {
                let stays = |server: u64| server != u64::from(node.get());
                leads.retain(|(server, _)| stays(*server));
                waiting.retain(|(server, _), _| stays(*server));
                continue;
            }
            _ => continue,
        };
        let Some(one) = waiting.get_mut(&replica) else {
            continue;
        };
        one.answers.push_back((record.at, answered));
        one.answers.retain(|(at, _)| record.at <= *at + TOGETHER);
        if one.answers.iter().map(|(_, reads)| reads).sum::<u64>() >= one.reads {
            waiting.remove(&replica);
        }
    }
    let end = waiting.first_key_value();
    end.map_or(Ok(()), |(replica, one)| Err(left(*replica, one)))
}

#[cfg(test)]
mod tests {
    use ananke_env::RangeRemovedCause;

    use super::*;

    const CLIENTS: usize = 38;
    const SERVER: u64 = 2;
    const RANGE: u64 = 7;

    fn record(ms: u64, node: u64, event: TraceEvent) -> TraceRecord {
        let at = Instant::from_nanos(ms * 1_000_000);
        TraceRecord {
            at,
            decided: at,
            node: Some(NodeId::new(u32::try_from(node).unwrap())),
            event,
        }
    }

    fn term(range: u64, role: &'static str) -> TraceEvent {
        TraceEvent::RaftTerm {
            server: SERVER,
            range,
            term: 1,
            role,
            received: None,
        }
    }

    fn wait(ms: u64, outstanding: u64) -> TraceRecord {
        let (server, range) = (SERVER, RANGE);
        let event = TraceEvent::RaftReadsOutstanding {
            server,
            range,
            outstanding,
        };
        record(ms, SERVER, event)
    }

    fn value(ms: u64, server: u64, range: u64) -> TraceRecord {
        let event = TraceEvent::RaftRead {
            server,
            range,
            index: 1,
            lease: false,
            key: Bytes::from_static(b"k"),
            applied: 1,
        };
        record(ms, server, event)
    }

    /// The word to a node that asks whether it is out of the range.
    fn refused(ms: u64, cause: CollectionRefusal) -> TraceRecord {
        let event = TraceEvent::RangeCollectionRefused {
            server: SERVER,
            range: RANGE,
            asker: 4,
            cause,
        };
        record(ms, SERVER, event)
    }

    /// The range's descriptor, for an operator or, with `to_node`, for a node that asks whether it is out of the
    /// range.
    fn descriptor(ms: u64, to_node: bool) -> TraceRecord {
        let (server, range, index, lease, applied) = (SERVER, RANGE, 1, false, 1);
        let (generation, voters) = (Some(1), vec![1, 2, 3]);
        let event = if to_node {
            TraceEvent::RangeCollectionAnswered {
                server,
                range,
                asker: 4,
                seq: 1,
                index,
                lease,
                applied,
                generation,
                voters,
            }
        } else {
            TraceEvent::RangeDescriptorRead {
                server,
                range,
                index,
                lease,
                applied,
                generation,
                voters,
            }
        };
        record(ms, SERVER, event)
    }

    fn moved(ms: u64, at: MismatchAt) -> TraceRecord {
        let event = TraceEvent::RangeMismatchSent {
            range: RANGE,
            client: 1,
            seq: 1,
            at,
            descriptors: Vec::new(),
        };
        record(ms, SERVER, event)
    }

    /// `count` values from `ms` on, one every `every` ms.
    fn values(ms: u64, count: u64, every: u64) -> Vec<TraceRecord> {
        (0..count)
            .map(|nth| value(ms + nth * every, SERVER, RANGE))
            .collect()
    }

    /// The range's leader has 40 reads that wait at 100 ms, and then comes `more`, with a last record at 5 s.
    fn judged(more: Vec<TraceRecord>) -> Result<(), String> {
        let mut records = vec![record(50, SERVER, term(RANGE, "leader")), wait(100, 40)];
        records.extend(more);
        records.push(value(5000, 9, 9));
        are_answered(&records, CLIENTS)
    }

    /// Reads above the clients' number pass where as many answers come together and in time: a value, the
    /// range's descriptor, the word that the key has gone to another range, that a change of voters has come
    /// between, or that nobody can confirm them any more.
    #[test]
    fn reads_above_the_clients_number_pass_where_each_is_answered() {
        assert_eq!(judged(values(900, 40, 1)), Ok(()));
        let why = judged(values(900, 39, 1)).unwrap_err();
        assert!(
            why.starts_with("40 reads of range 7 wait on server 2, over the 38"),
            "{why}"
        );
        let mut mixed = values(900, 36, 1);
        mixed.push(moved(940, MismatchAt::Read));
        mixed.push(refused(941, CollectionRefusal::Voided));
        mixed.push(descriptor(942, false));
        mixed.push(descriptor(943, true));
        assert_eq!(judged(mixed), Ok(()));
        let mut given_up = values(900, 15, 1);
        let dropped = TraceEvent::RaftReadsConfirmable {
            server: SERVER,
            range: RANGE,
            term: 1,
            confirmable: false,
            follower: 1,
            dropped: 25,
        };
        given_up.push(record(920, SERVER, dropped));
        assert_eq!(judged(given_up), Ok(()));
        // 195 ms from the first to the last, and 234: so answers a server that always has more to do.
        assert_eq!(judged(values(900, 40, 5)), Ok(()));
        assert!(judged(values(900, 40, 6)).is_err());
        // The last of them comes 1,700 ms after the reads, and 1,701.
        assert_eq!(judged(values(1761, 40, 1)), Ok(()));
        assert!(judged(values(1762, 40, 1)).is_err());
        // Nothing is asked at the clients' own number, not even who leads.
        assert_eq!(
            are_answered(&[wait(100, 38), value(5000, 9, 9)], CLIENTS),
            Ok(())
        );
    }

    /// Only what this server answers on this range counts, and only for reads that it had taken in.
    #[test]
    fn an_answer_of_another_server_or_range_is_none() {
        for other in [
            value(940, 3, RANGE),
            value(940, SERVER, 8),
            refused(940, CollectionRefusal::Named),
            moved(940, MismatchAt::Receipt),
            moved(940, MismatchAt::Apply),
        ] {
            let mut records = values(900, 39, 1);
            records.push(other);
            assert!(judged(records).is_err());
        }
    }

    /// Where more reads come, as many answers have to come from then on, and no later than for the first.
    #[test]
    fn reads_that_come_later_are_asked_for_too() {
        let then = |ms, count| {
            let mut records = vec![value(299, SERVER, RANGE), wait(300, 45)];
            records.extend(values(ms, count, 1));
            judged(records)
        };
        assert_eq!(then(301, 45), Ok(()));
        assert!(then(301, 44).is_err());
        assert_eq!(then(1756, 45), Ok(()));
        assert!(then(1757, 45).is_err());
    }

    /// A server that does not lead has refused what it holds.
    #[test]
    fn a_server_that_does_not_lead_holds_no_more_than_the_clients_number() {
        for role in ["follower", "pre-candidate", "candidate"] {
            let lost = record(90, SERVER, term(RANGE, role));
            let leads = record(50, SERVER, term(RANGE, "leader"));
            let why = are_answered(&[leads, lost, wait(100, 39)], CLIENTS).unwrap_err();
            let words = "server 2 does not lead range 7 and holds 39 reads of it at";
            assert!(why.starts_with(words), "{why}");
        }
        let elsewhere = record(50, SERVER, term(8, "leader"));
        assert!(are_answered(&[elsewhere, wait(100, 39)], CLIENTS).is_err());
    }

    /// The reads end with the office, the replica or the server, if that comes before they are due.
    #[test]
    fn reads_end_with_the_office_the_replica_or_the_server() {
        let removed = |range| TraceEvent::RangeRemoved {
            range,
            generation: 1,
            incarnation: 1,
            cause: RangeRemovedCause::Merged,
            kept: None,
        };
        // The word to a client that the server has no such range.
        let unheld = |range| TraceEvent::RangeUnheldAnswered {
            range,
            client: 1,
            seq: 1,
            creating: false,
            descriptors: Vec::new(),
        };
        let crash = |node| TraceEvent::NodeCrashed {
            node: NodeId::new(node),
        };
        for ends in [
            term(RANGE, "follower"),
            removed(RANGE),
            unheld(RANGE),
            crash(2),
        ] {
            assert_eq!(
                judged(vec![record(1800, SERVER, ends.clone())]),
                Ok(()),
                "{ends:?}"
            );
            assert!(judged(vec![record(1801, SERVER, ends)]).is_err());
        }
        for other in [
            term(RANGE, "leader"),
            term(8, "follower"),
            removed(8),
            unheld(8),
            crash(3),
        ] {
            assert!(judged(vec![record(1800, SERVER, other)]).is_err());
        }
    }

    /// A run that ends while they wait has left them.
    #[test]
    fn what_waits_at_the_end_of_a_run_was_left() {
        let records = [record(50, SERVER, term(RANGE, "leader")), wait(100, 40)];
        assert!(are_answered(&records, CLIENTS).is_err());
    }
}
