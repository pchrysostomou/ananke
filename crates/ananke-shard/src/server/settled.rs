//! In how many ranges a node is not settled.
//!
//! A node is *settled* where it holds each range that is placed on it and none of its replicas waits for its word that
//! it votes again (D-316). While one that was rebuilt after a loss is not, the disk of another node must not be given
//! up: a range whose fence finds only one store without a mark stands still for good. So the node says a number, or
//! that it does not know ([`Here::unsettled`](crate::identity::head::Here::unsettled)).
//!
//! **Its own replicas it knows.** One waits until it has the word, and then until it has applied what its log held as
//! the word came: a split down there still makes a right half with a mark, and nothing behind it does.
//!
//! **What never came to it, it does not know** (D-225). So it asks both others which replicas they hold, as the
//! rebalancer does ([`crate::summary`]), and counts each range there that it lacks. With three nodes each range is on
//! all of them. An answer can be behind a split that this node has skipped by an install, and then it does not name the
//! right half. That one leaves a gap between the node's own spans, and a gap counts as a range.
//!
//! **The asked node gives no value** while a log of its own holds a split that it has yet to apply, committed or not. It
//! cannot tell the two apart, and its answer would not name the right half.
//!
//! **It does not know** before one of the others has answered since its start, once the last answer is too old, and
//! from the beginning of an install until the next count, since an install can leave such a gap.
//!
//! **A number counts for the question that it answers.** A machine that stood still with its clock (D-296) takes an old
//! answer for a fresh one. So whoever wants the number asks under a number of its own and repeats it, and gets
//! "not known" until each answer that counts is one to a round that began after that question had come for the first
//! time ([`Rests`]). A 0 says then: this node has asked the others after that question, and lacks nothing of what they
//! named. No clock is part of that sentence.
//!
//! A node whose engine was never rebuilt runs none of this: no replica of it can wait, and a range that comes to it by
//! an install votes at once (D-109).
// D-320

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use ananke_env::{Clock, Either, Environment, Instant, Socket, race};
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use ananke_raft::types::{Index, Payload};
use ananke_raft::{Raft, ServerId};
use bytes::Bytes;

use super::{Local, Queue, ROOT_RANGE, ServerHost, lock, meta_client};
use crate::client::{RangedRequest, RangedResponse};
use crate::identity::named::Rests;
use crate::identity::{Named, Variant};
use crate::install::Installing;
use crate::range::RangeId;
use crate::round::Cores;
use crate::summary::NodeSummary;

/// How long lies between two questions to the same node, and between two counts at most.
const ASKS: Duration = Duration::from_secs(2);
/// How long after its question an answer counts. The node counts anew at that instant, and a number that rests on the
/// answer goes out no more from then on, whether it has counted or not. It says when the node does not know, so that
/// one that hears nobody does not go on with a number for good. That a number is new enough for whoever asks is no
/// matter of this time, but of the round ([`Rests::round`]).
const COUNTS_FOR: Duration = Duration::from_secs(5);

/// The number under which the task asks. No other task of the node has it.
pub(super) fn settled_client(id: ServerId) -> u64 {
    meta_client(id) ^ (1 << 58)
}

/// Whether `client` is the number under which this task asks, on whichever node.
pub(super) fn counts_by_the_answer(client: u64) -> bool {
    client >> 58 == settled_client(ServerId(0)) >> 58
}

/// Whether the log of `core` holds a split that the replica has yet to apply. One that is not known to be committed
/// counts too: the node that knew it may be gone.
fn has_a_split_to_apply(core: &Raft) -> bool {
    (core.applied() + 1..=core.last_index()).any(|index| {
        core.entry(index).is_some_and(|entry| {
            matches!(&entry.payload, Payload::Command(command) if Command::encodes_split(command))
        })
    })
}

/// From where to where a range goes.
type Span = std::ops::Range<Bytes>;

/// A round of questions to the others: its number, and when it began. An answer is one to the round of its question,
/// however late it comes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Round {
    number: u64,
    at: Instant,
}

/// What the node counts by beside its own replicas.
#[derive(Clone, Debug)]
pub struct Placed {
    /// The ranges that the others hold by their answers, with the oldest of these, and `None` while no answer counts.
    there: Option<(BTreeSet<RangeId>, Rests)>,
    /// The spans of the user ranges by configuration. Splits and merges cut them anew and leave no gap.
    whole: Arc<[Span]>,
    /// Says whether an install is being made.
    installing: Installing,
}

/// Whether a replica waits: `quarantined` is whether a re-seed built its store, `told_at` the index that its word kept.
fn waits(quarantined: bool, told_at: Option<Index>, applied: Index) -> bool {
    quarantined && told_at.is_none_or(|told_at| applied < told_at)
}

/// Whether `spans` leave something of `whole` to nobody.
fn has_a_gap(whole: &Span, spans: &[Span]) -> bool {
    let mut spans: Vec<&Span> = spans.iter().collect();
    spans.sort_by(|a, b| a.start.cmp(&b.start));
    let mut reached = &whole.start;
    for span in spans {
        if span.start <= *reached && span.end > *reached {
            reached = &span.end;
        }
    }
    *reached < whole.end
}

/// In how many ranges a node is not settled that has the ranges `held` with these spans, of which `waiting` wait.
fn count(
    rules: Variant,
    waiting: usize,
    held: &BTreeSet<RangeId>,
    spans: &[Span],
    placed: &Placed,
) -> Option<u32> {
    if placed.installing.now() {
        return None;
    }
    let lacks = if rules == Variant::RangeNotComeIsSettled {
        0
    } else {
        let (there, _) = placed.there.as_ref()?;
        let gap = placed.whole.iter().any(|whole| has_a_gap(whole, spans));
        there.difference(held).count().max(usize::from(gap))
    };
    // The highest number is "not known" on the wire.
    Some(u32::try_from(waiting + lacks).map_or(u32::MAX - 1, |sum| sum.min(u32::MAX - 1)))
}

impl<E: Environment> ServerHost<E> {
    /// Whether an answer of this node names the right half of each split that its logs held by now. A right half has its
    /// store before its core, and an answer names it once it has both.
    pub(super) fn names_each_right_half(&self, cores: &Cores) -> bool {
        let held: Vec<RangeId> = lock(&self.stores).keys().copied().collect();
        let mut held = held.into_iter().map(|range| cores.core(range));
        !held.any(|core| core.is_none_or(has_a_split_to_apply))
    }

    /// Counts in how many ranges the node is not settled, and says it from now on.
    pub(super) fn settles(&self, cores: &Cores, placed: &Placed) {
        let rests = placed.there.as_ref().map(|(_, rests)| *rests);
        let counted = self.counts(cores, placed);
        self.sock.unsettled(counted.map(|ranges| (ranges, rests)));
    }

    /// In how many ranges the node is not settled by what it has now.
    fn counts(&self, cores: &Cores, placed: &Placed) -> Option<u32> {
        // By the store, which has a word once it is on the disk. The core has it before, and a crash can take it back.
        let told = lock(&self.stores);
        let told: BTreeMap<RangeId, Option<Index>> = told
            .iter()
            .map(|(range, store)| (*range, store.told_at()))
            .collect();
        let held: BTreeSet<RangeId> = told.keys().copied().collect();
        // An install and a split put a span into the table before the store is there. Until then it is a gap.
        let spans: Vec<Span> = lock(&self.descriptors)
            .iter()
            .filter(|(range, _)| held.contains(range))
            .map(|(_, held)| held.start.clone()..held.end.clone())
            .collect();
        // A replica that has a store and no core yet is on its way from an install or a split. The core knows its mark.
        let waiting = told.iter().filter(|(range, told_at)| {
            let core = cores.core(**range);
            core.is_none_or(|core| waits(core.quarantined(), **told_at, core.applied()))
        });
        let rules = self.sock.rules();
        count(rules, waiting.count(), &held, &spans, placed)
    }
}

/// Asks `others` which replicas they hold for as long as the node runs, and has it count after each answer and once in
/// a while. The numbers of its questions begin behind `nonce`, so that an answer to an earlier start counts for none.
#[allow(clippy::too_many_arguments)]
pub(super) async fn asks<E: Environment>(
    env: E,
    id: ServerId,
    sock: Arc<Named<E>>,
    others: Vec<SocketAddr>,
    whole: Arc<[Span]>,
    installing: Installing,
    answers: Queue<RangedResponse>,
    local: Queue<Local>,
    nonce: u64,
) {
    let mut seq = nonce;
    let mut asked: BTreeMap<u64, (SocketAddr, Round)> = BTreeMap::new();
    let mut known: BTreeMap<SocketAddr, (Round, BTreeSet<RangeId>)> = BTreeMap::new();
    sock.unsettled(None);
    for number in 1.. {
        let now = env.clock().now();
        asked.retain(|_, (_, round)| now.duration_since(round.at) < COUNTS_FOR);
        // Before the first packet of the round: what comes from here on waits for the next one.
        sock.begins_round(number);
        let round = Round { number, at: now };
        for other in &others {
            seq = seq.wrapping_add(1);
            asked.insert(seq, (*other, round));
            let request = Request {
                client: settled_client(id),
                seq,
                command: Command::NodeSummary,
            };
            let request = RangedRequest {
                range: ROOT_RANGE,
                generation: 0,
                request,
            };
            if sock.send(*other, request.encode()).await.is_err() {
                return;
            }
        }
        let next = now + ASKS;
        loop {
            let now = env.clock().now();
            known.retain(|_, (round, _)| now.duration_since(round.at) < COUNTS_FOR);
            // A number is as old as the oldest answer in it, whichever of the others gave that one.
            let oldest = known.values().map(|(round, _)| *round).min();
            let rests = oldest.map(|round| Rests {
                round: round.number,
                until: round.at + COUNTS_FOR,
            });
            let ranges = known.values().flat_map(|(_, ranges)| ranges).copied();
            let there = rests.map(|rests| (ranges.collect(), rests));
            local.push(Local::Settles(Placed {
                there,
                whole: whole.clone(),
                installing: installing.clone(),
            }));
            let until = rests.map_or(next, |rests| rests.until.min(next));
            let answer = pin!(answers.pop());
            let answer = match race(&env, answer, pin!(env.clock().sleep_until(until))).await {
                Either::Left(Some(answer)) => answer.response,
                Either::Left(None) => return,
                Either::Right(()) if until < next => continue,
                Either::Right(()) => break,
            };
            // Anything but a value is no answer.
            if let Some((other, round)) = asked.remove(&answer.seq)
                && let Reply::Outcome(Outcome::Value(Some(bytes))) = answer.reply
                && let Ok(said) = NodeSummary::decode(bytes)
                && known.get(&other).is_none_or(|(last, _)| *last <= round)
            {
                let ranges = said.replicas.iter().map(|replica| replica.range);
                known.insert(other, (round, ranges.collect()));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use ananke_env::Network;
    use ananke_env::sim::{Sim, SimConfig};
    use ananke_raft::RaftConfig;
    use ananke_raft::client::Response;
    use ananke_raft::types::Configuration;

    use super::super::tests::install_host;
    use super::*;
    use crate::variant::NodeVariants;

    fn span(start: &str, end: &str) -> Span {
        Bytes::copy_from_slice(start.as_bytes())..Bytes::copy_from_slice(end.as_bytes())
    }

    fn ids(ranges: &[u64]) -> BTreeSet<RangeId> {
        ranges.iter().copied().map(RangeId).collect()
    }

    fn placed(there: Option<&[u64]>) -> Placed {
        let rests = Rests {
            round: 1,
            until: Instant::ZERO,
        };
        Placed {
            there: there.map(|there| (ids(there), rests)),
            whole: Arc::from(vec![span("a", "z")]),
            installing: Installing::default(),
        }
    }

    /// The number is the replicas that wait and the ranges that another node has and this one lacks: none, one, many.
    #[test]
    fn a_node_counts_what_waits_and_what_it_lacks() {
        let every = [span("a", "z")];
        let right = |waiting, held: &[u64], there: &[u64]| {
            count(
                Variant::Correct,
                waiting,
                &ids(held),
                &every,
                &placed(Some(there)),
            )
        };
        assert_eq!(right(0, &[0, 1, 2], &[0, 1, 2]), Some(0));
        assert_eq!(right(1, &[0, 1, 2], &[0, 1, 2]), Some(1));
        assert_eq!(right(0, &[0, 1], &[0, 1, 2]), Some(1));
        assert_eq!(right(2, &[0, 1], &[0, 1, 2, 5, 9]), Some(5));
        let many: Vec<u64> = (0..10_000).collect();
        assert_eq!(right(0, &[], &many), Some(10_000));
        // What this node alone has is no fault of it: an answer can be behind a split.
        assert_eq!(right(0, &[0, 1, 2, 3], &[0, 1, 2]), Some(0));
        let own = |waiting| {
            let rules = Variant::RangeNotComeIsSettled;
            count(
                rules,
                waiting,
                &ids(&[0, 1]),
                &[],
                &placed(Some(&[0, 1, 2])),
            )
        };
        assert_eq!((own(2), own(0)), (Some(2), Some(0)), "the broken node");
    }

    /// Where no answer counts the node does not know, whatever its own replicas are.
    #[test]
    fn without_an_answer_the_number_is_not_known() {
        for waiting in [0, 3] {
            let held = ids(&[0, 1, 2]);
            let number = count(
                Variant::Correct,
                waiting,
                &held,
                &[span("a", "z")],
                &placed(None),
            );
            assert_eq!(number, None, "{waiting}");
        }
    }

    /// A gap between the node's own spans counts, where the answer is behind the split and names no right half. A
    /// range that the answer names as well is not counted twice.
    #[test]
    fn a_gap_in_the_nodes_own_spans_is_a_range_that_it_lacks() {
        let number = |spans: &[Span], there: &[u64]| {
            let held = ids(&[0, 1, 2]);
            count(Variant::Correct, 0, &held, spans, &placed(Some(there)))
        };
        let whole = [span("m", "z"), span("0", "1"), span("a", "m")];
        assert_eq!(number(&whole, &[0, 1, 2]), Some(0));
        for gap in [
            &[] as &[Span],
            &[span("a", "m")],
            &[span("m", "z")],
            &[span("a", "f"), span("m", "z")],
        ] {
            assert_eq!(number(gap, &[0, 1, 2]), Some(1), "{gap:?}");
            assert_eq!(number(gap, &[0, 1, 2, 3]), Some(1), "{gap:?}");
        }
    }

    /// An install and a split put a span into the table before the store is there. Such a span closes no gap.
    #[test]
    fn a_span_without_its_store_is_a_range_that_the_node_lacks() {
        const R2: RangeId = RangeId(2);
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node();
        let env = sim.env(node);
        let counted = Arc::new(Mutex::new(Vec::new()));
        env.clone().spawn("test", {
            let (env, counted) = (env.clone(), counted.clone());
            async move {
                let host = install_host(&env, 0, NodeVariants::correct()).await;
                let voters = Configuration::of(&[ServerId(1)]);
                let mut cores = Cores::new(NodeVariants::correct());
                cores.insert(R2, Raft::new(ServerId(1), voters, RaftConfig::default(), 7));
                let mut placed = placed(Some(&[]));
                placed.whole = Arc::from(vec![span("k0", "k9")]);
                let with_its_store = host.counts(&cores, &placed);
                lock(&host.stores).remove(&R2);
                *lock(&counted) = vec![with_its_store, host.counts(&cores, &placed)];
            }
        });
        sim.run_for(Duration::from_secs(1));
        assert_eq!(*lock(&counted), [Some(0), Some(1)]);
    }

    /// While an install is being made the node does not know: what it leaves behind is counted after it.
    #[test]
    fn during_an_install_the_number_is_not_known() {
        let placed = placed(Some(&[0, 1, 2]));
        let number = || {
            let held = ids(&[0, 1, 2]);
            count(Variant::Correct, 0, &held, &[span("a", "z")], &placed)
        };
        let making = placed.installing.mark();
        assert_eq!(number(), None, "during the install");
        drop(making);
        assert_eq!(number(), Some(0), "after it");
    }

    /// An answer that comes late is one to the round of its question, and counts for five seconds from that question on.
    /// Beside an answer to a later round it makes the number as old as itself, whichever of the two others gave it.
    #[test]
    fn a_late_answer_counts_from_its_question_and_not_from_when_it_came() {
        const ID: ServerId = ServerId(3);
        let at = |node| SocketAddr::from(([10, 0, 0, node], 7000));
        let mut sim = Sim::new(SimConfig::new(7));
        let node = sim.add_node_with_clock(0, 0);
        let env = sim.env(node);
        let (answers, local) = (Queue::new(), Queue::new());
        let last = Arc::new(Mutex::new(None));
        env.clone().spawn("settled", {
            let (env, answers, local) = (env.clone(), answers.clone(), local.clone());
            async move {
                let sock = env.net().bind(at(3)).await.expect("a socket");
                let sock = Arc::new(Named::plain(env.clone(), sock));
                let (others, whole) = (vec![at(1), at(2)], Arc::from(vec![span("a", "z")]));
                let installing = Installing::default();
                asks(env, ID, sock, others, whole, installing, answers, local, 0).await;
            }
        });
        env.clone().spawn("counts", {
            let last = last.clone();
            async move {
                while let Some(Local::Settles(placed)) = local.pop().await {
                    *lock(&last) = placed.there.map(|(_, rests)| rests);
                }
            }
        });
        let begun = env.clock().now();
        // The rounds begin in the seconds 0, 2, 4 and so on, and each asks node 1 first: its question to node 1 has the
        // number 1, 3, 5, and the one to node 2 has 2, 4, 6. So many milliseconds after the start an answer comes, or
        // none does. Then the number rests on this round, and holds until so many milliseconds after the start.
        for (millis, answers_to, expected) in [
            (1_000, None, None),
            (1_500, Some(2), Some((1, 5_000))),
            (3_000, Some(3), Some((1, 5_000))),
            (4_990, None, Some((1, 5_000))),
            (5_010, None, Some((2, 7_000))),
            (5_500, Some(4), Some((2, 7_000))),
            (6_990, None, Some((2, 7_000))),
            (7_010, None, None),
            (8_900, Some(5), Some((3, 9_000))),
            (9_010, None, None),
        ] {
            let until = begun + Duration::from_millis(millis);
            sim.run_for(until.duration_since(env.clock().now()));
            if let Some(seq) = answers_to {
                let said = NodeSummary {
                    reseeded: false,
                    replicas: Vec::new(),
                };
                let value = Outcome::Value(Some(said.encode().expect("a frame takes it")));
                answers.push(RangedResponse {
                    range: ROOT_RANGE,
                    response: Response {
                        client: settled_client(ID),
                        seq,
                        reply: Reply::Outcome(value),
                    },
                });
                sim.run_for(Duration::from_millis(1));
            }
            let rests: Option<Rests> = *lock(&last);
            let round = rests.map(|rests| rests.round);
            let holds = rests.map(|rests| rests.until.duration_since(begun).as_millis());
            assert_eq!(
                round,
                expected.map(|(round, _)| round),
                "the round that the number rests on, after {millis} ms"
            );
            assert_eq!(
                holds,
                expected.map(|(_, holds)| holds),
                "until when the number holds, after {millis} ms"
            );
        }
    }

    /// A replica with a mark waits until it is told, and then until it has applied what its log held by then.
    #[test]
    fn a_replica_waits_until_it_is_told_and_has_applied_what_it_held_then() {
        let cases = [
            ((false, None, 0), false),
            ((true, None, 9), true),
            ((true, Some(7), 6), true),
            ((true, Some(7), 7), false),
            ((true, Some(7), 9), false),
        ];
        for ((quarantined, told_at, applied), expected) in cases {
            assert_eq!(
                waits(quarantined, told_at, applied),
                expected,
                "{told_at:?} {applied}"
            );
        }
    }

    /// The task's number is its node's alone, and none of the node's other tasks has it.
    #[test]
    fn the_task_asks_under_a_number_of_its_own() {
        for id in [ServerId(1), ServerId(5)] {
            let others = [
                meta_client(id),
                super::super::lookup_client(id),
                super::super::joining_client(id),
                super::super::collection_client(id),
                super::super::merge_client(id),
                super::super::rebalance::rebalance_client(id),
            ];
            assert!(!others.into_iter().any(counts_by_the_answer));
            assert!(counts_by_the_answer(settled_client(id)));
            assert_ne!(settled_client(id), settled_client(ServerId(id.0 + 1)));
        }
    }
}
