//! Split refusals at proposal while the moved range's leader is catching up a learner.

use super::*;
use ananke_env::RebalancePhase;
use ananke_shard::client::{RANGED_REQUEST_TAG, RANGED_RESPONSE_TAG};

/// One driver split whose receipt refusal reached its socket during a move.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct CatchupRefusal {
    /// Range the driver asked to split.
    pub range: u64,
    /// Server that refused the request.
    pub leader: u64,
    /// Its term when it accepted the move.
    pub term: u64,
    /// The incoming voter of the accepted move.
    pub learner: u64,
    /// Sequence of the split request in the driver's session.
    pub seq: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Round {
    term: u64,
    learner: u64,
    acceptance: usize,
}

impl Report {
    /// Return each refused request once, even if the network duplicated its reply. The split
    /// must reach the leader and the refusal must leave it in the same catch-up
    /// round. An earlier proposal of that split cannot count as a receipt refusal.
    #[must_use]
    pub fn catchup_split_refusals(&self) -> Vec<CatchupRefusal> {
        if !self
            .driver
            .refused
            .contains_key(SplitRefusal::ConfigurationChanging.name())
        {
            return Vec::new();
        }
        refusals(self.records())
    }
}

// RaftChangeAccepted carries the sorted, deduplicated target. A matching learner
// and a missing source alone would also admit a change that removed another voter.
fn replaces(plain: &[u64], from: u64, to: u64, target: &[u64]) -> bool {
    let mut expected = BTreeSet::from_iter(plain.iter().copied());
    expected.remove(&from) && expected.insert(to) && expected.into_iter().eq(target.iter().copied())
}

fn refusals<'a>(records: impl IntoIterator<Item = &'a TraceRecord>) -> Vec<CatchupRefusal> {
    let mut plain: BTreeMap<(u64, u64), Vec<u64>> = BTreeMap::new();
    let mut moving = BTreeMap::new();
    let mut rounds = BTreeMap::new();
    let mut requests = BTreeMap::new();
    let mut received = BTreeMap::new();
    let mut proposed = BTreeSet::new();
    let mut replies = BTreeMap::new();
    let mut found = BTreeSet::new();
    for (i, record) in records.into_iter().enumerate() {
        let server = record.node.map(|node| u64::from(node.get()));
        match &record.event {
            TraceEvent::RebalanceMove {
                range,
                from,
                to,
                phase: RebalancePhase::Began,
            } => {
                moving.insert(*range, (*from, *to));
            }
            TraceEvent::RaftChangeAccepted {
                range,
                term,
                voters,
                ..
            } => {
                if let Some(server) = server {
                    rounds.remove(&(server, *range));
                    if let Some(&(from, learner)) = moving.get(range)
                        && let Some(previous) = plain.get(&(server, *range))
                        && replaces(previous, from, learner, voters)
                    {
                        rounds.insert(
                            (server, *range),
                            Round {
                                term: *term,
                                learner,
                                acceptance: i,
                            },
                        );
                    }
                }
            }
            TraceEvent::RaftLearnerRound {
                range,
                learner,
                caught_up: true,
                ..
            } => {
                if let Some(server) = server
                    && rounds
                        .get(&(server, *range))
                        .is_some_and(|r| r.learner == *learner)
                {
                    rounds.remove(&(server, *range));
                }
            }
            // The split creates a new group at its parent's plain voters. Its
            // first independent RaftConfig can be the later move's joint entry.
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                voters,
                ..
            } => {
                if let Some(server) = server {
                    plain
                        .entry((server, *range))
                        .or_insert_with(|| voters.clone());
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                joint,
                old,
                ..
            } => {
                if *joint {
                    plain.remove(&(*server, *range));
                } else {
                    plain.insert((*server, *range), old.clone());
                }
                if *joint
                    || rounds
                        .get(&(*server, *range))
                        .is_some_and(|r| old.contains(&r.learner))
                {
                    rounds.remove(&(*server, *range));
                }
            }
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                if *role != "leader"
                    || rounds
                        .get(&(*server, *range))
                        .is_some_and(|r| r.term != *term)
                {
                    rounds.remove(&(*server, *range));
                }
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = server {
                    plain.remove(&(server, *range));
                    rounds.remove(&(server, *range));
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let server = u64::from(node.get());
                plain.retain(|(n, _), _| *n != server);
                rounds.retain(|(n, _), _| *n != server);
            }
            TraceEvent::RaftProposed {
                range,
                client: DRIVER,
                seq,
                ..
            } => {
                proposed.insert((*range, *seq));
            }
            TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } if payload.first() == Some(&RANGED_REQUEST_TAG) => {
                if let Some(leader) = raft::server_of(*to)
                    && let Ok(request) = RangedRequest::decode(payload.clone())
                    && request.request.client == DRIVER
                    && matches!(request.request.command, Command::Split { .. })
                {
                    requests.insert(
                        *id,
                        (*from, leader, request.range.get(), request.request.seq),
                    );
                }
            }
            TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } if payload.first() == Some(&RANGED_RESPONSE_TAG) => {
                if let Some(leader) = raft::server_of(*from)
                    && let Ok(answer) = RangedResponse::decode(payload.clone())
                    && answer.response.client == DRIVER
                    && answer.response.reply
                        == Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging))
                {
                    let range = answer.range.get();
                    let seq = answer.response.seq;
                    if let Some(round) = rounds.get(&(leader, range))
                        && received.get(&(*to, leader, range, seq)) == Some(round)
                        && !proposed.contains(&(range, seq))
                    {
                        replies.insert(
                            *id,
                            CatchupRefusal {
                                range,
                                leader,
                                term: round.term,
                                learner: round.learner,
                                seq,
                            },
                        );
                    }
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(&key @ (_, server, range, _)) = requests.get(id) {
                    if let Some(&round) = rounds.get(&(server, range)) {
                        received.insert(key, round);
                    } else {
                        received.remove(&key);
                    }
                }
                if let Some(answer) = replies.remove(id) {
                    found.insert(answer);
                }
            }
            _ => {}
        }
    }
    found.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_split_refusal_counts_only_in_the_leaders_same_unfinished_learner_round() {
        let report = super::super::run(0);
        let records = report.records();
        let found = refusals(records);
        let child = found
            .iter()
            .find(|r| r.range != FIRST_RANGE)
            .expect("seed 0 also moves a newly split range");
        let without_initial_voters = records.iter().filter(|r| {
            !(r.node.is_some_and(|node| u64::from(node.get()) == child.leader)
              && matches!(r.event, TraceEvent::RangeCreated { range, cause: RangeCause::Split, .. } if range == child.range))
        });
        assert!(!refusals(without_initial_voters).contains(child));
        let sample = *found
            .first()
            .expect("seed 0 drew a split during a learner round");
        let (reply_at, reply) = records
            .iter()
            .enumerate()
            .find_map(|(i, r)| {
                if let TraceEvent::MessageSent {
                    id, from, payload, ..
                } = &r.event
                    && raft::server_of(*from) == Some(sample.leader)
                    && let Ok(answer) = RangedResponse::decode(payload.clone())
                    && (
                        answer.range.get(),
                        answer.response.client,
                        answer.response.seq,
                    ) == (sample.range, DRIVER, sample.seq)
                    && answer.response.reply
                        == Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging))
                {
                    Some((i, *id))
                } else {
                    None
                }
            })
            .expect("the leader sent the recorded refusal");
        let delivered = records[reply_at + 1..]
            .iter()
            .position(|r| matches!(r.event,TraceEvent::MessageDelivered{id,..} if id==reply))
            .expect("the refusal reached the driver")
            + reply_at
            + 1;
        assert!(refusals(&records[..delivered]).iter().all(|r| *r != sample));
        assert!(refusals(&records[..=delivered]).contains(&sample));
        assert_eq!(
            records[reply_at].node.map(|n| u64::from(n.get())),
            Some(sample.leader)
        );
        let mut prefix = records[..=delivered].to_vec();
        let accepted = prefix[..reply_at].iter().rposition(|r| {
            r.node.is_some_and(|node| u64::from(node.get()) == sample.leader)
                && matches!(&r.event, TraceEvent::RaftChangeAccepted {range,term,voters,..}
                    if *range == sample.range && *term == sample.term && voters.contains(&sample.learner))
        }).expect("the leader accepted this replacement");
        let unchanged = prefix[accepted].event.clone();
        let TraceEvent::RaftChangeAccepted { voters, .. } = &mut prefix[accepted].event else {
            unreachable!()
        };
        // This set contains the learner and excludes the source, but also replaces
        // a voter which the operator's move was supposed to retain.
        *voters
            .iter_mut()
            .find(|node| **node != sample.learner)
            .unwrap() = 99;
        voters.sort_unstable();
        assert!(
            !refusals(&prefix).contains(&sample),
            "an unrelated voter set was counted as the move"
        );
        prefix[accepted].event = unchanged;
        let template = records[reply_at].clone();
        for event in [
            TraceEvent::RaftLearnerRound {
                range: sample.range,
                learner: sample.learner,
                from_index: 0,
                to_index: 1,
                ticks: 1,
                caught_up: true,
            },
            TraceEvent::RaftTerm {
                server: sample.leader,
                range: sample.range,
                term: sample.term + 1,
                role: "follower",
                received: None,
            },
            TraceEvent::RaftConfig {
                server: sample.leader,
                range: sample.range,
                index: 9,
                old: vec![1, 2, 3],
                new: vec![1, 2, sample.learner],
                joint: true,
                learners: vec![],
            },
            TraceEvent::RaftProposed {
                server: sample.leader,
                range: sample.range,
                client: DRIVER,
                seq: sample.seq,
                index: 10,
                term: sample.term,
            },
        ] {
            let mut end = template.clone();
            end.event = event;
            prefix.insert(reply_at, end);
            assert!(
                !refusals(&prefix).contains(&sample),
                "a closed round or a proposed split was counted"
            );
            prefix.remove(reply_at);
        }
    }
}
