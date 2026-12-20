//! Classify proposal-time split refusals from the leader's configuration and catch-up round.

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

/// The leader's reason for refusing a split with `ConfigurationChanging` (D-193).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeAtProposal {
    /// The latest configuration entry is joint and lies above the leader's commit index.
    JointUncommitted,
    /// The latest configuration entry is joint and the leader has committed it.
    JointCommitted,
    /// The leader is still catching up the incoming voter of an accepted replacement.
    Catchup {
        /// Incoming voter of the accepted move.
        learner: u64,
    },
    /// The leader's final plain configuration is appended but uncommitted.
    FinalUncommitted,
    /// The trace did not bracket the refusal with one matching leader state.
    Unclassified,
}

/// A refusal sent in answer to a split delivered to this leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProposalRefusal {
    /// The range named in the request and response.
    pub range: u64,
    /// The server that sent the refusal.
    pub leader: u64,
    /// Client that issued the split.
    pub client: u64,
    /// Request sequence number within that client.
    pub seq: u64,
    /// The leader's term when both ends of the bracket agree.
    pub term: Option<u64>,
    /// The leader state observed from delivery through reply.
    pub cause: ChangeAtProposal,
    /// A duplicate delivery of the same datagram still counts as one reply.
    pub delivered: bool,
}

#[derive(Default)]
struct Replica {
    /// Index, joint bit and old voters of the latest configuration in force.
    index: u64,
    joint: bool,
    voters: Vec<u64>,
    commit: u64,
    snapshot: u64,
    leading: Option<u64>,
    round: Option<Round>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Evidence {
    term: u64,
    index: u64,
    cause: ChangeAtProposal,
    acceptance: Option<usize>,
}

impl Replica {
    fn evidence(&self) -> Option<Evidence> {
        let term = self.leading?;
        let uncommitted = self.index > self.commit;
        let mut acceptance = None;
        let cause = if self.joint {
            if uncommitted {
                ChangeAtProposal::JointUncommitted
            } else {
                ChangeAtProposal::JointCommitted
            }
        } else if let Some(round) = self.round.filter(|r| r.term == term) {
            acceptance = Some(round.acceptance);
            ChangeAtProposal::Catchup {
                learner: round.learner,
            }
        } else if uncommitted {
            ChangeAtProposal::FinalUncommitted
        } else {
            return None;
        };
        Some(Evidence {
            term,
            index: self.index,
            cause,
            acceptance,
        })
    }
}

impl Report {
    /// Classify each answer when it leaves the leader. A lost answer is still a
    /// refusal at proposal. Its separate delivery flag preserves D-182's criterion.
    #[must_use]
    pub fn split_proposal_refusals(&self) -> Vec<ProposalRefusal> {
        classify(self.records())
    }

    /// The distinct requests whose catch-up refusals reached the driver (D-182).
    #[must_use]
    pub fn catchup_split_refusals(&self) -> Vec<CatchupRefusal> {
        delivered_catchups(&self.split_proposal_refusals())
    }
}

impl ProposalRefusal {
    /// This request's D-182 observation, when the catch-up refusal reached the driver.
    #[must_use]
    pub fn delivered_catchup(&self) -> Option<CatchupRefusal> {
        let ChangeAtProposal::Catchup { learner } = self.cause else {
            return None;
        };
        (self.delivered && self.client == DRIVER).then_some(CatchupRefusal {
            range: self.range,
            leader: self.leader,
            seq: self.seq,
            term: self.term?,
            learner,
        })
    }
}

fn delivered_catchups(replies: &[ProposalRefusal]) -> Vec<CatchupRefusal> {
    replies
        .iter()
        .filter_map(ProposalRefusal::delivered_catchup)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

// RaftChangeAccepted carries the sorted, deduplicated target. A matching learner
// and a missing source alone would also admit a change that removed another voter.
fn replaces(plain: &[u64], from: u64, to: u64, target: &[u64]) -> bool {
    let mut expected = BTreeSet::from_iter(plain.iter().copied());
    expected.remove(&from) && expected.insert(to) && expected.into_iter().eq(target.iter().copied())
}

fn classify<'a>(records: impl IntoIterator<Item = &'a TraceRecord>) -> Vec<ProposalRefusal> {
    let mut replicas: BTreeMap<(u64, u64), Replica> = BTreeMap::new();
    let mut moving = BTreeMap::new();
    let mut splits = BTreeSet::new();
    let mut requests = BTreeMap::new();
    let mut received = BTreeMap::new();
    // A reply from the same replica that proposed a still-present copy can
    // belong to its apply. A proposal at another node cannot produce this reply.
    let mut proposed = BTreeMap::new();
    let mut replies: BTreeMap<_, ProposalRefusal> = BTreeMap::new();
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
                    let replica = replicas.entry((server, *range)).or_default();
                    replica.round = None;
                    if let Some(&(from, learner)) = moving.get(range)
                        && !replica.joint
                        && replaces(&replica.voters, from, learner, voters)
                    {
                        replica.round = Some(Round {
                            term: *term,
                            learner,
                            acceptance: i,
                        });
                    }
                }
            }
            TraceEvent::RaftLearnerRound {
                range,
                learner,
                caught_up: true,
                ..
            } => {
                if let Some(replica) = server.and_then(|n| replicas.get_mut(&(n, *range)))
                    && replica.round.is_some_and(|round| round.learner == *learner)
                {
                    replica.round = None;
                }
            }
            // A new right half starts with its parent's plain voters at its floor.
            TraceEvent::RangeCreated {
                range,
                cause: RangeCause::Split,
                voters,
                floor_index,
                ..
            } => {
                if let Some(server) = server {
                    let replica = replicas.entry((server, *range)).or_default();
                    replica.voters.clone_from(voters);
                    replica.index = *floor_index;
                    replica.commit = *floor_index;
                    replica.snapshot = *floor_index;
                }
            }
            TraceEvent::RaftConfig {
                server,
                range,
                joint,
                old,
                index,
                ..
            } => {
                let replica = replicas.entry((*server, *range)).or_default();
                replica.index = *index;
                replica.joint = *joint;
                replica.voters.clone_from(old);
                replica.round = None;
            }
            TraceEvent::RaftCommit {
                server,
                range,
                index,
                ..
            } => {
                replicas.entry((*server, *range)).or_default().commit = *index;
            }
            TraceEvent::RaftSnapshot {
                server,
                range,
                last_index,
                ..
            } => {
                replicas.entry((*server, *range)).or_default().snapshot = *last_index;
            }
            TraceEvent::RaftRecovered { server, range, .. } => {
                let replica = replicas.entry((*server, *range)).or_default();
                // restore_compacted starts commit at the snapshot floor even when
                // the store's applied index is already further along the retained log.
                replica.commit = replica.snapshot;
                replica.leading = None;
                replica.round = None;
            }
            TraceEvent::RaftTerm {
                server,
                range,
                term,
                role,
                ..
            } => {
                let replica = replicas.entry((*server, *range)).or_default();
                replica.leading = (*role == "leader").then_some(*term);
                if replica.leading != replica.round.map(|round| round.term) {
                    replica.round = None;
                }
            }
            TraceEvent::RaftLeader {
                server,
                range,
                term,
                ..
            } => {
                replicas.entry((*server, *range)).or_default().leading = Some(*term);
            }
            TraceEvent::RangeRemoved { range, .. } => {
                if let Some(server) = server {
                    replicas.remove(&(server, *range));
                    proposed.retain(|&(n, r, _, _), _| (n, r) != (server, *range));
                    received.retain(|&(_, n, r, _, _), _| (n, r) != (server, *range));
                }
            }
            TraceEvent::NodeCrashed { node } => {
                let server = u64::from(node.get());
                replicas.retain(|(n, _), _| *n != server);
                received.retain(|&(_, n, _, _, _), _| n != server);
                proposed.retain(|&(n, _, _, _), _| n != server);
            }
            TraceEvent::RaftTruncate {
                server,
                range,
                from_index,
            } => {
                proposed.retain(|&(n, r, _, _), index| {
                    (n, r) != (*server, *range) || *index < *from_index
                });
            }
            TraceEvent::RaftProposed {
                server,
                range,
                client,
                seq,
                index,
                ..
            } if splits.contains(&(*range, *client, *seq)) => {
                proposed.insert((*server, *range, *client, *seq), *index);
            }
            TraceEvent::MessageSent {
                id,
                from,
                to,
                payload,
            } if payload.first() == Some(&RANGED_REQUEST_TAG) => {
                if let Some(leader) = raft::server_of(*to)
                    && let Ok(request) = RangedRequest::decode(payload.clone())
                    && matches!(request.request.command, Command::Split { .. })
                {
                    splits.insert((
                        request.range.get(),
                        request.request.client,
                        request.request.seq,
                    ));
                    requests.insert(
                        *id,
                        (
                            *from,
                            leader,
                            request.range.get(),
                            request.request.client,
                            request.request.seq,
                        ),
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
                    && answer.response.reply
                        == Reply::Outcome(Outcome::Refused(SplitRefusal::ConfigurationChanging))
                {
                    let range = answer.range.get();
                    let seq = answer.response.seq;
                    let client = answer.response.client;
                    let key = (*to, leader, range, client, seq);
                    if let Some(at_request) = received.get(&key)
                        && !proposed.contains_key(&(leader, range, client, seq))
                    {
                        let at_send = replicas.get(&(leader, range)).and_then(Replica::evidence);
                        let evidence = at_send.filter(|e| Some(*e) == *at_request);
                        replies.insert(
                            *id,
                            ProposalRefusal {
                                range,
                                leader,
                                client,
                                seq,
                                term: evidence.map(|e| e.term),
                                cause: evidence.map_or(ChangeAtProposal::Unclassified, |e| e.cause),
                                delivered: false,
                            },
                        );
                    }
                }
            }
            TraceEvent::MessageDelivered { id, .. } => {
                if let Some(&key @ (_, server, range, _, _)) = requests.get(id) {
                    received.insert(
                        key,
                        replicas.get(&(server, range)).and_then(Replica::evidence),
                    );
                }
                if let Some(reply) = replies.get_mut(id) {
                    reply.delivered = true;
                }
            }
            _ => {}
        }
    }
    replies.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusals<'a>(records: impl IntoIterator<Item = &'a TraceRecord>) -> Vec<CatchupRefusal> {
        delivered_catchups(&classify(records))
    }

    // Seed 17's leader inherits a final plain entry from its previous term. Its
    // ConfigurationChanging is D-155's last clause. Hold the same wire exchange
    // against joint entries on both sides of the commit boundary (D-193).
    #[test]
    fn the_split_refusal_reads_the_leaders_configuration_before_its_reply_leaves() {
        let report = super::super::run(17);
        let records = report.records();
        let wanted = |reply: &&ProposalRefusal| (reply.range, reply.leader, reply.seq) == (2, 1, 4);
        let reason = |records: &[TraceRecord]| {
            let answers = classify(records);
            let mut matching = answers.iter().filter(wanted);
            let refusal = *matching.next().expect("seed 17's split refusal");
            assert!(matching.next().is_none());
            refusal
        };
        let observed = reason(records);
        assert!(observed.delivered);
        assert_eq!(
            (observed.term, observed.cause),
            (Some(2), ChangeAtProposal::FinalUncommitted)
        );

        let mut request_ids = BTreeSet::new();
        let mut delivery = None;
        let mut sent = None;
        for (i, record) in records.iter().enumerate() {
            match &record.event {
                TraceEvent::MessageSent {
                    id, to, payload, ..
                } if raft::server_of(*to) == Some(1)
                    && RangedRequest::decode(payload.clone()).is_ok_and(|r| {
                        (r.range.get(), r.request.client, r.request.seq) == (2, DRIVER, 4)
                            && matches!(r.request.command, Command::Split { .. })
                    }) =>
                {
                    request_ids.insert(*id);
                }
                TraceEvent::MessageDelivered { id, .. } if request_ids.contains(id) => {
                    delivery = Some(i);
                }
                TraceEvent::MessageSent { from, payload, .. }
                    if raft::server_of(*from) == Some(1)
                        && RangedResponse::decode(payload.clone()).is_ok_and(|r| {
                            (r.range.get(), r.response.client, r.response.seq) == (2, DRIVER, 4)
                                && r.response.reply
                                    == Reply::Outcome(Outcome::Refused(
                                        SplitRefusal::ConfigurationChanging,
                                    ))
                        }) =>
                {
                    sent = Some(i);
                    break;
                }
                _ => {}
            }
        }
        let delivery = delivery.expect("the request reached node 1");
        let sent = sent.expect("node 1 answered the split");
        assert!(delivery < sent);
        let refusal = reason(&records[..=sent]);
        assert!(!refusal.delivered);
        assert_eq!(refusal.cause, observed.cause);

        let joint = TraceEvent::RaftConfig {
            server: 1,
            range: 2,
            index: 96,
            old: vec![1, 2, 3],
            new: vec![1, 3, 4],
            joint: true,
            learners: vec![],
        };
        let commit = TraceEvent::RaftCommit {
            server: 1,
            range: 2,
            term: 2,
            index: 96,
        };
        let inserted = |at: usize, event: TraceEvent, records: &mut Vec<TraceRecord>| {
            let mut record = records[at].clone();
            record.node = Some(NodeId::new(1));
            record.event = event;
            records.insert(at, record);
        };
        let mut changed = records[..=sent].to_vec();
        inserted(delivery, joint.clone(), &mut changed);
        assert_eq!(reason(&changed).cause, ChangeAtProposal::JointUncommitted);
        inserted(delivery + 1, commit.clone(), &mut changed);
        assert_eq!(reason(&changed).cause, ChangeAtProposal::JointCommitted);

        let mut changed = records[..=sent].to_vec();
        inserted(sent, joint, &mut changed);
        assert_eq!(reason(&changed).cause, ChangeAtProposal::Unclassified);
        let mut changed = records.to_vec();
        inserted(sent + 1, commit, &mut changed);
        assert_eq!(
            reason(&changed),
            observed,
            "the later commit changed an answer already sent"
        );
    }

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
