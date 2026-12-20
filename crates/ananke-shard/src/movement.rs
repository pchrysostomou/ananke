//! Move one replica through the addressed range's Raft leader (SHARD.md §7).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::pin::pin;
use std::time::Duration;

use ananke_env::{
    Clock, Either, Environment, Instant, Network, RebalancePhase, Socket, TraceEvent, race,
};
use ananke_raft::ServerId;
use ananke_raft::apply::{Command, Outcome};
use ananke_raft::client::{Reply, Request};
use bytes::Bytes;

use crate::client::{RangedRequest, RangedResponse};
use crate::descriptor::{FIRST_GENERATION, RangeDescriptor};
use crate::range::RangeId;
use crate::range_variant::{RangeVariant, RangeVariants};
use crate::registry::NodeRecord;
use crate::system::{META_RANGE, ROOT_RANGE};

/// The result of checking eligibility and sending the change.
#[derive(Debug)]
pub enum MoveStart {
    /// The source, destination, or descriptor was ineligible.
    Ineligible,
    /// Discovery or the authoritative read did not return usable evidence.
    Unavailable,
    /// One change was sent. Keep the attempt until its terminal observation.
    Started(MoveAttempt),
}

/// The operator's record of a single attempted move.
#[derive(Debug)]
pub struct MoveAttempt {
    initial: Box<RangeDescriptor>,
    admitted_address: SocketAddr,
    from: ServerId,
    to: ServerId,
    voters: Vec<ServerId>,
    awaiting_add: bool,
    endpoints: BTreeSet<SocketAddr>,
    deadline: Instant,
    phase: RebalancePhase,
}

impl MoveAttempt {
    fn record<E: Environment>(&mut self, env: &E, phase: RebalancePhase) {
        self.phase = phase;
        env.trace(TraceEvent::RebalanceMove {
            range: self.initial.range.get(),
            from: self.from.0,
            to: self.to.0,
            phase,
        });
    }
}

/// A serial operator connection. The root voters locate registered peers.
/// Each attempt has its own identity and deadline and can be polled independently.
pub struct MoveDriver<E: Environment> {
    env: E,
    socket: <E::Net as Network>::Socket,
    roots: BTreeMap<ServerId, SocketAddr>,
    client: u64,
    seq: u64,
    timeout: Duration,
    variants: RangeVariants,
}

impl<E: Environment> MoveDriver<E> {
    /// Opens an operator socket. Use a distinct client id for each connection lifetime.
    ///
    /// # Errors
    ///
    /// An empty root address book, a zero request timeout, or a socket bind error.
    pub async fn bind(
        env: E,
        listen: SocketAddr,
        client: u64,
        roots: BTreeMap<ServerId, SocketAddr>,
        timeout: Duration,
    ) -> io::Result<Self> {
        if roots.is_empty() || timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "move driver needs root voters and an RPC timeout",
            ));
        }
        let socket = env.net().bind(listen).await?;
        Ok(Self {
            env,
            socket,
            roots,
            client,
            seq: 0,
            timeout,
            variants: RangeVariants::correct(),
        })
    }

    /// Select the rebalancer's known-buggy behavior for a fault-model run.
    #[must_use]
    pub fn with_variants(mut self, variants: RangeVariants) -> Self {
        self.variants = variants;
        self
    }

    fn deadline(&self, duration: Duration) -> io::Result<Instant> {
        self.env.clock().now().checked_add(duration).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "move deadline exceeds the clock range",
            )
        })
    }

    async fn send(
        &mut self,
        targets: &BTreeSet<SocketAddr>,
        range: RangeId,
        generation: u64,
        command: Command,
    ) -> io::Result<u64> {
        self.seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| io::Error::other("move request sequence exhausted"))?;
        let bytes = RangedRequest {
            range,
            generation,
            request: Request {
                client: self.client,
                seq: self.seq,
                command,
            },
        }
        .encode();
        for addr in targets {
            self.socket.send(*addr, bytes.clone()).await?;
        }
        Ok(self.seq)
    }

    // Only a value is a successful read. A follower's hint arriving before
    // the leader's reply must not mask that reply.
    async fn read(
        &mut self,
        targets: &BTreeSet<SocketAddr>,
        range: RangeId,
        generation: u64,
        command: Command,
    ) -> io::Result<Option<(SocketAddr, Option<Bytes>)>> {
        let deadline = self.deadline(self.timeout)?;
        let seq = self.send(targets, range, generation, command).await?;
        while self.env.clock().now() < deadline {
            let recv = pin!(self.socket.recv());
            let timeout = pin!(self.env.clock().sleep_until(deadline));
            let Either::Left(result) = race(&self.env, recv, timeout).await else {
                break;
            };
            let (sender, bytes) = result?;
            if targets.contains(&sender)
                && let Ok(answer) = RangedResponse::decode(bytes)
                && answer.range == range
                && answer.response.client == self.client
                && answer.response.seq == seq
                && let Reply::Outcome(Outcome::Value(value)) = answer.response.reply
            {
                return Ok(Some((sender, value)));
            }
        }
        Ok(None)
    }

    /// Submit an explicit node registration to the fixed root voters (Q8).
    /// A successful reply confirms the address and clears draining according to
    /// the semantics of `AddNode`.
    ///
    /// # Errors
    ///
    /// A socket error, malformed stored record, or exhausted request sequence.
    pub async fn register_node(&mut self, id: ServerId, address: SocketAddr) -> io::Result<bool> {
        let roots = self.roots.values().copied().collect();
        let reply = self
            .read(
                &roots,
                ROOT_RANGE,
                FIRST_GENERATION,
                Command::AddNode {
                    node: id.0,
                    address: Bytes::from(address.to_string()),
                },
            )
            .await?;
        let Some((_, Some(value))) = reply else {
            return Ok(false);
        };
        let observed = NodeRecord::decode(&value)?;
        Ok(observed.address == address && !observed.draining)
    }

    /// Look up the user range covering a raw key through the fixed meta voters.
    /// The caller can present the result to [`Self::begin`] for confirmation.
    ///
    /// # Errors
    ///
    /// A socket error, malformed stored descriptor, or exhausted request sequence.
    pub async fn range_for_key(&mut self, key: Bytes) -> io::Result<Option<RangeDescriptor>> {
        let roots = self.roots.values().copied().collect();
        let encoded = ananke_raft::apply::user_key(&key);
        let reply = self
            .read(
                &roots,
                META_RANGE,
                FIRST_GENERATION,
                Command::Lookup { key },
            )
            .await?;
        let Some((_, Some(value))) = reply else {
            return Ok(None);
        };
        let descriptor = RangeDescriptor::decode(value)?;
        Ok(descriptor.contains(&encoded).then_some(descriptor))
    }

    async fn lookup(&mut self, id: ServerId) -> io::Result<Option<NodeRecord>> {
        let roots = self.roots.values().copied().collect();
        let reply = self
            .read(
                &roots,
                ROOT_RANGE,
                FIRST_GENERATION,
                Command::LookupNode { node: id.0 },
            )
            .await?;
        reply
            .and_then(|(_, value)| value)
            .map(|bytes| NodeRecord::decode(&bytes))
            .transpose()
    }

    async fn descriptor(
        &mut self,
        targets: &BTreeSet<SocketAddr>,
        range: RangeId,
        generation: u64,
    ) -> io::Result<Option<(SocketAddr, RangeDescriptor)>> {
        let Some((sender, Some(value))) = self
            .read(targets, range, generation, Command::DescribeRange)
            .await?
        else {
            return Ok(None);
        };
        let observed = RangeDescriptor::decode(value)?;
        Ok((observed.range == range).then_some((sender, observed)))
    }

    /// Ask the server that just answered an operator command for the
    /// range's committed descriptor. A server that has lost leadership
    /// cannot confirm the read.
    ///
    /// # Errors
    ///
    /// A socket error, malformed descriptor or exhausted request sequence.
    pub async fn describe_on(
        &mut self,
        server: SocketAddr,
        range: RangeId,
        generation: u64,
    ) -> io::Result<Option<RangeDescriptor>> {
        Ok(self
            .descriptor(&BTreeSet::from([server]), range, generation)
            .await?
            .map(|(_, descriptor)| descriptor))
    }

    /// Check the descriptor supplied by meta against the range leader and the
    /// destination's own inventory. Send one replacement to the confirming leader.
    /// The caller supplies the observation bound for this workload (Q39).
    ///
    /// # Errors
    ///
    /// A socket error, malformed stored record, or exhausted request sequence.
    pub async fn begin(
        &mut self,
        initial: &RangeDescriptor,
        from: ServerId,
        to: ServerId,
        bound: Duration,
    ) -> io::Result<MoveStart> {
        self.start(initial, from, to, bound, None).await
    }

    /// Reissue an abandoned replacement using its original observation of an
    /// empty destination. An already installed learner must hold the original
    /// descriptor at the same address, and the range leader must still confirm
    /// that descriptor. A fresh move checks for an empty destination.
    ///
    /// Returns true if the replacement was sent again and `attempt` is active.
    /// A failed eligibility check or an unavailable peer leaves the handle intact.
    ///
    /// # Errors
    ///
    /// A socket error, malformed stored record, or exhausted request sequence.
    pub async fn retry(&mut self, attempt: &mut MoveAttempt, bound: Duration) -> io::Result<bool> {
        if attempt.phase != RebalancePhase::Abandoned {
            return Ok(false);
        }
        let restart = self
            .start(
                &attempt.initial,
                attempt.from,
                attempt.to,
                bound,
                Some(attempt.admitted_address),
            )
            .await?;
        if let MoveStart::Started(next) = restart {
            *attempt = next;
            return Ok(true);
        }
        Ok(false)
    }

    async fn start(
        &mut self,
        initial: &RangeDescriptor,
        from: ServerId,
        to: ServerId,
        bound: Duration,
        admitted_address: Option<SocketAddr>,
    ) -> io::Result<MoveStart> {
        let Some(voters) = initial.moved_voters(from, to) else {
            return Ok(MoveStart::Ineligible);
        };
        let range = initial.range;
        let generation = initial.generation;
        let Some(target) = self.lookup(to).await? else {
            return Ok(MoveStart::Unavailable);
        };
        if target.draining || admitted_address.is_some_and(|address| address != target.address) {
            return Ok(MoveStart::Ineligible);
        }
        match self
            .read(
                &BTreeSet::from([target.address]),
                range,
                generation,
                Command::ProbeReplica,
            )
            .await?
        {
            Some((_, None)) => {}
            Some((_, Some(bytes))) => {
                if admitted_address.is_none() || RangeDescriptor::decode(bytes)? != *initial {
                    return Ok(MoveStart::Ineligible);
                }
            }
            None => return Ok(MoveStart::Unavailable),
        }
        let mut endpoints = BTreeSet::new();
        for id in &initial.voters {
            if let Some(addr) = self.roots.get(id) {
                endpoints.insert(*addr);
            } else if let Some(record) = self.lookup(*id).await? {
                endpoints.insert(record.address);
            } else {
                return Ok(MoveStart::Unavailable);
            }
        }
        let Some((leader, descriptor)) = self.descriptor(&endpoints, range, generation).await?
        else {
            return Ok(MoveStart::Unavailable);
        };
        if descriptor != *initial {
            return Ok(MoveStart::Ineligible);
        }
        let deadline = self.deadline(bound)?;
        let awaiting_add = self.variants.contains(RangeVariant::RemoveBeforeCaughtUp);
        let command = if awaiting_add {
            Command::Change {
                voters: initial
                    .voters
                    .iter()
                    .filter(|id| **id != from)
                    .map(|id| id.0)
                    .collect(),
            }
        } else {
            Command::MoveReplica {
                generation,
                from: from.0,
                to: to.0,
            }
        };
        self.send(&BTreeSet::from([leader]), range, generation, command)
            .await?;
        endpoints.insert(target.address);
        let mut attempt = MoveAttempt {
            initial: Box::new(initial.clone()),
            admitted_address: target.address,
            from,
            to,
            voters,
            awaiting_add,
            endpoints,
            deadline,
            phase: RebalancePhase::Began,
        };
        attempt.record(&self.env, RebalancePhase::Began);
        Ok(MoveStart::Started(attempt))
    }

    /// Observe completion from the moved range's leader. An accepted request
    /// alone supplies no evidence. An unanswered read can be retried after a heal.
    ///
    /// # Errors
    ///
    /// A socket error, malformed descriptor, or exhausted request sequence.
    pub async fn poll(&mut self, attempt: &mut MoveAttempt) -> io::Result<RebalancePhase> {
        if attempt.phase == RebalancePhase::Began
            && let Some((leader, observed)) = self
                .descriptor(
                    &attempt.endpoints,
                    attempt.initial.range,
                    attempt.initial.generation,
                )
                .await?
        {
            if observed.generation > attempt.initial.generation && observed.voters == attempt.voters
            {
                attempt.record(&self.env, RebalancePhase::Done);
            } else if attempt.awaiting_add
                && attempt.initial.generation.checked_add(1) == Some(observed.generation)
                && observed
                    .voters
                    .iter()
                    .eq(attempt.voters.iter().filter(|id| **id != attempt.to))
            {
                let add = Command::Change {
                    voters: attempt.voters.iter().map(|id| id.0).collect(),
                };
                self.send(
                    &BTreeSet::from([leader]),
                    attempt.initial.range,
                    observed.generation,
                    add,
                )
                .await?;
                attempt.awaiting_add = false;
            } else if observed.generation >= attempt.initial.generation
                && self.env.clock().now() >= attempt.deadline
                && !(self.variants.contains(RangeVariant::MoveNeverRetried)
                    && observed == *attempt.initial)
            {
                attempt.record(&self.env, RebalancePhase::Abandoned);
            }
        }
        Ok(attempt.phase)
    }
}
